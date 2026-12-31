#!/usr/bin/env node
import { setMaxListeners } from 'node:events';
import { dirname, resolve } from 'node:path';
import { parseArgs } from 'node:util';
import type { Db } from 'mongodb';
import type { Client } from 'pg';
import { ConfigFileError, parseConfig, readConfigFile, type Config } from './config';
import { convertersDir } from './converters';
import { connectMongo, readCycleBounds } from './mongo';
import { connectPostgres, validatePostgres, type ConnectResult } from './postgres';
import type { Problem } from './problem';
import { connectionSecrets, errorText, redact, wholeStringSecrets } from './secrets';
import {
  ensureControlTables,
  pairsInOrder,
  syncPair,
  unresolvedFailures,
  type Pair,
  type SyncOptions,
} from './sync';
import { validateOffline, type ResolvedTable } from './validate-offline';

export const USAGE =
  'usage: mongo-pg-sync validate --config <path> [--offline] | mongo-pg-sync run --config <path>';

export interface Output {
  out(line: string): void;
  err(line: string): void;
}

const EXIT_OK = 0;
const EXIT_INVALID = 1;
const EXIT_USAGE = 2;

const STOPPED = 'Stopped by a signal; the remaining pairs did not run.';

/**
 * Runs the CLI and returns the exit code: 0 success, 1 invalid config, unreachable
 * database, failed pair or unresolved failed documents, 2 wrong usage. An aborted
 * signal makes run stop before its next batch.
 */
export async function main(
  argv: readonly string[],
  env: NodeJS.ProcessEnv,
  output: Output,
  signal: AbortSignal = new AbortController().signal,
): Promise<number> {
  // Whole connection strings are cut from every line, whatever its source (a
  // converter's error, a config value). Password pieces are cut only from pg's
  // text (connectPostgres) and the last-resort handler below: in every line, a
  // password like "postgres" would turn each path "postgres.tables..." into
  // "***.tables...", unreadable and revealing the password.
  let wholeStrings: string[] = [];
  let allSecrets: string[] = [];
  const safe: Output = {
    out: (line) => {
      output.out(redact(line, wholeStrings));
    },
    err: (line) => {
      output.err(redact(line, wholeStrings));
    },
  };
  try {
    const args = parseCommandLine(argv);
    if (typeof args === 'string') {
      safe.err(args);
      safe.err(USAGE);
      return EXIT_USAGE;
    }
    const setConnectionStrings = (uris: string[]) => {
      wholeStrings = uris.flatMap(wholeStringSecrets);
      allSecrets = uris.flatMap(connectionSecrets);
    };
    if (args.command === 'run') {
      return await run(args.config, env, safe, signal, setConnectionStrings, () => allSecrets);
    }
    return await validate(args.config, args.offline, env, safe, setConnectionStrings);
  } catch (err) {
    // Last resort: no stack, and the text may come from anywhere.
    safe.err(redact(`unexpected error: ${errorText(err)}`, allSecrets));
    return EXIT_INVALID;
  }
}

interface CommandLine {
  command: 'validate' | 'run';
  config: string;
  offline: boolean;
}

function parseCommandLine(argv: readonly string[]): CommandLine | string {
  let parsed;
  try {
    parsed = parseArgs({
      args: [...argv],
      options: { config: { type: 'string' }, offline: { type: 'boolean', default: false } },
      allowPositionals: true,
      strict: true,
    });
  } catch (err) {
    // Node puts "TypeError [ERR_PARSE_ARGS_...]: " into the message itself.
    return errorText(err).replace(/^\w*Error \[\w+\]: /, '');
  }
  const [command, ...extra] = parsed.positionals;
  if (command === undefined) return 'missing command';
  if (command !== 'validate' && command !== 'run') return `unknown command "${command}"`;
  if (extra.length > 0) return `unexpected argument "${extra.join(' ')}"`;
  if (parsed.values.config === undefined || parsed.values.config === '') {
    return 'missing --config <path>';
  }
  if (command === 'run' && parsed.values.offline) return '--offline is only for validate';
  return { command, config: parsed.values.config, offline: parsed.values.offline };
}

async function validate(
  configArg: string,
  offline: boolean,
  env: NodeJS.ProcessEnv,
  output: Output,
  setConnectionStrings: (uris: string[]) => void,
): Promise<number> {
  const checked = await checkConfig(configArg, offline, env, output, setConnectionStrings);
  if (!checked.ok) return checked.code;
  if (checked.client === null) {
    output.out('Config is valid (offline checks only).');
    return EXIT_OK;
  }
  await checked.client.end().catch(() => undefined);
  output.out('Config is valid.');
  return EXIT_OK;
}

type Checked =
  | { ok: true; config: Config; tables: ResolvedTable[]; client: Client | null }
  | { ok: false; code: number };

/**
 * Both validation steps; on success the PostgreSQL connection stays open for
 * the caller (null with offline), so run writes through the connection whose
 * search_path resolved the tables.
 */
async function checkConfig(
  configArg: string,
  offline: boolean,
  env: NodeJS.ProcessEnv,
  output: Output,
  setConnectionStrings: (uris: string[]) => void,
): Promise<Checked> {
  const configPath = resolve(configArg);
  output.out(`Config: ${configPath}`);

  let data: unknown;
  try {
    data = readConfigFile(configPath);
  } catch (err) {
    if (err instanceof ConfigFileError) {
      output.err(err.message);
      return { ok: false, code: EXIT_INVALID };
    }
    throw err;
  }

  const parsed = parseConfig(data);
  if (!parsed.ok) {
    printProblems(output, 'Offline checks', parsed.problems);
    output.out('  (the other offline checks need a valid config shape and did not run)');
    output.out('PostgreSQL checks: skipped, fix the problems above first');
    return { ok: false, code: EXIT_INVALID };
  }
  const config = parsed.config;
  setConnectionStrings(
    [config.postgres.uriEnv, config.mongo.uriEnv].flatMap((name) => {
      const value = env[name];
      return value === undefined || value === '' ? [] : [value];
    }),
  );

  const offlineResult = validateOffline(config, convertersDir(dirname(configPath)));
  printProblems(output, 'Offline checks', offlineResult.problems);
  if (offlineResult.problems.length > 0) {
    output.out('PostgreSQL checks: skipped, fix the problems above first');
    return { ok: false, code: EXIT_INVALID };
  }
  if (offline) {
    output.out('PostgreSQL checks: skipped (--offline)');
    return { ok: true, config, tables: offlineResult.tables, client: null };
  }

  const connection = await connectPostgres(config.postgres.uriEnv, env);
  if (!connection.ok) {
    output.out(`PostgreSQL checks: not run: ${connection.message}`);
    return { ok: false, code: EXIT_INVALID };
  }
  let problems: Problem[];
  try {
    problems = await validatePostgres(connection.client, offlineResult.tables);
  } catch (err) {
    await connection.client.end().catch(() => undefined);
    throw err;
  }
  printProblems(output, 'PostgreSQL checks', problems);
  if (problems.length > 0) {
    await connection.client.end().catch(() => undefined);
    return { ok: false, code: EXIT_INVALID };
  }
  return { ok: true, config, tables: offlineResult.tables, client: connection.client };
}

async function run(
  configArg: string,
  env: NodeJS.ProcessEnv,
  output: Output,
  signal: AbortSignal,
  setConnectionStrings: (uris: string[]) => void,
  secrets: () => string[],
): Promise<number> {
  const checked = await checkConfig(configArg, false, env, output, setConnectionStrings);
  if (!checked.ok) return checked.code;
  const { config, tables } = checked;
  // The validation connection stays open: it creates the control tables before
  // the first group and counts unresolved failures after the last.
  const pg = checked.client as Client;
  try {
    const mongo = await connectMongo(config.mongo.uriEnv, env);
    if (!mongo.ok) {
      output.out(`MongoDB: not connected: ${mongo.message}`);
      return EXIT_INVALID;
    }
    try {
      // Once, before the first group: every pair of every group uses the same bounds.
      const hello = await readCycleBounds(mongo.client, config.mongo.uriEnv, env, signal);
      if (signal.aborted) {
        output.out(STOPPED);
        return EXIT_OK;
      }
      if (!hello.ok) {
        output.out(`MongoDB: ${hello.message}`);
        return EXIT_INVALID;
      }
      const options: SyncOptions = {
        batchSize: config.sync.batchSize,
        readPreference: config.mongo.readPreference,
        secrets: secrets(),
        bounds: hello.bounds,
        safetyMarginMs: config.sync.safetyMarginMs,
        overlapMs: config.sync.overlapMs,
        maxReplicationWaitMs: config.sync.maxReplicationWaitMs,
      };
      const groups = pairsInOrder(config, tables);
      return await runGroups(
        groups,
        pg,
        mongo.db,
        config.postgres.uriEnv,
        env,
        output,
        signal,
        options,
      );
    } finally {
      await mongo.client.close().catch(() => undefined);
    }
  } finally {
    await pg.end().catch(() => undefined);
  }
}

/**
 * Groups run one after another; the pairs of a group run in parallel, each on
 * its own PostgreSQL connection, so at most (largest group in pairs) + 1
 * connections are open, counting the validation connection. A group's lines are
 * printed once all its pairs have finished, in pairsInOrder order, so the
 * output does not depend on timing. After a failed pair the group finishes and
 * later groups do not start.
 */
async function runGroups(
  groups: readonly Pair[][],
  pg: Client,
  db: Db,
  uriEnv: string,
  env: NodeJS.ProcessEnv,
  output: Output,
  signal: AbortSignal,
  options: SyncOptions,
): Promise<number> {
  // A function, so TypeScript does not narrow the property across awaits.
  const aborted = () => signal.aborted;
  await ensureControlTables(pg);
  let failedPair = false;
  let groupsRun = 0;
  for (const group of groups) {
    if (aborted()) break;
    groupsRun++;
    const outcomes = await runGroup(group, db, uriEnv, env, signal, options);
    for (const outcome of outcomes) {
      // null: the signal came before the pair started.
      if (outcome === null) continue;
      output.out(outcome.line);
      if (outcome.failed) failedPair = true;
    }
    if (failedPair || aborted()) break;
  }
  if (aborted() && !failedPair) {
    output.out(STOPPED);
    return EXIT_OK;
  }
  if (failedPair) {
    output.out(
      groupsRun < groups.length ? 'A pair failed; later groups did not run.' : 'A pair failed.',
    );
    return EXIT_INVALID;
  }
  const unresolved = await unresolvedFailures(pg, groups.flat());
  if (unresolved.length > 0) {
    const count = unresolved.reduce((sum, u) => sum + u.count, 0);
    const per = unresolved.map((u) => `${u.source} -> ${u.table}: ${String(u.count)}`).join(', ');
    output.out(
      `Unresolved failed documents: ${String(count)} (${per}); see mongo_pg_sync.failed_documents`,
    );
    return EXIT_INVALID;
  }
  return EXIT_OK;
}

interface PairOutcome {
  line: string;
  failed: boolean;
}

/**
 * Opens one connection per pair, one after another, then runs all pairs at
 * once. Not in parallel: PostgreSQL's per-role connection limit is approximate
 * for backends that start together, and both of two simultaneous connections
 * can be refused where one would fit. In sequence, the pairs first in config
 * order get the connections. A null outcome: the pair did not start.
 */
async function runGroup(
  group: readonly Pair[],
  db: Db,
  uriEnv: string,
  env: NodeJS.ProcessEnv,
  signal: AbortSignal,
  options: SyncOptions,
): Promise<(PairOutcome | null)[]> {
  const connections: ConnectResult[] = [];
  const closeAll = async () => {
    for (const c of connections) if (c.ok) await c.client.end().catch(() => undefined);
  };
  try {
    // A failed connect is reported by its pair; the client is already closed then.
    for (let i = 0; i < group.length && !signal.aborted; i++) {
      connections.push(await connectPostgres(uriEnv, env));
    }
  } catch (err) {
    await closeAll();
    throw err;
  }
  if (signal.aborted) {
    // The signal came while the connections were being opened.
    await closeAll();
    return group.map(() => null);
  }
  return Promise.all(
    group.map((pair, i) => runPair(pair, connections[i] as ConnectResult, db, signal, options)),
  );
}

/** Never rejects: every error of the pair becomes its line; closes its connection when done. */
async function runPair(
  pair: Pair,
  connection: ConnectResult,
  db: Db,
  signal: AbortSignal,
  options: SyncOptions,
): Promise<PairOutcome> {
  const name = `${pair.source} -> ${pair.table}`;
  // Its message is already redacted by connectPostgres.
  if (!connection.ok) return { line: `${name}: error: ${connection.message}`, failed: true };
  try {
    const r = await syncPair(connection.client, db, pair, options, signal);
    const skipped = r.skipped > 0 ? `, skipped ${String(r.skipped)} (cursor not a date)` : '';
    return {
      line:
        `${name}: read ${String(r.read)}, written ${String(r.written)}, ` +
        `unchanged or older ${String(r.unchanged)}, failed ${String(r.failed)}${skipped}`,
      failed: false,
    };
  } catch (err) {
    // Password pieces are cut from the driver's text, as in connectPostgres,
    // but not from the pair name, which comes from the config.
    return { line: `${name}: error: ${redact(errorText(err), options.secrets)}`, failed: true };
  } finally {
    await connection.client.end().catch(() => undefined);
  }
}

function printProblems(output: Output, step: string, problems: readonly Problem[]): void {
  if (problems.length === 0) {
    output.out(`${step}: ok`);
    return;
  }
  output.out(`${step}: ${String(problems.length)} problem${problems.length === 1 ? '' : 's'}`);
  for (const problem of problems) output.out(`  - ${problem.path}: ${problem.message}`);
}

if (require.main === module) {
  // once: a second signal gets Node's default handling and ends the process at
  // once; PostgreSQL then rolls back the open transaction.
  const controller = new AbortController();
  // Each pair of a running group listens to the signal while its scan waits
  // for the first reply; a group may have more than the default 10 pairs.
  setMaxListeners(0, controller.signal);
  const stop = () => {
    controller.abort();
  };
  process.once('SIGTERM', stop);
  process.once('SIGINT', stop);
  void main(
    process.argv.slice(2),
    process.env,
    {
      out: (line) => process.stdout.write(`${line}\n`),
      err: (line) => process.stderr.write(`${line}\n`),
    },
    controller.signal,
  ).then((code) => {
    process.exitCode = code;
  });
}
