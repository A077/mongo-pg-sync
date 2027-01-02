import type { Db, MongoClient } from 'mongodb';
import type { Client } from 'pg';
import { EXIT_INVALID, EXIT_OK, checkConfig, type Output } from './check';
import type { Config } from './config';
import { connectMongo, readCycleBounds, type CycleBounds } from './mongo';
import { connectPostgres, type ConnectResult } from './postgres';
import { retryPair, type RetryResult } from './retry';
import { errorText, redact } from './secrets';
import {
  dryRunPair,
  ensureControlTables,
  pairsInOrder,
  sqlState,
  syncPair,
  unresolvedFailures,
  type DryResult,
  type Pair,
  type PairResult,
  type SyncOptions,
  type Unresolved,
} from './sync';
import type { ResolvedTable } from './validate-offline';

export const STOPPED = 'Stopped by a signal; the remaining pairs did not run.';
const WATCH_STOPPED = 'Stopped by a signal; no further cycle runs.';
const DRY_RUN_NOTE =
  'Dry run: nothing was written. PostgreSQL was not asked to accept the rows, so rows it would reject are not found.';

export interface RunMode {
  full: boolean;
  retryFailed: boolean;
  dryRun: boolean;
}

/** What every mode of run needs, taken once at start. */
interface RunContext {
  config: Config;
  tables: ResolvedTable[];
  env: NodeJS.ProcessEnv;
  output: Output;
  signal: AbortSignal;
  /** connectionSecrets of both connection strings, known once the config is read. */
  secrets: () => string[];
}

interface Mongo {
  client: MongoClient;
  db: Db;
}

/** run, with or without --full, --retry-failed and --dry-run: one cycle. */
export async function runCommand(
  configArg: string,
  mode: RunMode,
  env: NodeJS.ProcessEnv,
  output: Output,
  signal: AbortSignal,
  setConnectionStrings: (uris: string[]) => void,
  secrets: () => string[],
): Promise<number> {
  const checked = await checkConfig(
    configArg,
    false,
    env,
    output,
    setConnectionStrings,
    mode.dryRun,
  );
  if (!checked.ok) return checked.code;
  const ctx: RunContext = {
    config: checked.config,
    tables: checked.tables,
    env,
    output,
    signal,
    secrets,
  };
  // The validation connection stays open: it creates the control tables before
  // the first group and counts unresolved failures after the last.
  const pg = checked.client as Client;
  try {
    const mongo = await connectMongo(ctx.config.mongo.uriEnv, env);
    if (!mongo.ok) {
      output.out(`MongoDB: not connected: ${mongo.message}`);
      return EXIT_INVALID;
    }
    try {
      // Once, before the first group: every pair of every group uses the same bounds.
      const hello = await readCycleBounds(mongo.client, ctx.config.mongo.uriEnv, env, signal);
      if (signal.aborted) {
        output.out(STOPPED);
        return EXIT_OK;
      }
      if (!hello.ok) {
        output.out(`MongoDB: ${hello.message}`);
        return EXIT_INVALID;
      }
      return await runCycle(ctx, pg, mongo, hello.bounds, mode);
    } finally {
      await mongo.client.close().catch(() => undefined);
    }
  } finally {
    await pg.end().catch(() => undefined);
  }
}

/**
 * run --watch: one cycle after another, each with its own hello and its own
 * PostgreSQL connections, none open between cycles. A cycle starts intervalMs
 * after the previous one started (at once if that one took longer), measured
 * on a monotonic clock. Only start-up problems end the watch with 1: the
 * config, the connections at start, the first cycle's hello. A stop ends it
 * with 0.
 */
export async function watchCommand(
  configArg: string,
  env: NodeJS.ProcessEnv,
  output: Output,
  signal: AbortSignal,
  setConnectionStrings: (uris: string[]) => void,
  secrets: () => string[],
): Promise<number> {
  const checked = await checkConfig(configArg, false, env, output, setConnectionStrings);
  if (!checked.ok) return checked.code;
  await (checked.client as Client).end().catch(() => undefined);
  const ctx: RunContext = {
    config: checked.config,
    tables: checked.tables,
    env,
    output,
    signal,
    secrets,
  };
  const { uriEnv } = ctx.config.mongo;
  const mongo = await connectMongo(uriEnv, env);
  if (!mongo.ok) {
    output.out(`MongoDB: not connected: ${mongo.message}`);
    return EXIT_INVALID;
  }
  // A function, so TypeScript does not narrow the property across awaits.
  const aborted = () => signal.aborted;
  const normal: RunMode = { full: false, retryFailed: false, dryRun: false };
  try {
    let started = performance.now();
    for (let cycle = 1; ; cycle++) {
      if (cycle > 1) {
        if (!(await waitUntil(started + ctx.config.sync.intervalMs, signal))) {
          output.out(WATCH_STOPPED);
          return EXIT_OK;
        }
        started = performance.now();
      }
      let helloDone = false;
      try {
        const hello = await readCycleBounds(mongo.client, uriEnv, env, signal);
        if (aborted()) {
          output.out(WATCH_STOPPED);
          return EXIT_OK;
        }
        if (!hello.ok) {
          output.out(`Cycle ${String(cycle)}: MongoDB: ${hello.message}`);
          if (cycle === 1) return EXIT_INVALID;
          continue;
        }
        helloDone = true;
        output.out(`Cycle ${String(cycle)}: primary clock ${hello.bounds.localTime.toISOString()}`);
        const connection = await connectPostgres(ctx.config.postgres.uriEnv, env);
        if (!connection.ok) {
          output.out(`PostgreSQL: not connected: ${connection.message}`);
          continue;
        }
        try {
          await runCycle(ctx, connection.client, mongo, hello.bounds, normal);
        } finally {
          await connection.client.end().catch(() => undefined);
        }
      } catch (err) {
        // As main's last resort, but the watch goes on.
        output.err(redact(`unexpected error: ${errorText(err)}`, secrets()));
        if (cycle === 1 && !helloDone) return EXIT_INVALID;
      }
      if (aborted()) {
        output.out(WATCH_STOPPED);
        return EXIT_OK;
      }
    }
  } finally {
    await mongo.client.close().catch(() => undefined);
  }
}

/**
 * Resolves true at `target` (performance.now() time), false at once when the
 * signal aborts. Leaves neither timer nor listener behind; when both fire
 * together, the signal wins.
 */
function waitUntil(target: number, signal: AbortSignal): Promise<boolean> {
  if (signal.aborted) return Promise.resolve(false);
  return new Promise((resolve) => {
    const onAbort = () => {
      clearTimeout(timer);
      resolve(false);
    };
    const timer = setTimeout(
      () => {
        signal.removeEventListener('abort', onAbort);
        resolve(!signal.aborted);
      },
      Math.max(0, target - performance.now()),
    );
    signal.addEventListener('abort', onAbort, { once: true });
  });
}

/**
 * One cycle on `pg`, the cycle's own connection: control tables (not in a dry
 * run), the groups, then the count of unresolved failures (not in a dry run).
 * Groups run one after another; the pairs of a group run in parallel, each on
 * its own PostgreSQL connection, so at most (largest group in pairs) + 1
 * connections are open, counting `pg`. A group's lines are printed once all
 * its pairs have finished, in pairsInOrder order, so the output does not
 * depend on timing. After a failed pair the group finishes and later groups do
 * not start.
 */
async function runCycle(
  ctx: RunContext,
  pg: Client,
  mongo: Mongo,
  bounds: CycleBounds,
  mode: RunMode,
): Promise<number> {
  const { config, env, output, signal } = ctx;
  // A function, so TypeScript does not narrow the property across awaits.
  const aborted = () => signal.aborted;
  const options: SyncOptions = {
    batchSize: config.sync.batchSize,
    readPreference: config.mongo.readPreference,
    secrets: ctx.secrets(),
    bounds,
    safetyMarginMs: config.sync.safetyMarginMs,
    overlapMs: config.sync.overlapMs,
    maxReplicationWaitMs: config.sync.maxReplicationWaitMs,
    full: mode.full,
  };
  const hello = () => readCycleBounds(mongo.client, config.mongo.uriEnv, env, signal);
  const work = (pair: Pair, client: Client): Promise<Lines> => {
    if (mode.retryFailed) {
      return retryPair(client, mongo.db, pair, options, signal, hello, mode.dryRun).then((r) =>
        retryLines(pairName(pair), r),
      );
    }
    if (mode.dryRun) {
      return dryRunPair(client, mongo.db, pair, options, signal).then((r) =>
        dryLines(`${pairName(pair)}: ${dryCounts(r)}`, r),
      );
    }
    return syncPair(client, mongo.db, pair, options, signal).then((r) => ({
      lines: [syncLine(pairName(pair), r)],
      documentFailed: false,
    }));
  };

  const groups = pairsInOrder(config, ctx.tables);
  if (!mode.dryRun) await ensureControlTables(pg);
  let failedPair = false;
  let documentFailed = false;
  let groupsRun = 0;
  for (const group of groups) {
    if (aborted()) break;
    groupsRun++;
    const outcomes = await runGroup(
      group,
      config.postgres.uriEnv,
      env,
      signal,
      mode.dryRun,
      (p, c) => runPair(p, c, options.secrets, work),
    );
    for (const outcome of outcomes) {
      // null: the signal came before the pair started.
      if (outcome === null) continue;
      for (const line of outcome.lines) output.out(line);
      if (outcome.failed) failedPair = true;
      if (outcome.documentFailed) documentFailed = true;
    }
    if (failedPair || aborted()) break;
  }
  if (aborted() && !failedPair) {
    output.out(STOPPED);
    return EXIT_OK;
  }
  if (mode.dryRun) output.out(DRY_RUN_NOTE);
  if (failedPair) {
    output.out(
      groupsRun < groups.length ? 'A pair failed; later groups did not run.' : 'A pair failed.',
    );
    return EXIT_INVALID;
  }
  // Failures recorded by earlier runs do not count in a dry run.
  if (mode.dryRun) return documentFailed ? EXIT_INVALID : EXIT_OK;
  const unresolved = await countUnresolved(pg, groups.flat(), config.postgres.uriEnv, env);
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

/**
 * unresolvedFailures on `pg`; when only that connection was lost (the server
 * ended it while the groups ran), once more on a new connection, opened after
 * the lost one is closed and closed afterwards.
 */
async function countUnresolved(
  pg: Client,
  pairs: readonly Pair[],
  uriEnv: string,
  env: NodeJS.ProcessEnv,
): Promise<Unresolved[]> {
  try {
    return await unresolvedFailures(pg, pairs);
  } catch (err) {
    if (!connectionLost(err)) throw err;
  }
  await pg.end().catch(() => undefined);
  const connection = await connectPostgres(uriEnv, env);
  if (!connection.ok) throw new Error(connection.message);
  try {
    return await unresolvedFailures(connection.client, pairs);
  } finally {
    await connection.client.end().catch(() => undefined);
  }
}

/**
 * The connection is gone: no SQLSTATE (pg's "Connection terminated
 * unexpectedly", or "Client has encountered a connection error and is not
 * queryable" on a later query), class 08 (connection exception) or 57P01-57P03
 * (the server shut the backend down, or cannot take it yet).
 */
export function connectionLost(err: unknown): boolean {
  const state = sqlState(err);
  return (
    state === undefined ||
    state.startsWith('08') ||
    state === '57P01' ||
    state === '57P02' ||
    state === '57P03'
  );
}

interface Lines {
  lines: string[];
  /** A document failed (dry run: failed to convert). */
  documentFailed: boolean;
}

interface PairOutcome extends Lines {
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
  uriEnv: string,
  env: NodeJS.ProcessEnv,
  signal: AbortSignal,
  readOnly: boolean,
  run: (pair: Pair, connection: ConnectResult) => Promise<PairOutcome>,
): Promise<(PairOutcome | null)[]> {
  const connections: ConnectResult[] = [];
  const closeAll = async () => {
    for (const c of connections) if (c.ok) await c.client.end().catch(() => undefined);
  };
  try {
    // A failed connect is reported by its pair; the client is already closed then.
    for (let i = 0; i < group.length && !signal.aborted; i++) {
      connections.push(await connectPostgres(uriEnv, env, { readOnly }));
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
  return Promise.all(group.map((pair, i) => run(pair, connections[i] as ConnectResult)));
}

/** Never rejects: every error of the pair becomes its line; closes its connection when done. */
async function runPair(
  pair: Pair,
  connection: ConnectResult,
  secrets: readonly string[],
  work: (pair: Pair, client: Client) => Promise<Lines>,
): Promise<PairOutcome> {
  const name = pairName(pair);
  // Its message is already redacted by connectPostgres.
  if (!connection.ok) {
    return {
      lines: [`${name}: error: ${connection.message}`],
      failed: true,
      documentFailed: false,
    };
  }
  try {
    return { ...(await work(pair, connection.client)), failed: false };
  } catch (err) {
    // Password pieces are cut from the driver's text, as in connectPostgres,
    // but not from the pair name, which comes from the config.
    return {
      lines: [`${name}: error: ${redact(errorText(err), secrets)}`],
      failed: true,
      documentFailed: false,
    };
  } finally {
    await connection.client.end().catch(() => undefined);
  }
}

export function pairName(pair: { source: string; table: string }): string {
  return `${pair.source} -> ${pair.table}`;
}

function syncLine(name: string, r: PairResult): string {
  const skipped = r.skipped > 0 ? `, skipped ${String(r.skipped)} (cursor not a date)` : '';
  return (
    `${name}: read ${String(r.read)}, written ${String(r.written)}, ` +
    `unchanged or older ${String(r.unchanged)}, failed ${String(r.failed)}${skipped}`
  );
}

function dryCounts(r: DryResult): string {
  return (
    `read ${String(r.read)}, converted ${String(r.converted)}, failed ${String(r.failed)}, ` +
    `skipped ${String(r.skipped)} (cursor not a date)`
  );
}

/** The pair's line, then its failed documents as failureLine made them. */
function dryLines(first: string, r: DryResult): Lines {
  const lines = [first, ...r.shown.map((line) => `  - ${line}`)];
  if (r.more > 0) lines.push(`  ... and ${String(r.more)} more failed documents`);
  return { lines, documentFailed: r.failed > 0 };
}

function retryLines(name: string, r: RetryResult): Lines {
  const records = `${name}: records ${String(r.records)}`;
  const rest =
    `gone ${String(r.gone)}, ` + `not found (the stored id may not be exact) ${String(r.notFound)}`;
  if (r.dry !== undefined) return dryLines(`${records}: ${dryCounts(r.dry)}, ${rest}`, r.dry);
  return {
    lines: [
      `${records}: retried successfully ${String(r.succeeded)}, still failing ${String(r.stillFailing)}, ` +
        `cannot be copied (cursor not a date) ${String(r.noCursor)}, ${rest}`,
    ],
    documentFailed: r.stillFailing > 0,
  };
}
