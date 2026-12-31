#!/usr/bin/env node
import { dirname, resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { ConfigFileError, parseConfig, readConfigFile } from './config';
import { convertersDir } from './converters';
import { connectPostgres, validatePostgres } from './postgres';
import type { Problem } from './problem';
import { connectionSecrets, errorText, redact, wholeStringSecrets } from './secrets';
import { validateOffline } from './validate-offline';

export const USAGE = 'usage: mongo-pg-sync validate --config <path> [--offline]';

export interface Output {
  out(line: string): void;
  err(line: string): void;
}

const EXIT_OK = 0;
const EXIT_INVALID = 1;
const EXIT_USAGE = 2;

/** Runs the CLI and returns the exit code: 0 valid, 1 invalid or unreachable, 2 wrong usage. */
export async function main(
  argv: readonly string[],
  env: NodeJS.ProcessEnv,
  output: Output,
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
    return await validate(args.config, args.offline, env, safe, (uris) => {
      wholeStrings = uris.flatMap(wholeStringSecrets);
      allSecrets = uris.flatMap(connectionSecrets);
    });
  } catch (err) {
    // Last resort: no stack, and the text may come from anywhere.
    safe.err(redact(`unexpected error: ${errorText(err)}`, allSecrets));
    return EXIT_INVALID;
  }
}

function parseCommandLine(argv: readonly string[]): { config: string; offline: boolean } | string {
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
  if (command !== 'validate') return `unknown command "${command}"`;
  if (extra.length > 0) return `unexpected argument "${extra.join(' ')}"`;
  if (parsed.values.config === undefined || parsed.values.config === '') {
    return 'missing --config <path>';
  }
  return { config: parsed.values.config, offline: parsed.values.offline };
}

async function validate(
  configArg: string,
  offline: boolean,
  env: NodeJS.ProcessEnv,
  output: Output,
  setConnectionStrings: (uris: string[]) => void,
): Promise<number> {
  const configPath = resolve(configArg);
  output.out(`Config: ${configPath}`);

  let data: unknown;
  try {
    data = readConfigFile(configPath);
  } catch (err) {
    if (err instanceof ConfigFileError) {
      output.err(err.message);
      return EXIT_INVALID;
    }
    throw err;
  }

  const parsed = parseConfig(data);
  if (!parsed.ok) {
    printProblems(output, 'Offline checks', parsed.problems);
    output.out('  (the other offline checks need a valid config shape and did not run)');
    output.out('PostgreSQL checks: skipped, fix the problems above first');
    return EXIT_INVALID;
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
    return EXIT_INVALID;
  }
  if (offline) {
    output.out('PostgreSQL checks: skipped (--offline)');
    output.out('Config is valid (offline checks only).');
    return EXIT_OK;
  }

  const connection = await connectPostgres(config.postgres.uriEnv, env);
  if (!connection.ok) {
    output.out(`PostgreSQL checks: not run: ${connection.message}`);
    return EXIT_INVALID;
  }
  try {
    const problems = await validatePostgres(connection.client, offlineResult.tables);
    printProblems(output, 'PostgreSQL checks', problems);
    if (problems.length > 0) return EXIT_INVALID;
  } finally {
    await connection.client.end().catch(() => undefined);
  }
  output.out('Config is valid.');
  return EXIT_OK;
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
  void main(process.argv.slice(2), process.env, {
    out: (line) => process.stdout.write(`${line}\n`),
    err: (line) => process.stderr.write(`${line}\n`),
  }).then((code) => {
    process.exitCode = code;
  });
}
