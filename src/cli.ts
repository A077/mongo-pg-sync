#!/usr/bin/env node
import { setMaxListeners } from 'node:events';
import { parseArgs } from 'node:util';
import { EXIT_INVALID, EXIT_OK, EXIT_USAGE, checkConfig, type Output } from './check';
import { reconcileCommand } from './reconcile';
import { runCommand, watchCommand } from './run';
import { connectionSecrets, errorText, redact, wholeStringSecrets } from './secrets';

export type { Output } from './check';

export const USAGE =
  'usage: mongo-pg-sync validate --config <path> [--offline]' +
  ' | mongo-pg-sync run --config <path> [--full | --retry-failed] [--dry-run]' +
  ' | mongo-pg-sync run --config <path> --watch' +
  ' | mongo-pg-sync reconcile --config <path>';

/**
 * Runs the CLI and returns the exit code: 0 success, 1 invalid config, unreachable
 * database, failed pair, unresolved failed documents or an inconsistent pair, 2
 * wrong usage. An aborted signal makes run stop before its next batch.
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
    const secrets = () => allSecrets;
    switch (args.command) {
      case 'run':
        if (args.watch) {
          return await watchCommand(args.config, env, safe, signal, setConnectionStrings, secrets);
        }
        return await runCommand(
          args.config,
          { full: args.full, retryFailed: args.retryFailed, dryRun: args.dryRun },
          env,
          safe,
          signal,
          setConnectionStrings,
          secrets,
        );
      case 'reconcile':
        return await reconcileCommand(
          args.config,
          env,
          safe,
          signal,
          setConnectionStrings,
          secrets,
        );
      case 'validate':
        return await validate(args.config, args.offline, env, safe, setConnectionStrings);
    }
  } catch (err) {
    // Last resort: no stack, and the text may come from anywhere.
    safe.err(redact(`unexpected error: ${errorText(err)}`, allSecrets));
    return EXIT_INVALID;
  }
}

interface CommandLine {
  command: 'validate' | 'run' | 'reconcile';
  config: string;
  offline: boolean;
  full: boolean;
  retryFailed: boolean;
  dryRun: boolean;
  watch: boolean;
}

const RUN_OPTIONS = ['full', 'retry-failed', 'dry-run', 'watch'] as const;

function parseCommandLine(argv: readonly string[]): CommandLine | string {
  let parsed;
  try {
    parsed = parseArgs({
      args: [...argv],
      options: {
        config: { type: 'string' },
        offline: { type: 'boolean', default: false },
        full: { type: 'boolean', default: false },
        'retry-failed': { type: 'boolean', default: false },
        'dry-run': { type: 'boolean', default: false },
        watch: { type: 'boolean', default: false },
      },
      allowPositionals: true,
      strict: true,
    });
  } catch (err) {
    // Node puts "TypeError [ERR_PARSE_ARGS_...]: " into the message itself.
    return errorText(err).replace(/^\w*Error \[\w+\]: /, '');
  }
  const [command, ...extra] = parsed.positionals;
  const values = parsed.values;
  if (command === undefined) return 'missing command';
  if (command !== 'validate' && command !== 'run' && command !== 'reconcile') {
    return `unknown command "${command}"`;
  }
  if (extra.length > 0) return `unexpected argument "${extra.join(' ')}"`;
  if (values.config === undefined || values.config === '') return 'missing --config <path>';
  if (command !== 'validate' && values.offline) return '--offline is only for validate';
  if (command !== 'run') {
    const given = RUN_OPTIONS.find((o) => values[o]);
    if (given !== undefined) return `--${given} is only for run`;
  }
  if (values.full && values['retry-failed']) {
    return '--full and --retry-failed cannot be used together';
  }
  if (values.watch) {
    const other = RUN_OPTIONS.find((o) => o !== 'watch' && values[o]);
    if (other !== undefined) return `--watch and --${other} cannot be used together`;
  }
  return {
    command,
    config: values.config,
    offline: values.offline,
    full: values.full,
    retryFailed: values['retry-failed'],
    dryRun: values['dry-run'],
    watch: values.watch,
  };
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
