import { dirname, resolve } from 'node:path';
import type { Client } from 'pg';
import { ConfigFileError, parseConfig, readConfigFile, type Config } from './config';
import { convertersDir } from './converters';
import { connectPostgres, validatePostgres } from './postgres';
import type { Problem } from './problem';
import { validateOffline, type ResolvedTable } from './validate-offline';

export interface Output {
  out(line: string): void;
  err(line: string): void;
}

export const EXIT_OK = 0;
export const EXIT_INVALID = 1;
export const EXIT_USAGE = 2;

export type Checked =
  | { ok: true; config: Config; tables: ResolvedTable[]; client: Client | null }
  | { ok: false; code: number };

/**
 * Both validation steps; on success the PostgreSQL connection stays open for
 * the caller (null with offline), so run writes through the connection whose
 * search_path resolved the tables. With readOnly the connection refuses every
 * write (dry run, reconcile).
 */
export async function checkConfig(
  configArg: string,
  offline: boolean,
  env: NodeJS.ProcessEnv,
  output: Output,
  setConnectionStrings: (uris: string[]) => void,
  readOnly = false,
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

  const connection = await connectPostgres(config.postgres.uriEnv, env, { readOnly });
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

function printProblems(output: Output, step: string, problems: readonly Problem[]): void {
  if (problems.length === 0) {
    output.out(`${step}: ok`);
    return;
  }
  output.out(`${step}: ${String(problems.length)} problem${problems.length === 1 ? '' : 's'}`);
  for (const problem of problems) output.out(`  - ${problem.path}: ${problem.message}`);
}
