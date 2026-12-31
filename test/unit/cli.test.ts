import { existsSync } from 'node:fs';
import { join, relative as relativePath } from 'node:path';
import type { Client } from 'pg';
import { USAGE, main } from '../../src/cli';
import * as postgres from '../../src/postgres';
import { CONFIG_PATH, FIXTURES } from './helpers';

async function run(args: string[], env: NodeJS.ProcessEnv = {}) {
  const out: string[] = [];
  const err: string[] = [];
  const code = await main(args, env, { out: (l) => out.push(l), err: (l) => err.push(l) });
  return { code, out, err };
}

afterEach(() => {
  jest.restoreAllMocks();
});

describe('validate command', () => {
  it('exits 0 for a valid config with --offline and does not need PG_URI', async () => {
    expect(await run(['validate', '--config', CONFIG_PATH, '--offline'])).toEqual({
      code: 0,
      out: [
        `Config: ${CONFIG_PATH}`,
        'Offline checks: ok',
        'PostgreSQL checks: skipped (--offline)',
        'Config is valid (offline checks only).',
      ],
      err: [],
    });
  });

  it('prints all offline problems, exits 1 and says the PostgreSQL step did not run', async () => {
    const path = join(FIXTURES, 'invalid-config.json');
    expect(
      await run(['validate', '--config', path], {
        PG_URI: 'postgres://app:Rq7-unused-pw@db.internal/reporting',
      }),
    ).toEqual({
      code: 1,
      out: [
        `Config: ${path}`,
        'Offline checks: 3 problems',
        '  - postgres.tables.actions.from[1].source: unknown source "visit"; defined sources: "customers", "orders", "visits"',
        '  - syncOrder[1][2]: unknown source "payments"; defined sources: "customers", "orders", "visits"',
        '  - mongo.sources.visits: source "visits" is not used by any table',
        'PostgreSQL checks: skipped, fix the problems above first',
      ],
      err: [],
    });
  });

  it('leaves paths readable when the password is a common word: only the whole string is cut from every line', async () => {
    const path = join(FIXTURES, 'invalid-config.json');
    expect(
      await run(['validate', '--config', path], {
        PG_URI: 'postgres://app:postgres@localhost:1/db',
      }),
    ).toEqual({
      code: 1,
      out: [
        `Config: ${path}`,
        'Offline checks: 3 problems',
        '  - postgres.tables.actions.from[1].source: unknown source "visit"; defined sources: "customers", "orders", "visits"',
        '  - syncOrder[1][2]: unknown source "payments"; defined sources: "customers", "orders", "visits"',
        '  - mongo.sources.visits: source "visits" is not used by any table',
        'PostgreSQL checks: skipped, fix the problems above first',
      ],
      err: [],
    });
  });

  it('prints shape problems and says the other checks did not run', async () => {
    const path = join(FIXTURES, 'shape-error-config.json');
    expect(await run(['validate', '--config', path, '--offline'])).toEqual({
      code: 1,
      out: [
        `Config: ${path}`,
        'Offline checks: 2 problems',
        '  - postgres.tables.customers.from[0]: set exactly one of "map" or "convert" (neither is set)',
        '  - sync.overlapMS: unknown key "overlapMS"; allowed keys: "batchSize", "intervalMs", "safetyMarginMs", "overlapMs", "maxReplicationWaitMs"',
        '  (the other offline checks need a valid config shape and did not run)',
        'PostgreSQL checks: skipped, fix the problems above first',
      ],
      err: [],
    });
  });

  it('names the config path when the file is missing', async () => {
    const path = join(FIXTURES, 'nope.json');
    const result = await run(['validate', '--config', path]);
    expect(result.code).toBe(1);
    expect(result.err).toEqual([`cannot read config file ${path}: file not found`]);
  });

  it('names the config path when the file is not JSON', async () => {
    const path = join(FIXTURES, 'files', 'broken.json');
    const result = await run(['validate', '--config', path]);
    expect(result.code).toBe(1);
    expect(result.err).toHaveLength(1);
    expect(result.err[0]).toMatch(`config file ${path} is not valid JSON: `);
  });

  it('resolves converters next to the config file, not the working directory', async () => {
    // The working directory has no converters/ folder, so toAction is only found
    // through the directory of the (relative) config path.
    expect(existsSync(join(process.cwd(), 'converters'))).toBe(false);
    const relative = relativePath(process.cwd(), CONFIG_PATH);
    const result = await run(['validate', '--config', relative, '--offline']);
    expect(result.code).toBe(0);
    expect(result.out[1]).toBe('Offline checks: ok');
  });

  it.each([
    ['', 'not set', {}],
    ['empty ', 'empty', { PG_URI: '' }],
  ])('without --offline, reports PG_URI %sand exits 1', async (_label, state, env) => {
    const result = await run(['validate', '--config', CONFIG_PATH], env);
    expect(result).toEqual({
      code: 1,
      out: [
        `Config: ${CONFIG_PATH}`,
        'Offline checks: ok',
        `PostgreSQL checks: not run: environment variable PG_URI is ${state}; it must hold the PostgreSQL connection string (postgres.uriEnv)`,
      ],
      err: [],
    });
  });

  it('redacts the connection string from any printed line, including converter errors', async () => {
    // leaksUri.js throws an error that carries exactly this string.
    const uri = 'postgres://app:Leak3d-pw@db.internal:5432/reporting';
    const path = join(FIXTURES, 'leaky-config.json');
    const file = join(FIXTURES, 'converters', 'leaksUri.js');
    expect(await run(['validate', '--config', path, '--offline'], { PG_URI: uri })).toEqual({
      code: 1,
      out: [
        `Config: ${path}`,
        'Offline checks: 1 problem',
        `  - postgres.tables.customers.from[0].convert.name: converter "leaksUri" threw while loading ${file}: lookup table unavailable at ***`,
        'PostgreSQL checks: skipped, fix the problems above first',
      ],
      err: [],
    });
  });

  it('prints an unexpected error without a stack and without the connection string', async () => {
    const uri = 'postgres://app:S3cr%40t-pw@db.internal:5432/reporting';
    jest.spyOn(postgres, 'connectPostgres').mockResolvedValue({
      ok: true,
      client: { end: () => Promise.resolve() } as unknown as Client,
    });
    jest
      .spyOn(postgres, 'validatePostgres')
      .mockRejectedValue(new Error(`boom while using ${uri} (password S3cr@t-pw)`));
    expect(await run(['validate', '--config', CONFIG_PATH], { PG_URI: uri })).toEqual({
      code: 1,
      out: [`Config: ${CONFIG_PATH}`, 'Offline checks: ok'],
      err: ['unexpected error: boom while using *** (password ***)'],
    });
  });
});

describe('wrong usage', () => {
  it.each([
    [[], 'missing command'],
    [['check', '--config', 'x.json'], 'unknown command "check"'],
    [['validate'], 'missing --config <path>'],
    [['validate', '--config', 'x.json', 'extra'], 'unexpected argument "extra"'],
    [
      ['validate', '--config', 'x.json', '--ofline'],
      "Unknown option '--ofline'. To specify a positional argument starting with a '-', place it at the end of the command after '--', as in '-- \"--ofline\"",
    ],
    [['validate', '--config'], "Option '--config <value>' argument missing"],
  ])('%j exits 2 with a message and the usage line', async (args, message) => {
    expect(await run(args)).toEqual({ code: 2, out: [], err: [message, USAGE] });
  });
});
