import { execFile } from 'node:child_process';
import { join } from 'node:path';
import { promisify } from 'node:util';
import type { StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import type { Client } from 'pg';
import { main } from '../../src/cli';
import { connectPostgres } from '../../src/postgres';
import { PG_DATABASE, PG_PASSWORD, PG_USER, connect, startPostgres } from './pg';

const ROOT = join(__dirname, '..', '..');
const CONFIG_PATH = join(ROOT, 'test', 'fixtures', 'config.json');
const WRONG_PASSWORD = 'Wrong-pw-q8z1';

const AMBIGUOUS_MESSAGE =
  'cannot connect to PostgreSQL with the connection string in PG_URI. It is ambiguous: an "@" ' +
  'comes after the first "/", "?" or "#", so part of a password may have been read as host or ' +
  'port. "/", "?", "#" and "@" in a password must be percent-encoded (%2F, %3F, %23, %40).';

let container: StartedPostgreSqlContainer;
let admin: Client;
let host: string;
let port: number;

beforeAll(async () => {
  container = await startPostgres();
  admin = await connect(container.getConnectionUri());
  host = container.getHost();
  port = container.getPort();
  await admin.query(`
    CREATE TABLE customers (
      id text PRIMARY KEY, country text,
      _sync_version timestamptz NOT NULL, _sync_source text NOT NULL);
    CREATE TABLE actions (
      source text NOT NULL, source_id text NOT NULL, occurred_at timestamptz,
      _sync_version timestamptz NOT NULL, _sync_source text NOT NULL,
      PRIMARY KEY (source_id, source));
  `);
});

afterAll(async () => {
  await admin.end();
  await container.stop();
});

function uriWith(password: string, at = `${host}:${String(port)}`): string {
  return `postgres://${PG_USER}:${password}@${at}/${PG_DATABASE}`;
}

/** The text must not contain the connection string, the password, or the password percent-encoded. */
function expectNoSecret(text: string, uri: string, password: string): void {
  expect(text).not.toContain(uri);
  expect(text).not.toContain(password);
  expect(text).not.toContain(encodeURIComponent(password));
}

async function runCli(args: string[], env: NodeJS.ProcessEnv) {
  const out: string[] = [];
  const err: string[] = [];
  const code = await main(args, env, { out: (l) => out.push(l), err: (l) => err.push(l) });
  return { code, out, err, text: [...out, ...err].join('\n') };
}

describe('connection string secrets', () => {
  it('a failed login names the user and the reason, not the password', async () => {
    const uri = uriWith(WRONG_PASSWORD);
    const result = await connectPostgres('PG_URI', { PG_URI: uri });
    expect(result).toEqual({
      ok: false,
      message: `cannot connect to PostgreSQL at ${host}:${String(port)} (from PG_URI): password authentication failed for user "${PG_USER}"`,
    });
    if (!result.ok) expectNoSecret(result.message, uri, WRONG_PASSWORD);
  });

  it.each([
    [
      'a non-numeric port',
      `postgres://${PG_USER}:Pw-x9secret@localhost:notaport/db`,
      'Pw-x9secret',
    ],
    ['a broken IPv6 host', `postgres://${PG_USER}:v6-secret-77@[::1/db`, 'v6-secret-77'],
  ])('a malformed URI (%s) is reported without the string or password', async (_label, uri, pw) => {
    const result = await connectPostgres('PG_URI', { PG_URI: uri });
    expect(result).toEqual({
      ok: false,
      message: 'PG_URI does not hold a valid PostgreSQL connection string: Invalid URL',
    });
    if (!result.ok) expectNoSecret(result.message, uri, pw);
  });

  it.each([
    ['"/" in the password', 'postgres://sync_user:2024/Summer@localhost/db'],
    [
      '"/" in the password, user looks like a host',
      'postgres://localhost:2024/Summer@localhost/db',
    ],
    ['"#" in the password', 'postgres://app:5432#x9@db/r'],
    ['"/" and a non-numeric port', `postgres://${PG_USER}:Pw/x-9secret@localhost:notaport/db`],
    ['"/" and "#" in the password', `postgres://${PG_USER}:se/cr#et99@localhost/db`],
  ])('an ambiguous string (%s) fails without host, port or driver text', async (_label, uri) => {
    expect(await connectPostgres('PG_URI', { PG_URI: uri })).toEqual({
      ok: false,
      message: AMBIGUOUS_MESSAGE,
    });
  });

  it('a string without "://" that holds an "@" fails without the server text', async () => {
    // pg takes most of the string as the database name; the server would answer
    // 'database "ync_user:2024/x@..." does not exist', password pieces included.
    const uri =
      `postgresql:${PG_USER}:2024/x@localhost/${PG_DATABASE}` +
      `?host=${host}&port=${String(port)}&user=${PG_USER}&password=${PG_PASSWORD}`;
    expect(await connectPostgres('PG_URI', { PG_URI: uri })).toEqual({
      ok: false,
      message: AMBIGUOUS_MESSAGE,
    });
  });

  it('an "@" after the path is not refused up front: a valid string still connects', async () => {
    const uri = `${uriWith(PG_PASSWORD)}?application_name=a@b`;
    const result = await connectPostgres('PG_URI', { PG_URI: uri });
    if (!result.ok) throw new Error(result.message);
    try {
      const row = await result.client.query<{ name: string }>(
        "SELECT current_setting('application_name') AS name",
      );
      expect(row.rows).toEqual([{ name: 'a@b' }]);
    } finally {
      await result.client.end();
    }
  });

  it('an unreachable host is reported with host and port only', async () => {
    const uri = uriWith(PG_PASSWORD, '127.0.0.1:1');
    const result = await connectPostgres('PG_URI', { PG_URI: uri });
    expect(result).toEqual({
      ok: false,
      message:
        'cannot connect to PostgreSQL at 127.0.0.1:1 (from PG_URI): connect ECONNREFUSED 127.0.0.1:1',
    });
    if (!result.ok) expectNoSecret(result.message, uri, PG_PASSWORD);
  });

  it('the CLI prints a failed login without the secret and exits 1', async () => {
    const uri = uriWith(WRONG_PASSWORD);
    const result = await runCli(['validate', '--config', CONFIG_PATH], { PG_URI: uri });
    expect(result.code).toBe(1);
    expect(result.out).toEqual([
      `Config: ${CONFIG_PATH}`,
      'Offline checks: ok',
      `PostgreSQL checks: not run: cannot connect to PostgreSQL at ${host}:${String(port)} (from PG_URI): password authentication failed for user "${PG_USER}"`,
    ]);
    expectNoSecret(result.text, uri, WRONG_PASSWORD);
  });
});

describe('validate against PostgreSQL', () => {
  it('exits 0 for the example config when the tables are right', async () => {
    const result = await runCli(['validate', '--config', CONFIG_PATH], {
      PG_URI: uriWith(PG_PASSWORD),
    });
    expect(result).toMatchObject({
      code: 0,
      out: [
        `Config: ${CONFIG_PATH}`,
        'Offline checks: ok',
        'PostgreSQL checks: ok',
        'Config is valid.',
      ],
      err: [],
    });
  });

  it('runs as a plain Node process from dist/, loading the .js converter with require', async () => {
    const run = promisify(execFile);
    const env = { ...process.env, PG_URI: uriWith(PG_PASSWORD) };
    const ok = await run(process.execPath, ['dist/cli.js', 'validate', '--config', CONFIG_PATH], {
      cwd: ROOT,
      env,
    });
    expect(ok.stdout).toBe(
      `Config: ${CONFIG_PATH}\nOffline checks: ok\nPostgreSQL checks: ok\nConfig is valid.\n`,
    );

    const uri = uriWith(WRONG_PASSWORD);
    const failed = await run(
      process.execPath,
      ['dist/cli.js', 'validate', '--config', CONFIG_PATH],
      { cwd: ROOT, env: { ...process.env, PG_URI: uri } },
    ).then(
      () => {
        throw new Error('expected exit code 1');
      },
      (err: unknown) => err as { code: number; stdout: string; stderr: string },
    );
    expect(failed.code).toBe(1);
    expect(failed.stdout).toContain('password authentication failed for user');
    expectNoSecret(failed.stdout + failed.stderr, uri, WRONG_PASSWORD);
  });
});
