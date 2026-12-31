import { execFile, spawn } from 'node:child_process';
import { join } from 'node:path';
import { promisify } from 'node:util';
import type { StartedMongoDBContainer } from '@testcontainers/mongodb';
import type { StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import { MongoClient, ObjectId, type Db, type Filter } from 'mongodb';
import type { Client } from 'pg';
import { main } from '../../src/cli';
import { MONGO_CLIENT_OPTIONS, connectMongo } from '../../src/mongo';
import { unresolvedFailures } from '../../src/sync';
import { MONGO_DATABASE, MONGO_PASSWORD, MONGO_USER, mongoUri, startMongo } from './mongo';
import { connect, startPostgres, waitForLockWait, waitForNoBackend } from './pg';

const ROOT = join(__dirname, '..', '..');
const FIXTURES = join(ROOT, 'test', 'fixtures');
const CRASH_CONFIG = join(FIXTURES, 'run', 'crash.json');
const PEOPLE_CONFIG = join(FIXTURES, 'run', 'people.json');
const CONVERT_CONFIG = join(FIXTURES, 'config.json');
const BOOKKEEPING = '_sync_version timestamptz NOT NULL, _sync_source text NOT NULL';

let pgContainer: StartedPostgreSqlContainer;
let mongoContainer: StartedMongoDBContainer;
let admin: Client;
let mongo: MongoClient;
let db: Db;
let env: NodeJS.ProcessEnv;

beforeAll(async () => {
  [pgContainer, mongoContainer] = await Promise.all([startPostgres(), startMongo()]);
  admin = await connect(pgContainer.getConnectionUri());
  mongo = new MongoClient(mongoUri(mongoContainer), MONGO_CLIENT_OPTIONS);
  await mongo.connect();
  db = mongo.db(MONGO_DATABASE);
  env = { PG_URI: pgContainer.getConnectionUri(), MONGO_URI: mongoUri(mongoContainer) };
  await admin.query(`
    CREATE TABLE crash (id text PRIMARY KEY, v text, ${BOOKKEEPING});
    CREATE TABLE people (id text PRIMARY KEY, age integer, city text, ${BOOKKEEPING});
    CREATE TABLE teams (id text PRIMARY KEY, ${BOOKKEEPING});
    CREATE TABLE names (source text, id text, ${BOOKKEEPING}, PRIMARY KEY (source, id));
    CREATE TABLE customers (id text PRIMARY KEY, country text, ${BOOKKEEPING});
    CREATE TABLE actions (source text NOT NULL, source_id text NOT NULL, occurred_at timestamptz,
                          ${BOOKKEEPING}, PRIMARY KEY (source, source_id));
  `);
});

afterAll(async () => {
  await admin.end();
  await mongo.close();
  await Promise.all([pgContainer.stop(), mongoContainer.stop()]);
});

// eslint-disable-next-line @typescript-eslint/no-explicit-any -- test documents use _id values of every BSON type
type AnyDoc = { _id: any } & Record<string, unknown>;

/** The driver's Filter type rejects a plain _id of a non-ObjectId type. */
function byId(id: string): Filter<AnyDoc> {
  return { _id: id } as unknown as Filter<AnyDoc>;
}

function coll(name: string) {
  return db.collection<AnyDoc>(name);
}

async function rows(sql: string): Promise<Record<string, unknown>[]> {
  return (await admin.query<Record<string, unknown>>(sql)).rows;
}

function at(seconds: number): Date {
  return new Date(Date.UTC(2024, 0, 1, 0, 0, seconds, 123));
}

async function runCli(args: string[], runEnv: NodeJS.ProcessEnv, signal?: AbortSignal) {
  const out: string[] = [];
  const err: string[] = [];
  const code = await main(
    args,
    runEnv,
    { out: (l) => out.push(l), err: (l) => err.push(l) },
    signal,
  );
  return { code, out, err, text: [...out, ...err].join('\n') };
}

function expectNoSecret(text: string, uri: string, password: string): void {
  expect(text).not.toContain(uri);
  expect(text).not.toContain(password);
  expect(text).not.toContain(encodeURIComponent(password));
}

describe('crash in the middle of a batch', () => {
  it('keeps batch 1 and its checkpoint, nothing of batch 2; the next run completes without duplicates', async () => {
    await coll('crash').insertMany(
      [1, 2, 3, 4].map((n) => ({ _id: `d${String(n)}`, v: `v${String(n)}`, updatedAt: at(n) })),
    );
    await admin.query(`INSERT INTO crash VALUES ('d3', 'old', '2000-01-01', 'crash')`);
    const locker = await connect(pgContainer.getConnectionUri());
    await locker.query("BEGIN; SELECT * FROM crash WHERE id = 'd3' FOR UPDATE");

    const child = spawn(process.execPath, ['dist/cli.js', 'run', '--config', CRASH_CONFIG], {
      cwd: ROOT,
      env: { ...process.env, ...env },
      stdio: 'ignore',
    });
    const exited = new Promise<void>((resolve) => {
      child.once('exit', () => {
        resolve();
      });
    });
    try {
      // The tool connects with application_name "mongo-pg-sync".
      await waitForLockWait(admin, 'mongo-pg-sync');
      child.kill('SIGKILL');
      await exited;
    } finally {
      await locker.query('ROLLBACK');
      await locker.end();
    }
    await waitForNoBackend(admin, 'mongo-pg-sync');

    expect(await rows('SELECT id, v FROM crash ORDER BY id')).toEqual([
      { id: 'd1', v: 'v1' },
      { id: 'd2', v: 'v2' },
      { id: 'd3', v: 'old' },
    ]);
    expect(
      await rows("SELECT cursor_value FROM mongo_pg_sync.checkpoints WHERE source = 'crash'"),
    ).toEqual([{ cursor_value: at(2) }]);

    const run = promisify(execFile);
    const again = await run(process.execPath, ['dist/cli.js', 'run', '--config', CRASH_CONFIG], {
      cwd: ROOT,
      env: { ...process.env, ...env },
    });
    expect(again.stdout).toContain(
      'crash -> crash: read 3, written 2, unchanged or older 1, failed 0',
    );
    const source = await coll('crash')
      .find({}, { sort: { _id: 1 } })
      .toArray();
    const target = await admin.query<{ id: string; v: string; version: Date }>(
      'SELECT id, v, _sync_version AS version FROM crash ORDER BY id',
    );
    expect(target.rows).toEqual(
      source.map((d) => ({ id: String(d._id), v: d.v as string, version: d.updatedAt as Date })),
    );
  });
});

describe('run command', () => {
  it('runs the pairs in syncOrder order, prints the counts, and exits 1 while failed documents remain', async () => {
    await coll('teams').insertOne({ _id: 't1', kind: 'team', updatedAt: at(1) });
    await coll('people').insertMany([
      { _id: 'p1', kind: 'person', age: 30, address: { city: 'Yerevan' }, updatedAt: at(1) },
      { _id: 'p2', kind: 'person', age: 'unknown', updatedAt: at(2) },
    ]);

    const first = await runCli(['run', '--config', PEOPLE_CONFIG], env);
    expect(first).toMatchObject({ code: 1, err: [] });
    expect(first.out).toEqual([
      `Config: ${PEOPLE_CONFIG}`,
      'Offline checks: ok',
      'PostgreSQL checks: ok',
      'teams -> teams: read 1, written 1, unchanged or older 0, failed 0',
      'teams -> names: read 1, written 1, unchanged or older 0, failed 0',
      'people -> people: read 2, written 1, unchanged or older 0, failed 1',
      'people -> names: read 2, written 2, unchanged or older 0, failed 0',
      'Unresolved failed documents: 1 (people -> people: 1); see mongo_pg_sync.failed_documents',
    ]);

    await coll('people').updateOne(byId('p2'), { $set: { age: 40, updatedAt: at(3) } });
    const second = await runCli(['run', '--config', PEOPLE_CONFIG], env);
    expect(second.out.slice(3)).toEqual([
      'teams -> teams: read 1, written 0, unchanged or older 1, failed 0',
      'teams -> names: read 1, written 0, unchanged or older 1, failed 0',
      'people -> people: read 1, written 1, unchanged or older 0, failed 0',
      // Same values, newer version: the row takes the new _sync_version.
      'people -> names: read 1, written 1, unchanged or older 0, failed 0',
    ]);
    expect(second.code).toBe(0);
    expect(await rows('SELECT id, age, city FROM people ORDER BY id')).toEqual([
      { id: 'p1', age: 30, city: 'Yerevan' },
      { id: 'p2', age: 40, city: null },
    ]);
  });

  it('an error that is not about the data fails the pair; its group finishes, later groups do not start', async () => {
    await coll('teams').insertOne({ _id: 't2', kind: 'team', updatedAt: at(5) });
    await admin.query(`
      CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS
        $$BEGIN RAISE EXCEPTION 'names is read-only today'; END$$;
      CREATE TRIGGER refuse BEFORE INSERT OR UPDATE ON names FOR EACH ROW EXECUTE FUNCTION refuse();
    `);
    // A password that is also a table name: it is cut from the driver's text, not from the pair name.
    await admin.query(`CREATE ROLE names_user LOGIN SUPERUSER PASSWORD 'names'`);
    const pgUri = new URL(pgContainer.getConnectionUri());
    pgUri.username = 'names_user';
    pgUri.password = 'names';
    try {
      const result = await runCli(['run', '--config', PEOPLE_CONFIG], {
        ...env,
        PG_URI: pgUri.href,
      });
      expect(result.code).toBe(1);
      expect(result.out.slice(3)).toEqual([
        'teams -> teams: read 2, written 1, unchanged or older 1, failed 0',
        'teams -> names: error: *** is read-only today',
        'A pair failed; later groups did not run.',
      ]);
    } finally {
      await admin.query('DROP TRIGGER refuse ON names; DROP FUNCTION refuse()');
    }
    expect(await rows("SELECT id FROM names WHERE id = 't2'")).toEqual([]);
    expect(
      await unresolvedFailures(admin, [
        { source: 'teams', table: 'teams' },
        { source: 'teams', table: 'names' },
        { source: 'people', table: 'people' },
        { source: 'people', table: 'names' },
      ]),
    ).toEqual([]);
  });

  it('stops before the first pair when the signal is already aborted, and exits 0', async () => {
    const controller = new AbortController();
    controller.abort();
    const result = await runCli(['run', '--config', PEOPLE_CONFIG], env, controller.signal);
    expect(result.code).toBe(0);
    expect(result.out.slice(3)).toEqual(['Stopped by a signal; the remaining pairs did not run.']);
  });

  it('stops on a validation problem before reading anything', async () => {
    const result = await runCli(['run', '--config', PEOPLE_CONFIG], {
      ...env,
      PG_URI: env.PG_URI?.replace(/\/[^/?]+$/, '/postgres'),
    });
    expect(result.code).toBe(1);
    expect(result.out.slice(2, 3)).toEqual(['PostgreSQL checks: 3 problems']);
  });

  it('runs the example config: customers, then orders and visits into actions through a converter', async () => {
    expect((await runCli(['validate', '--config', CONVERT_CONFIG], env)).code).toBe(0);
    await coll('customers').insertMany([
      { _id: 'c1', address: { country: 'AM' }, updatedAt: at(1) },
      { _id: 'c2', updatedAt: at(2) },
    ]);
    await coll('orders').insertMany([
      { _id: new ObjectId('65a1b2c3d4e5f60718293a4b'), total: 5, updatedAt: at(3) },
      { _id: 'o2', total: 7, createdAt: at(1), updatedAt: at(4) },
    ]);
    // Visits have no updatedAt: their cursor and time are createdAt.
    await coll('visits').insertMany([
      { _id: 7, page: '/', createdAt: at(5) },
      { _id: 'v2', page: '/about', createdAt: at(6) },
    ]);

    const first = await runCli(['run', '--config', CONVERT_CONFIG], env);
    expect(first).toMatchObject({ code: 0, err: [] });
    expect(first.out.slice(3)).toEqual([
      'customers -> customers: read 2, written 2, unchanged or older 0, failed 0',
      'orders -> actions: read 2, written 2, unchanged or older 0, failed 0',
      'visits -> actions: read 2, written 2, unchanged or older 0, failed 0',
    ]);

    const orders = await coll('orders').find().toArray();
    const visits = await coll('visits').find().toArray();
    const expected = [
      ...orders.map((d) => ({
        source: 'order',
        source_id: String(d._id),
        occurred_at: d.updatedAt,
        _sync_version: d.updatedAt,
        _sync_source: 'orders',
      })),
      ...visits.map((d) => ({
        source: 'visit',
        source_id: String(d._id),
        occurred_at: d.createdAt,
        _sync_version: d.createdAt,
        _sync_source: 'visits',
      })),
    ].sort((a, b) => (a.source + a.source_id < b.source + b.source_id ? -1 : 1));
    const actions = 'SELECT * FROM actions ORDER BY source, source_id';
    expect(await rows(actions)).toEqual(expected);
    const customers = await coll('customers')
      .find({}, { sort: { _id: 1 } })
      .toArray();
    expect(await rows('SELECT * FROM customers ORDER BY id')).toEqual(
      customers.map((d) => ({
        id: d._id,
        country: (d.address as { country?: string } | undefined)?.country ?? null,
        _sync_version: d.updatedAt,
        _sync_source: 'customers',
      })),
    );

    const xmin = 'SELECT xmin::text, * FROM {t} ORDER BY 2, 3';
    const before = [
      await rows(xmin.replace('{t}', 'actions')),
      await rows(xmin.replace('{t}', 'customers')),
    ];
    const second = await runCli(['run', '--config', CONVERT_CONFIG], env);
    expect(second.code).toBe(0);
    // The example's overlapMs (5 min) covers every document: all are read
    // again and rewrite nothing.
    expect(second.out.slice(3)).toEqual([
      'customers -> customers: read 2, written 0, unchanged or older 2, failed 0',
      'orders -> actions: read 2, written 0, unchanged or older 2, failed 0',
      'visits -> actions: read 2, written 0, unchanged or older 2, failed 0',
    ]);
    expect([
      await rows(xmin.replace('{t}', 'actions')),
      await rows(xmin.replace('{t}', 'customers')),
    ]).toEqual(before);
  });

  it('reports wrong usage with exit code 2', async () => {
    expect((await runCli(['run', '--config', PEOPLE_CONFIG, '--offline'], env)).code).toBe(2);
    expect((await runCli(['run'], env)).code).toBe(2);
  });
});

describe('MongoDB connection string secrets', () => {
  const host = () => `${mongoContainer.getHost()}:${String(mongoContainer.getMappedPort(27017))}`;

  it('a failed login names the reason, not the password', async () => {
    const password = 'Wrong-mongo-pw-81';
    const uri = mongoUri(mongoContainer, password);
    const result = await connectMongo('MONGO_URI', { MONGO_URI: uri });
    expect(result.ok).toBe(false);
    if (result.ok) return;
    expect(result.message).toBe(
      `cannot connect to MongoDB at ${host()} (from MONGO_URI): Authentication failed.`,
    );
    expectNoSecret(result.message, uri, password);

    const cli = await runCli(['run', '--config', PEOPLE_CONFIG], { ...env, MONGO_URI: uri });
    expect(cli.code).toBe(1);
    expect(cli.out.at(-1)).toBe(`MongoDB: not connected: ${result.message}`);
    expectNoSecret(cli.text, uri, password);
  });

  it.each([
    [
      'a non-numeric port',
      `mongodb://${MONGO_USER}:Pw-m9secret@localhost:notaport/app`,
      'Pw-m9secret',
    ],
    ['an unknown scheme', `mongo://${MONGO_USER}:Pw-m8secret@localhost/app`, 'Pw-m8secret'],
  ])('a malformed URI (%s) is reported without the string or password', async (_label, uri, pw) => {
    const result = await connectMongo('MONGO_URI', { MONGO_URI: uri });
    expect(result.ok).toBe(false);
    if (result.ok) return;
    expect(result.message).toMatch(/^MONGO_URI does not hold a valid MongoDB connection string: /);
    expectNoSecret(result.message, uri, pw);
  });

  it('an ambiguous string fails without host, port or driver text', async () => {
    const result = await connectMongo('MONGO_URI', {
      MONGO_URI: `mongodb://${MONGO_USER}:2024/Summer@localhost/app`,
    });
    expect(result).toEqual({
      ok: false,
      message:
        'cannot connect to MongoDB with the connection string in MONGO_URI. It is ambiguous: an "@" ' +
        'comes after the first "/", "?" or "#", so part of a password may have been read as host or ' +
        'port. "/", "?", "#" and "@" in a password must be percent-encoded (%2F, %3F, %23, %40).',
    });
  });

  it.each([
    ['no path', `mongodb://${MONGO_USER}:${MONGO_PASSWORD}@HOST`],
    ['an empty path', `mongodb://${MONGO_USER}:${MONGO_PASSWORD}@HOST/?authSource=admin`],
    ['options only', `mongodb://${MONGO_USER}:${MONGO_PASSWORD}@HOST?authSource=admin`],
  ])('a string without a database name (%s) is refused', async (_label, template) => {
    const uri = template.replace('HOST', host());
    expect(await connectMongo('MONGO_URI', { MONGO_URI: uri })).toEqual({
      ok: false,
      message:
        'the connection string in MONGO_URI names no database; put it after the hosts, as in mongodb://host:27017/app',
    });
  });

  it.each([
    ['not set', undefined],
    ['empty', ''],
  ])('an unset variable (%s) is named', async (state, value) => {
    expect(await connectMongo('MONGO_URI', { MONGO_URI: value })).toEqual({
      ok: false,
      message: `environment variable MONGO_URI is ${state}; it must hold the MongoDB connection string (mongo.uriEnv)`,
    });
  });
});
