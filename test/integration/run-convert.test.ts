import { spawn } from 'node:child_process';
import { join } from 'node:path';
import type { StartedMongoDBContainer } from '@testcontainers/mongodb';
import type { StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import {
  Binary,
  Decimal128,
  Long,
  MongoClient,
  ObjectId,
  UUID,
  type Db,
  type Filter,
} from 'mongodb';
import type { Client } from 'pg';
import { main } from '../../src/cli';
import { MONGO_CLIENT_OPTIONS } from '../../src/mongo';
import { MONGO_DATABASE, MONGO_PASSWORD, mongoUri, startMongo } from './mongo';
import { PG_PASSWORD, connect, startPostgres } from './pg';

const ROOT = join(__dirname, '..', '..');
const RUN = join(ROOT, 'test', 'fixtures', 'run');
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
    CREATE TABLE faulty (id text PRIMARY KEY, n integer, meta jsonb, ${BOOKKEEPING});
    CREATE TABLE rejecting (id text PRIMARY KEY, n integer, meta jsonb, ${BOOKKEEPING});
    CREATE TABLE mutated (id text PRIMARY KEY, v text, ${BOOKKEEPING});
    CREATE TABLE mutated_copy (id text PRIMARY KEY, v text, ${BOOKKEEPING});
    CREATE TABLE leaky (id text PRIMARY KEY, n integer, ${BOOKKEEPING});
    CREATE TABLE mixed (source text, id text, v text, ${BOOKKEEPING}, PRIMARY KEY (source, id));
    CREATE TABLE "values" (
      id text PRIMARY KEY, big bigint, big_num numeric, dec numeric, at timestamptz, oid text,
      uid uuid, bin bytea, buf bytea, u8 bytea, buf_json jsonb, doc jsonb, doc_json json,
      tags text[], nums bigint[], bins bytea[], missing text, nan double precision, flag boolean,
      ${BOOKKEEPING});
  `);
});

afterAll(async () => {
  await admin.end();
  await mongo.close();
  await Promise.all([pgContainer.stop(), mongoContainer.stop()]);
});

// eslint-disable-next-line @typescript-eslint/no-explicit-any -- test documents use _id values of every BSON type
type AnyDoc = { _id: any } & Record<string, unknown>;

function coll(name: string) {
  return db.collection<AnyDoc>(name);
}

/** The driver's Filter type rejects a plain _id of a non-ObjectId type. */
function byIds(ids: string[]): Filter<AnyDoc> {
  return { _id: { $in: ids } } as unknown as Filter<AnyDoc>;
}

function at(seconds: number): Date {
  return new Date(Date.UTC(2024, 0, 1, 0, 0, seconds, 123));
}

async function rows(sql: string, params: unknown[] = []): Promise<Record<string, unknown>[]> {
  return (await admin.query<Record<string, unknown>>(sql, params)).rows;
}

async function runCli(config: string) {
  const out: string[] = [];
  const err: string[] = [];
  const code = await main(['run', '--config', join(RUN, config)], env, {
    out: (l) => out.push(l),
    err: (l) => err.push(l),
  });
  return { code, out, err };
}

/** The built CLI in its own process, as a user runs it; Jest does not handle its rejections. */
async function runChild(config: string) {
  const child = spawn(process.execPath, ['dist/cli.js', 'run', '--config', join(RUN, config)], {
    cwd: ROOT,
    env: { ...process.env, ...env },
  });
  let stdout = '';
  let stderr = '';
  child.stdout.on('data', (chunk: Buffer) => (stdout += chunk.toString()));
  child.stderr.on('data', (chunk: Buffer) => (stderr += chunk.toString()));
  const code = await new Promise<number | null>((resolve) => child.once('close', resolve));
  return { code, stdout, stderr };
}

async function failures(source: string) {
  return rows(
    `SELECT document_id, cursor_value, error FROM mongo_pg_sync.failed_documents
      WHERE source = $1 ORDER BY cursor_value`,
    [source],
  );
}

async function checkpoint(source: string, table: string): Promise<Date | undefined> {
  const found = await rows(
    'SELECT cursor_value FROM mongo_pg_sync.checkpoints WHERE source = $1 AND target_table = $2',
    [source, table],
  );
  return found[0]?.cursor_value as Date | undefined;
}

describe('value rules through a converter', () => {
  it('stores every value kind exactly, Buffer and Uint8Array as binary', async () => {
    await coll('values').insertOne({
      _id: new ObjectId('65a1b2c3d4e5f60718293a4b'),
      key: 'all',
      big: Long.fromString('9007199254740993'),
      dec: Decimal128.fromString('1234567890.123456789012345678901234'),
      at: new Date('2024-02-29T23:59:58.123Z'),
      uid: new UUID('0e6f1c1e-6a4d-4c43-9d0e-3f1f3b7b9a10'),
      bin: new Binary(Buffer.from([0, 1, 254, 255])),
      nested: {
        id: new ObjectId('65a1b2c3d4e5f60718293a4b'),
        at: new Date('2024-01-02T03:04:05.678Z'),
        big: Long.fromString('9223372036854775807'),
        dec: Decimal128.fromString('0.1234567890123456789012345678901234'),
        list: [1, 'x', { u: new UUID('0e6f1c1e-6a4d-4c43-9d0e-3f1f3b7b9a10') }],
      },
      tags: ['x', 'with,comma', 'quote"d', null],
      updatedAt: at(1),
    });
    const result = await runCli('values.json');
    expect(result).toMatchObject({ code: 0, err: [] });
    expect(result.out.slice(3)).toEqual([
      'values -> values: read 1, written 1, unchanged or older 0, failed 0',
    ]);
    expect(
      await rows(
        `SELECT big::text, big_num::text, dec::text,
                to_char(at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.MS') AS at, oid, uid::text,
                encode(bin, 'hex') AS bin, encode(buf, 'hex') AS buf, encode(u8, 'hex') AS u8,
                buf_json::text, (doc->'big')::text AS doc_big, (doc->'dec')::text AS doc_dec,
                doc->>'id' AS doc_id, doc->>'at' AS doc_at, doc_json::text, tags, nums::text,
                array(SELECT encode(b, 'hex') FROM unnest(bins) b) AS bins, missing, nan::text,
                flag, _sync_version, _sync_source
           FROM "values"`,
      ),
    ).toEqual([
      {
        big: '9007199254740993',
        big_num: '9007199254740993',
        dec: '1234567890.123456789012345678901234',
        at: '2024-02-29 23:59:58.123',
        oid: '65a1b2c3d4e5f60718293a4b',
        uid: '0e6f1c1e-6a4d-4c43-9d0e-3f1f3b7b9a10',
        bin: '0001feff',
        buf: '0001feff',
        u8: '0001feff',
        buf_json: '{"b": "AAH+/w=="}',
        doc_big: '9223372036854775807',
        doc_dec: '0.1234567890123456789012345678901234',
        doc_id: '65a1b2c3d4e5f60718293a4b',
        doc_at: '2024-01-02T03:04:05.678Z',
        doc_json:
          '{"id":"65a1b2c3d4e5f60718293a4b","at":"2024-01-02T03:04:05.678Z","big":9223372036854775807,' +
          '"dec":0.1234567890123456789012345678901234,"list":[1,"x",{"u":"0e6f1c1e-6a4d-4c43-9d0e-3f1f3b7b9a10"}]}',
        tags: ['x', 'with,comma', 'quote"d', null],
        nums: '{9007199254740993,1,-2}',
        bins: ['6869', '0001feff'],
        missing: null,
        nan: 'NaN',
        flag: true,
        _sync_version: at(1),
        _sync_source: 'values',
      },
    ]);
  });
});

describe('several sources into one table', () => {
  it('mixes "map" and "convert": each row names its source, each pair has its own checkpoint', async () => {
    await coll('mx_map').insertMany([
      { _id: 'a', kind: 'mapped', v: 'm1', updatedAt: at(1) },
      { _id: 'b', kind: 'mapped', v: 'm2', updatedAt: at(2) },
    ]);
    // Same _id values as the other source: the key includes the source, so both rows stay.
    await coll('mx_conv').insertMany([
      { _id: 'a', v: 'c1', updatedAt: at(3) },
      { _id: 'b', v: 'c2', updatedAt: at(4) },
    ]);
    const result = await runCli('mixed.json');
    expect(result).toMatchObject({ code: 0, err: [] });
    expect(result.out.slice(3)).toEqual([
      'mx_map -> mixed: read 2, written 2, unchanged or older 0, failed 0',
      'mx_conv -> mixed: read 2, written 2, unchanged or older 0, failed 0',
    ]);
    expect(
      await rows('SELECT source, id, v, _sync_version, _sync_source FROM mixed ORDER BY 1, 2'),
    ).toEqual([
      { source: 'converted', id: 'a', v: 'c1', _sync_version: at(3), _sync_source: 'mx_conv' },
      { source: 'converted', id: 'b', v: 'c2', _sync_version: at(4), _sync_source: 'mx_conv' },
      { source: 'mapped', id: 'a', v: 'm1', _sync_version: at(1), _sync_source: 'mx_map' },
      { source: 'mapped', id: 'b', v: 'm2', _sync_version: at(2), _sync_source: 'mx_map' },
    ]);
    expect(await checkpoint('mx_map', 'mixed')).toEqual(at(2));
    expect(await checkpoint('mx_conv', 'mixed')).toEqual(at(4));
  });
});

describe('converter faults', () => {
  const FAULTS = [
    'throw-error',
    'throw-string',
    'throw-null',
    'throw-untextable',
    'throw-nul',
    'return-null',
    'return-array',
    'return-promise',
    'return-rejecting',
    'nested-rejecting',
    'two-rejecting',
    'rejecting-null-key',
    'rejecting-extra',
    'rejecting-function',
    'rejecting-in-map',
    'rejecting-in-set',
    'rejecting-in-instance',
    'set-value',
    'set-in-map',
    'set-in-instance',
    'cyclic',
    'getter',
    'proxy',
    'extra-column',
    'function-value',
    'symbol-value',
    'nested-function',
    'null-key',
    'missing-key',
  ];

  it('records each fault as one failed document, saves its neighbours, and clears it after a fix', async () => {
    // Good documents between the faulty ones, all in one batch.
    const docs: AnyDoc[] = [{ _id: 'g0', mode: 'ok', n: 0, updatedAt: at(0) }];
    FAULTS.forEach((mode, i) => {
      docs.push({ _id: mode, mode, updatedAt: at(2 * i + 1) });
      docs.push({ _id: `g${String(i + 1)}`, mode: 'ok', n: i + 1, updatedAt: at(2 * i + 2) });
    });
    await coll('faulty').insertMany(docs);

    const first = await runCli('faults.json');
    expect(first.err).toEqual([]);
    expect(first.out.slice(3)).toEqual([
      `faulty -> faulty: read ${String(docs.length)}, written ${String(FAULTS.length + 1)}, unchanged or older 0, failed ${String(FAULTS.length)}`,
      `Unresolved failed documents: ${String(FAULTS.length)} (faulty -> faulty: ${String(FAULTS.length)}); see mongo_pg_sync.failed_documents`,
    ]);
    expect(first.code).toBe(1);
    expect(await rows('SELECT id, n, meta FROM faulty ORDER BY n')).toEqual(
      Array.from({ length: FAULTS.length + 1 }, (_, n) => ({ id: `g${String(n)}`, n, meta: null })),
    );
    expect(await checkpoint('faulty', 'faulty')).toEqual(at(2 * FAULTS.length));
    const prefix = 'converter "faulty": ';
    const notPromise =
      'convert() returned a Promise; it must return the row synchronously, as a plain object';
    const setIn = (column: string) => `column "${column}" holds a Set, which cannot be stored`;
    const promiseIn = (column: string) =>
      `column "${column}" holds a Promise; convert() must return the row synchronously, without a Promise in it`;
    expect(await failures('faulty')).toEqual(
      [
        'convert() threw: bad document',
        'convert() threw: plain string',
        'convert() threw: null',
        'convert() threw: a value that cannot be turned into text',
        'convert() threw: ab',
        'convert() must return a plain object, got null',
        'convert() must return a plain object, got an array',
        notPromise,
        notPromise,
        promiseIn('meta'),
        promiseIn('n'),
        promiseIn('meta'),
        promiseIn('extra'),
        promiseIn('meta'),
        promiseIn('meta'),
        // Breadth first: the Set is found before the Promise in it.
        setIn('meta'),
        promiseIn('meta'),
        setIn('meta'),
        setIn('meta'),
        setIn('meta'),
        'Maximum call stack size exceeded',
        'convert() returned an object with a getter; it must return plain data',
        'convert() returned a Proxy; it must return plain data',
        'convert() returned columns that columns() does not declare: "extra"',
        'column "n" holds a function, which cannot be stored',
        'column "n" holds a symbol, which cannot be stored',
        'column "meta" holds a function, which cannot be stored',
        'key column "id" is NULL: convert() returned null or no value for it',
        'key column "id" is NULL: convert() returned null or no value for it',
      ].map((error, i) => ({
        document_id: JSON.stringify(FAULTS[i]),
        cursor_value: at(2 * i + 1),
        error: `${prefix}${error}`,
      })),
    );

    // Fixed by a config that names another converter for the same source and table.
    await coll('faulty').updateMany(byIds(FAULTS), { $set: { updatedAt: at(100) } });
    const fixed = await runCli('faults-fixed.json');
    expect(fixed).toMatchObject({ code: 0, err: [] });
    // The last good document, at the old checkpoint, is read again and stays unchanged.
    expect(fixed.out.slice(3)).toEqual([
      `faulty -> faulty: read ${String(FAULTS.length + 1)}, written ${String(FAULTS.length)}, unchanged or older 1, failed 0`,
    ]);
    expect(await failures('faulty')).toEqual([]);
    expect(
      await rows('SELECT count(*)::int AS n FROM faulty WHERE id = ANY($1) AND n = 2', [FAULTS]),
    ).toEqual([{ n: FAULTS.length }]);
  });

  it('a Promise that rejects later, at any depth of the result, does not end the CLI process', async () => {
    const rejecting = [
      'return-rejecting',
      'nested-rejecting',
      'two-rejecting',
      'rejecting-null-key',
      'rejecting-extra',
      'rejecting-function',
      'rejecting-in-map',
      'rejecting-in-set',
      'rejecting-in-instance',
    ];
    const failing = [...rejecting, 'throw-nul', 'throw-null'];
    await coll('rejecting').insertMany([
      { _id: 'g1', mode: 'ok', n: 1, updatedAt: at(1) },
      ...failing.map((mode, i) => ({ _id: mode, mode, updatedAt: at(2 + i) })),
      { _id: 'g2', mode: 'ok', n: 2, updatedAt: at(100) },
    ]);
    const result = await runChild('rejecting.json');
    expect(result.stderr).toBe('');
    const n = String(failing.length);
    expect(result.stdout.trimEnd().split('\n').slice(-2)).toEqual([
      `rejecting -> rejecting: read ${String(failing.length + 2)}, written 2, unchanged or older 0, failed ${n}`,
      `Unresolved failed documents: ${n} (rejecting -> rejecting: ${n}); see mongo_pg_sync.failed_documents`,
    ]);
    expect(result.code).toBe(1);
    expect((await failures('rejecting')).map((f) => f.document_id)).toEqual(
      failing.map((mode) => JSON.stringify(mode)),
    );
    expect(await checkpoint('rejecting', 'rejecting')).toEqual(at(100));
  });
});

describe('a converter that changes the document', () => {
  it('cannot move the checkpoint, change the version or the document id, or alter the other table', async () => {
    await coll('mutating').insertMany([
      { _id: 'm1', v: 'a', updatedAt: at(1) },
      { _id: 'm2', v: 'b', fail: true, updatedAt: at(2) },
      { _id: 'm3', v: 'c', updatedAt: at(3) },
    ]);
    const first = await runCli('mutating.json');
    expect(first.out.slice(3)).toEqual([
      'mutating -> mutated: read 3, written 2, unchanged or older 0, failed 1',
      'mutating -> mutated_copy: read 3, written 3, unchanged or older 0, failed 0',
      'Unresolved failed documents: 1 (mutating -> mutated: 1); see mongo_pg_sync.failed_documents',
    ]);
    const versions = 'SELECT id, v, _sync_version FROM {t} ORDER BY id';
    expect(await rows(versions.replace('{t}', 'mutated'))).toEqual([
      { id: 'm1', v: 'a', _sync_version: at(1) },
      { id: 'm3', v: 'c', _sync_version: at(3) },
    ]);
    expect(await rows(versions.replace('{t}', 'mutated_copy'))).toEqual([
      { id: 'm1', v: 'a', _sync_version: at(1) },
      { id: 'm2', v: 'b', _sync_version: at(2) },
      { id: 'm3', v: 'c', _sync_version: at(3) },
    ]);
    expect(await checkpoint('mutating', 'mutated')).toEqual(at(3));
    expect(await checkpoint('mutating', 'mutated_copy')).toEqual(at(3));
    expect(await failures('mutating')).toEqual([
      {
        document_id: '"m2"',
        cursor_value: at(2),
        error:
          'converter "mutates": key column "id" is NULL: convert() returned null or no value for it',
      },
    ]);

    // The fixed document clears its failure: the id it is recorded under is the original one.
    await coll('mutating').updateMany(byIds(['m2']), { $set: { fail: false, updatedAt: at(4) } });
    const second = await runCli('mutating.json');
    expect(second.code).toBe(0);
    expect(await failures('mutating')).toEqual([]);
    expect(await rows("SELECT _sync_version FROM mutated WHERE id = 'm2'")).toEqual([
      { _sync_version: at(4) },
    ]);
    expect(await checkpoint('mutating', 'mutated')).toEqual(at(4));
  });
});

describe('connection strings in converter errors and values', () => {
  it('are kept out of the output and of failed_documents', async () => {
    await coll('leaky').insertMany([
      { _id: 'g1', mode: 'ok', updatedAt: at(1) },
      { _id: 'pg', mode: 'throw-pg', updatedAt: at(2) },
      { _id: 'mongo', mode: 'throw-mongo', updatedAt: at(3) },
      { _id: 'int', mode: 'return-int', updatedAt: at(4) },
      { _id: 'nul', mode: 'throw-nul', updatedAt: at(5) },
      { _id: 'g2', mode: 'ok', updatedAt: at(6) },
    ]);
    const result = await runChild('leaky.json');
    expect(result.stdout).toContain(
      'leaky -> leaky: read 6, written 2, unchanged or older 0, failed 4',
    );
    const stored = await failures('leaky');
    expect(stored.map((f) => [f.document_id, f.error])).toEqual([
      ['"pg"', 'converter "leaky": convert() threw: cannot reach ***'],
      ['"mongo"', 'converter "leaky": convert() threw: cannot reach ***'],
      // PostgreSQL quotes the rejected value in its message.
      ['"int"', 'SQLSTATE 22P02: invalid input syntax for type integer: "***"'],
      // The NUL is removed first, so the string is whole again when it is redacted.
      ['"nul"', 'converter "leaky": convert() threw: cannot reach ***'],
    ]);
    const text = [result.stdout, result.stderr, ...stored.map((f) => String(f.error))].join('\n');
    for (const [uri, password] of [
      [env.PG_URI ?? '', PG_PASSWORD],
      [env.MONGO_URI ?? '', MONGO_PASSWORD],
    ] as const) {
      expect(text).not.toContain(uri);
      expect(text).not.toContain(password);
      expect(text).not.toContain(encodeURIComponent(password));
    }
  });
});
