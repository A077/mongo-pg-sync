import { randomBytes } from 'node:crypto';
import type { StartedMongoDBContainer } from '@testcontainers/mongodb';
import type { StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import {
  Binary,
  type Filter,
  Decimal128,
  Long,
  MongoClient,
  ObjectId,
  UUID,
  type ClusterTime,
  type Db,
  type Timestamp,
} from 'mongodb';
import type { Client } from 'pg';
import { MONGO_CLIENT_OPTIONS } from '../../src/mongo';
import {
  ensureControlTables,
  syncPair,
  unresolvedFailures,
  type Pair,
  type SyncOptions,
} from '../../src/sync';
import { MONGO_DATABASE, insertRaw, mongoUriWithoutAuth, startMongo } from './mongo';
import { connect, startPostgres, waitForLockWait } from './pg';

let pgContainer: StartedPostgreSqlContainer;
let mongoContainer: StartedMongoDBContainer;
let pgUri: string;
let admin: Client;
let mongo: MongoClient;
let db: Db;

beforeAll(async () => {
  // Without authentication, so insertRaw can write bytes the driver would not send.
  [pgContainer, mongoContainer] = await Promise.all([startPostgres(), startMongo(false)]);
  pgUri = pgContainer.getConnectionUri();
  admin = await connect(pgUri);
  mongo = new MongoClient(mongoUriWithoutAuth(mongoContainer), MONGO_CLIENT_OPTIONS);
  await mongo.connect();
  db = mongo.db(MONGO_DATABASE);
});

afterAll(async () => {
  await admin.end();
  await mongo.close();
  await Promise.all([pgContainer.stop(), mongoContainer.stop()]);
});

const BOOKKEEPING = '_sync_version timestamptz NOT NULL, _sync_source text NOT NULL';

/** A table and a collection of the same name, mapped column = field unless given. */
async function setUp(
  name: string,
  columns: string,
  map: Record<string, string>,
  key = ['id'],
): Promise<Pair> {
  await admin.query(`CREATE TABLE ${name} (${columns}, ${BOOKKEEPING})`);
  return { source: name, collection: name, cursor: 'updatedAt', table: name, key, map };
}

function never(): AbortSignal {
  return new AbortController().signal;
}

/**
 * Bounds from the primary now. overlapMs 0: these tests count what a second
 * run reads, and are about other things than the overlap.
 */
async function syncOptions(
  batchSize: number,
  readPreference: SyncOptions['readPreference'],
): Promise<SyncOptions> {
  const hello = await db.admin().command({ hello: 1 }, { readPreference: 'primary' });
  return {
    batchSize,
    readPreference,
    secrets: [],
    bounds: {
      localTime: hello.localTime as Date,
      operationTime: hello.operationTime as Timestamp,
      clusterTime: hello.$clusterTime as ClusterTime,
    },
    safetyMarginMs: 10000,
    overlapMs: 0,
    maxReplicationWaitMs: 30000,
  };
}

async function sync(
  pair: Pair,
  options: { batchSize?: number; signal?: AbortSignal; client?: Client } = {},
) {
  const client = options.client ?? (await connect(pgUri));
  try {
    await ensureControlTables(client);
    return await syncPair(
      client,
      db,
      pair,
      await syncOptions(options.batchSize ?? 1000, 'secondaryPreferred'),
      options.signal ?? never(),
    );
  } finally {
    if (options.client === undefined) await client.end();
  }
}

async function rows(sql: string, params: unknown[] = []): Promise<Record<string, unknown>[]> {
  return (await admin.query<Record<string, unknown>>(sql, params)).rows;
}

async function checkpoint(pair: Pair): Promise<Date | undefined> {
  const found = await admin.query<{ cursor_value: Date }>(
    'SELECT cursor_value FROM mongo_pg_sync.checkpoints WHERE source = $1 AND target_table = $2',
    [pair.source, pair.table],
  );
  return found.rows[0]?.cursor_value;
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any -- test documents use _id values of every BSON type
type AnyDoc = { _id: any } & Record<string, unknown>;

/** The driver's Filter type rejects a plain _id of a non-ObjectId type. */
function byId(id: string): Filter<AnyDoc> {
  return { _id: id } as unknown as Filter<AnyDoc>;
}

function coll(name: string) {
  return db.collection<AnyDoc>(name);
}

function at(seconds: number): Date {
  return new Date(Date.UTC(2024, 0, 1, 0, 0, seconds, 123));
}

describe('scan', () => {
  it('copies every document of a group with one timestamp, across batch borders and runs, with mixed _id types', async () => {
    const pair = await setUp('equal_ts', 'id text PRIMARY KEY, n int', { id: '_id', n: 'n' });
    const t = at(10);
    const ids: unknown[] = [
      ...Array.from({ length: 8 }, (_, i) => 100 + i),
      ...Array.from({ length: 8 }, (_, i) => `s${String(i)}`),
      ...Array.from(
        { length: 8 },
        (_, i) => new ObjectId(`65a1b2c3d4e5f60718293a${String(i).padStart(2, '0')}`),
      ),
      2.5,
      Long.fromString('9007199254740993'),
      { k: 1 },
      new UUID('0e6f1c1e-6a4d-4c43-9d0e-3f1f3b7b9a10'),
    ];
    await coll(pair.collection).insertMany(ids.map((_id, n) => ({ _id, n, updatedAt: t })));

    const first = await sync(pair, { batchSize: 3 });
    expect(first).toEqual({ read: 28, written: 28, unchanged: 0, failed: 0, skipped: 0 });
    expect(await checkpoint(pair)).toEqual(t);

    // Lower than every _id of its type that is already there, same timestamp.
    await coll(pair.collection).insertMany([
      { _id: 1, n: 101, updatedAt: t },
      { _id: 'a', n: 102, updatedAt: t },
      { _id: new ObjectId('000000000000000000000001'), n: 103, updatedAt: t },
    ]);
    const second = await sync(pair, { batchSize: 3 });
    expect(second).toEqual({ read: 31, written: 3, unchanged: 28, failed: 0, skipped: 0 });

    const copied = await rows('SELECT id FROM equal_ts ORDER BY id');
    expect(copied).toHaveLength(31);
    expect(copied.map((r) => r.id)).toEqual(
      expect.arrayContaining([
        '1',
        'a',
        '000000000000000000000001',
        '2.5',
        '9007199254740993',
        '{"k":1}',
        '0e6f1c1e-6a4d-4c43-9d0e-3f1f3b7b9a10',
      ]),
    );
  });

  it('does not copy or record a document whose cursor is missing, not a date, or an array', async () => {
    const pair = await setUp('bad_cursor', 'id text PRIMARY KEY', { id: '_id' });
    await coll(pair.collection).insertMany([
      { _id: 'ok', updatedAt: at(1) },
      { _id: 'missing' },
      { _id: 'string', updatedAt: '2024-01-01T00:00:00Z' },
      { _id: 'array', updatedAt: [at(2)] },
    ]);
    expect(await sync(pair)).toEqual({ read: 1, written: 1, unchanged: 0, failed: 0, skipped: 0 });
    expect(await rows('SELECT id FROM bad_cursor')).toEqual([{ id: 'ok' }]);
    expect(await unresolvedFailures(admin, [pair])).toEqual([]);
  });
});

describe('scan, nested cursor', () => {
  it('skips a document whose cursor path crosses an array, and says so in the counts', async () => {
    const pair = await setUp('nested_cursor', 'id text PRIMARY KEY', { id: '_id' });
    pair.cursor = 'meta.updatedAt';
    await coll(pair.collection).insertMany([
      { _id: 'ok', meta: { updatedAt: at(1) } },
      { _id: 'through array', meta: [{ updatedAt: at(2) }] },
    ]);
    expect(await sync(pair)).toEqual({ read: 2, written: 1, unchanged: 0, failed: 0, skipped: 1 });
    expect(await rows('SELECT id FROM nested_cursor')).toEqual([{ id: 'ok' }]);
    expect(await checkpoint(pair)).toEqual(at(1));
  });
});

describe('upsert', () => {
  it('a repeated run rewrites no row, json columns included', async () => {
    // json has no equality operator; the comparison must still work.
    const pair = await setUp('repeat', 'id text PRIMARY KEY, n int, meta json, doc jsonb', {
      id: '_id',
      n: 'n',
      meta: 'meta',
      doc: 'meta',
    });
    await coll(pair.collection).insertMany(
      Array.from({ length: 20 }, (_, n) => ({
        _id: `r${String(n)}`,
        n,
        meta: { b: n, a: [1.5, 'x'] },
        updatedAt: at(n % 10),
      })),
    );
    expect(await sync(pair, { batchSize: 7 })).toEqual({
      read: 20,
      written: 20,
      unchanged: 0,
      failed: 0,
      skipped: 0,
    });
    const before = await rows('SELECT id, xmin::text FROM repeat ORDER BY id');
    // The two documents at the checkpoint's timestamp are read again.
    expect(await sync(pair, { batchSize: 7 })).toEqual({
      read: 2,
      written: 0,
      unchanged: 2,
      failed: 0,
      skipped: 0,
    });
    expect(await rows('SELECT id, xmin::text FROM repeat ORDER BY id')).toEqual(before);
  });

  it('an older version never overwrites a newer one; an equal version with other values does', async () => {
    const pair = await setUp('versions', 'id text PRIMARY KEY, v text', { id: '_id', v: 'v' });
    const docs = coll(pair.collection);
    await docs.insertOne({ _id: 'x', v: 'new', updatedAt: at(20) });
    await sync(pair);

    // An older version, read again as after a lost checkpoint or by an older run.
    await docs.replaceOne(byId('x'), { v: 'old', updatedAt: at(10) });
    await admin.query('DELETE FROM mongo_pg_sync.checkpoints WHERE source = $1', [pair.source]);
    expect(await sync(pair)).toMatchObject({ read: 1, written: 0, unchanged: 1 });
    expect(await rows('SELECT v, _sync_version FROM versions')).toEqual([
      { v: 'new', _sync_version: at(20) },
    ]);

    await docs.replaceOne(byId('x'), { v: 'same time, new value', updatedAt: at(20) });
    expect(await sync(pair)).toMatchObject({ read: 1, written: 1, unchanged: 0 });
    expect(await rows('SELECT v FROM versions')).toEqual([{ v: 'same time, new value' }]);
  });

  it('two documents of one batch with the same key: the higher cursor wins', async () => {
    const pair = await setUp(
      'same_key',
      'code text PRIMARY KEY, v text',
      { code: 'code', v: 'v' },
      ['code'],
    );
    // _id order is the reverse of cursor order, and the batch holds both.
    await coll(pair.collection).insertMany([
      { _id: 2, code: 'k', v: 'older', updatedAt: at(1) },
      { _id: 1, code: 'k', v: 'newer', updatedAt: at(2) },
      { _id: 3, code: 'j', v: 'first', updatedAt: at(3) },
      { _id: 4, code: 'j', v: 'second, same time, higher _id', updatedAt: at(3) },
    ]);
    expect(await sync(pair)).toEqual({ read: 4, written: 2, unchanged: 2, failed: 0, skipped: 0 });
    expect(await rows('SELECT code, v FROM same_key ORDER BY code')).toEqual([
      { code: 'j', v: 'second, same time, higher _id' },
      { code: 'k', v: 'newer' },
    ]);
  });

  it('quotes table and column names and writes into the table the validation resolves', async () => {
    await admin.query('CREATE SCHEMA "Sales"');
    await admin.query(
      `CREATE TABLE "Sales"."Order Lines" ("Id" text PRIMARY KEY, "select" text, ${BOOKKEEPING})`,
    );
    const pair: Pair = {
      source: 'quoted',
      collection: 'quoted',
      cursor: 'updatedAt',
      table: 'Sales.Order Lines',
      key: ['Id'],
      map: { Id: '_id', select: 'v' },
    };
    await coll(pair.collection).insertOne({ _id: 'q', v: 'x"y', updatedAt: at(1) });
    expect(await sync(pair)).toMatchObject({ written: 1 });
    expect(await rows('SELECT "Id", "select" FROM "Sales"."Order Lines"')).toEqual([
      { Id: 'q', select: 'x"y' },
    ]);
  });
});

describe('value rules through PostgreSQL', () => {
  it('converts every BSON type of the rule table without loss', async () => {
    const pair = await setUp(
      'value_rules',
      `id text PRIMARY KEY, oid text, at timestamptz, big bigint, big_num numeric, dec numeric,
       uid uuid, bin bytea, nested jsonb, nested_json json, arr jsonb, missing text, dotted text,
       missing_json jsonb, flag boolean, dbl double precision, nan double precision, int_col integer`,
      {
        id: 'key',
        oid: '_id',
        at: 'at',
        big: 'big',
        big_num: 'big',
        dec: 'dec',
        uid: 'uid',
        bin: 'bin',
        nested: 'nested',
        nested_json: 'nested',
        arr: 'arr',
        missing: 'nope',
        dotted: 'a.b.c',
        missing_json: 'nope',
        flag: 'flag',
        dbl: 'dbl',
        nan: 'nan',
        int_col: 'int',
      },
    );
    const nested = {
      id: new ObjectId('65a1b2c3d4e5f60718293a4b'),
      at: new Date('2024-01-02T03:04:05.678Z'),
      big: Long.fromString('9223372036854775807'),
      dec: Decimal128.fromString('0.1234567890123456789012345678901234'),
      list: [1, 'x', { u: new UUID('0e6f1c1e-6a4d-4c43-9d0e-3f1f3b7b9a10') }],
    };
    const yearZero = new Date(Date.UTC(2000, 0, 1, 0, 0, 0, 7));
    yearZero.setUTCFullYear(0);
    await coll(pair.collection).insertMany([
      {
        _id: new ObjectId('65a1b2c3d4e5f60718293a4b'),
        key: 'all',
        at: new Date('2024-02-29T23:59:58.123Z'),
        big: Long.fromString('9007199254740993'),
        dec: Decimal128.fromString('1234567890.123456789012345678901234'),
        uid: new UUID('0e6f1c1e-6a4d-4c43-9d0e-3f1f3b7b9a10'),
        bin: new Binary(Buffer.from([0, 1, 254, 255])),
        nested,
        arr: [Long.fromString('-9223372036854775808'), 'a', null],
        a: { b: { c: 'deep' } },
        flag: true,
        dbl: 0.1,
        nan: NaN,
        int: 42,
        updatedAt: at(1),
      },
      {
        _id: new ObjectId(),
        key: 'year 12345',
        at: new Date(Date.UTC(12345, 0, 2, 3, 4, 5, 6)),
        updatedAt: at(2),
      },
      { _id: new ObjectId(), key: 'year 1 BC', at: yearZero, updatedAt: at(3) },
    ]);
    expect(await sync(pair)).toMatchObject({ written: 3, failed: 0 });

    const [row] = await rows(
      `SELECT oid, to_char(at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.MS') AS at, big::text,
              big_num::text, dec::text, uid::text, encode(bin, 'hex') AS bin,
              nested->>'id' AS n_id, nested->>'at' AS n_at, (nested->'big')::text AS n_big,
              (nested->'dec')::text AS n_dec, nested #>> '{list,2,u}' AS n_uuid,
              nested_json::text AS nested_json, arr::text, missing, dotted, missing_json,
              flag, dbl::text, nan::text, int_col
         FROM value_rules WHERE id = 'all'`,
    );
    expect(row).toEqual({
      oid: '65a1b2c3d4e5f60718293a4b',
      at: '2024-02-29 23:59:58.123',
      big: '9007199254740993',
      big_num: '9007199254740993',
      dec: '1234567890.123456789012345678901234',
      uid: '0e6f1c1e-6a4d-4c43-9d0e-3f1f3b7b9a10',
      bin: '0001feff',
      n_id: '65a1b2c3d4e5f60718293a4b',
      n_at: '2024-01-02T03:04:05.678Z',
      n_big: '9223372036854775807',
      n_dec: '0.1234567890123456789012345678901234',
      n_uuid: '0e6f1c1e-6a4d-4c43-9d0e-3f1f3b7b9a10',
      nested_json:
        '{"id":"65a1b2c3d4e5f60718293a4b","at":"2024-01-02T03:04:05.678Z","big":9223372036854775807,' +
        '"dec":0.1234567890123456789012345678901234,"list":[1,"x",{"u":"0e6f1c1e-6a4d-4c43-9d0e-3f1f3b7b9a10"}]}',
      arr: '[-9223372036854775808, "a", null]',
      missing: null,
      dotted: 'deep',
      missing_json: null,
      flag: true,
      dbl: '0.1',
      nan: 'NaN',
      int_col: 42,
    });
    expect(
      await rows(
        `SELECT id, to_char(at AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.MS BC') AS at
           FROM value_rules WHERE id <> 'all' ORDER BY value_rules.at`,
      ),
    ).toEqual([
      { id: 'year 1 BC', at: '0001-01-01 00:00:00.007 BC' },
      { id: 'year 12345', at: '12345-01-02 03:04:05.006 AD' },
    ]);
  });
});

describe('value rules: arrays, unmapped columns, invalid UTF-8', () => {
  it('fills array columns from mapped arrays, each element in the text form of a scalar column', async () => {
    const pair = await setUp(
      'arrays',
      'id text PRIMARY KEY, tags text[], nums int[], grid int[], bins bytea[], times timestamptz[], lit text[]',
      {
        id: '_id',
        tags: 'tags',
        nums: 'nums',
        grid: 'grid',
        bins: 'bins',
        times: 'times',
        lit: 'lit',
      },
    );
    await coll(pair.collection).insertOne({
      _id: 'a',
      tags: ['x', 'with,comma', 'quote"d', null],
      nums: [1, -2, Long.fromString('2147483647')],
      grid: [
        [1, 2],
        [3, 4],
      ],
      bins: [new Binary(Buffer.from([0, 1, 254, 255])), new Binary(Buffer.from('hi'))],
      times: [at(1), new Date(Date.UTC(12345, 0, 2, 3, 4, 5, 6))],
      // Not an array: read as an array literal.
      lit: '{p,q}',
      updatedAt: at(1),
    });
    expect(await sync(pair)).toMatchObject({ written: 1, failed: 0 });
    expect(
      await rows(
        `SELECT tags, nums, grid::text, array(SELECT encode(b, 'hex') FROM unnest(bins) b) AS bins,
                array(SELECT to_char(t AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.MS') FROM unnest(times) t)
                  AS times, lit
           FROM arrays`,
      ),
    ).toEqual([
      {
        tags: ['x', 'with,comma', 'quote"d', null],
        nums: [1, -2, 2147483647],
        grid: '{{1,2},{3,4}}',
        bins: ['0001feff', '6869'],
        times: ['2024-01-01 00:00:01.123', '12345-01-02 03:04:05.006'],
        lit: ['p', 'q'],
      },
    ]);
  });

  it('does not run the input of an unmapped column, so a NOT NULL domain with a default works', async () => {
    await admin.query(`CREATE DOMAIN required_text AS text NOT NULL DEFAULT 'none'`);
    const pair = await setUp('unmapped_domain', 'id text PRIMARY KEY, extra required_text', {
      id: '_id',
    });
    await coll(pair.collection).insertOne({ _id: 'u', updatedAt: at(1) });
    expect(await sync(pair)).toEqual({ read: 1, written: 1, unchanged: 0, failed: 0, skipped: 0 });
    expect(await rows('SELECT id, extra FROM unmapped_domain')).toEqual([
      { id: 'u', extra: 'none' },
    ]);
  });

  it('copies a string stored with invalid UTF-8, with U+FFFD in place of the bad bytes', async () => {
    const pair = await setUp('bad_utf8', 'id text PRIMARY KEY, s text', { id: '_id', s: 's' });
    await coll(pair.collection).insertMany([
      { _id: 'g1', s: 'ok', updatedAt: at(1) },
      { _id: 'g2', s: 'ok', updatedAt: at(3) },
    ]);
    await insertRaw(
      mongoContainer,
      pair.collection,
      { _id: 'bad', s: 'a#Xb', updatedAt: at(2) },
      '#X',
      [0xff, 0xfe],
    );
    expect(await sync(pair)).toEqual({ read: 3, written: 3, unchanged: 0, failed: 0, skipped: 0 });
    expect(await rows('SELECT id, s FROM bad_utf8 ORDER BY id')).toEqual([
      { id: 'bad', s: 'a\uFFFD\uFFFDb' },
      { id: 'g1', s: 'ok' },
      { id: 'g2', s: 'ok' },
    ]);
  });
});

describe('failed documents', () => {
  async function setUpFailing(name: string): Promise<Pair> {
    await admin.query(`CREATE TABLE IF NOT EXISTS parents (id int PRIMARY KEY);
                       INSERT INTO parents VALUES (1) ON CONFLICT DO NOTHING`);
    return setUp(
      name,
      `id text PRIMARY KEY, qty integer, note text, required text NOT NULL,
       parent_id int REFERENCES parents (id) DEFERRABLE INITIALLY DEFERRED`,
      { id: 'code', qty: 'qty', note: 'note', required: 'required', parent_id: 'parent' },
    );
  }

  async function failures(pair: Pair) {
    return rows(
      `SELECT document_id, cursor_value, error FROM mongo_pg_sync.failed_documents
        WHERE source = $1 AND target_table = $2 ORDER BY document_id`,
      [pair.source, pair.table],
    );
  }

  it('records rejected rows, saves their neighbours, moves the checkpoint, and removes a fixed document', async () => {
    const pair = await setUpFailing('failing');
    const good = { qty: 1, note: 'ok', required: 'r', parent: 1 };
    const docs = coll(pair.collection);
    await docs.insertMany([
      { _id: 'g1', code: 'g1', ...good, updatedAt: at(1) },
      { _id: 'b-int', code: 'b-int', ...good, qty: 'abc', updatedAt: at(2) },
      { _id: 'b-nul', code: 'b-nul', ...good, note: 'a\u0000b', updatedAt: at(3) },
      { _id: 'g2', code: 'g2', ...good, updatedAt: at(4) },
      { _id: 'b-null', code: 'b-null', ...good, required: null, updatedAt: at(5) },
      { _id: 'b-fk', code: 'b-fk', ...good, parent: 999, updatedAt: at(6) },
      { _id: 'b-key', ...good, updatedAt: at(7) },
      { _id: 'g3', code: 'g3', ...good, updatedAt: at(8) },
    ]);

    expect(await sync(pair)).toEqual({ read: 8, written: 3, unchanged: 0, failed: 5, skipped: 0 });
    expect(await rows('SELECT id FROM failing ORDER BY id')).toEqual([
      { id: 'g1' },
      { id: 'g2' },
      { id: 'g3' },
    ]);
    expect(await checkpoint(pair)).toEqual(at(8));
    expect(await failures(pair)).toEqual([
      {
        document_id: '"b-fk"',
        cursor_value: at(6),
        error:
          'SQLSTATE 23503: insert or update on table "failing" violates foreign key constraint "failing_parent_id_fkey"',
      },
      {
        document_id: '"b-int"',
        cursor_value: at(2),
        error: 'SQLSTATE 22P02: invalid input syntax for type integer: "abc"',
      },
      {
        document_id: '"b-key"',
        cursor_value: at(7),
        error: 'key column "id" is NULL: path "code" is missing or null',
      },
      {
        document_id: '"b-nul"',
        cursor_value: at(3),
        error: 'SQLSTATE 22P05: unsupported Unicode escape sequence',
      },
      {
        document_id: '"b-null"',
        cursor_value: at(5),
        error:
          'SQLSTATE 23502: null value in column "required" of relation "failing" violates not-null constraint',
      },
    ]);

    await docs.updateOne(byId('b-int'), { $set: { qty: 5, updatedAt: at(9) } });
    expect(await sync(pair)).toEqual({ read: 2, written: 1, unchanged: 1, failed: 0, skipped: 0 });
    expect((await failures(pair)).map((f) => f.document_id)).toEqual([
      '"b-fk"',
      '"b-key"',
      '"b-nul"',
      '"b-null"',
    ]);
    expect(await unresolvedFailures(admin, [pair])).toEqual([
      { source: pair.source, table: pair.table, count: 4 },
    ]);
  });

  it('stores _id as canonical extended JSON', async () => {
    const pair = await setUpFailing('failing_ids');
    const bad = { code: 'x', qty: 'bad', required: 'r', updatedAt: at(1) };
    await coll(pair.collection).insertMany([
      { _id: new ObjectId('65a1b2c3d4e5f60718293a4b'), ...bad, code: 'a' },
      { _id: 7, ...bad, code: 'b' },
      { _id: Long.fromString('9007199254740993'), ...bad, code: 'c' },
    ]);
    expect(await sync(pair)).toMatchObject({ failed: 3 });
    expect((await failures(pair)).map((f) => f.document_id)).toEqual([
      '{"$numberInt":"7"}',
      '{"$numberLong":"9007199254740993"}',
      '{"$oid":"65a1b2c3d4e5f60718293a4b"}',
    ]);
  });

  it('isolates 1 bad row in 1000 with a few statements, not one per row', async () => {
    const pair = await setUpFailing('bisect');
    await coll(pair.collection).insertMany(
      Array.from({ length: 1000 }, (_, n) => ({
        _id: n,
        code: `c${String(n)}`,
        qty: n === 500 ? 'bad' : n,
        required: 'r',
        updatedAt: at(n % 60),
      })),
    );
    const client = await connect(pgUri);
    let upserts = 0;
    const query = client.query.bind(client) as (...args: unknown[]) => Promise<unknown>;
    (client as unknown as { query: unknown }).query = (...args: unknown[]) => {
      if (typeof args[0] === 'string' && args[0].includes('json_array_elements')) upserts++;
      return query(...args);
    };
    try {
      expect(await sync(pair, { client })).toEqual({
        read: 1000,
        written: 999,
        unchanged: 0,
        failed: 1,
        skipped: 0,
      });
    } finally {
      await client.end();
    }
    expect(upserts).toBe(21);
  });

  it('records a row over the index size limit (54000) alone and saves its neighbours', async () => {
    const pair = await setUp('too_long', 'id text PRIMARY KEY, label text', {
      id: '_id',
      label: 'label',
    });
    await admin.query('CREATE INDEX too_long_label ON too_long (label)');
    // Random characters, so compression cannot bring the index entry under the limit.
    const long = randomBytes(6000).toString('base64');
    await coll(pair.collection).insertMany([
      { _id: 't1', label: 'short', updatedAt: at(1) },
      { _id: 't2', label: long, updatedAt: at(2) },
      { _id: 't3', label: 'short too', updatedAt: at(3) },
    ]);
    expect(await sync(pair)).toEqual({ read: 3, written: 2, unchanged: 0, failed: 1, skipped: 0 });
    expect(await rows('SELECT id FROM too_long ORDER BY id')).toEqual([{ id: 't1' }, { id: 't3' }]);
    expect(await checkpoint(pair)).toEqual(at(3));
    const [failure] = await failures(pair);
    expect(failure).toMatchObject({ document_id: '"t2"', cursor_value: at(2) });
    expect(String(failure?.error)).toMatch(
      /^SQLSTATE 54000: index row size \d+ exceeds btree version 4 maximum/,
    );
  });

  it("records a document whose cursor date is before PostgreSQL's earliest timestamptz at -infinity, without moving the checkpoint", async () => {
    const pair = await setUp('early', 'id text PRIMARY KEY, v text', { id: '_id', v: 'v' });
    // 4714-11-24 BC 00:00 UTC is PostgreSQL's earliest timestamptz.
    const earliest = Date.UTC(-4713, 10, 24);
    const docs = coll(pair.collection);
    await docs.insertMany([
      { _id: 'm1', v: 'a', updatedAt: new Date(-8.64e15) },
      { _id: 'm2', v: 'a', updatedAt: new Date(-8.64e15 + 1) },
      { _id: 'm3', v: 'a', updatedAt: new Date(earliest - 1) },
      { _id: 'edge', v: 'a', updatedAt: new Date(earliest) },
      { _id: 'g1', v: 'a', updatedAt: at(1) },
    ]);
    // Batches: [m1, m2] holds only such documents, [m3, edge] and [g1] hold neighbours.
    expect(await sync(pair, { batchSize: 2 })).toEqual({
      read: 5,
      written: 2,
      unchanged: 0,
      failed: 3,
      skipped: 0,
    });
    expect(await rows('SELECT id FROM early ORDER BY id')).toEqual([{ id: 'edge' }, { id: 'g1' }]);
    expect(await checkpoint(pair)).toEqual(at(1));
    const recorded = await rows(
      `SELECT document_id, cursor_value::text AS cursor_value, error FROM mongo_pg_sync.failed_documents
        WHERE source = $1 ORDER BY document_id`,
      [pair.source],
    );
    const error =
      'cursor "updatedAt" is a date before 4714-11-24 BC, the earliest timestamptz of PostgreSQL';
    expect(recorded).toEqual(
      ['"m1"', '"m2"', '"m3"'].map((id) => ({ document_id: id, cursor_value: '-infinity', error })),
    );

    // Only such documents, before any checkpoint: nothing is written, the scan goes on.
    const only = await setUp('early_only', 'id text PRIMARY KEY', { id: '_id' });
    await coll(only.collection).insertMany([
      { _id: 'o1', updatedAt: new Date(-8.64e15) },
      { _id: 'o2', updatedAt: new Date(-8.64e15) },
      { _id: 'o3', updatedAt: at(5) },
    ]);
    expect(await sync(only, { batchSize: 2 })).toMatchObject({ read: 3, written: 1, failed: 2 });
    expect(await checkpoint(only)).toEqual(at(5));
    // A batch of only such documents and nothing after it: no checkpoint at all.
    const none = await setUp('early_none', 'id text PRIMARY KEY', { id: '_id' });
    await coll(none.collection).insertOne({ _id: 'n1', updatedAt: new Date(-8.64e15) });
    expect(await sync(none)).toMatchObject({ read: 1, written: 0, failed: 1 });
    expect(await sync(none)).toMatchObject({ read: 1, written: 0, failed: 1 });
    expect(await checkpoint(none)).toBeUndefined();

    // A later version with a normal date clears the record.
    await docs.updateOne(byId('m1'), { $set: { v: 'b', updatedAt: at(2) } });
    expect(await sync(pair)).toMatchObject({ read: 2, written: 1, failed: 0 });
    expect((await failures(pair)).map((f) => f.document_id)).toEqual(['"m2"', '"m3"']);
  });

  it('a recorded newer failure survives an older version that succeeds and an older version that fails', async () => {
    const pair = await setUpFailing('guards');
    await ensureControlTables(admin);
    await admin.query(
      `INSERT INTO mongo_pg_sync.failed_documents (source, target_table, document_id, cursor_value, error)
       VALUES ($1, $2, '"d"', $3, 'failure of version 20')`,
      [pair.source, pair.table, at(20)],
    );
    const recorded = [{ document_id: '"d"', cursor_value: at(20), error: 'failure of version 20' }];
    const docs = coll(pair.collection);
    await docs.insertOne({ _id: 'd', code: 'd', qty: 1, required: 'r', updatedAt: at(10) });
    expect(await sync(pair)).toMatchObject({ read: 1, written: 1, failed: 0 });
    expect(await failures(pair)).toEqual(recorded);

    await docs.replaceOne(byId('d'), { code: 'd', qty: 'bad', required: 'r', updatedAt: at(10) });
    expect(await sync(pair)).toMatchObject({ read: 1, written: 0, failed: 1 });
    expect(await failures(pair)).toEqual(recorded);
  });

  it('a lost PostgreSQL connection rolls the batch back and is not recorded as a document failure', async () => {
    const pair = await setUp('lost', 'id text PRIMARY KEY, v text', { id: '_id', v: 'v' });
    await coll(pair.collection).insertMany([
      { _id: 'l1', v: 'a', updatedAt: at(1) },
      { _id: 'l2', v: 'b', updatedAt: at(2) },
    ]);
    await admin.query(`INSERT INTO lost VALUES ('l2', 'old', '2000-01-01', 'lost')`);
    const locker = await connect(pgUri);
    await locker.query("BEGIN; SELECT * FROM lost WHERE id = 'l2' FOR UPDATE");
    const client = await connect(pgUri, 'sync-lost');
    await ensureControlTables(client);
    const running = syncPair(client, db, pair, await syncOptions(10, 'primary'), never()).then(
      () => 'resolved',
      (err: unknown) => (err as { code?: string }).code,
    );
    try {
      const pid = await waitForLockWait(admin, 'sync-lost');
      await admin.query('SELECT pg_terminate_backend($1)', [pid]);
      expect(await running).toBe('57P01');
    } finally {
      await locker.query('ROLLBACK');
      await locker.end();
      await client.end().catch(() => undefined);
    }
    expect(await rows('SELECT id, v FROM lost')).toEqual([{ id: 'l2', v: 'old' }]);
    expect(await checkpoint(pair)).toBeUndefined();
    expect(await unresolvedFailures(admin, [pair])).toEqual([]);
  });
});

describe('abort', () => {
  it('commits the batch in progress and does not write the next one', async () => {
    const pair = await setUp('aborting', 'id text PRIMARY KEY, v text', { id: '_id', v: 'v' });
    await coll(pair.collection).insertMany(
      [1, 2, 3, 4].map((n) => ({ _id: `a${String(n)}`, v: 'new', updatedAt: at(n) })),
    );
    await admin.query(`INSERT INTO aborting VALUES ('a2', 'old', '2000-01-01', 'aborting')`);
    const locker = await connect(pgUri);
    await locker.query("BEGIN; SELECT * FROM aborting WHERE id = 'a2' FOR UPDATE");
    const client = await connect(pgUri, 'sync-abort');
    const controller = new AbortController();
    try {
      await ensureControlTables(client);
      const running = syncPair(
        client,
        db,
        pair,
        await syncOptions(2, 'primary'),
        controller.signal,
      );
      await waitForLockWait(admin, 'sync-abort');
      controller.abort();
      await locker.query('ROLLBACK');
      expect(await running).toEqual({ read: 2, written: 2, unchanged: 0, failed: 0, skipped: 0 });
    } finally {
      await locker.end();
      await client.end();
    }
    expect(await rows('SELECT id, v FROM aborting ORDER BY id')).toEqual([
      { id: 'a1', v: 'new' },
      { id: 'a2', v: 'new' },
    ]);
    expect(await checkpoint(pair)).toEqual(at(2));
  });
});

describe('size', () => {
  it('writes a table of 200 columns with batchSize 1000', async () => {
    const names = Array.from({ length: 199 }, (_, i) => `c${String(i)}`);
    const pair = await setUp(
      'wide',
      `id text PRIMARY KEY, ${names.map((c) => `${c} integer`).join(', ')}`,
      Object.fromEntries<string>([['id', '_id'], ...names.map((c) => [c, c] as const)]),
    );
    await coll(pair.collection).insertMany(
      Array.from({ length: 1000 }, (_, n) => ({
        _id: `w${String(n)}`,
        ...Object.fromEntries(names.map((c, i) => [c, n * 1000 + i])),
        updatedAt: at(n % 60),
      })),
    );
    expect(await sync(pair, { batchSize: 1000 })).toEqual({
      read: 1000,
      written: 1000,
      unchanged: 0,
      failed: 0,
      skipped: 0,
    });
    expect(await rows('SELECT count(*)::int AS n, sum(c198)::bigint::text AS s FROM wide')).toEqual(
      [
        {
          n: 1000,
          s: String(Array.from({ length: 1000 }, (_, n) => n * 1000 + 198).reduce((a, b) => a + b)),
        },
      ],
    );
  });
});

describe('concurrent and older runs', () => {
  it('two runs at the same time copy everything once', async () => {
    const pair = await setUp('concurrent', 'id text PRIMARY KEY, n int', { id: '_id', n: 'n' });
    await coll(pair.collection).insertMany(
      Array.from({ length: 300 }, (_, n) => ({ _id: `k${String(n)}`, n, updatedAt: at(n % 50) })),
    );
    const results = await Promise.all([
      sync(pair, { batchSize: 40 }),
      sync(pair, { batchSize: 40 }),
    ]);
    // The second run may start after the first committed some batches, so it reads less.
    for (const result of results) expect(result.failed).toBe(0);
    expect(results[0].written + results[1].written).toBe(300);
    expect(
      await rows(
        'SELECT count(*)::int AS n, count(DISTINCT id)::int AS d, sum(n)::int AS s FROM concurrent',
      ),
    ).toEqual([{ n: 300, d: 300, s: (299 * 300) / 2 }]);
    expect(await checkpoint(pair)).toEqual(at(49));
  });

  it('a run never moves the checkpoint back, even when another run moved it forward meanwhile', async () => {
    const pair = await setUp('older_run', 'id text PRIMARY KEY', { id: '_id' });
    await coll(pair.collection).insertOne({ _id: 'o1', updatedAt: at(1) });
    const ahead = new Date('2100-01-01T00:00:00.000Z');
    const client = await connect(pgUri);
    const query = client.query.bind(client) as (...args: unknown[]) => Promise<unknown>;
    let moved = false;
    (client as unknown as { query: unknown }).query = async (...args: unknown[]) => {
      if (!moved && typeof args[0] === 'string' && args[0].includes('json_array_elements')) {
        moved = true;
        await admin.query(
          `INSERT INTO mongo_pg_sync.checkpoints (source, target_table, cursor_value) VALUES ($1, $2, $3)`,
          [pair.source, pair.table, ahead],
        );
      }
      return query(...args);
    };
    try {
      expect(await sync(pair, { client })).toMatchObject({ written: 1 });
    } finally {
      await client.end();
    }
    expect(await checkpoint(pair)).toEqual(ahead);
  });

  it('control tables are created safely by runs that start together', async () => {
    await admin.query('CREATE DATABASE fresh_control');
    const uri = pgUri.replace(/\/[^/?]+(\?|$)/, '/fresh_control$1');
    const clients = await Promise.all(Array.from({ length: 8 }, () => connect(uri)));
    try {
      await Promise.all(clients.map((c) => ensureControlTables(c)));
      const tables = await (clients[0] as Client).query<{ name: string }>(
        `SELECT table_name AS name FROM information_schema.tables
          WHERE table_schema = 'mongo_pg_sync' ORDER BY 1`,
      );
      expect(tables.rows).toEqual([{ name: 'checkpoints' }, { name: 'failed_documents' }]);
    } finally {
      await Promise.all(clients.map((c) => c.end()));
    }
  });
});
