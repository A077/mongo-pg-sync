import { getEventListeners } from 'node:events';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { StartedMongoDBContainer } from '@testcontainers/mongodb';
import type { StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import { Long, MongoClient, type Db, type Filter } from 'mongodb';
import type { Client } from 'pg';
import { main } from '../../src/cli';
import { MONGO_CLIENT_OPTIONS } from '../../src/mongo';
import * as postgres from '../../src/postgres';
import { ensureControlTables } from '../../src/sync';
import { MONGO_DATABASE, insertRaw, mongoUriWithoutAuth, startMongo } from './mongo';
import {
  PG_PASSWORD,
  connect,
  startPostgres,
  until,
  waitForNoBackend,
  waitForUpsertLockWait,
} from './pg';

const BOOKKEEPING = '_sync_version timestamptz NOT NULL, _sync_source text NOT NULL';
const APP = 'mongo-pg-sync';
const STOPPED = 'Stopped by a signal; the remaining pairs did not run.';
const WATCH_STOPPED = 'Stopped by a signal; no further cycle runs.';
const DRY_NOTE =
  'Dry run: nothing was written. PostgreSQL was not asked to accept the rows, so rows it would reject are not found.';

let pgContainer: StartedPostgreSqlContainer;
let mongoContainer: StartedMongoDBContainer;
let admin: Client;
let mongo: MongoClient;
let db: Db;
let env: NodeJS.ProcessEnv;
let configDir: string;

/** The connection string of another database in the same server. */
function pgUriOf(database: string): string {
  const uri = new URL(pgContainer.getConnectionUri());
  uri.pathname = `/${database}`;
  return uri.href;
}

beforeAll(async () => {
  // Without authentication, so insertRaw can write an _id with invalid UTF-8.
  [pgContainer, mongoContainer] = await Promise.all([startPostgres(), startMongo(false)]);
  admin = await connect(pgContainer.getConnectionUri());
  await ensureControlTables(admin);
  await admin.query('CREATE DATABASE drydb');
  await admin.query('CREATE DATABASE watchdb');
  mongo = new MongoClient(mongoUriWithoutAuth(mongoContainer), MONGO_CLIENT_OPTIONS);
  await mongo.connect();
  db = mongo.db(MONGO_DATABASE);
  env = { PG_URI: pgContainer.getConnectionUri(), MONGO_URI: mongoUriWithoutAuth(mongoContainer) };
  configDir = mkdtempSync(join(tmpdir(), 'mongo-pg-sync-modes-'));
});

afterAll(async () => {
  await admin.end();
  await mongo.close();
  await Promise.all([pgContainer.stop(), mongoContainer.stop()]);
  rmSync(configDir, { recursive: true, force: true });
});

afterEach(() => {
  jest.restoreAllMocks();
});

// eslint-disable-next-line @typescript-eslint/no-explicit-any -- test documents use _id values of every BSON type
type AnyDoc = { _id: any } & Record<string, unknown>;

function coll(name: string) {
  return db.collection<AnyDoc>(name);
}

function byId(id: unknown): Filter<AnyDoc> {
  return { _id: id } as Filter<AnyDoc>;
}

function at(seconds: number): Date {
  return new Date(Date.UTC(2024, 0, 1, 0, 0, seconds, 123));
}

interface Source {
  collection?: string;
  cursor?: string;
  map?: Record<string, string>;
  overlapMs?: number;
}

/**
 * A config in which each source feeds the table of its name (map { id: _id,
 * n: n } unless given), readPreference primary. Tables are not created.
 */
function writeConfig(
  name: string,
  sources: Record<string, Source>,
  sync: Record<string, number> = {},
): string {
  const config = {
    mongo: {
      uriEnv: 'MONGO_URI',
      readPreference: 'primary',
      sources: Object.fromEntries(
        Object.entries(sources).map(([s, own]) => [
          s,
          {
            collection: own.collection ?? s,
            cursor: own.cursor ?? 'updatedAt',
            ...(own.overlapMs === undefined ? {} : { overlapMs: own.overlapMs }),
          },
        ]),
      ),
    },
    postgres: {
      uriEnv: 'PG_URI',
      tables: Object.fromEntries(
        Object.entries(sources).map(([s, own]) => [
          s,
          { key: ['id'], from: [{ source: s, map: own.map ?? { id: '_id', n: 'n' } }] },
        ]),
      ),
    },
    syncOrder: [Object.keys(sources)],
    sync: { overlapMs: 0, safetyMarginMs: 0, ...sync },
  };
  const path = join(configDir, `${name}.json`);
  writeFileSync(path, JSON.stringify(config));
  return path;
}

async function createTable(name: string, client: Client = admin): Promise<void> {
  await client.query(`CREATE TABLE ${name} (id text PRIMARY KEY, n integer, ${BOOKKEEPING})`);
}

function runCli(args: string[], runEnv: NodeJS.ProcessEnv = env, signal?: AbortSignal) {
  const out: string[] = [];
  const err: string[] = [];
  return main(args, runEnv, { out: (l) => out.push(l), err: (l) => err.push(l) }, signal).then(
    (code) => ({ code, out, err }),
  );
}

async function rows(sql: string, params: unknown[] = []): Promise<Record<string, unknown>[]> {
  return (await admin.query<Record<string, unknown>>(sql, params)).rows;
}

async function checkpointOf(table: string, client: Client = admin): Promise<Date | undefined> {
  const { rows: found } = await client.query<{ cursor_value: Date }>(
    'SELECT cursor_value FROM mongo_pg_sync.checkpoints WHERE source = $1 AND target_table = $1',
    [table],
  );
  return found[0]?.cursor_value;
}

async function records(table: string): Promise<{ document_id: string; error: string }[]> {
  const { rows: found } = await admin.query<{ document_id: string; error: string }>(
    `SELECT document_id, error FROM mongo_pg_sync.failed_documents
      WHERE source = $1 AND target_table = $1 ORDER BY document_id COLLATE "C"`,
    [table],
  );
  return found;
}

async function addRecord(table: string, id: string, cursor: Date | string): Promise<void> {
  await admin.query(
    `INSERT INTO mongo_pg_sync.failed_documents (source, target_table, document_id, cursor_value, error)
     VALUES ($1, $1, $2, $3, 'recorded earlier')`,
    [table, id, cursor],
  );
}

/** Records the value of default_transaction_read_only on every connection the CLI opens. */
function spyReadOnly(): string[] {
  const seen: string[] = [];
  const real = postgres.connectPostgres;
  jest.spyOn(postgres, 'connectPostgres').mockImplementation(async (...args) => {
    const result = await real(...args);
    if (result.ok) {
      const { rows: found } = await result.client.query<{ default_transaction_read_only: string }>(
        'SHOW default_transaction_read_only',
      );
      seen.push(found[0]?.default_transaction_read_only ?? '?');
    }
    return result;
  });
  return seen;
}

describe('run --full', () => {
  it('re-reads documents older than the overlap: a mapping change reaches their rows, the checkpoint stays', async () => {
    await admin.query(`CREATE TABLE full_map (id text PRIMARY KEY, v text, ${BOOKKEEPING})`);
    await coll('full_map').insertMany([
      { _id: 'f1', v: 'a', w: 'A', updatedAt: at(1) },
      { _id: 'f2', v: 'b', w: 'B', updatedAt: at(2) },
    ]);
    const before = writeConfig('full_map_v', { full_map: { map: { id: '_id', v: 'v' } } });
    expect((await runCli(['run', '--config', before])).code).toBe(0);
    const after = writeConfig('full_map_w', { full_map: { map: { id: '_id', v: 'w' } } });

    const normal = await runCli(['run', '--config', after]);
    expect(normal.out.slice(3)).toEqual([
      'full_map -> full_map: read 1, written 1, unchanged or older 0, failed 0',
    ]);
    expect(await rows('SELECT id, v FROM full_map ORDER BY id')).toEqual([
      { id: 'f1', v: 'a' },
      { id: 'f2', v: 'B' },
    ]);

    const full = await runCli(['run', '--config', after, '--full']);
    expect(full.code).toBe(0);
    expect(full.out.slice(3)).toEqual([
      'full_map -> full_map: read 2, written 1, unchanged or older 1, failed 0',
    ]);
    expect(await rows('SELECT id, v FROM full_map ORDER BY id')).toEqual([
      { id: 'f1', v: 'A' },
      { id: 'f2', v: 'B' },
    ]);
    expect(await checkpointOf('full_map')).toEqual(at(2));
  });

  it('an interrupted --full run leaves the old checkpoint (pin: GREATEST)', async () => {
    await createTable('full_stop');
    await coll('full_stop').insertMany(
      [1, 2, 3].map((s) => ({ _id: `s${String(s)}`, n: s, updatedAt: at(s) })),
    );
    const config = writeConfig('full_stop', { full_stop: {} }, { batchSize: 1 });
    expect((await runCli(['run', '--config', config])).code).toBe(0);
    expect(await checkpointOf('full_stop')).toEqual(at(3));

    const locker = await connect(pgContainer.getConnectionUri());
    await locker.query("BEGIN; SELECT * FROM full_stop WHERE id = 's2' FOR UPDATE");
    const controller = new AbortController();
    let running: ReturnType<typeof runCli> | undefined;
    try {
      running = runCli(['run', '--config', config, '--full'], env, controller.signal);
      await waitForUpsertLockWait(admin, 'full_stop');
      controller.abort();
    } finally {
      await locker.query('ROLLBACK');
      await locker.end();
    }
    const result = await running;
    expect(result.code).toBe(0);
    expect(result.out.slice(3)).toEqual([
      'full_stop -> full_stop: read 2, written 0, unchanged or older 2, failed 0',
      STOPPED,
    ]);
    expect(await checkpointOf('full_stop')).toEqual(at(3));
  });
});

describe('run --retry-failed', () => {
  it('reads recorded failures again by _id: each outcome of the table, no checkpoint moved', async () => {
    const name = 'retry_out';
    await createTable(name);
    const early = new Date(Date.UTC(-5000, 0, 1));
    await coll(name).insertMany([
      { _id: 'fixed', n: 'x', updatedAt: at(1) },
      { _id: 'still', n: 'y', updatedAt: at(2) },
      { _id: 'nocursor', n: 'z', updatedAt: at(3) },
      { _id: 'gone', n: 'q', updatedAt: at(4) },
      { _id: 'lower', n: 'w', updatedAt: at(5) },
      { _id: Long.fromNumber(5), n: 'x', updatedAt: at(6) },
      { _id: Long.fromNumber(6), n: 'x', updatedAt: at(7) },
      { _id: Long.fromString('9007199254740993'), n: 'x', updatedAt: at(8) },
      { _id: Long.fromString('9007199254740995'), n: 'x', updatedAt: at(9) },
      // A double: stored as {"$numberLong":"1152921504606847000"}, which is another number.
      { _id: 2 ** 60, n: 'x', updatedAt: at(10) },
      { _id: 'early', n: 1, updatedAt: early },
    ]);
    // "bad-" and the bytes C3 28, invalid UTF-8: stored with U+FFFD.
    await insertRaw(
      mongoContainer,
      name,
      { _id: 'bad-XX', n: 'x', updatedAt: at(11) },
      'XX',
      [0xc3, 0x28],
    );
    const config = writeConfig(name, { [name]: {} });
    const first = await runCli(['run', '--config', config]);
    expect(first.out.slice(3, 4)).toEqual([
      `${name} -> ${name}: read 12, written 0, unchanged or older 0, failed 12`,
    ]);
    await addRecord(name, '{"$date":{"$numberLong":"NaN"}}', at(1));
    const checkpoint = await checkpointOf(name);
    expect(checkpoint).toEqual(at(11));
    expect((await records(name)).map((r) => r.document_id)).toEqual(
      [
        '"bad-\uFFFD("',
        '"early"',
        '"fixed"',
        '"gone"',
        '"lower"',
        '"nocursor"',
        '"still"',
        '{"$date":{"$numberLong":"NaN"}}',
        '{"$numberLong":"1152921504606847000"}',
        '{"$numberLong":"5"}',
        '{"$numberLong":"6"}',
        '{"$numberLong":"9007199254740993"}',
        '{"$numberLong":"9007199254740995"}',
      ].sort((a, b) => (a < b ? -1 : 1)),
    );

    await coll(name).updateOne(byId('fixed'), { $set: { n: 1 } });
    // Fails again, newer: its record takes the new cursor and error.
    await coll(name).updateOne(byId('still'), { $set: { n: 'yy', updatedAt: at(20) } });
    await coll(name).updateOne(byId('nocursor'), { $set: { n: 1, updatedAt: 'soon' } });
    await coll(name).deleteOne(byId('gone'));
    // Converts now, with a lower cursor than the recorded one.
    await coll(name).updateOne(byId('lower'), { $set: { n: 1, updatedAt: at(0) } });
    // Fails again, older: its record stays as it was.
    await coll(name).updateOne(byId(Long.fromNumber(5)), { $set: { n: 'xx', updatedAt: at(0) } });
    await coll(name).updateOne(byId(Long.fromNumber(6)), { $set: { n: 6 } });
    await coll(name).updateOne(byId(Long.fromString('9007199254740993')), { $set: { n: 7 } });
    await coll(name).deleteOne(byId(Long.fromString('9007199254740995')));
    await coll(name).updateOne(byId(2 ** 60), { $set: { n: 8 } });
    await coll(name).updateOne(byId('early'), { $set: { updatedAt: at(12) } });
    const twoRecords = async () =>
      rows(
        `SELECT document_id, cursor_value, error FROM mongo_pg_sync.failed_documents
          WHERE source = $1 AND document_id IN ('{"$numberLong":"5"}', '"still"')
          ORDER BY document_id COLLATE "C"`,
        [name],
      );
    const before = await twoRecords();

    const retry = await runCli(['run', '--config', config, '--retry-failed']);
    expect(retry.code).toBe(1);
    expect(retry.out.slice(3)).toEqual([
      `${name} -> ${name}: records 13: retried successfully 5, still failing 2, cannot be copied (cursor not a date) 1, gone 2, not found (the stored id may not be exact) 3`,
      `Unresolved failed documents: 6 (${name} -> ${name}: 6); see mongo_pg_sync.failed_documents`,
    ]);
    expect((await records(name)).map((r) => r.document_id)).toEqual(
      [
        '"bad-\uFFFD("',
        '"nocursor"',
        '"still"',
        '{"$date":{"$numberLong":"NaN"}}',
        '{"$numberLong":"1152921504606847000"}',
        '{"$numberLong":"5"}',
      ].sort((a, b) => (a < b ? -1 : 1)),
    );
    const after = await twoRecords();
    expect(after[0]).toEqual({
      document_id: '"still"',
      cursor_value: at(20),
      error: 'SQLSTATE 22P02: invalid input syntax for type integer: "yy"',
    });
    // Its newer cursor at(6) stays against the older version that failed.
    expect(after[1]).toEqual(before[1]);
    expect(await rows(`SELECT id, n, _sync_version FROM ${name} ORDER BY id COLLATE "C"`)).toEqual([
      { id: '6', n: 6, _sync_version: at(7) },
      { id: '9007199254740993', n: 7, _sync_version: at(8) },
      { id: 'early', n: 1, _sync_version: at(12) },
      { id: 'fixed', n: 1, _sync_version: at(1) },
      { id: 'lower', n: 1, _sync_version: at(0) },
    ]);
    expect(await checkpointOf(name)).toEqual(checkpoint);
  });

  it('tries every record once, also those that fail again, in pages of batchSize', async () => {
    const name = 'retry_once';
    await createTable(name);
    await coll(name).insertMany([
      { _id: 'o1', n: 'x', updatedAt: at(1) },
      { _id: 'o2', n: 'x', updatedAt: at(2) },
    ]);
    const config = writeConfig(name, { [name]: {} }, { batchSize: 1 });
    await runCli(['run', '--config', config]);
    const retry = await runCli(['run', '--config', config, '--retry-failed']);
    expect(retry.code).toBe(1);
    expect(retry.out.slice(3, 4)).toEqual([
      `${name} -> ${name}: records 2: retried successfully 0, still failing 2, cannot be copied (cursor not a date) 0, gone 0, not found (the stored id may not be exact) 0`,
    ]);
  });

  it('creates and moves no checkpoint, also for a retried document newer than the stored checkpoint', async () => {
    await createTable('retry_cp');
    await createTable('retry_nocp');
    await coll('retry_cp').insertOne({ _id: 'c1', n: 'x', updatedAt: at(1) });
    await coll('retry_nocp').insertOne({ _id: 'c2', n: 2, updatedAt: at(2) });
    const config = writeConfig('retry_cp', { retry_cp: {}, retry_nocp: {} });
    await addRecord('retry_nocp', '"c2"', at(2));
    // Only retry_cp runs first: a config with that source alone.
    const first = writeConfig('retry_cp_only', { retry_cp: {} });
    await runCli(['run', '--config', first]);
    expect(await checkpointOf('retry_cp')).toEqual(at(1));
    await coll('retry_cp').updateOne(byId('c1'), { $set: { n: 1, updatedAt: at(50) } });

    const retry = await runCli(['run', '--config', config, '--retry-failed']);
    expect(retry.code).toBe(0);
    expect(retry.out.slice(3)).toEqual([
      'retry_cp -> retry_cp: records 1: retried successfully 1, still failing 0, cannot be copied (cursor not a date) 0, gone 0, not found (the stored id may not be exact) 0',
      'retry_nocp -> retry_nocp: records 1: retried successfully 1, still failing 0, cannot be copied (cursor not a date) 0, gone 0, not found (the stored id may not be exact) 0',
    ]);
    expect(await checkpointOf('retry_cp')).toEqual(at(1));
    expect(await checkpointOf('retry_nocp')).toBeUndefined();
    expect(
      await rows('SELECT id, n FROM retry_cp UNION ALL SELECT id, n FROM retry_nocp ORDER BY 1'),
    ).toEqual([
      { id: 'c1', n: 1 },
      { id: 'c2', n: 2 },
    ]);
  });

  it('does not remove a record that another run replaced after the retry read it', async () => {
    const name = 'retry_race';
    await createTable(name);
    await coll(name).insertOne({ _id: 'a', n: 1, updatedAt: at(1) });
    await admin.query(`INSERT INTO ${name} VALUES ('a', 0, $1, $2)`, [at(0), name]);
    await addRecord(name, '"a"', at(1));
    await addRecord(name, '"d"', at(1));
    const config = writeConfig(name, { [name]: {} });
    const locker = await connect(pgContainer.getConnectionUri());
    await locker.query(`BEGIN; SELECT * FROM ${name} WHERE id = 'a' FOR UPDATE`);
    let running: ReturnType<typeof runCli> | undefined;
    try {
      running = runCli(['run', '--config', config, '--retry-failed']);
      await waitForUpsertLockWait(admin, name);
      // As another run that recorded newer failures of both documents meanwhile.
      await admin.query(
        `UPDATE mongo_pg_sync.failed_documents SET cursor_value = $2, error = 'replaced'
          WHERE source = $1`,
        [name, at(30)],
      );
    } finally {
      await locker.query('ROLLBACK');
      await locker.end();
    }
    const result = await running;
    expect(result.out.slice(3, 4)).toEqual([
      `${name} -> ${name}: records 2: retried successfully 1, still failing 0, cannot be copied (cursor not a date) 0, gone 1, not found (the stored id may not be exact) 0`,
    ]);
    expect(await records(name)).toEqual([
      { document_id: '"a"', error: 'replaced' },
      { document_id: '"d"', error: 'replaced' },
    ]);
    expect(await rows(`SELECT id, n FROM ${name}`)).toEqual([{ id: 'a', n: 1 }]);
  });

  it('a pair whose collection does not exist removes nothing and fails', async () => {
    const name = 'retry_nocoll';
    await createTable(name);
    await addRecord(name, '"x"', at(1));
    const config = writeConfig(name, { [name]: { collection: 'no_such_collection' } });
    const result = await runCli(['run', '--config', config, '--retry-failed']);
    expect(result.code).toBe(1);
    expect(result.out.slice(3)).toEqual([
      `${name} -> ${name}: error: collection "no_such_collection" does not exist in database "app"; no failure record was removed`,
      'A pair failed.',
    ]);
    expect(await records(name)).toEqual([{ document_id: '"x"', error: 'recorded earlier' }]);
  });

  it('with --dry-run reports gone and not found, converts, and removes or writes nothing', async () => {
    const name = 'retry_dry';
    await createTable(name);
    await coll(name).insertMany([
      { _id: 'ok1', k: 'ok1', n: 1, updatedAt: at(1) },
      { _id: 'bad1', n: 1, updatedAt: at(2) },
    ]);
    for (const id of ['"ok1"', '"bad1"', '"gone1"', '{"$numberLong":"1152921504606847000"}']) {
      await addRecord(name, id, at(1));
    }
    const config = writeConfig(name, { [name]: { map: { id: 'k', n: 'n' } } });
    const seen = spyReadOnly();
    const result = await runCli(['run', '--config', config, '--retry-failed', '--dry-run']);
    expect(result.code).toBe(1);
    expect(result.out.slice(3)).toEqual([
      `${name} -> ${name}: records 4: read 2, converted 1, failed 1, skipped 0 (cursor not a date), gone 1, not found (the stored id may not be exact) 1`,
      '  - "bad1": key column "id" is NULL: path "k" is missing or null',
      DRY_NOTE,
    ]);
    expect(seen).toEqual(['on', 'on']);
    expect((await records(name)).length).toBe(4);
    expect(await rows(`SELECT id FROM ${name}`)).toEqual([]);
  });
});

describe('run --dry-run', () => {
  it('with no control tables: reads, converts, prints at most 10 failures, writes nothing on read-only connections', async () => {
    const dry = await connect(pgUriOf('drydb'));
    try {
      await createTable('dry', dry);
      const secretId = `pw ${PG_PASSWORD}\u2028next`;
      await coll('dry').insertMany([
        { _id: secretId, n: 1, updatedAt: at(1) },
        ...Array.from({ length: 12 }, (_, i) => ({
          _id: `f${String(i).padStart(2, '0')}`,
          n: 1,
          updatedAt: at(2 + i),
        })),
        { _id: 'g1', k: 'g1', n: 1, updatedAt: at(30) },
        { _id: 'g2', k: 'g2', n: 1, updatedAt: at(31) },
      ]);
      const config = writeConfig('dry', { dry: { map: { id: 'k', n: 'n' } } });
      const seen = spyReadOnly();
      const result = await runCli(['run', '--config', config, '--dry-run'], {
        ...env,
        PG_URI: pgUriOf('drydb'),
      });
      expect(result.code).toBe(1);
      const missing = 'key column "id" is NULL: path "k" is missing or null';
      expect(result.out.slice(3)).toEqual([
        'dry -> dry: read 15, converted 2, failed 13, skipped 0 (cursor not a date)',
        `  - "pw *** next": ${missing}`,
        ...Array.from({ length: 9 }, (_, i) => `  - "f0${String(i)}": ${missing}`),
        '  ... and 3 more failed documents',
        DRY_NOTE,
      ]);
      expect(seen).toEqual(['on', 'on']);
      expect(
        (await dry.query("SELECT to_regnamespace('mongo_pg_sync') AS s, count(*) AS n FROM dry"))
          .rows,
      ).toEqual([{ s: null, n: '0' }]);
    } finally {
      await dry.end();
    }
  });

  it('reads what the same run would read, from the checkpoint or (with --full) from the beginning; earlier failures do not count', async () => {
    const name = 'dry_cp';
    await createTable(name);
    await coll(name).insertMany(
      [1, 2, 3].map((s) => ({ _id: `d${String(s)}`, n: s, updatedAt: at(s) })),
    );
    const config = writeConfig(name, { [name]: {} });
    expect((await runCli(['run', '--config', config])).code).toBe(0);
    await coll(name).insertOne({ _id: 'd4', n: 4, updatedAt: at(4) });
    await addRecord(name, '"elsewhere"', at(1));
    const state = async () => [
      await rows(`SELECT id, xmin::text FROM ${name} ORDER BY id`),
      await checkpointOf(name),
      await records(name),
    ];
    const before = await state();

    const dryRun = await runCli(['run', '--config', config, '--dry-run']);
    expect(dryRun.code).toBe(0);
    expect(dryRun.out.slice(3)).toEqual([
      `${name} -> ${name}: read 2, converted 2, failed 0, skipped 0 (cursor not a date)`,
      DRY_NOTE,
    ]);
    const dryFull = await runCli(['run', '--config', config, '--dry-run', '--full']);
    expect(dryFull.out.slice(3, 4)).toEqual([
      `${name} -> ${name}: read 4, converted 4, failed 0, skipped 0 (cursor not a date)`,
    ]);
    expect(await state()).toEqual(before);

    const real = await runCli(['run', '--config', config]);
    expect(real.out.slice(3, 4)).toEqual([
      `${name} -> ${name}: read 2, written 1, unchanged or older 1, failed 0`,
    ]);
  });
});

describe('run --watch', () => {
  it('runs a cycle every intervalMs with its own hello; nothing accumulates and no PostgreSQL connection stays open between cycles; a stop in the wait ends it at once with 0', async () => {
    const name = 'watch_main';
    const interval = 1500;
    await createTable(name);
    await coll(name).insertOne({ _id: 'w1', n: 1, updatedAt: at(1) });
    const config = writeConfig(name, { [name]: {} }, { intervalMs: interval });
    const controller = new AbortController();
    const out: string[] = [];
    const running = main(
      ['run', '--config', config, '--watch'],
      env,
      { out: (l) => out.push(l), err: (l) => out.push(l) },
      controller.signal,
    );
    const pairLines = () => out.filter((l) => l.startsWith(`${name} -> ${name}: `)).length;
    try {
      await until('cycle 1 ends', () => Promise.resolve(pairLines() >= 1));
      await waitForNoBackend(admin, APP);
      const afterFirst = getEventListeners(controller.signal, 'abort').length;
      await coll(name).insertOne({ _id: 'w2', n: 2, updatedAt: at(2) });
      await until('w2 is copied by a later cycle', async () => {
        return (await rows(`SELECT id FROM ${name} WHERE id = 'w2'`)).length === 1;
      });
      await until('cycle 3 ends', () => Promise.resolve(pairLines() >= 3));
      await waitForNoBackend(admin, APP);
      expect(getEventListeners(controller.signal, 'abort').length).toBe(afterFirst);
    } finally {
      const stopped = Date.now();
      controller.abort();
      expect(await running).toBe(0);
      expect(Date.now() - stopped).toBeLessThan(1000);
    }
    expect(out.slice(0, 5)).toEqual([
      `Config: ${config}`,
      'Offline checks: ok',
      'PostgreSQL checks: ok',
      expect.stringMatching(/^Cycle 1: primary clock \d{4}-\d\d-\d\dT[\d:.]+Z$/),
      `${name} -> ${name}: read 1, written 1, unchanged or older 0, failed 0`,
    ]);
    expect(out.at(-1)).toBe(WATCH_STOPPED);
    const clocks = out
      .filter((l) => l.startsWith('Cycle '))
      .map((l) => new Date(l.slice(l.indexOf('clock ') + 6)).getTime());
    expect(clocks.length).toBeGreaterThanOrEqual(3);
    for (let i = 1; i < clocks.length; i++) {
      expect((clocks[i] as number) - (clocks[i - 1] as number)).toBeGreaterThanOrEqual(
        interval - 100,
      );
    }
  });

  it('a cycle failure does not end it: PostgreSQL refusing connections, a failed pair; the next cycle runs', async () => {
    const name = 'watch_fail';
    const watchDb = await connect(pgUriOf('watchdb'));
    await createTable(name, watchDb);
    await coll(name).insertOne({ _id: 'x1', n: 1, updatedAt: at(1) });
    const config = writeConfig(name, { [name]: {} }, { intervalMs: 300 });
    const controller = new AbortController();
    const out: string[] = [];
    const running = main(
      ['run', '--config', config, '--watch'],
      { ...env, PG_URI: pgUriOf('watchdb') },
      { out: (l) => out.push(l), err: (l) => out.push(l) },
      controller.signal,
    );
    const seen = (text: string) => () => Promise.resolve(out.some((l) => l.includes(text)));
    try {
      await until('cycle 1 ends', seen(`${name} -> ${name}: read 1`));
      await admin.query('ALTER DATABASE watchdb ALLOW_CONNECTIONS false');
      await until('a cycle cannot connect', seen('PostgreSQL: not connected: '));
      await admin.query('ALTER DATABASE watchdb ALLOW_CONNECTIONS true');
      await watchDb.query(`
        CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS
          $$BEGIN RAISE EXCEPTION 'closed for today'; END$$;
        CREATE TRIGGER refuse BEFORE INSERT OR UPDATE ON ${name} FOR EACH ROW EXECUTE FUNCTION refuse();
      `);
      await coll(name).insertOne({ _id: 'x2', n: 2, updatedAt: at(2) });
      await until('a pair fails', seen(`${name} -> ${name}: error: closed for today`));
      await watchDb.query(`DROP TRIGGER refuse ON ${name}`);
      await until('x2 is copied', async () => {
        return (await watchDb.query(`SELECT id FROM ${name} WHERE id = 'x2'`)).rows.length === 1;
      });
    } finally {
      await admin.query('ALTER DATABASE watchdb ALLOW_CONNECTIONS true');
      controller.abort();
      await watchDb.end();
    }
    expect(await running).toBe(0);
    expect(out).toContain('A pair failed.');
    expect(out.at(-1)).toBe(WATCH_STOPPED);
  });

  it('start-up problems end it with 1; a stop before the first cycle ends it with 0', async () => {
    const name = 'watch_start';
    await createTable(name);
    const config = writeConfig(name, { [name]: {} }, { intervalMs: 300 });
    const noMongo = await runCli(['run', '--config', config, '--watch'], { PG_URI: env.PG_URI });
    expect(noMongo.code).toBe(1);
    expect(noMongo.out.slice(3)).toEqual([
      'MongoDB: not connected: environment variable MONGO_URI is not set; it must hold the MongoDB connection string (mongo.uriEnv)',
    ]);
    const noPg = await runCli(['run', '--config', config, '--watch'], { MONGO_URI: env.MONGO_URI });
    expect(noPg.code).toBe(1);
    const controller = new AbortController();
    controller.abort();
    const stopped = await runCli(['run', '--config', config, '--watch'], env, controller.signal);
    expect(stopped.code).toBe(0);
    expect(stopped.out.slice(3)).toEqual([WATCH_STOPPED]);
  });
});

describe('lost validation connection', () => {
  it('the count of unresolved failures runs on a new connection; a run that copied everything ends with 0', async () => {
    const name = 'lost_count';
    await waitForNoBackend(admin, APP);
    await createTable(name);
    await coll(name).insertOne({ _id: 'l1', n: 1, updatedAt: at(1) });
    await admin.query(`INSERT INTO ${name} VALUES ('l1', 0, $1, $2)`, [at(0), name]);
    const config = writeConfig(name, { [name]: {} });
    const locker = await connect(pgContainer.getConnectionUri());
    await locker.query(`BEGIN; SELECT * FROM ${name} WHERE id = 'l1' FOR UPDATE`);
    let running: ReturnType<typeof runCli> | undefined;
    try {
      running = runCli(['run', '--config', config]);
      await waitForUpsertLockWait(admin, name);
      const { rows: idle } = await admin.query<{ pid: number }>(
        `SELECT pid FROM pg_stat_activity WHERE application_name = $1 AND state = 'idle'`,
        [APP],
      );
      expect(idle).toHaveLength(1);
      const pid = (idle[0] as { pid: number }).pid;
      await admin.query('SELECT pg_terminate_backend($1)', [pid]);
      await until('the validation backend is gone', async () => {
        return (await rows('SELECT 1 FROM pg_stat_activity WHERE pid = $1', [pid])).length === 0;
      });
    } finally {
      await locker.query('ROLLBACK');
      await locker.end();
    }
    const result = await running;
    expect(result).toEqual({
      code: 0,
      err: [],
      out: [
        `Config: ${config}`,
        'Offline checks: ok',
        'PostgreSQL checks: ok',
        `${name} -> ${name}: read 1, written 1, unchanged or older 0, failed 0`,
      ],
    });
    await waitForNoBackend(admin, APP);
  });
});
