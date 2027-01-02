import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import { MongoClient, type ClusterTime, type Db, type Document, type Timestamp } from 'mongodb';
import type { Client } from 'pg';
import { main } from '../../src/cli';
import { MONGO_CLIENT_OPTIONS } from '../../src/mongo';
import { ensureControlTables, syncPair, type Pair, type SyncOptions } from '../../src/sync';
import { MONGO_DATABASE, startReplicaSet, type ReplicaSet } from './mongo';
import {
  connect,
  startPostgres,
  until,
  waitForLockWait,
  waitForNoBackend,
  waitForUpsertLockWait,
} from './pg';

const BOOKKEEPING = '_sync_version timestamptz NOT NULL, _sync_source text NOT NULL';
const APP = 'mongo-pg-sync';
const STOPPED = 'Stopped by a signal; the remaining pairs did not run.';

let rs: ReplicaSet;
let pgContainer: StartedPostgreSqlContainer;
let admin: Client;
/** The replica set; every command it sends is recorded in `commands`. */
let mongo: MongoClient;
let db: Db;
/** A direct connection to the readable secondary, the member whose replication the tests stop. */
let lagging: MongoClient;
let env: NodeJS.ProcessEnv;
let configDir: string;
const commands: Document[] = [];

beforeAll(async () => {
  // Not in parallel: the replica set picks free host ports, which a container
  // starting at the same time could take in between.
  rs = await startReplicaSet();
  pgContainer = await startPostgres();
  admin = await connect(pgContainer.getConnectionUri());
  await ensureControlTables(admin);
  mongo = new MongoClient(rs.uri, { ...MONGO_CLIENT_OPTIONS, monitorCommands: true });
  mongo.on('commandStarted', (event) => commands.push(event.command));
  await mongo.connect();
  db = mongo.db(MONGO_DATABASE);
  lagging = new MongoClient(
    `mongodb://127.0.0.1:${String(rs.members[1])}/?directConnection=true`,
    MONGO_CLIENT_OPTIONS,
  );
  await lagging.connect();
  env = { PG_URI: pgContainer.getConnectionUri(), MONGO_URI: rs.uri };
  configDir = mkdtempSync(join(tmpdir(), 'mongo-pg-sync-replication-'));
});

afterAll(async () => {
  await admin.end();
  await mongo.close();
  await lagging.close();
  await Promise.all([pgContainer.stop(), rs.container.stop()]);
  rmSync(configDir, { recursive: true, force: true });
});

async function hello(): Promise<{
  localTime: Date;
  operationTime: Timestamp;
  clusterTime: ClusterTime;
}> {
  const reply = await db.admin().command({ hello: 1 }, { readPreference: 'primary' });
  return {
    localTime: reply.localTime as Date,
    operationTime: reply.operationTime as Timestamp,
    clusterTime: reply.$clusterTime as ClusterTime,
  };
}

/** The primary's wall clock; every document date in this file is taken from it. */
async function primaryClock(): Promise<Date> {
  return (await hello()).localTime;
}

function plus(date: Date, ms: number): Date {
  return new Date(date.getTime() + ms);
}

async function untilPrimaryClock(date: Date): Promise<void> {
  await until(`the primary's clock reaches ${date.toISOString()}`, async () => {
    return (await primaryClock()) >= date;
  });
}

async function setReplication(on: boolean): Promise<void> {
  await lagging
    .db('admin')
    .command({ configureFailPoint: 'stopReplProducer', mode: on ? 'off' : 'alwaysOn' });
}

/** Until a plain majority read on the lagging member sees the document. */
async function untilOnLagging(collection: string, id: string): Promise<void> {
  await until(`${id} is visible on the lagging member`, async () => {
    const found = await lagging
      .db(MONGO_DATABASE)
      .collection<{ _id: string }>(collection)
      .findOne({ _id: id }, { readConcern: { level: 'majority' } });
    return found !== null;
  });
}

/**
 * Finds on the collection running on the lagging member. While a find waits
 * for its snapshot, $currentOp shows it with ns "app.$cmd", not with the
 * collection's ns, so the match is on the command.
 */
async function opsOnLagging(collection: string): Promise<number> {
  const ops = await lagging
    .db('admin')
    .aggregate([{ $currentOp: { allUsers: true } }, { $match: { 'command.find': collection } }])
    .toArray();
  return ops.length;
}

/**
 * Operations and idle cursors of the collection on the lagging member: a
 * running find, or a cursor its scan left open.
 */
async function leftOnLagging(collection: string): Promise<number> {
  const found = await lagging
    .db('admin')
    .aggregate([
      { $currentOp: { allUsers: true, idleCursors: true } },
      {
        $match: {
          $or: [{ 'command.find': collection }, { 'cursor.originatingCommand.find': collection }],
        },
      },
    ])
    .toArray();
  return found.length;
}

/** Until nothing of the collection is left on the lagging member, within `ms`. */
async function untilNothingLeft(collection: string, ms: number): Promise<void> {
  const deadline = Date.now() + ms;
  let left = await leftOnLagging(collection);
  while (left > 0 && Date.now() < deadline) {
    await new Promise((resolve) => setTimeout(resolve, 100));
    left = await leftOnLagging(collection);
  }
  expect({ collection, left }).toEqual({ collection, left: 0 });
}

/** w: 3, so the lagging member has it too. */
async function insert(collection: string, ...docs: [string, Date][]): Promise<void> {
  await db.collection<{ _id: string }>(collection).insertMany(
    docs.map(([id, updatedAt]) => ({ _id: id, v: id, updatedAt })),
    { writeConcern: { w: 3 } },
  );
}

/** Written while the lagging member does not replicate: the primary and the hidden member. */
async function insertMajority(collection: string, id: string, updatedAt: Date): Promise<void> {
  await db
    .collection<{ _id: string; v: string; updatedAt: Date }>(collection)
    .insertOne({ _id: id, v: id, updatedAt }, { writeConcern: { w: 'majority' } });
}

/**
 * Writes a config in which each source reads the collection of its name with
 * readPreference "secondary" and feeds the table of its name through
 * { id: _id, v: v }; creates the tables. Each source's value holds its own settings.
 */
async function setUp(
  name: string,
  sources: Record<string, { safetyMarginMs?: number; overlapMs?: number }>,
  sync: Record<string, number>,
  syncOrder: string[][] = [Object.keys(sources)],
): Promise<string> {
  const config = {
    mongo: {
      uriEnv: 'MONGO_URI',
      readPreference: 'secondary',
      sources: Object.fromEntries(
        Object.entries(sources).map(([s, own]) => [
          s,
          { collection: s, cursor: 'updatedAt', ...own },
        ]),
      ),
    },
    postgres: {
      uriEnv: 'PG_URI',
      tables: Object.fromEntries(
        Object.keys(sources).map((s) => [
          s,
          { key: ['id'], from: [{ source: s, map: { id: '_id', v: 'v' } }] },
        ]),
      ),
    },
    syncOrder,
    sync,
  };
  for (const table of Object.keys(sources)) {
    await admin.query(`CREATE TABLE ${table} (id text PRIMARY KEY, v text, ${BOOKKEEPING})`);
  }
  const path = join(configDir, `${name}.json`);
  writeFileSync(path, JSON.stringify(config));
  return path;
}

function runCli(config: string, runEnv = env, signal?: AbortSignal) {
  const out: string[] = [];
  const err: string[] = [];
  return main(
    ['run', '--config', config],
    runEnv,
    { out: (l) => out.push(l), err: (l) => err.push(l) },
    signal,
  ).then((code) => ({ code, out, err }));
}

async function ids(table: string): Promise<string[]> {
  const { rows } = await admin.query<{ id: string }>(`SELECT id FROM ${table} ORDER BY id`);
  return rows.map((r) => r.id);
}

async function checkpoint(table: string): Promise<Date | undefined> {
  const { rows } = await admin.query<{ cursor_value: Date }>(
    'SELECT cursor_value FROM mongo_pg_sync.checkpoints WHERE source = $1 AND target_table = $1',
    [table],
  );
  return rows[0]?.cursor_value;
}

function counts(pair: string, read: number, written: number, unchanged: number): string {
  return `${pair}: read ${String(read)}, written ${String(written)}, unchanged or older ${String(unchanged)}, failed 0`;
}

const WAIT_ERROR =
  /: error: the MongoDB member that serves the read is behind the primary: it did not reach the primary's operation time within sync\.maxReplicationWaitMs \(\d+ ms\)/;

describe('replication lag', () => {
  it('a naive scan misses a late-replicated document; the causal read fails without moving the checkpoint, then copies it', async () => {
    const margin = 500;
    const config = await setUp(
      'lag',
      { lag: {} },
      { safetyMarginMs: margin, overlapMs: 0, maxReplicationWaitMs: 2000 },
    );
    const tB = await primaryClock();
    await insert('lag', ['B', tB]);
    await untilOnLagging('lag', 'B');
    await setReplication(false);
    let naiveCheckpoint: Date | undefined;
    const naive: string[] = [];
    // Same bound, same majority read on the same member, but no causal session.
    const naiveRun = async () => {
      const bound = plus(await primaryClock(), -margin);
      const range: Document = { $lte: bound };
      if (naiveCheckpoint !== undefined) range.$gte = naiveCheckpoint;
      const docs = await db
        .collection('lag')
        .find(
          { updatedAt: range },
          {
            sort: { updatedAt: 1, _id: 1 },
            readPreference: 'secondary',
            readConcern: { level: 'majority' },
          },
        )
        .toArray();
      for (const doc of docs) {
        naive.push(String(doc._id));
        naiveCheckpoint = doc.updatedAt as Date;
      }
    };
    try {
      await insertMajority('lag', 'A', plus(tB, -100));
      await untilPrimaryClock(plus(tB, margin + 50));

      await naiveRun();
      expect(naive).toEqual(['B']);
      expect(naiveCheckpoint).toEqual(tB);

      const started = Date.now();
      const result = await runCli(config);
      expect(Date.now() - started).toBeGreaterThanOrEqual(2000);
      expect(result.code).toBe(1);
      expect(result.out.slice(3)).toEqual([
        expect.stringMatching(new RegExp(`^lag -> lag${WAIT_ERROR.source}`)),
        'A pair failed.',
      ]);
      expect(await ids('lag')).toEqual([]);
      expect(await checkpoint('lag')).toBeUndefined();
    } finally {
      await setReplication(true);
    }
    await untilOnLagging('lag', 'A');

    await naiveRun();
    // Its checkpoint is past A: A is never copied.
    expect(naive).toEqual(['B', 'B']);

    const result = await runCli(config);
    expect(result.code).toBe(0);
    expect(result.out.slice(3)).toEqual([counts('lag -> lag', 2, 2, 0)]);
    expect(await ids('lag')).toEqual(['A', 'B']);
    expect(await checkpoint('lag')).toEqual(tB);
  });

  it('replication that resumes while the pair waits: the same run copies both documents', async () => {
    const config = await setUp(
      'resumed',
      { resumed: {} },
      { safetyMarginMs: 500, overlapMs: 0, maxReplicationWaitMs: 30000 },
    );
    const now = await primaryClock();
    await insert('resumed', ['B', plus(now, -1000)]);
    await untilOnLagging('resumed', 'B');
    await setReplication(false);
    let running: ReturnType<typeof runCli> | undefined;
    try {
      await insertMajority('resumed', 'A', plus(now, -2000));
      running = runCli(config);
      await until('the scan waits on the lagging member', async () => {
        return (await opsOnLagging('resumed')) > 0;
      });
    } finally {
      await setReplication(true);
    }
    const result = await running;
    expect(result.code).toBe(0);
    expect(result.out.slice(3)).toEqual([counts('resumed -> resumed', 2, 2, 0)]);
    expect(await ids('resumed')).toEqual(['A', 'B']);
  });

  it('a stop signal during the wait ends the pair at once: its counts, the stop line, exit 0, nothing left on the member', async () => {
    const limit = 4000;
    const config = await setUp(
      'stop_wait',
      { stop_wait: {} },
      { safetyMarginMs: 500, overlapMs: 0, maxReplicationWaitMs: limit },
    );
    const now = await primaryClock();
    await insert('stop_wait', ['B', plus(now, -1000)]);
    await untilOnLagging('stop_wait', 'B');
    await setReplication(false);
    try {
      await insertMajority('stop_wait', 'A', plus(now, -2000));
      const controller = new AbortController();
      const started = Date.now();
      const running = runCli(config, env, controller.signal);
      await until('the read waits on the lagging member', async () => {
        return (await opsOnLagging('stop_wait')) > 0;
      });
      const aborted = Date.now();
      controller.abort();
      const result = await running;
      expect(Date.now() - aborted).toBeLessThan(1000);
      expect(Date.now() - started).toBeLessThan(limit);
      expect(result.code).toBe(0);
      expect(result.out.slice(3)).toEqual([counts('stop_wait -> stop_wait', 0, 0, 0), STOPPED]);
      await waitForNoBackend(admin, APP);
      expect(await ids('stop_wait')).toEqual([]);
      expect(await checkpoint('stop_wait')).toBeUndefined();
      // While the member is still behind.
      await untilNothingLeft('stop_wait', limit + 1000);
    } finally {
      await setReplication(true);
    }
  });

  it('a failed wait leaves no operation and no cursor on the member while it is still behind', async () => {
    const limit = 1000;
    const config = await setUp(
      'left_over',
      { left_over: {} },
      { safetyMarginMs: 500, overlapMs: 0, maxReplicationWaitMs: limit },
    );
    const now = await primaryClock();
    await insert('left_over', ['B', plus(now, -1000)]);
    await untilOnLagging('left_over', 'B');
    await setReplication(false);
    try {
      await insertMajority('left_over', 'A', plus(now, -2000));
      const result = await runCli(config);
      expect(result.out.slice(3)).toEqual([
        expect.stringMatching(new RegExp(`^left_over -> left_over${WAIT_ERROR.source}`)),
        'A pair failed.',
      ]);
      await untilNothingLeft('left_over', limit + 1000);
    } finally {
      await setReplication(true);
    }
  });

  it("the scan's own limit ends a first reply that does not come, after the small read passed: its message, exit 1, nothing written", async () => {
    const limit = 1500;
    const config = await setUp(
      'scan_limit',
      { scan_limit: {} },
      { safetyMarginMs: 500, overlapMs: 0, maxReplicationWaitMs: limit },
    );
    await insert('scan_limit', ['A', plus(await primaryClock(), -1000)]);
    await untilOnLagging('scan_limit', 'A');
    // The CLI's first find on the member (the small read) passes; the next one,
    // the scan, gets no reply before limit + 1000 ms. Set last: the test's own
    // clients have the same appName.
    await lagging.db('admin').command({
      configureFailPoint: 'failCommand',
      mode: { skip: 1 },
      data: {
        failCommands: ['find'],
        blockConnection: true,
        blockTimeMS: limit + 1000,
        appName: 'mongo-pg-sync',
      },
    });
    let result: Awaited<ReturnType<typeof runCli>>;
    try {
      result = await runCli(config);
    } finally {
      await lagging.db('admin').command({ configureFailPoint: 'failCommand', mode: 'off' });
    }
    expect(result.code).toBe(1);
    expect(result.out.slice(3)).toEqual([
      `scan_limit -> scan_limit: error: scan_limit: no first batch within sync.maxReplicationWaitMs (${String(limit)} ms) although a member had reached the primary's operation time: the scan went to another member that is behind, or its first batch is slow (the source needs an index on { updatedAt: 1, _id: 1 }); nothing was written and the checkpoint stays`,
      'A pair failed.',
    ]);
    expect(await ids('scan_limit')).toEqual([]);
    expect(await checkpoint('scan_limit')).toBeUndefined();
  });

  it('a write on the primary just before the run, on a member that does not know its time yet: the pair waits for the limit, not refused at once', async () => {
    const name = 'fresh_time';
    const limit = 1500;
    await admin.query(`CREATE TABLE ${name} (id text PRIMARY KEY, v text, ${BOOKKEEPING})`);
    const pair: Pair = {
      source: name,
      collection: name,
      cursor: 'updatedAt',
      table: name,
      key: ['id'],
      map: { id: '_id', v: 'v' },
    };
    await insert(name, ['B', plus(await primaryClock(), -1000)]);
    await untilOnLagging(name, 'B');
    // Opens the client's connection to the member, as an earlier pair of the
    // run would. Without the cluster time of the hello, every read over such a
    // connection right after a write was refused at once (code 72).
    await db.collection(name).findOne({}, { readPreference: 'secondary' });
    const client = await connect(pgContainer.getConnectionUri());
    await setReplication(false);
    try {
      // The first write after replication stopped still reached the member's
      // clock in this test (the read then waited even without the cluster
      // time), so the write that counts is a later one.
      await insertMajority(`${name}_first`, 'F', new Date());
      await new Promise((resolve) => setTimeout(resolve, 1000));
      // No pause between this write, the hello and the read.
      await insertMajority(name, 'A', plus(await primaryClock(), -2000));
      const options = {
        batchSize: 1000,
        readPreference: 'secondary',
        secrets: [],
        bounds: await hello(),
        safetyMarginMs: 500,
        overlapMs: 0,
        maxReplicationWaitMs: limit,
      } as SyncOptions;
      const started = Date.now();
      const outcome = await syncPair(client, db, pair, options, new AbortController().signal).then(
        () => 'resolved',
        (err: unknown) => (err as Error).message,
      );
      expect(outcome).toMatch(new RegExp(`^${WAIT_ERROR.source.slice(': error: '.length)}`));
      expect(Date.now() - started).toBeGreaterThanOrEqual(limit);
      expect(await checkpoint(name)).toBeUndefined();
    } finally {
      await setReplication(true);
      await client.end();
    }
  });

  it('an error in the middle of a scan closes its cursor on the member', async () => {
    const name = 'mid_error';
    await admin.query(`CREATE TABLE ${name} (id text PRIMARY KEY, v text, ${BOOKKEEPING})`);
    const pair: Pair = {
      source: name,
      collection: name,
      cursor: 'updatedAt',
      table: name,
      key: ['id'],
      map: { id: '_id', v: 'v' },
    };
    const now = await primaryClock();
    await insert(
      name,
      ...[1, 2, 3, 4, 5, 6].map((n): [string, Date] => [
        `d${String(n)}`,
        plus(now, n * 100 - 2000),
      ]),
    );
    // The second batch (d3, d4) waits for this lock; its backend is then terminated.
    await admin.query(`INSERT INTO ${name} VALUES ('d3', 'old', '2000-01-01', 'old')`);
    const locker = await connect(pgContainer.getConnectionUri());
    await locker.query(`BEGIN; SELECT * FROM ${name} WHERE id = 'd3' FOR UPDATE`);
    const client = await connect(pgContainer.getConnectionUri(), 'sync-mid-error');
    try {
      const options = {
        batchSize: 2,
        readPreference: 'secondary',
        secrets: [],
        bounds: await hello(),
        safetyMarginMs: 500,
        overlapMs: 0,
        maxReplicationWaitMs: 10000,
      } as SyncOptions;
      const running = syncPair(client, db, pair, options, new AbortController().signal).then(
        () => 'resolved',
        (err: unknown) => (err as { code?: string }).code,
      );
      const pid = await waitForLockWait(admin, 'sync-mid-error');
      // The scan is open on the member: four documents are still to be read.
      expect(await leftOnLagging(name)).toBe(1);
      await admin.query('SELECT pg_terminate_backend($1)', [pid]);
      expect(await running).toBe('57P01');
    } finally {
      await locker.query('ROLLBACK');
      await locker.end();
      await client.end().catch(() => undefined);
    }
    expect(await checkpoint(name)).toEqual(plus(now, -1800));
    await untilNothingLeft(name, 3000);
  });

  it('a scan that lasts longer than maxReplicationWaitMs after its first reply succeeds; only the small read before it carries maxTimeMS', async () => {
    const name = 'long_scan';
    await admin.query(`CREATE TABLE ${name} (id text PRIMARY KEY, v text, ${BOOKKEEPING})`);
    const pair: Pair = {
      source: name,
      collection: name,
      cursor: 'updatedAt',
      table: name,
      key: ['id'],
      map: { id: '_id', v: 'v' },
    };
    const now = await primaryClock();
    await insert(
      name,
      ...[1, 2, 3, 4, 5, 6].map((n): [string, Date] => [
        `d${String(n)}`,
        plus(now, n * 100 - 2000),
      ]),
    );
    // The second batch (d3, d4) waits for this lock longer than the limit.
    await admin.query(`INSERT INTO ${name} VALUES ('d3', 'old', '2000-01-01', 'old')`);
    const locker = await connect(pgContainer.getConnectionUri());
    await locker.query(`BEGIN; SELECT * FROM ${name} WHERE id = 'd3' FOR UPDATE`);
    const client = await connect(pgContainer.getConnectionUri(), 'sync-long-scan');
    commands.length = 0;
    const options = {
      batchSize: 2,
      readPreference: 'secondary',
      secrets: [],
      bounds: await hello(),
      safetyMarginMs: 500,
      overlapMs: 0,
      maxReplicationWaitMs: 1000,
    } as SyncOptions;
    try {
      const running = syncPair(client, db, pair, options, new AbortController().signal);
      await waitForLockWait(admin, 'sync-long-scan');
      await new Promise((resolve) => setTimeout(resolve, 1500));
      await locker.query('ROLLBACK');
      expect(await running).toEqual({ read: 6, written: 6, unchanged: 0, failed: 0, skipped: 0 });
    } finally {
      await locker.end();
      await client.end();
    }
    const sent = commands.filter((c) => c.find === name || c.collection === name);
    const finds = sent.filter((c) => c.find === name);
    expect(finds).toHaveLength(2);
    const [wait, scan] = finds as [Document, Document];
    // The small read: the whole collection, _id only, ended by the server at the limit.
    expect(wait).toMatchObject({ filter: {}, projection: { _id: 1 }, maxTimeMS: 1000 });
    expect(scan).toMatchObject({ batchSize: 2 });
    expect(scan.sort).toEqual(
      new Map([
        ['updatedAt', 1],
        ['_id', 1],
      ]),
    );
    // Both in one session, both after T, with the cluster time of the same hello.
    // The driver advances the session's operation time with the small read's
    // reply, so the scan may ask for a later time than T.
    expect(scan.lsid).toEqual(wait.lsid);
    expect(wait.readConcern).toEqual({
      level: 'majority',
      afterClusterTime: options.bounds.operationTime,
    });
    expect(scan.readConcern).toMatchObject({ level: 'majority' });
    expect(
      (scan.readConcern as { afterClusterTime: Timestamp }).afterClusterTime.greaterThanOrEqual(
        options.bounds.operationTime,
      ),
    ).toBe(true);
    for (const find of finds) {
      expect(
        (find.$clusterTime as ClusterTime).clusterTime.greaterThanOrEqual(
          options.bounds.clusterTime.clusterTime,
        ),
      ).toBe(true);
    }
    expect(sent.filter((c) => c.getMore !== undefined).length).toBeGreaterThanOrEqual(2);
    expect(sent.filter((c) => c !== wait && 'maxTimeMS' in c)).toEqual([]);
  });
});

describe('upper bound and overlap', () => {
  it('a document dated ahead of the primary clock waits until the bound passes it, and does not hold back later writes', async () => {
    const config = await setUp(
      'ahead',
      { ahead: {} },
      { safetyMarginMs: 500, overlapMs: 0, maxReplicationWaitMs: 10000 },
    );
    const now = await primaryClock();
    await insert('ahead', ['E', plus(now, -1000)], ['F', plus(now, 6000)]);
    let result = await runCli(config);
    expect(result.out.slice(3)).toEqual([counts('ahead -> ahead', 1, 1, 0)]);
    expect(await ids('ahead')).toEqual(['E']);
    expect(await checkpoint('ahead')).toEqual(plus(now, -1000));

    // Written after F, dated before it.
    await insert('ahead', ['G', plus(now, 1000)]);
    await untilPrimaryClock(plus(now, 1000 + 500 + 50));
    result = await runCli(config);
    expect(result.out.slice(3)).toEqual([counts('ahead -> ahead', 2, 1, 1)]);
    expect(await ids('ahead')).toEqual(['E', 'G']);
    expect(await checkpoint('ahead')).toEqual(plus(now, 1000));

    await untilPrimaryClock(plus(now, 6000 + 500 + 50));
    result = await runCli(config);
    expect(result.code).toBe(0);
    expect(result.out.slice(3)).toEqual([counts('ahead -> ahead', 2, 1, 1)]);
    expect(await ids('ahead')).toEqual(['E', 'F', 'G']);
    expect(await checkpoint('ahead')).toEqual(plus(now, 6000));
  });

  it('a late document below the checkpoint is copied inside the overlap, not outside; unchanged rows are not rewritten', async () => {
    const config = await setUp(
      'overlap',
      { overlap: {} },
      { safetyMarginMs: 500, overlapMs: 2000, maxReplicationWaitMs: 10000 },
    );
    const now = await primaryClock();
    await insert('overlap', ['X1', plus(now, -6000)], ['X2', plus(now, -1000)]);
    let result = await runCli(config);
    expect(result.out.slice(3)).toEqual([counts('overlap -> overlap', 2, 2, 0)]);
    const before = (await admin.query('SELECT id, xmin::text FROM overlap ORDER BY id')).rows;

    // The window starts at checkpoint - 2000 = now - 3000.
    await insert('overlap', ['L_in', plus(now, -2500)], ['L_out', plus(now, -4000)]);
    result = await runCli(config);
    expect(result.code).toBe(0);
    expect(result.out.slice(3)).toEqual([counts('overlap -> overlap', 2, 1, 1)]);
    expect(await ids('overlap')).toEqual(['L_in', 'X1', 'X2']);
    expect(
      (await admin.query("SELECT id, xmin::text FROM overlap WHERE id <> 'L_in' ORDER BY id")).rows,
    ).toEqual(before);
    expect(await checkpoint('overlap')).toEqual(plus(now, -1000));
  });

  it("a source's own safetyMarginMs and overlapMs replace the global ones", async () => {
    const config = await setUp(
      'per_source',
      { ps_own: { safetyMarginMs: 1000, overlapMs: 10000 }, ps_glob: {} },
      { safetyMarginMs: 20000, overlapMs: 0, maxReplicationWaitMs: 10000 },
    );
    const now = await primaryClock();
    for (const source of ['ps_own', 'ps_glob']) {
      await insert(source, ['O', plus(now, -40000)], ['R', plus(now, -5000)]);
    }
    let result = await runCli(config);
    expect(result.out.slice(3)).toEqual([
      counts('ps_own -> ps_own', 2, 2, 0),
      counts('ps_glob -> ps_glob', 1, 1, 0),
    ]);
    // Each 3 s below its checkpoint.
    await insert('ps_own', ['L', plus(now, -8000)]);
    await insert('ps_glob', ['L', plus(now, -43000)]);
    result = await runCli(config);
    expect(result.code).toBe(0);
    expect(result.out.slice(3)).toEqual([
      counts('ps_own -> ps_own', 2, 1, 1),
      counts('ps_glob -> ps_glob', 1, 0, 1),
    ]);
    expect(await ids('ps_own')).toEqual(['L', 'O', 'R']);
    expect(await ids('ps_glob')).toEqual(['O']);
  });

  it('one bound for the whole run: a later group does not read a document that passed the bound after the run began', async () => {
    const config = await setUp(
      'one_bound',
      { ob_1: {}, ob_2: {} },
      { safetyMarginMs: 500, overlapMs: 0, maxReplicationWaitMs: 10000 },
      [['ob_1'], ['ob_2']],
    );
    const now = await primaryClock();
    await insert('ob_1', ['a', plus(now, -2000)]);
    await insert('ob_2', ['e', plus(now, -2000)]);
    await admin.query(`INSERT INTO ob_1 VALUES ('a', 'old', '2000-01-01', 'old')`);
    const locker = await connect(pgContainer.getConnectionUri());
    await locker.query("BEGIN; SELECT * FROM ob_1 WHERE id = 'a' FOR UPDATE");
    let running: ReturnType<typeof runCli> | undefined;
    let late: Date | undefined;
    try {
      running = runCli(config);
      await waitForUpsertLockWait(admin, 'ob_1');
      // After the run's hello, so above its bound; below the bound of a hello taken now.
      late = await primaryClock();
      await insert('ob_2', ['late', late]);
      await untilPrimaryClock(plus(late, 500 + 50));
    } finally {
      await locker.query('ROLLBACK');
      await locker.end();
    }
    let result = await running;
    expect(result.code).toBe(0);
    expect(result.out.slice(3)).toEqual([
      counts('ob_1 -> ob_1', 1, 1, 0),
      counts('ob_2 -> ob_2', 1, 1, 0),
    ]);
    expect(await ids('ob_2')).toEqual(['e']);
    expect(await checkpoint('ob_2')).toEqual(plus(now, -2000));

    result = await runCli(config);
    expect(result.out.slice(4)).toEqual([counts('ob_2 -> ob_2', 2, 1, 1)]);
    expect(await checkpoint('ob_2')).toEqual(late);
  });
});

describe('the server must be the primary of a replica set', () => {
  it('a direct connection to a secondary ends the run before any pair; a stop signal wins over the message', async () => {
    const config = await setUp(
      'direct_secondary',
      { direct_secondary: {} },
      { safetyMarginMs: 500, overlapMs: 0 },
    );
    await insert('direct_secondary', ['x', plus(await primaryClock(), -2000)]);
    const host = `127.0.0.1:${String(rs.members[1])}`;
    const direct = {
      ...env,
      MONGO_URI: `mongodb://${host}/${MONGO_DATABASE}?directConnection=true`,
    };
    const result = await runCli(config, direct);
    expect(result).toEqual({
      code: 1,
      err: [],
      out: [
        `Config: ${config}`,
        'Offline checks: ok',
        'PostgreSQL checks: ok',
        `MongoDB: ${host} (from MONGO_URI) is not the primary of the replica set (isWritablePrimary is false); connect to the replica set (replicaSet=...), not directly to one secondary`,
      ],
    });
    expect(await ids('direct_secondary')).toEqual([]);
    expect(await checkpoint('direct_secondary')).toBeUndefined();

    const controller = new AbortController();
    controller.abort();
    const stopped = await runCli(config, direct, controller.signal);
    expect(stopped.code).toBe(0);
    expect(stopped.out.slice(3)).toEqual([STOPPED]);
  });

  it('a standalone server ends the run before any pair', async () => {
    const config = await setUp('standalone', { standalone: {} }, {});
    const host = `127.0.0.1:${String(rs.standalonePort)}`;
    const result = await runCli(config, {
      ...env,
      MONGO_URI: `mongodb://${host}/${MONGO_DATABASE}?directConnection=true`,
    });
    expect(result.code).toBe(1);
    expect(result.out.slice(3)).toEqual([
      `MongoDB: ${host} (from MONGO_URI) is a standalone server; mongo-pg-sync needs a replica set, whose primary gives the clock and the operation time of each run`,
    ]);
    expect(await checkpoint('standalone')).toBeUndefined();
  });
});

function runArgs(args: string[], runEnv = env, signal?: AbortSignal) {
  const out: string[] = [];
  const err: string[] = [];
  return main(args, runEnv, { out: (l) => out.push(l), err: (l) => err.push(l) }, signal).then(
    (code) => ({ code, out, err }),
  );
}

async function addRecord(table: string, id: string, cursor: Date): Promise<void> {
  await admin.query(
    `INSERT INTO mongo_pg_sync.failed_documents (source, target_table, document_id, cursor_value, error)
     VALUES ($1, $1, $2, $3, 'recorded earlier')`,
    [table, id, cursor],
  );
}

async function recordIds(table: string): Promise<string[]> {
  const { rows } = await admin.query<{ document_id: string }>(
    `SELECT document_id FROM mongo_pg_sync.failed_documents
      WHERE source = $1 AND target_table = $1 ORDER BY document_id`,
    [table],
  );
  return rows.map((r) => r.document_id);
}

describe('run --retry-failed and replication lag', () => {
  it('(a) the document of a record is only on the primary yet: the lookup waits for the lagging member, fails, and keeps the record', async () => {
    const name = 'retry_lag';
    const config = await setUp(
      name,
      { [name]: {} },
      { safetyMarginMs: 500, overlapMs: 0, maxReplicationWaitMs: 1500 },
    );
    const now = await primaryClock();
    await insert(name, ['B', plus(now, -1000)]);
    await untilOnLagging(name, 'B');
    await setReplication(false);
    try {
      // As recorded by a run that read from the primary.
      await insertMajority(name, 'D', plus(now, -500));
      await addRecord(name, '"D"', plus(now, -500));
      const result = await runArgs(['run', '--config', config, '--retry-failed']);
      expect(result.code).toBe(1);
      expect(result.out.slice(3)).toEqual([
        expect.stringMatching(new RegExp(`^${name} -> ${name}${WAIT_ERROR.source}`)),
        'A pair failed.',
      ]);
      expect(await recordIds(name)).toEqual(['"D"']);
    } finally {
      await setReplication(true);
    }
  });

  it('(b) each page of records gets a hello after it was read: a document and its record written while an earlier page ran are waited for, not removed', async () => {
    const name = 'retry_page';
    const config = await setUp(
      name,
      { [name]: {} },
      { batchSize: 1, safetyMarginMs: 500, overlapMs: 0, maxReplicationWaitMs: 1500 },
    );
    const now = await primaryClock();
    await insert(name, ['A', plus(now, -1000)]);
    await untilOnLagging(name, 'A');
    await admin.query(`INSERT INTO ${name} VALUES ('A', 'old', '2000-01-01', $1)`, [name]);
    await addRecord(name, '"A"', plus(now, -1000));
    const locker = await connect(pgContainer.getConnectionUri());
    await locker.query(`BEGIN; SELECT * FROM ${name} WHERE id = 'A' FOR UPDATE`);
    let running: ReturnType<typeof runArgs> | undefined;
    let result: Awaited<ReturnType<typeof runArgs>>;
    try {
      try {
        running = runArgs(['run', '--config', config, '--retry-failed']);
        await waitForLockWait(admin, APP);
        await setReplication(false);
        // D's document_id sorts after A's: it is on the second page.
        await insertMajority(name, 'D', plus(now, -500));
        await addRecord(name, '"D"', plus(now, -500));
      } finally {
        await locker.query('ROLLBACK');
        await locker.end();
      }
      result = await running;
    } finally {
      await setReplication(true);
    }
    expect(result.code).toBe(1);
    expect(result.out.slice(3)).toEqual([
      expect.stringMatching(new RegExp(`^${name} -> ${name}${WAIT_ERROR.source}`)),
      'A pair failed.',
    ]);
    expect(await recordIds(name)).toEqual(['"D"']);
    expect((await admin.query(`SELECT id, v FROM ${name}`)).rows).toEqual([{ id: 'A', v: 'A' }]);
  });
});

describe('reconcile and replication lag', () => {
  it('a document inserted and synced between the PostgreSQL snapshot and the counts gives no alarm', async () => {
    const name = 'rec_snap';
    const config = await setUp(
      name,
      { [name]: {} },
      { safetyMarginMs: 500, overlapMs: 0, maxReplicationWaitMs: 60000 },
    );
    const now = await primaryClock();
    await insert(name, ['A', plus(now, -3000)]);
    expect((await runCli(config)).code).toBe(0);
    const primaryConfig = join(configDir, `${name}-primary.json`);
    const parsed = JSON.parse(readFileSync(config, 'utf8')) as { mongo: Record<string, unknown> };
    parsed.mongo.readPreference = 'primary';
    writeFileSync(primaryConfig, JSON.stringify(parsed));
    await setReplication(false);
    let running: ReturnType<typeof runArgs> | undefined;
    try {
      // Puts the lagging member behind the T of reconcile's hello.
      await insertMajority(`${name}_other`, 'x', now);
      running = runArgs(['reconcile', '--config', config]);
      await until('reconcile waits on the lagging member', async () => {
        return (await opsOnLagging(name)) > 0;
      });
      await insertMajority(name, 'N', plus(now, -2000));
      const synced = await runArgs(['run', '--config', primaryConfig]);
      expect(synced.out.slice(3)).toEqual([counts(`${name} -> ${name}`, 2, 1, 1)]);
    } finally {
      await setReplication(true);
    }
    const result = await running;
    expect(result.code).toBe(0);
    expect(result.out.slice(3, 4)).toEqual([
      expect.stringMatching(
        new RegExp(
          `^${name} -> ${name}: consistent \\(rows 1 <= documents [12]; below the next scan's start: rows 0 \\+ failure records 0 >= due 0;`,
        ),
      ),
    ]);
  });
});

describe('run --watch and the primary', () => {
  it("the first cycle's hello failing ends the watch with 1", async () => {
    const config = await setUp('watch_hello', { watch_hello: {} }, { intervalMs: 300 });
    const host = `127.0.0.1:${String(rs.members[1])}`;
    const result = await runArgs(['run', '--config', config, '--watch'], {
      ...env,
      MONGO_URI: `mongodb://${host}/${MONGO_DATABASE}?directConnection=true`,
    });
    expect(result.code).toBe(1);
    expect(result.out.slice(3)).toEqual([
      `Cycle 1: MongoDB: ${host} (from MONGO_URI) is not the primary of the replica set (isWritablePrimary is false); connect to the replica set (replicaSet=...), not directly to one secondary`,
    ]);
  });
});
