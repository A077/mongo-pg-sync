import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import type { StartedMongoDBContainer } from '@testcontainers/mongodb';
import type { StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import { MongoClient, type Db } from 'mongodb';
import type { Client } from 'pg';
import { main } from '../../src/cli';
import { MONGO_CLIENT_OPTIONS } from '../../src/mongo';
import { ensureControlTables } from '../../src/sync';
import { MONGO_DATABASE, mongoUri, startMongo } from './mongo';
import {
  PG_DATABASE,
  backendCount,
  connect,
  startPostgres,
  until,
  waitForNoBackend,
  waitForUpsertLockWait,
} from './pg';

const BOOKKEEPING = '_sync_version timestamptz NOT NULL, _sync_source text NOT NULL';
const APP = 'mongo-pg-sync';

let pgContainer: StartedPostgreSqlContainer;
let mongoContainer: StartedMongoDBContainer;
let admin: Client;
let mongo: MongoClient;
let db: Db;
let env: NodeJS.ProcessEnv;
let configDir: string;

beforeAll(async () => {
  [pgContainer, mongoContainer] = await Promise.all([startPostgres(), startMongo()]);
  admin = await connect(pgContainer.getConnectionUri());
  mongo = new MongoClient(mongoUri(mongoContainer), MONGO_CLIENT_OPTIONS);
  await mongo.connect();
  db = mongo.db(MONGO_DATABASE);
  env = { PG_URI: pgContainer.getConnectionUri(), MONGO_URI: mongoUri(mongoContainer) };
  configDir = mkdtempSync(join(tmpdir(), 'mongo-pg-sync-parallel-'));
  await ensureControlTables(admin);
});

afterAll(async () => {
  await admin.end();
  await mongo.close();
  await Promise.all([pgContainer.stop(), mongoContainer.stop()]);
  rmSync(configDir, { recursive: true, force: true });
});

function at(seconds: number): Date {
  return new Date(Date.UTC(2024, 0, 1, 0, 0, seconds, 123));
}

async function rows(sql: string, params: unknown[] = []): Promise<Record<string, unknown>[]> {
  return (await admin.query<Record<string, unknown>>(sql, params)).rows;
}

async function checkpoint(source: string, table = source): Promise<Date | undefined> {
  const found = await rows(
    'SELECT cursor_value FROM mongo_pg_sync.checkpoints WHERE source = $1 AND target_table = $2',
    [source, table],
  );
  return found[0]?.cursor_value as Date | undefined;
}

/**
 * Writes a config in which each source (collection of the same name) feeds the
 * table `tables[source]` through { id: _id, v: v }; creates the tables.
 */
async function setUp(
  name: string,
  tables: Record<string, string>,
  syncOrder: string[][],
  batchSize = 1000,
): Promise<string> {
  const config = {
    mongo: {
      uriEnv: 'MONGO_URI',
      readPreference: 'primary',
      sources: Object.fromEntries(
        Object.keys(tables).map((s) => [s, { collection: s, cursor: 'updatedAt' }]),
      ),
    },
    postgres: {
      uriEnv: 'PG_URI',
      tables: Object.fromEntries(
        [...new Set(Object.values(tables))].map((t) => [
          t,
          {
            key: ['id'],
            from: Object.keys(tables)
              .filter((s) => tables[s] === t)
              .map((source) => ({ source, map: { id: '_id', v: 'v' } })),
          },
        ]),
      ),
    },
    syncOrder,
    sync: { batchSize },
  };
  for (const table of new Set(Object.values(tables))) {
    await admin.query(`CREATE TABLE ${table} (id text PRIMARY KEY, v text, ${BOOKKEEPING})`);
  }
  const path = join(configDir, `${name}.json`);
  writeFileSync(path, JSON.stringify(config));
  return path;
}

async function insert(source: string, ...ids: [string, number][]): Promise<void> {
  await db
    .collection<{ _id: string }>(source)
    .insertMany(ids.map(([id, seconds]) => ({ _id: id, v: 'new', updatedAt: at(seconds) })));
}

/** Locks the row `id` of `table` (inserted with an old version) until the returned function runs. */
async function lockRow(table: string, id: string): Promise<() => Promise<void>> {
  await admin.query(`INSERT INTO ${table} VALUES ($1, 'old', '2000-01-01', 'old')`, [id]);
  const locker = await connect(pgContainer.getConnectionUri());
  await locker.query('BEGIN');
  await locker.query(`SELECT * FROM ${table} WHERE id = $1 FOR UPDATE`, [id]);
  let released = false;
  return async () => {
    if (released) return;
    released = true;
    await locker.query('ROLLBACK');
    await locker.end();
  };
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

describe('pairs of a group run in parallel', () => {
  it('a blocked pair does not hold the other pair of its group; the next group waits for both', async () => {
    const config = await setUp('parallel', { par_a: 'par_a', par_b: 'par_b', par_c: 'par_c' }, [
      ['par_a', 'par_b'],
      ['par_c'],
    ]);
    await insert('par_a', ['a1', 1]);
    await insert('par_b', ['b1', 1], ['b2', 2]);
    await insert('par_c', ['c1', 1]);
    // par_a comes first in its group.
    const release = await lockRow('par_a', 'a1');
    let running: ReturnType<typeof runCli> | undefined;
    try {
      running = runCli(config);
      await waitForUpsertLockWait(admin, 'par_a');
      await until('par_b completes while par_a waits', async () => {
        return (await checkpoint('par_b')) !== undefined;
      });
      expect(await rows('SELECT id FROM par_b ORDER BY id')).toEqual([{ id: 'b1' }, { id: 'b2' }]);
      // The next group has not started: no row, no checkpoint, no connection of its own.
      expect(await rows('SELECT id FROM par_c')).toEqual([]);
      expect(await checkpoint('par_c')).toBeUndefined();
      // The validation connection and the waiting pair; par_b closed its own.
      expect(await backendCount(admin, APP)).toBe(2);
    } finally {
      await release();
    }
    const result = await running;
    expect(result).toEqual({
      code: 0,
      err: [],
      out: [
        `Config: ${config}`,
        'Offline checks: ok',
        'PostgreSQL checks: ok',
        'par_a -> par_a: read 1, written 1, unchanged or older 0, failed 0',
        'par_b -> par_b: read 2, written 2, unchanged or older 0, failed 0',
        'par_c -> par_c: read 1, written 1, unchanged or older 0, failed 0',
      ],
    });
    expect(await rows("SELECT v FROM par_a WHERE id = 'a1'")).toEqual([{ v: 'new' }]);
    expect(await checkpoint('par_c')).toEqual(at(1));
  });
});

describe('a failing pair', () => {
  it('a terminated backend fails its pair only; the group finishes, the next group does not start', async () => {
    const config = await setUp(
      'terminate',
      { term_a: 'term_a', term_b: 'term_b', term_c: 'term_c' },
      [['term_a', 'term_b'], ['term_c']],
    );
    await insert('term_a', ['a1', 1]);
    await insert('term_b', ['b1', 1]);
    await insert('term_c', ['c1', 1]);
    const releaseA = await lockRow('term_a', 'a1');
    const releaseB = await lockRow('term_b', 'b1');
    let running: ReturnType<typeof runCli> | undefined;
    try {
      running = runCli(config);
      const pidA = await waitForUpsertLockWait(admin, 'term_a');
      const pidB = await waitForUpsertLockWait(admin, 'term_b');
      // term_a fails while term_b is inside its batch transaction.
      await admin.query('SELECT pg_terminate_backend($1)', [pidA]);
      await until('the backend of term_a is gone', async () => {
        return (await rows('SELECT 1 FROM pg_stat_activity WHERE pid = $1', [pidA])).length === 0;
      });
      expect(await rows('SELECT 1 FROM pg_stat_activity WHERE pid = $1', [pidB])).toHaveLength(1);
      await releaseB();
    } finally {
      await releaseA();
      await releaseB();
    }
    const result = await running;
    expect(result.code).toBe(1);
    expect(result.out.slice(3)).toEqual([
      expect.stringMatching(/^term_a -> term_a: error: \S/),
      'term_b -> term_b: read 1, written 1, unchanged or older 0, failed 0',
      'A pair failed; later groups did not run.',
    ]);
    expect(await rows('SELECT id, v FROM term_a')).toEqual([{ id: 'a1', v: 'old' }]);
    expect(await checkpoint('term_a')).toBeUndefined();
    expect(await rows('SELECT id, v FROM term_b')).toEqual([{ id: 'b1', v: 'new' }]);
    expect(await rows('SELECT id FROM term_c')).toEqual([]);
    expect(await checkpoint('term_c')).toBeUndefined();
    await waitForNoBackend(admin, APP);
  });

  it('a pair whose connection cannot be opened fails; the other pair of its group completes', async () => {
    const config = await setUp('connect', { con_a: 'con_a', con_b: 'con_b', con_c: 'con_c' }, [
      ['con_a', 'con_b'],
      ['con_c'],
    ]);
    await insert('con_a', ['a1', 1]);
    await insert('con_b', ['b1', 1]);
    await insert('con_c', ['c1', 1]);
    // Superusers are exempt from CONNECTION LIMIT. With the validation
    // connection open, one of the two pairs of the first group is refused.
    const password = 'Limited-pw-61';
    await admin.query(`
      CREATE ROLE limited LOGIN PASSWORD '${password}' CONNECTION LIMIT 2;
      GRANT CREATE ON DATABASE ${PG_DATABASE} TO limited;
      GRANT USAGE, CREATE ON SCHEMA mongo_pg_sync TO limited;
      GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA mongo_pg_sync TO limited;
      GRANT SELECT, INSERT, UPDATE ON con_a, con_b, con_c TO limited;
    `);
    const uri = new URL(pgContainer.getConnectionUri());
    uri.username = 'limited';
    uri.password = password;
    await until('no backend of role limited is left', async () => {
      return (await rows("SELECT 1 FROM pg_stat_activity WHERE usename = 'limited'")).length === 0;
    });
    const result = await runCli(config, { ...env, PG_URI: uri.href });
    expect(result.code).toBe(1);
    const lines = result.out.slice(3);
    const refused = lines.filter((l) => /^con_[ab] -> con_[ab]: error: /.test(l));
    expect(refused).toHaveLength(1);
    expect(refused[0]).toMatch(
      /^(con_a -> con_a|con_b -> con_b): error: cannot connect to PostgreSQL at .* \(from PG_URI\): too many connections for role "limited"$/,
    );
    const other = refused[0]?.startsWith('con_a') === true ? 'con_b' : 'con_a';
    expect(lines).toContain(
      `${other} -> ${other}: read 1, written 1, unchanged or older 0, failed 0`,
    );
    expect(lines).toHaveLength(3);
    expect(lines[2]).toBe('A pair failed; later groups did not run.');
    expect(result.out.join('\n')).not.toContain(password);
    expect(await rows('SELECT id FROM con_c')).toEqual([]);
    await waitForNoBackend(admin, APP);
  });
});

describe('two pairs writing the same keys', () => {
  it('lock rows in the same order: no deadlock, every row holds the highest version', async () => {
    const config = await setUp('same_keys', { sk_1: 'shared', sk_2: 'shared' }, [['sk_1', 'sk_2']]);
    const keys = Array.from({ length: 50 }, (_, i) => `k${String(i).padStart(2, '0')}`);
    // Each key has a different version in each source; the newer one alternates.
    const version = (source: number, i: number) => (i % 2 === source ? 100 + i : i);
    for (const source of [0, 1]) {
      await db.collection<{ _id: string }>(`sk_${String(source + 1)}`).insertMany(
        keys.map((id, i) => ({
          _id: id,
          v: `from sk_${String(source + 1)}`,
          updatedAt: at(version(source, i)),
        })),
      );
    }
    const release = await lockRow('shared', 'k00');
    let running: ReturnType<typeof runCli> | undefined;
    try {
      running = runCli(config);
      await until('both pairs wait for the lock on the first key', async () => {
        const waiting = await rows(
          `SELECT 1 FROM pg_stat_activity
            WHERE application_name = $1 AND wait_event_type = 'Lock' AND state = 'active'`,
          [APP],
        );
        return waiting.length === 2;
      });
    } finally {
      await release();
    }
    const result = await running;
    expect(result.err).toEqual([]);
    expect(result.out.slice(3)).toEqual([
      expect.stringMatching(
        /^sk_1 -> shared: read 50, written \d+, unchanged or older \d+, failed 0$/,
      ),
      expect.stringMatching(
        /^sk_2 -> shared: read 50, written \d+, unchanged or older \d+, failed 0$/,
      ),
    ]);
    expect(result.code).toBe(0);
    expect(await rows('SELECT id, v, _sync_version, _sync_source FROM shared ORDER BY id')).toEqual(
      keys.map((id, i) => {
        const winner = i % 2 === 0 ? 'sk_1' : 'sk_2';
        return { id, v: `from ${winner}`, _sync_version: at(100 + i), _sync_source: winner };
      }),
    );
  });
});

describe('abort', () => {
  it('every running pair commits its batch in progress and stops; exit 0', async () => {
    const config = await setUp('abort', { ab_a: 'ab_a', ab_b: 'ab_b' }, [['ab_a', 'ab_b']], 2);
    for (const source of ['ab_a', 'ab_b']) {
      await insert(source, ['x1', 1], ['x2', 2], ['x3', 3], ['x4', 4]);
    }
    const releaseA = await lockRow('ab_a', 'x2');
    const releaseB = await lockRow('ab_b', 'x2');
    const controller = new AbortController();
    let running: ReturnType<typeof runCli> | undefined;
    try {
      running = runCli(config, env, controller.signal);
      await waitForUpsertLockWait(admin, 'ab_a');
      await waitForUpsertLockWait(admin, 'ab_b');
      // The validation connection and one per pair of the group.
      expect(await backendCount(admin, APP)).toBe(3);
      controller.abort();
    } finally {
      await releaseA();
      await releaseB();
    }
    const result = await running;
    expect(result.code).toBe(0);
    expect(result.out.slice(3)).toEqual([
      'ab_a -> ab_a: read 2, written 2, unchanged or older 0, failed 0',
      'ab_b -> ab_b: read 2, written 2, unchanged or older 0, failed 0',
      'Stopped by a signal; the remaining pairs did not run.',
    ]);
    for (const table of ['ab_a', 'ab_b']) {
      expect(await rows(`SELECT id, v FROM ${table} ORDER BY id`)).toEqual([
        { id: 'x1', v: 'new' },
        { id: 'x2', v: 'new' },
      ]);
      expect(await checkpoint(table)).toEqual(at(2));
    }
    await waitForNoBackend(admin, APP);
  });
});
