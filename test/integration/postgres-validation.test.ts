import type { StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import type { Client } from 'pg';
import { validatePostgres } from '../../src/postgres';
import { formatPath } from '../../src/problem';
import type { ResolvedTable } from '../../src/validate-offline';
import { connect, startPostgres } from './pg';

let container: StartedPostgreSqlContainer;
let admin: Client;

beforeAll(async () => {
  container = await startPostgres();
  admin = await connect(container.getConnectionUri());
});

afterAll(async () => {
  await admin.end();
  await container.stop();
});

/** A table as offline validation would hand it over: entry i writes columns[i] through a map. */
function table(name: string, key: string[], ...columns: string[][]): ResolvedTable {
  return {
    name,
    key,
    entries: columns.map((cols, index) => ({
      columns: cols,
      columnPath: (column) =>
        formatPath(['postgres', 'tables', name, 'from', index, 'map', column]),
      label: `from[${String(index)}] (source "s${String(index)}")`,
    })),
  };
}

async function problems(...tables: ResolvedTable[]): Promise<string[]> {
  return (await validatePostgres(admin, tables)).map((p) => `${p.path}: ${p.message}`);
}

const BOOKKEEPING = '_sync_version timestamptz NOT NULL, _sync_source text NOT NULL';

describe('tables and columns', () => {
  beforeAll(async () => {
    await admin.query(`
      CREATE TABLE customers (id text PRIMARY KEY, country text, ${BOOKKEEPING});
      CREATE SCHEMA sales;
      CREATE TABLE sales.orders (id text PRIMARY KEY, ${BOOKKEEPING});
      CREATE TABLE "Actions" ("Id" text PRIMARY KEY, ${BOOKKEEPING});
      CREATE VIEW customer_view AS SELECT * FROM customers;
      CREATE SCHEMA reports;
      CREATE TABLE reports.daily (id text PRIMARY KEY, ${BOOKKEEPING});
    `);
  });

  it('accepts a correct table', async () => {
    expect(await problems(table('customers', ['id'], ['id', 'country']))).toEqual([]);
  });

  it('reports a missing unqualified table with the search_path schemas it looked in', async () => {
    expect(await problems(table('orders', ['id'], ['id']))).toEqual([
      'postgres.tables.orders: table "orders" does not exist in the schemas of search_path ("public")',
    ]);
  });

  it('resolves "schema.table" and reports a missing one with its schema', async () => {
    expect(
      await problems(table('sales.orders', ['id'], ['id']), table('sales.refunds', ['id'], ['id'])),
    ).toEqual([
      'postgres.tables["sales.refunds"]: table "refunds" does not exist in schema "sales"',
    ]);
  });

  it('resolves an unqualified name through search_path, like PostgreSQL does', async () => {
    const before = await problems(table('daily', ['id'], ['id']));
    await admin.query('SET search_path TO reports, public');
    try {
      expect(before).toEqual([
        'postgres.tables.daily: table "daily" does not exist in the schemas of search_path ("public")',
      ]);
      expect(await problems(table('daily', ['id'], ['id']))).toEqual([]);
    } finally {
      await admin.query('RESET search_path');
    }
  });

  it('treats table and column names as case-sensitive, as written', async () => {
    expect(await problems(table('Actions', ['Id'], ['Id']))).toEqual([]);
    expect(await problems(table('actions', ['Id'], ['Id']))).toEqual([
      'postgres.tables.actions: table "actions" does not exist in the schemas of search_path ("public")',
    ]);
    expect(await problems(table('Actions', ['id'], ['id']))).toEqual([
      'postgres.tables.Actions.from[0].map.id: from[0] (source "s0") writes column "id", which does not exist in table "Actions"',
      'postgres.tables.Actions: column "Id" is NOT NULL without a default, identity or generated value, and nothing in the config writes it',
    ]);
  });

  it('reports a view or an index instead of a table', async () => {
    expect(
      await problems(
        table('customer_view', ['id'], ['id']),
        table('customers_pkey', ['id'], ['id']),
      ),
    ).toEqual([
      'postgres.tables.customer_view: "customer_view" is a view, not a table',
      'postgres.tables.customers_pkey: "customers_pkey" is an index, not a table',
    ]);
  });

  it('reports every missing mapped or converter column at its config path', async () => {
    const t = table('customers', ['id'], ['id', 'country', 'city'], ['id', 'zip']);
    const entry = t.entries[1];
    if (entry === undefined) throw new Error('fixture');
    entry.columnPath = () => 'postgres.tables.customers.from[1].convert.name';
    expect(await problems(t)).toEqual([
      'postgres.tables.customers.from[0].map.city: from[0] (source "s0") writes column "city", which does not exist in table "customers"',
      'postgres.tables.customers.from[1].convert.name: from[1] (source "s1") writes column "zip", which does not exist in table "customers"',
    ]);
  });
});

describe('bookkeeping columns', () => {
  beforeAll(async () => {
    await admin.query(`
      CREATE TABLE bk_missing (id text PRIMARY KEY);
      CREATE TABLE bk_types (id text PRIMARY KEY, _sync_version timestamp NOT NULL, _sync_source varchar NOT NULL);
      CREATE TABLE bk_nullable (id text PRIMARY KEY, _sync_version timestamptz, _sync_source text);
      CREATE TABLE bk_precision (id text PRIMARY KEY, _sync_version timestamptz(0) NOT NULL, _sync_source text NOT NULL);
      CREATE TABLE bk_precision3 (id text PRIMARY KEY, _sync_version timestamptz(3) NOT NULL, _sync_source text NOT NULL);
    `);
  });

  it('reports both missing columns', async () => {
    expect(await problems(table('bk_missing', ['id'], ['id']))).toEqual([
      'postgres.tables.bk_missing: bookkeeping column "_sync_version" is missing; add "_sync_version timestamptz not null"',
      'postgres.tables.bk_missing: bookkeeping column "_sync_source" is missing; add "_sync_source text not null"',
    ]);
  });

  it('reports wrong types', async () => {
    expect(await problems(table('bk_types', ['id'], ['id']))).toEqual([
      'postgres.tables.bk_types: bookkeeping column "_sync_version" has type timestamp without time zone; expected timestamptz (timestamp with time zone)',
      'postgres.tables.bk_types: bookkeeping column "_sync_source" has type character varying; expected text',
    ]);
  });

  it('reports nullable columns', async () => {
    expect(await problems(table('bk_nullable', ['id'], ['id']))).toEqual([
      'postgres.tables.bk_nullable: bookkeeping column "_sync_version" allows NULL; declare it NOT NULL',
      'postgres.tables.bk_nullable: bookkeeping column "_sync_source" allows NULL; declare it NOT NULL',
    ]);
  });

  it('reports a timestamp precision that drops milliseconds, and accepts precision 3', async () => {
    expect(
      await problems(table('bk_precision', ['id'], ['id']), table('bk_precision3', ['id'], ['id'])),
    ).toEqual([
      'postgres.tables.bk_precision: bookkeeping column "_sync_version" has type timestamp(0) with time zone, which drops the milliseconds of the cursor value; use timestamptz without a precision',
    ]);
  });
});

describe('NOT NULL columns that nothing fills', () => {
  beforeAll(async () => {
    await admin.query(`
      CREATE TABLE nn (
        id text PRIMARY KEY,
        amount numeric NOT NULL,
        note text NOT NULL,
        created timestamptz NOT NULL DEFAULT now(),
        seq bigint GENERATED ALWAYS AS IDENTITY,
        doubled numeric GENERATED ALWAYS AS (amount * 2) STORED,
        optional text,
        ${BOOKKEEPING}
      );
    `);
  });

  it('reports a column no entry writes, and one that only some entries write', async () => {
    expect(await problems(table('nn', ['id'], ['id', 'amount'], ['id']))).toEqual([
      'postgres.tables.nn: column "amount" is NOT NULL without a default, identity or generated value, and from[1] (source "s1") does not write it',
      'postgres.tables.nn: column "note" is NOT NULL without a default, identity or generated value, and nothing in the config writes it',
    ]);
  });

  it('accepts the columns when every entry writes them', async () => {
    expect(await problems(table('nn', ['id'], ['id', 'amount', 'note']))).toEqual([]);
  });
});

describe('columns that refuse a value', () => {
  beforeAll(async () => {
    await admin.query(`
      CREATE TABLE gen (
        id text PRIMARY KEY,
        amount numeric,
        seq bigint GENERATED ALWAYS AS IDENTITY,
        seq_default bigint GENERATED BY DEFAULT AS IDENTITY,
        doubled numeric GENERATED ALWAYS AS (amount * 2) STORED,
        tripled numeric GENERATED ALWAYS AS (amount * 3) VIRTUAL,
        ${BOOKKEEPING}
      );
    `);
  });

  it('reports a written column that is GENERATED ALWAYS or IDENTITY ALWAYS, and the server agrees', async () => {
    expect(
      await problems(
        table('gen', ['id'], ['id', 'seq', 'doubled'], ['id', 'tripled', 'seq_default', 'amount']),
      ),
    ).toEqual([
      'postgres.tables.gen.from[0].map.seq: from[0] (source "s0") writes column "seq", an identity column GENERATED ALWAYS; PostgreSQL refuses a value for it',
      'postgres.tables.gen.from[0].map.doubled: from[0] (source "s0") writes column "doubled", a generated column; PostgreSQL refuses a value for it',
      'postgres.tables.gen.from[1].map.tripled: from[1] (source "s1") writes column "tripled", a generated column; PostgreSQL refuses a value for it',
    ]);
    for (const column of ['seq', 'doubled', 'tripled']) {
      await expect(
        admin.query(
          `INSERT INTO gen (id, ${column}, _sync_version, _sync_source) VALUES ('x', 1, now(), 's')`,
        ),
      ).rejects.toMatchObject({ code: '428C9' });
    }
    await admin.query(
      `INSERT INTO gen (id, seq_default, _sync_version, _sync_source) VALUES ('x', 1, now(), 's')`,
    );
  });
});

/**
 * Each case also runs INSERT ... ON CONFLICT (a, b) on the real server, so the
 * test proves which indexes PostgreSQL accepts, not only what the validator says.
 */
describe('unique key usable by ON CONFLICT', () => {
  async function createCase(name: string, ddl: string): Promise<void> {
    await admin.query(
      `CREATE TABLE ${name} (a text NOT NULL, b text NOT NULL, c text, ${BOOKKEEPING})`,
    );
    if (ddl !== '') await admin.query(ddl.replaceAll('$T', name));
  }

  async function onConflict(name: string): Promise<string> {
    await admin.query('BEGIN');
    try {
      await admin.query(
        `INSERT INTO ${name} (a, b, _sync_version, _sync_source) VALUES ('x', 'y', now(), 's')
         ON CONFLICT (a, b) DO NOTHING`,
      );
      return 'accepted';
    } catch (err) {
      return (err as Error).message;
    } finally {
      await admin.query('ROLLBACK');
    }
  }

  const check = (name: string) => problems(table(name, ['a', 'b'], ['a', 'b', 'c']));
  const noMatch =
    'there is no unique or exclusion constraint matching the ON CONFLICT specification';
  const missing = (name: string, hint = '') =>
    `postgres.tables.${name}.key: table "${name}" has no unique constraint or unique index on exactly ("a", "b"), which INSERT ... ON CONFLICT needs${hint}`;

  it('accepts a composite primary key declared in another column order', async () => {
    await createCase('k_pk', 'ALTER TABLE $T ADD PRIMARY KEY (b, a)');
    expect(await onConflict('k_pk')).toBe('accepted');
    expect(await check('k_pk')).toEqual([]);
  });

  it('accepts a unique index with INCLUDE columns', async () => {
    await createCase('k_include', 'CREATE UNIQUE INDEX k_include_ab ON $T (a, b) INCLUDE (c)');
    expect(await onConflict('k_include')).toBe('accepted');
    expect(await check('k_include')).toEqual([]);
  });

  it('reports a table without any unique index', async () => {
    await createCase('k_none', 'CREATE INDEX k_none_ab ON $T (a, b)');
    expect(await onConflict('k_none')).toBe(noMatch);
    expect(await check('k_none')).toEqual([missing('k_none')]);
  });

  it('reports a unique index on only part of the key', async () => {
    await createCase('k_subset', 'CREATE UNIQUE INDEX k_subset_a ON $T (a)');
    expect(await onConflict('k_subset')).toBe(noMatch);
    expect(await check('k_subset')).toEqual([missing('k_subset')]);
  });

  it('reports a partial unique index as not usable', async () => {
    await createCase('k_partial', "CREATE UNIQUE INDEX k_partial_ab ON $T (a, b) WHERE a <> ''");
    expect(await onConflict('k_partial')).toBe(noMatch);
    expect(await check('k_partial')).toEqual([
      missing('k_partial', '; not usable: index "k_partial_ab" is partial (has a WHERE clause)'),
    ]);
  });

  it('reports an expression unique index as not usable', async () => {
    await createCase('k_expr', 'CREATE UNIQUE INDEX k_expr_ab ON $T (a, lower(b))');
    expect(await onConflict('k_expr')).toBe(noMatch);
    expect(await check('k_expr')).toEqual([
      missing('k_expr', '; not usable: index "k_expr_ab" is on an expression'),
    ]);
  });

  it('reports an invalid unique index left by a failed CREATE INDEX CONCURRENTLY', async () => {
    await createCase('k_invalid', '');
    await admin.query(
      "INSERT INTO k_invalid VALUES ('x', 'y', null, now(), 's'), ('x', 'y', null, now(), 's')",
    );
    await expect(
      admin.query('CREATE UNIQUE INDEX CONCURRENTLY k_invalid_ab ON k_invalid (a, b)'),
    ).rejects.toThrow('could not create unique index "k_invalid_ab"');
    expect(await onConflict('k_invalid')).toBe(noMatch);
    expect(await check('k_invalid')).toEqual([
      missing(
        'k_invalid',
        '; not usable: index "k_invalid_ab" is invalid (left by a failed CREATE INDEX CONCURRENTLY; drop and recreate it)',
      ),
    ]);
  });

  it('reports a deferrable unique constraint', async () => {
    await createCase(
      'k_deferrable',
      'ALTER TABLE $T ADD CONSTRAINT k_deferrable_ab UNIQUE (a, b) DEFERRABLE',
    );
    expect(await onConflict('k_deferrable')).toBe(
      'ON CONFLICT does not support deferrable unique constraints/exclusion constraints as arbiters',
    );
    expect(await check('k_deferrable')).toEqual([
      'postgres.tables.k_deferrable.key: constraint "k_deferrable_ab" on ("a", "b") is deferrable; PostgreSQL rejects INSERT ... ON CONFLICT ("a", "b") while a deferrable unique constraint matches it, even next to a usable one',
      missing('k_deferrable'),
    ]);
  });

  it('reports a deferrable unique constraint even next to a usable unique index', async () => {
    await createCase(
      'k_both',
      'ALTER TABLE $T ADD CONSTRAINT k_both_def UNIQUE (a, b) DEFERRABLE INITIALLY DEFERRED; CREATE UNIQUE INDEX k_both_ok ON $T (b, a)',
    );
    expect(await onConflict('k_both')).toBe(
      'ON CONFLICT does not support deferrable unique constraints/exclusion constraints as arbiters',
    );
    expect(await check('k_both')).toEqual([
      'postgres.tables.k_both.key: constraint "k_both_def" on ("a", "b") is deferrable; PostgreSQL rejects INSERT ... ON CONFLICT ("a", "b") while a deferrable unique constraint matches it, even next to a usable one',
    ]);
  });

  it('does not mention an index on expressions only in the hint for an unrelated key', async () => {
    await createCase('k_expronly', 'CREATE UNIQUE INDEX k_expronly_c ON $T (lower(c))');
    expect(await onConflict('k_expronly')).toBe(noMatch);
    expect(await check('k_expronly')).toEqual([missing('k_expronly')]);
  });

  it('does not count a WITHOUT OVERLAPS constraint (an exclusion index) as usable', async () => {
    await admin.query('CREATE EXTENSION IF NOT EXISTS btree_gist');
    await admin.query(
      `CREATE TABLE k_overlaps (a text NOT NULL, b int4range NOT NULL, ${BOOKKEEPING},
         CONSTRAINT k_overlaps_ab UNIQUE (a, b WITHOUT OVERLAPS))`,
    );
    await admin.query('BEGIN');
    const truth = await admin
      .query(
        `INSERT INTO k_overlaps (a, b, _sync_version, _sync_source)
         VALUES ('x', '[1,2)', now(), 's') ON CONFLICT (a, b) DO NOTHING`,
      )
      .then(
        () => 'accepted',
        (err: unknown) => (err as Error).message,
      );
    await admin.query('ROLLBACK');
    expect(truth).toBe(noMatch);
    expect(await problems(table('k_overlaps', ['a', 'b'], ['a', 'b']))).toEqual([
      `postgres.tables.k_overlaps.key: table "k_overlaps" has no unique constraint or unique index on exactly ("a", "b"), which INSERT ... ON CONFLICT needs; not usable: constraint "k_overlaps_ab" uses WITHOUT OVERLAPS (an exclusion constraint)`,
    ]);
  });

  it('skips the unique check when a key column is missing', async () => {
    await createCase('k_nokey', '');
    expect(await problems(table('k_nokey', ['a', 'z'], ['a', 'z']))).toEqual([
      'postgres.tables.k_nokey.from[0].map.z: from[0] (source "s0") writes column "z", which does not exist in table "k_nokey"',
      'postgres.tables.k_nokey: column "b" is NOT NULL without a default, identity or generated value, and nothing in the config writes it',
    ]);
  });
});
