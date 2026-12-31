import { BSON, type Db, type Document, type ReadPreferenceMode } from 'mongodb';
import type { Client } from 'pg';
import type { Config } from './config';
import { quoteIdent, tableIdent } from './postgres';
import { buildRowJson, readPath, timestampText, type ColumnSpec, type RowSpec } from './row';
import { errorText } from './secrets';

/** One (source, table) pair of a config entry with "map". */
export interface Pair {
  source: string;
  collection: string;
  cursor: string;
  table: string;
  key: string[];
  map: Record<string, string>;
}

export interface PairResult {
  read: number;
  written: number;
  /** Not rewritten: the row already held this version with these values, or a newer one. */
  unchanged: number;
  failed: number;
  /** Matched the date filter, but the cursor path gives no single valid date (arrays on the path). */
  skipped: number;
}

export interface SyncOptions {
  batchSize: number;
  readPreference: ReadPreferenceMode;
}

const JSON_OIDS = new Set([114, 3802]);

/** 4714-11-24 BC 00:00 UTC, the earliest timestamptz PostgreSQL accepts. */
const EARLIEST_TIMESTAMPTZ = Date.UTC(-4713, 10, 24);

/** The pairs in syncOrder order: groups in order, sources in a group in order, tables in config order. */
export function pairsInOrder(config: Config): Pair[][] {
  return config.syncOrder.map((group) =>
    group.flatMap((source) => {
      const { collection, cursor } = config.mongo.sources[source] ?? { collection: '', cursor: '' };
      return Object.entries(config.postgres.tables).flatMap(([table, spec]) =>
        spec.from
          .filter((entry) => entry.source === source && entry.map !== undefined)
          .map((entry) => ({
            source,
            collection,
            cursor,
            table,
            key: spec.key,
            map: entry.map ?? {},
          })),
      );
    }),
  );
}

const CONTROL_DDL = [
  'CREATE SCHEMA IF NOT EXISTS mongo_pg_sync',
  `CREATE TABLE IF NOT EXISTS mongo_pg_sync.checkpoints (
     source text NOT NULL,
     target_table text NOT NULL,
     cursor_value timestamptz NOT NULL,
     updated_at timestamptz NOT NULL DEFAULT now(),
     PRIMARY KEY (source, target_table))`,
  `CREATE TABLE IF NOT EXISTS mongo_pg_sync.failed_documents (
     source text NOT NULL,
     target_table text NOT NULL,
     document_id text NOT NULL,
     cursor_value timestamptz NOT NULL,
     error text NOT NULL,
     failed_at timestamptz NOT NULL DEFAULT now(),
     PRIMARY KEY (source, target_table, document_id))`,
];

/**
 * IF NOT EXISTS does not make concurrent creation safe: two sessions that both
 * see no table both insert into the catalog, and the second fails on a catalog
 * unique index (23505) or as a duplicate (42P06 schema, 42P07 table). A retry
 * then sees the committed object.
 */
const DUPLICATE_OBJECT = new Set(['23505', '42P06', '42P07', '42710']);

export async function ensureControlTables(pg: Client): Promise<void> {
  for (const sql of CONTROL_DDL) {
    for (let attempt = 1; ; attempt++) {
      try {
        await pg.query(sql);
        break;
      } catch (err) {
        if (attempt >= 3 || !DUPLICATE_OBJECT.has(sqlState(err) ?? '')) throw err;
      }
    }
  }
}

export interface Unresolved {
  source: string;
  table: string;
  count: number;
}

export async function unresolvedFailures(
  pg: Client,
  pairs: readonly Pair[],
): Promise<Unresolved[]> {
  const result = await pg.query<Unresolved>(
    `SELECT f.source, f.target_table AS table, count(*)::int AS count
       FROM mongo_pg_sync.failed_documents f
       JOIN unnest($1::text[], $2::text[]) AS p(source, target_table)
         ON p.source = f.source AND p.target_table = f.target_table
      GROUP BY f.source, f.target_table
      ORDER BY f.source, f.target_table`,
    [pairs.map((p) => p.source), pairs.map((p) => p.table)],
  );
  return result.rows;
}

/**
 * Copies the documents of one pair from the saved checkpoint on. Each batch is
 * one PostgreSQL transaction: rows, failed documents and checkpoint commit
 * together or not at all. An aborted signal stops before the next batch.
 */
export async function syncPair(
  pg: Client,
  db: Db,
  pair: Pair,
  options: SyncOptions,
  signal: AbortSignal,
): Promise<PairResult> {
  const total: PairResult = { read: 0, written: 0, unchanged: 0, failed: 0, skipped: 0 };
  // A function, so TypeScript does not narrow the property across awaits.
  const aborted = () => signal.aborted;
  if (aborted()) return total;

  const spec = await rowSpec(pg, pair);
  const upsert = upsertSql(pair, spec);
  const from = await readCheckpoint(pg, pair);

  // $gte, never $gt: documents with the checkpoint's own timestamp may not all
  // have been read. No condition on _id: a range on _id matches one BSON type only.
  const range: Document = { $type: 'date', $not: { $type: 'array' } };
  if (from !== undefined) range.$gte = from;
  const cursor = db.collection(pair.collection).find(
    { [pair.cursor]: range },
    {
      sort: { [pair.cursor]: 1, _id: 1 },
      readConcern: { level: 'majority' },
      readPreference: options.readPreference,
      batchSize: options.batchSize,
      useBigInt64: true,
      // A stored string with invalid UTF-8 would otherwise throw at the same
      // document on every run; without validation the bad bytes become U+FFFD.
      enableUtf8Validation: false,
    },
  );
  try {
    while (!aborted()) {
      const docs: Document[] = [];
      while (docs.length < options.batchSize) {
        const doc = await cursor.next();
        if (doc === null) break;
        docs.push(doc);
      }
      if (docs.length === 0 || aborted()) break;
      const result = await writeBatch(pg, pair, spec, upsert, docs);
      for (const k of Object.keys(total) as (keyof PairResult)[]) total[k] += result[k];
      if (docs.length < options.batchSize) break;
    }
  } finally {
    await cursor.close().catch(() => undefined);
  }
  return total;
}

interface TableColumn {
  attname: string;
  typid: number;
  typcategory: string;
  type: string;
}

export interface TargetSpec extends RowSpec {
  /** Types of the bookkeeping columns, as declared in the table. */
  versionType: string;
  sourceType: string;
}

async function rowSpec(pg: Client, pair: Pair): Promise<TargetSpec> {
  const types = await pg.query<TableColumn>(
    `SELECT a.attname, a.atttypid::int AS typid, t.typcategory::text AS typcategory,
            format_type(a.atttypid, a.atttypmod) AS type
       FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid
      WHERE a.attrelid = $1::regclass AND a.attnum > 0 AND NOT a.attisdropped`,
    [tableIdent(pair.table)],
  );
  const byName = new Map(types.rows.map((r) => [r.attname, r]));
  const typeOf = (name: string) => byName.get(name)?.type ?? 'text';
  const columns: ColumnSpec[] = Object.entries(pair.map).map(([name, path]) => {
    const column = byName.get(name);
    let kind: ColumnSpec['kind'] = 'text';
    if (JSON_OIDS.has(column?.typid ?? 0)) kind = 'json';
    else if (column?.typcategory === 'A') kind = 'array';
    return { name, path, kind, type: typeOf(name) };
  });
  return {
    source: pair.source,
    key: pair.key,
    columns,
    versionType: typeOf('_sync_version'),
    sourceType: typeOf('_sync_source'),
  };
}

/**
 * One statement per batch, with the whole batch as a single json parameter:
 * no limit of 65535 parameters, whatever the batch size and column count.
 * json_to_record declares only the written columns: json_populate_record would
 * also run the input of every other column with NULL, which a NOT NULL domain refuses.
 * DISTINCT ON keeps one row per key (the highest version, then the latest in
 * scan order), because ON CONFLICT cannot update one row twice in a statement;
 * it compares keys with PostgreSQL's own equality.
 */
export function upsertSql(pair: Pair, spec: TargetSpec): string {
  const table = tableIdent(pair.table);
  const typed = [
    ...spec.columns.map((c) => [c.name, c.type] as const),
    ['_sync_version', spec.versionType] as const,
    ['_sync_source', spec.sourceType] as const,
  ];
  const all = typed.map(([name]) => name);
  const nonKey = all.filter((c) => !pair.key.includes(c));
  const list = (prefix: string, names: readonly string[]) =>
    names.map((n) => `${prefix}${quoteIdent(n)}`).join(', ');
  const record = typed.map(([name, type]) => `${quoteIdent(name)} ${type}`).join(', ');
  return `INSERT INTO ${table} AS target (${list('', all)})
SELECT DISTINCT ON (${list('r.', pair.key)}) ${list('r.', all)}
  FROM json_array_elements($1::json) WITH ORDINALITY AS e(value, n)
  CROSS JOIN LATERAL json_to_record(e.value) AS r(${record})
 ORDER BY ${list('r.', pair.key)}, r."_sync_version" DESC, e.n DESC
ON CONFLICT (${list('', pair.key)}) DO UPDATE
   SET ${nonKey.map((c) => `${quoteIdent(c)} = EXCLUDED.${quoteIdent(c)}`).join(', ')}
 WHERE EXCLUDED."_sync_version" > target."_sync_version"
    OR (EXCLUDED."_sync_version" = target."_sync_version"
        AND ROW(${list('target.', nonKey)})::text IS DISTINCT FROM ROW(${list('EXCLUDED.', nonKey)})::text)
RETURNING 1`;
}

async function readCheckpoint(pg: Client, pair: Pair): Promise<Date | undefined> {
  const result = await pg.query<{ cursor_value: Date }>(
    'SELECT cursor_value FROM mongo_pg_sync.checkpoints WHERE source = $1 AND target_table = $2',
    [pair.source, pair.table],
  );
  return result.rows[0]?.cursor_value;
}

interface Prepared {
  doc: Document;
  version: Date;
  json: string;
}

interface Failure {
  doc: Document;
  version: Date;
  error: string;
}

async function writeBatch(
  pg: Client,
  pair: Pair,
  spec: RowSpec,
  upsert: string,
  docs: readonly Document[],
): Promise<PairResult> {
  const result: PairResult = { read: docs.length, written: 0, unchanged: 0, failed: 0, skipped: 0 };
  const rows: Prepared[] = [];
  const failures: Failure[] = [];
  let checkpoint: Date | undefined;
  for (const doc of docs) {
    const version = readPath(doc, pair.cursor);
    if (!(version instanceof Date) || Number.isNaN(version.getTime())) {
      result.skipped++;
      continue;
    }
    if (version.getTime() < EARLIEST_TIMESTAMPTZ) {
      // Neither a row version nor a checkpoint can hold it; recorded at -infinity.
      failures.push({ doc, version, error: tooEarly(pair) });
      continue;
    }
    // Sorted by cursor: the last valid one is the highest.
    checkpoint = version;
    try {
      rows.push({ doc, version, json: buildRowJson(doc, spec, version) });
    } catch (err) {
      failures.push({ doc, version, error: errorText(err) });
    }
  }
  if (rows.length === 0 && failures.length === 0) return result;

  const succeeded: Prepared[] = [];
  /**
   * A data error aborts the whole statement, so the rows are halved under a
   * savepoint until each bad row stands alone: about 2 * log2(n) statements
   * for one bad row in n, and one statement for a clean batch.
   */
  const apply = async (part: readonly Prepared[]): Promise<void> => {
    await pg.query('SAVEPOINT rows');
    try {
      const written = await pg.query(upsert, [`[${part.map((r) => r.json).join(',')}]`]);
      await pg.query('RELEASE SAVEPOINT rows');
      result.written += written.rowCount ?? 0;
      succeeded.push(...part);
    } catch (err) {
      if (!isDataError(err)) throw err;
      await pg.query('ROLLBACK TO SAVEPOINT rows');
      await pg.query('RELEASE SAVEPOINT rows');
      const [only] = part;
      if (part.length === 1 && only !== undefined) {
        failures.push({ doc: only.doc, version: only.version, error: dataErrorText(err) });
        return;
      }
      const middle = Math.ceil(part.length / 2);
      await apply(part.slice(0, middle));
      await apply(part.slice(middle));
    }
  };

  await pg.query('BEGIN');
  try {
    // Deferred constraints are checked at the end of each statement, so a
    // violation is found while the bad row can still be isolated, not at COMMIT.
    await pg.query('SET CONSTRAINTS ALL IMMEDIATE');
    for (const part of bySize(rows)) await apply(part);
    await recordFailures(pg, pair, failures);
    await clearFailures(pg, pair, succeeded);
    // Undefined when the batch held only cursors before PostgreSQL's range.
    if (checkpoint !== undefined) {
      await pg.query(
        `INSERT INTO mongo_pg_sync.checkpoints AS c (source, target_table, cursor_value)
         VALUES ($1, $2, $3::timestamptz)
         ON CONFLICT (source, target_table) DO UPDATE
            SET cursor_value = GREATEST(c.cursor_value, EXCLUDED.cursor_value), updated_at = now()`,
        [pair.source, pair.table, timestampText(checkpoint)],
      );
    }
    await pg.query('COMMIT');
  } catch (err) {
    await pg.query('ROLLBACK').catch(() => undefined);
    throw err;
  }
  result.failed = failures.length;
  result.unchanged = succeeded.length - result.written;
  return result;
}

/**
 * PostgreSQL refuses a parameter over 1 GB. A JSON text of at most this many
 * UTF-16 code units takes at most three times as many bytes, so a batch of
 * large documents is split into several statements well below the limit.
 * Splitting keeps the result: a later statement meets the rows of an earlier
 * one through the version condition, as a later batch would.
 */
const MAX_STATEMENT_JSON = 64 * 1024 * 1024;

/**
 * Consecutive parts whose JSON array text ("[a,b]") is at most `limit` code
 * units long; a row that alone is longer gets a part of its own.
 */
export function bySize<T extends { json: string }>(
  rows: readonly T[],
  limit = MAX_STATEMENT_JSON,
): T[][] {
  const parts: T[][] = [];
  let part: T[] = [];
  let size = 1; // "["
  for (const row of rows) {
    // Each row adds its text and one "," or the closing "]".
    if (part.length > 0 && size + row.json.length + 1 > limit) {
      parts.push(part);
      part = [];
      size = 1;
    }
    part.push(row);
    size += row.json.length + 1;
  }
  if (part.length > 0) parts.push(part);
  return parts;
}

/**
 * A document read twice in one batch (updated while the scan ran) appears once,
 * with its latest version; a newer recorded failure is never replaced by an older one.
 */
async function recordFailures(pg: Client, pair: Pair, failures: readonly Failure[]): Promise<void> {
  if (failures.length === 0) return;
  const latest = new Map<string, Failure>();
  for (const failure of failures) {
    const id = documentId(failure.doc);
    const seen = latest.get(id);
    if (seen === undefined || seen.version <= failure.version) latest.set(id, failure);
  }
  await pg.query(
    `INSERT INTO mongo_pg_sync.failed_documents AS f
            (source, target_table, document_id, cursor_value, error)
     SELECT $1, $2, d.id, d.version, d.error
       FROM unnest($3::text[], $4::timestamptz[], $5::text[]) AS d(id, version, error)
     ON CONFLICT (source, target_table, document_id) DO UPDATE
        SET cursor_value = EXCLUDED.cursor_value, error = EXCLUDED.error, failed_at = now()
      WHERE EXCLUDED.cursor_value >= f.cursor_value`,
    [
      pair.source,
      pair.table,
      [...latest.keys()],
      [...latest.values()].map((f) => cursorText(f.version)),
      [...latest.values()].map((f) => f.error),
    ],
  );
}

/** Runs after recordFailures: a version that succeeded clears failures of itself and older versions only. */
async function clearFailures(
  pg: Client,
  pair: Pair,
  succeeded: readonly Prepared[],
): Promise<void> {
  if (succeeded.length === 0) return;
  await pg.query(
    `DELETE FROM mongo_pg_sync.failed_documents f
      USING unnest($3::text[], $4::timestamptz[]) AS d(id, version)
      WHERE f.source = $1 AND f.target_table = $2
        AND f.document_id = d.id AND f.cursor_value <= d.version`,
    [
      pair.source,
      pair.table,
      succeeded.map((r) => documentId(r.doc)),
      succeeded.map((r) => timestampText(r.version)),
    ],
  );
}

/** -infinity for a date before PostgreSQL's range: it sorts below every version, so any success clears it. */
function cursorText(version: Date): string {
  return version.getTime() < EARLIEST_TIMESTAMPTZ ? '-infinity' : timestampText(version);
}

function tooEarly(pair: Pair): string {
  return `cursor "${pair.cursor}" is a date before 4714-11-24 BC, the earliest timestamptz of PostgreSQL`;
}

function documentId(doc: Document): string {
  return BSON.EJSON.stringify(doc._id, { relaxed: false });
}

function sqlState(err: unknown): string | undefined {
  const code = (err as { code?: unknown } | null)?.code;
  return typeof code === 'string' && /^[0-9A-Z]{5}$/.test(code) ? code : undefined;
}

/**
 * Classes 22 (data exception) and 23 (integrity constraint violation), and
 * 54000 (program_limit_exceeded, as for a value over the index row size): the
 * row's data, not the system. The rest of class 54 (54001 statement too
 * complex, for one) stays an error of the run.
 */
export function isDataError(err: unknown): boolean {
  const state = sqlState(err);
  return (
    state !== undefined && (state.startsWith('22') || state.startsWith('23') || state === '54000')
  );
}

/**
 * SQLSTATE and message only. The detail ("Failing row contains ...", "Key
 * (x)=(...)") and the context hold document values; some messages quote the
 * rejected value themselves ("invalid input syntax for type integer: ...").
 */
function dataErrorText(err: unknown): string {
  return `SQLSTATE ${sqlState(err) ?? '?'}: ${errorText(err)}`;
}
