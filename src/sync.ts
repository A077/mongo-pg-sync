import { types } from 'node:util';
import {
  BSON,
  MongoServerError,
  type ClientSession,
  type Collection,
  type Db,
  type Document,
  type FindCursor,
  type ReadPreferenceMode,
} from 'mongodb';
import type { Client } from 'pg';
import type { Config } from './config';
import type { ConvertSpec } from './converters';
import { upperBound, type CycleBounds } from './mongo';
import { quoteIdent, tableIdent } from './postgres';
import { quoteList } from './problem';
import {
  RowError,
  buildRowJson,
  isPlainObject,
  readPath,
  timestampText,
  type ColumnSpec,
  type RowSpec,
} from './row';
import { errorText, redact } from './secrets';
import type { ResolvedTable } from './validate-offline';

/** One (source, table) pair: a config entry with "map" or with "convert". */
export type Pair = {
  source: string;
  collection: string;
  cursor: string;
  table: string;
  key: string[];
  /** The source's own settings; when unset, the global ones apply. */
  safetyMarginMs?: number | undefined;
  overlapMs?: number | undefined;
} & (
  { map: Record<string, string>; convert?: undefined } | { map?: undefined; convert: ConvertSpec }
);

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
  /** Cut from every error stored in failed_documents (connectionSecrets of both connection strings). */
  secrets: readonly string[];
  /** One value for every pair of the run. */
  bounds: CycleBounds;
  /** Global settings; a source's own safetyMarginMs and overlapMs replace them. */
  safetyMarginMs: number;
  overlapMs: number;
  maxReplicationWaitMs: number;
}

const JSON_OIDS = new Set([114, 3802]);

/** 4714-11-24 BC 00:00 UTC, the earliest timestamptz PostgreSQL accepts. */
const EARLIEST_TIMESTAMPTZ = Date.UTC(-4713, 10, 24);

/**
 * The pairs in syncOrder order: groups in order, sources in a group in order,
 * tables in config order. `tables` is the result of offline validation, which
 * loaded each converter and checked its columns; run uses exactly those.
 */
export function pairsInOrder(config: Config, tables: readonly ResolvedTable[]): Pair[][] {
  return config.syncOrder.map((group) =>
    group.flatMap((source) => {
      const { collection, cursor, safetyMarginMs, overlapMs } = config.mongo.sources[source] ?? {
        collection: '',
        cursor: '',
      };
      return Object.entries(config.postgres.tables).flatMap(([table, spec]) =>
        spec.from.flatMap((entry, index): Pair[] => {
          if (entry.source !== source) return [];
          const base = {
            source,
            collection,
            cursor,
            table,
            key: spec.key,
            safetyMarginMs,
            overlapMs,
          };
          if (entry.map !== undefined) return [{ ...base, map: entry.map }];
          const convert = tables.find((t) => t.name === table)?.entries[index]?.convert;
          if (convert === undefined) {
            throw new Error(`the converter of ${table} from[${String(index)}] was not validated`);
          }
          return [{ ...base, convert }];
        }),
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
  pairs: readonly { source: string; table: string }[],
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
 * together or not at all. An aborted signal stops before the next batch, or
 * ends the wait for the first reply; either way the totals so far are returned.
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

  // Never above U, so the checkpoint never passes it. $gte, never $gt:
  // documents with the checkpoint's own timestamp may not all have been read.
  // No condition on _id: a range on _id matches one BSON type only.
  const range: Document = {
    $type: 'date',
    $not: { $type: 'array' },
    $lte: upperBound(options.bounds, options.safetyMarginMs, pair.safetyMarginMs),
  };
  if (from !== undefined) {
    range.$gte = new Date(from.getTime() - (pair.overlapMs ?? options.overlapMs));
  }
  if (aborted()) return total;
  // Both from the same hello reply. Without the cluster time, a member that
  // does not know a time as late as T refuses the read at once (code 72).
  const session = db.client.startSession({ causalConsistency: true });
  session.advanceClusterTime(options.bounds.clusterTime);
  session.advanceOperationTime(options.bounds.operationTime);
  const collection = db.collection(pair.collection);
  let cursor: FindCursor<Document> | undefined;
  try {
    const caughtUp = await waitForMember(collection, session, options, signal);
    if (caughtUp === STOPPED) return total;
    // The scan keeps T and its own limit on the first reply: it may go to
    // another member than the small read did.
    const wait = new AbortController();
    cursor = collection.find(
      { [pair.cursor]: range },
      {
        session,
        sort: { [pair.cursor]: 1, _id: 1 },
        readConcern: { level: 'majority' },
        readPreference: options.readPreference,
        batchSize: options.batchSize,
        useBigInt64: true,
        // A stored string with invalid UTF-8 would otherwise throw at the same
        // document on every run; without validation the bad bytes become U+FFFD.
        enableUtf8Validation: false,
        // Aborted only before the first reply: the cursor keeps it for its whole
        // life, and once aborted every later next() throws.
        signal: wait.signal,
      },
    );
    const scan = cursor;
    const first = await firstReply(
      scan,
      wait,
      signal,
      options.maxReplicationWaitMs,
      scanMessage(pair, options.maxReplicationWaitMs),
    );
    if (first === STOPPED) return total;
    let pending: Document | null | undefined = first;
    const next = async (): Promise<Document | null> => {
      if (pending === undefined) return scan.next();
      const doc = pending;
      pending = undefined;
      return doc;
    };
    while (!aborted()) {
      const docs: Document[] = [];
      while (docs.length < options.batchSize) {
        const doc = await next();
        if (doc === null) break;
        docs.push(doc);
      }
      if (docs.length === 0 || aborted()) break;
      const result = await writeBatch(pg, pair, spec, upsert, docs, options.secrets);
      for (const k of Object.keys(total) as (keyof PairResult)[]) total[k] += result[k];
      if (docs.length < options.batchSize) break;
    }
  } finally {
    // Before the session ends: with the session ended the driver skips
    // killCursors, and the server cursor would stay open.
    await cursor?.close().catch(() => undefined);
    await session.endSession().catch(() => undefined);
  }
  return total;
}

const STOPPED = Symbol('stopped');

/**
 * Waits until a member of the read preference has reached T: one small read
 * in the scan's session, ended by the server at maxReplicationWaitMs, so a
 * wait that fails leaves neither an operation past the limit nor a cursor.
 * Not the scan's filter or sort: without an index, they alone could use up
 * the limit. A stop aborts the read on the client; it is still awaited (it
 * settles at once), so the session never ends under a running read, and the
 * stop wins over a timeout that arrives with it.
 */
async function waitForMember(
  collection: Collection,
  session: ClientSession,
  options: SyncOptions,
  stop: AbortSignal,
): Promise<typeof STOPPED | undefined> {
  // A function, so TypeScript does not narrow the value across the await.
  const stopped = () => stop.aborted;
  if (stopped()) return STOPPED;
  const read = new AbortController();
  const onStop = () => {
    read.abort();
  };
  stop.addEventListener('abort', onStop);
  try {
    await collection.findOne(
      {},
      {
        session,
        projection: { _id: 1 },
        readConcern: { level: 'majority' },
        readPreference: options.readPreference,
        maxTimeMS: options.maxReplicationWaitMs,
        enableUtf8Validation: false,
        signal: read.signal,
      },
    );
  } catch (err) {
    if (stopped()) return STOPPED;
    // 50: MaxTimeMSExpired.
    if (err instanceof MongoServerError && err.code === 50) {
      throw new Error(waitMessage(options.maxReplicationWaitMs), { cause: err });
    }
    throw err;
  } finally {
    stop.removeEventListener('abort', onStop);
  }
  return stopped() ? STOPPED : undefined;
}

/**
 * The first cursor.next() of the scan. maxReplicationWaitMs limits it on the
 * client only, not the scan: maxTimeMS would count every getMore too. The
 * timer and the stop listener abort `wait`, the find's signal; both are
 * removed as soon as next() settles, with no await in between, so neither can
 * abort the cursor later (and no timer keeps the process alive). When the
 * limit and the stop signal both fire, the stop wins. The abort ends the find
 * on the client only: on a member that is behind, it keeps waiting, and then
 * leaves an idle cursor until the server's cursor timeout.
 */
async function firstReply(
  cursor: FindCursor<Document>,
  wait: AbortController,
  stop: AbortSignal,
  limitMs: number,
  limitMessage: string,
): Promise<Document | null | typeof STOPPED> {
  // Functions, so TypeScript does not narrow the values across the await.
  const stopped = () => stop.aborted;
  const waitAborted = () => wait.signal.aborted;
  if (stopped()) return STOPPED;
  const limit = { reached: false };
  const timer = setTimeout(() => {
    limit.reached = true;
    wait.abort();
  }, limitMs);
  const onStop = () => {
    wait.abort();
  };
  stop.addEventListener('abort', onStop);
  let first: Document | null;
  try {
    first = await cursor.next();
  } catch (err) {
    if (stopped()) return STOPPED;
    if (limit.reached) throw new Error(limitMessage, { cause: err });
    throw err;
  } finally {
    clearTimeout(timer);
    stop.removeEventListener('abort', onStop);
  }
  // Aborted while the reply was being delivered: the cursor is unusable.
  if (waitAborted()) {
    if (stopped()) return STOPPED;
    throw new Error(limitMessage);
  }
  return first;
}

function waitMessage(limitMs: number): string {
  return (
    "the MongoDB member that serves the read is behind the primary: it did not reach the primary's " +
    `operation time within sync.maxReplicationWaitMs (${String(limitMs)} ms); nothing was written ` +
    'and the checkpoint stays'
  );
}

function scanMessage(pair: Pair, limitMs: number): string {
  return (
    `${pair.collection}: no first batch within sync.maxReplicationWaitMs (${String(limitMs)} ms) ` +
    "although a member had reached the primary's operation time: the scan went to another member " +
    'that is behind, or its first batch is slow (the source needs an index on ' +
    `{ ${pair.cursor}: 1, _id: 1 }); nothing was written and the checkpoint stays`
  );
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
  // A converter column has no path: its value is the result's property of that name.
  const written: [string, string | undefined][] =
    pair.convert === undefined
      ? Object.entries(pair.map)
      : pair.convert.columns.map((name) => [name, undefined]);
  const columns: ColumnSpec[] = written.map(([name, path]) => {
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

/** id: _id as canonical Extended JSON. */
interface Prepared {
  id: string;
  version: Date;
  json: string;
}

/** error: the raw text; storedErrorText makes it safe to store. */
interface Failure {
  id: string;
  version: Date;
  error: string;
}

async function writeBatch(
  pg: Client,
  pair: Pair,
  spec: RowSpec,
  upsert: string,
  docs: readonly Document[],
  secrets: readonly string[],
): Promise<PairResult> {
  const result: PairResult = { read: docs.length, written: 0, unchanged: 0, failed: 0, skipped: 0 };
  const rows: Prepared[] = [];
  const failures: Failure[] = [];
  let checkpoint: Date | undefined;
  for (const doc of docs) {
    const cursorValue = readPath(doc, pair.cursor);
    if (!(cursorValue instanceof Date) || Number.isNaN(cursorValue.getTime())) {
      result.skipped++;
      continue;
    }
    // Taken by value before a converter sees the document: it may change _id,
    // replace the cursor field or change the Date object itself in place.
    const version = new Date(cursorValue.getTime());
    const id = documentId(doc);
    if (version.getTime() < EARLIEST_TIMESTAMPTZ) {
      // Neither a row version nor a checkpoint can hold it; recorded at -infinity.
      failures.push({ id, version, error: tooEarly(pair) });
      continue;
    }
    // Sorted by cursor: the last valid one is the highest.
    checkpoint = version;
    try {
      rows.push({ id, version, json: rowJson(pair, spec, doc, version) });
    } catch (err) {
      failures.push({ id, version, error: errorText(err) });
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
        failures.push({ id: only.id, version: only.version, error: dataErrorText(err) });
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
    await recordFailures(pg, pair, failures, secrets);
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
async function recordFailures(
  pg: Client,
  pair: Pair,
  failures: readonly Failure[],
  secrets: readonly string[],
): Promise<void> {
  if (failures.length === 0) return;
  const latest = new Map<string, Failure>();
  for (const failure of failures) {
    const seen = latest.get(failure.id);
    if (seen === undefined || seen.version <= failure.version) latest.set(failure.id, failure);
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
      [...latest.values()].map((f) => storedErrorText(f.error, secrets)),
    ],
  );
}

/**
 * The text stored in failed_documents.error. Every NUL is removed first:
 * PostgreSQL refuses U+0000 in text, which would fail the pair at the same
 * document on every run, and a NUL inside a connection string would hide it
 * from redact(). Then connection strings and passwords become "***": a
 * converter can read them from the environment, and PostgreSQL quotes a
 * rejected value in some messages.
 */
export function storedErrorText(text: string, secrets: readonly string[]): string {
  return redact(text.replaceAll('\u0000', ''), secrets);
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
      succeeded.map((r) => r.id),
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

/**
 * The row of one document. For a "convert" entry, every fault of the converter
 * becomes an error of this document only, named after the converter.
 */
function rowJson(pair: Pair, spec: RowSpec, doc: Document, version: Date): string {
  if (pair.convert === undefined) return buildRowJson(doc, spec, version);
  try {
    return buildRowJson(convertDocument(pair.convert, doc), spec, version);
  } catch (err) {
    throw new RowError(`converter "${pair.convert.name}": ${errorText(err)}`);
  }
}

/** Calls convert() and checks that it returned a plain object of declared columns. */
function convertDocument(convert: ConvertSpec, doc: Document): Record<string, unknown> {
  let result: unknown;
  try {
    result = convert.converter.convert(doc, convert.params);
  } catch (err) {
    throw new RowError(`convert() threw: ${errorText(err)}`);
  }
  const fault = settlePromises(result);
  if (fault !== undefined) throw new RowError(fault);
  if (!isPlainObject(result)) {
    throw new RowError(`convert() must return a plain object, got ${describeResult(result)}`);
  }
  const undeclared = Object.keys(result).filter((c) => !convert.columns.includes(c));
  if (undeclared.length > 0) {
    throw new RowError(
      `convert() returned columns that columns() does not declare: ${quoteList(undeclared)}`,
    );
  }
  return result;
}

/**
 * Gives every Promise reachable from a converter's result a rejection handler,
 * before any check can fail the document: a rejection without one, now or
 * later, ends the process. "Reachable" covers own properties of any object,
 * array elements, Map keys and values, and Set elements. Returns the fault to
 * report, if any: the first Promise or Set found (breadth first, so a
 * top-level column before a nested one), a getter or a Proxy. Getters and Proxies are
 * faults because they run converter code on every read and can answer
 * differently each time; the walk does not run them. Never throws, uses no
 * recursion (deep values cannot overflow the stack), and visits each object
 * once (a cyclic value ends).
 */
function settlePromises(result: unknown): string | undefined {
  let fault: string | undefined;
  const queue: { value: unknown; column: string | undefined }[] = [
    { value: result, column: undefined },
  ];
  const seen = new Set<unknown>();
  try {
    for (let i = 0; i < queue.length; i++) {
      const { value, column } = queue[i] as (typeof queue)[number];
      if ((typeof value !== 'object' && typeof value !== 'function') || value === null) continue;
      if (seen.has(value)) continue;
      seen.add(value);
      if (types.isProxy(value)) {
        fault ??= 'convert() returned a Proxy; it must return plain data';
        continue;
      }
      if (types.isPromise(value)) {
        void Promise.prototype.then.call(value, undefined, () => undefined);
        fault ??=
          column === undefined
            ? 'convert() returned a Promise; it must return the row synchronously, as a plain object'
            : `column "${column}" holds a Promise; convert() must return the row synchronously, without a Promise in it`;
      }
      // Only numbers inside, and possibly very many.
      if (types.isArrayBufferView(value)) continue;
      // The properties of the result itself are its columns.
      const childColumn = (key: string | symbol) =>
        column ?? (i === 0 && isPlainObject(value) ? String(key) : undefined);
      if (types.isMap(value)) {
        Map.prototype.forEach.call(value, (v: unknown, k: unknown) => {
          queue.push({ value: k, column }, { value: v, column });
        });
      } else if (types.isSet(value)) {
        // Extended JSON keeps nothing of a Set: it would be stored as {}. A
        // Set as the result itself fails the plain-object check instead.
        if (column !== undefined)
          fault ??= `column "${column}" holds a Set, which cannot be stored`;
        Set.prototype.forEach.call(value, (v: unknown) => queue.push({ value: v, column }));
      }
      for (const key of Reflect.ownKeys(value)) {
        const property = Reflect.getOwnPropertyDescriptor(value, key);
        if (property === undefined) continue;
        if ('value' in property) {
          queue.push({ value: property.value, column: childColumn(key) });
        } else {
          fault ??= 'convert() returned an object with a getter; it must return plain data';
        }
      }
    }
  } catch (err) {
    fault ??= `convert() returned a value that cannot be read: ${errorText(err)}`;
  }
  return fault;
}

function describeResult(value: unknown): string {
  if (value === null || value === undefined) return String(value);
  if (Array.isArray(value)) return 'an array';
  if (typeof value === 'object')
    return 'an object that is not plain (a class instance, Map, Date, ...)';
  return `a ${typeof value}`;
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
