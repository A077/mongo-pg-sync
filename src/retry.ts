import { BSON, type Db, type Document, type FindCursor } from 'mongodb';
import type { Client } from 'pg';
import type { BoundsResult } from './mongo';
import {
  STOPPED,
  causalSession,
  controlTableExists,
  convertOnly,
  documentId,
  emptyDryResult,
  firstReply,
  readOptions,
  rowSpec,
  upsertSql,
  waitForMember,
  writeBatch,
  type DryResult,
  type Pair,
  type SyncOptions,
} from './sync';

export interface RetryResult {
  /** Failure records tried. */
  records: number;
  /** Accepted by PostgreSQL (written, unchanged or older): the record is removed. */
  succeeded: number;
  /** Failed again: the record stays. */
  stillFailing: number;
  /** Found, but with no single valid cursor date: the record stays. */
  noCursor: number;
  /** The document does not exist: the record is removed. */
  gone: number;
  /** Not found, but the id text is no proof that the document is gone: the record stays. */
  notFound: number;
  /** Dry run only: what conversion found (read, converted, failed, skipped). */
  dry?: DryResult;
}

interface RecordRow {
  document_id: string;
  /** The record's row version: another run that replaced the record changed it. */
  seen: string;
}

/**
 * The _id to look up for a stored id text, and whether a lookup that finds
 * nothing proves the document is gone. Undefined: the text cannot be parsed
 * (a date outside JavaScript's range may be stored as {"$date":{"$numberLong":"NaN"}}).
 * Not relaxed: the relaxed parse turns {"$numberLong": ...} into a JavaScript
 * number, so an Int64 above 2^53 would be looked up with another value.
 */
export function parseStoredId(text: string): { id: unknown; proof: boolean } | undefined {
  let id: unknown;
  try {
    id = BSON.EJSON.parse(text, { relaxed: false });
  } catch {
    return undefined;
  }
  return { id, proof: exactIdText(JSON.parse(text)) };
}

/**
 * False when the text may have lost information about the _id, at any depth:
 * U+FFFD (the replacement of invalid UTF-8, in a value or a field name), or a
 * $numberLong that a double may have produced inexactly (2^60 as a double is
 * stored as {"$numberLong":"1152921504606847000"}, which is another number).
 * A $numberLong whose digits a double cannot print, such as 9007199254740993,
 * came from an Int64 and is exact.
 */
export function exactIdText(value: unknown): boolean {
  if (typeof value === 'string') return !value.includes('\uFFFD');
  if (Array.isArray(value)) return value.every(exactIdText);
  if (typeof value !== 'object' || value === null) return true;
  for (const [key, inner] of Object.entries(value)) {
    if (key.includes('\uFFFD')) return false;
    if (key === '$numberLong' && typeof inner === 'string' && !exactLongDigits(inner)) return false;
    if (!exactIdText(inner)) return false;
  }
  return true;
}

function exactLongDigits(digits: string): boolean {
  try {
    const asDouble = Number(digits);
    return !(String(asDouble) === digits && BigInt(digits) !== BigInt(asDouble));
  } catch {
    return false;
  }
}

/**
 * run --retry-failed for one pair: reads the pair's failure records in pages
 * of batchSize, ordered by document_id, each page after the last id of the
 * previous one, so every record is tried at most once, also one that fails
 * again. Per page: records read, then a hello on the primary (so T is later
 * than every record of the page), then one causal find by _id read to its end,
 * then one transaction. No checkpoint is created or moved. With dryRun nothing
 * is written, and missing control tables mean no records.
 */
export async function retryPair(
  pg: Client,
  db: Db,
  pair: Pair,
  options: SyncOptions,
  signal: AbortSignal,
  hello: () => Promise<BoundsResult>,
  dryRun: boolean,
): Promise<RetryResult> {
  const total: RetryResult = {
    records: 0,
    succeeded: 0,
    stillFailing: 0,
    noCursor: 0,
    gone: 0,
    notFound: 0,
  };
  if (dryRun) total.dry = emptyDryResult();
  // A function, so TypeScript does not narrow the property across awaits.
  const aborted = () => signal.aborted;
  if (aborted()) return total;
  if (dryRun && !(await controlTableExists(pg, 'failed_documents'))) return total;

  const spec = await rowSpec(pg, pair);
  const upsert = upsertSql(pair, spec);
  let after: string | null = null;
  let collectionChecked = false;
  while (!aborted()) {
    const page: RecordRow[] = (
      await pg.query<RecordRow>(
        `SELECT document_id, xmin::text AS seen FROM mongo_pg_sync.failed_documents
          WHERE source = $1 AND target_table = $2 AND ($3::text IS NULL OR document_id > $3)
          ORDER BY document_id LIMIT $4`,
        [pair.source, pair.table, after, options.batchSize],
      )
    ).rows;
    if (page.length === 0) break;
    after = (page.at(-1) as RecordRow).document_id;
    if (!collectionChecked) {
      // A wrong collection name would make every record look gone.
      const found = await db
        .listCollections({ name: pair.collection }, { nameOnly: true })
        .toArray();
      if (found.length === 0) {
        throw new Error(
          `collection "${pair.collection}" does not exist in database "${db.databaseName}"; no failure record was removed`,
        );
      }
      collectionChecked = true;
    }

    const lookups = new Map<string, { id: unknown; proof: boolean }>();
    for (const record of page) {
      const parsed = parseStoredId(record.document_id);
      if (parsed !== undefined) lookups.set(record.document_id, parsed);
    }
    const docs =
      lookups.size === 0 ? [] : await findById(db, pair, options, signal, hello, lookups);
    if (docs === STOPPED || aborted()) break;
    total.records += page.length;
    total.notFound += page.length - lookups.size;

    const found = new Set(docs.map(documentId));
    const gone: string[] = [];
    for (const [text, { proof }] of lookups) {
      if (found.has(text)) continue;
      if (proof) gone.push(text);
      else total.notFound++;
    }
    total.gone += gone.length;
    if (total.dry !== undefined) {
      convertOnly(pair, spec, docs, options.secrets, total.dry);
    } else {
      const seen = new Map(page.map((r) => [r.document_id, r.seen]));
      const result = await writeBatch(pg, pair, spec, upsert, docs, options.secrets, {
        seen,
        gone,
      });
      total.succeeded += result.written + result.unchanged;
      total.stillFailing += result.failed;
      total.noCursor += result.skipped;
    }
    if (page.length < options.batchSize) break;
  }
  return total;
}

/**
 * The documents that answer the records: a causal find at a T taken now, with
 * the scan's read options, read to the end of its cursor. A found document
 * answers the record whose text equals its documentId; others answer nothing.
 */
async function findById(
  db: Db,
  pair: Pair,
  options: SyncOptions,
  signal: AbortSignal,
  hello: () => Promise<BoundsResult>,
  lookups: ReadonlyMap<string, { id: unknown }>,
): Promise<Document[] | typeof STOPPED> {
  const bounds = await hello();
  if (signal.aborted) return STOPPED;
  if (!bounds.ok) throw new Error(bounds.message);
  const session = causalSession(db, bounds.bounds);
  const collection = db.collection(pair.collection);
  let cursor: FindCursor<Document> | undefined;
  try {
    if ((await waitForMember(collection, session, options, signal)) === STOPPED) return STOPPED;
    const wait = new AbortController();
    cursor = collection.find(
      { _id: { $in: [...lookups.values()].map((l) => l.id) } } as Document,
      readOptions(session, options, wait.signal),
    );
    const first = await firstReply(
      cursor,
      wait,
      signal,
      options.maxReplicationWaitMs,
      retryMessage(pair, options.maxReplicationWaitMs),
    );
    if (first === STOPPED) return STOPPED;
    const docs: Document[] = [];
    const wanted = (doc: Document) => lookups.has(documentId(doc));
    if (first !== null && wanted(first)) docs.push(first);
    if (first !== null) {
      for (let doc = await cursor.next(); doc !== null; doc = await cursor.next()) {
        if (wanted(doc)) docs.push(doc);
      }
    }
    return docs;
  } finally {
    await cursor?.close().catch(() => undefined);
    await session.endSession().catch(() => undefined);
  }
}

function retryMessage(pair: Pair, limitMs: number): string {
  return (
    `${pair.collection}: no first batch of the lookup by _id within sync.maxReplicationWaitMs ` +
    `(${String(limitMs)} ms) although a member had reached the primary's operation time: it went ` +
    'to another member that is behind; no failure record was removed'
  );
}
