import type { ClientSession, Db, Document } from 'mongodb';
import type { Client } from 'pg';
import { EXIT_INVALID, EXIT_OK, checkConfig, type Output } from './check';
import type { Config } from './config';
import { connectMongo, readCycleBounds, upperBound, type CycleBounds } from './mongo';
import { tableIdent } from './postgres';
import { pairName } from './run';
import { errorText, redact } from './secrets';
import { STOPPED, causalSession, pairsInOrder, waitForMember, type Pair } from './sync';

/** What PostgreSQL holds for one pair, all pairs read in one snapshot. */
interface Stored {
  rows: number;
  /** Rows with _sync_version below `from` (all rows without a checkpoint). */
  rowsDue: number;
  /** Failure records with cursor_value below `from` (all records without a checkpoint). */
  failedDue: number;
  /**
   * The next scan's start, checkpoint - overlapMs, in epoch milliseconds
   * (-Infinity for a -infinity checkpoint); undefined without a checkpoint.
   */
  from: number | undefined;
}

export interface Counts {
  /** All rows of the source. */
  rows: number;
  /** All documents of the collection. */
  total: number;
  checkpoint: boolean;
  rowsDue: number;
  failedDue: number;
  /** Documents sync copies or records whose cursor is below the next scan's start (or up to U without a checkpoint). */
  due: number;
  /** Documents up to U that are not due: the next run reads them. */
  nextRun: number;
  /** Documents without a usable cursor date, which sync never copies. */
  noCursor: number;
}

/** The earliest and latest dates JavaScript can hold: readPath gives an invalid Date beyond them. */
const MIN_DATE = new Date(-8.64e15);
const MAX_DATE = new Date(8.64e15);

/**
 * reconcile: compares counts per (source, table) and writes nothing (read-only
 * connection, no control tables created). Order of the reads, which keeps the
 * rule true while sync and writers run: rows, failures and checkpoints of all
 * pairs in one PostgreSQL snapshot; then the hello on the primary; then the
 * MongoDB counts, causal and majority at its T.
 */
export async function reconcileCommand(
  configArg: string,
  env: NodeJS.ProcessEnv,
  output: Output,
  signal: AbortSignal,
  setConnectionStrings: (uris: string[]) => void,
  secrets: () => string[],
): Promise<number> {
  const checked = await checkConfig(configArg, false, env, output, setConnectionStrings, true);
  if (!checked.ok) return checked.code;
  const { config, tables } = checked;
  const pg = checked.client as Client;
  // A function, so TypeScript does not narrow the property across awaits.
  const aborted = () => signal.aborted;
  const stopped = () => {
    output.out('Stopped by a signal; not every pair was checked.');
    return EXIT_INVALID;
  };
  try {
    const mongo = await connectMongo(config.mongo.uriEnv, env);
    if (!mongo.ok) {
      output.out(`MongoDB: not connected: ${mongo.message}`);
      return EXIT_INVALID;
    }
    try {
      const pairs = pairsInOrder(config, tables).flat();
      const stored = await readSnapshot(pg, pairs, config);
      if (aborted()) return stopped();
      const hello = await readCycleBounds(mongo.client, config.mongo.uriEnv, env, signal);
      if (aborted()) return stopped();
      if (!hello.ok) {
        output.out(`MongoDB: ${hello.message}`);
        return EXIT_INVALID;
      }
      const session = causalSession(mongo.db, hello.bounds);
      let bad = 0;
      try {
        for (const [i, pair] of pairs.entries()) {
          if (aborted()) break;
          const name = pairName(pair);
          const mine = stored[i] as Stored | Error;
          if (mine instanceof Error) {
            output.out(`${name}: error: ${redact(errorText(mine), secrets())}`);
            bad++;
            continue;
          }
          let counts: Counts | typeof STOPPED;
          try {
            counts = await countPair(mongo.db, session, pair, config, hello.bounds, mine, signal);
          } catch (err) {
            if (aborted()) break;
            output.out(`${name}: error: ${redact(errorText(err), secrets())}`);
            bad++;
            continue;
          }
          if (counts === STOPPED) break;
          const result = verdict(counts);
          output.out(`${name}: ${result.text}`);
          if (!result.ok) bad++;
        }
      } finally {
        await session.endSession().catch(() => undefined);
      }
      if (aborted()) return stopped();
      output.out(
        'Counts are compared, not contents: wrong values are not found, and matching counts can still hide a loss.',
      );
      if (bad > 0) {
        output.out(
          `${String(bad)} of ${String(pairs.length)} pairs are not consistent or could not be checked.`,
        );
        return EXIT_INVALID;
      }
      output.out('All pairs are consistent.');
      return EXIT_OK;
    } finally {
      await mongo.client.close().catch(() => undefined);
    }
  } finally {
    await pg.end().catch(() => undefined);
  }
}

/**
 * One REPEATABLE READ transaction for all pairs; each pair's reads under their
 * own savepoint, so an error rolls back only that pair (returned as its Error).
 * The control tables are looked up first: reading a missing one would abort
 * the snapshot for every pair. Missing means no checkpoint and no failures.
 * `from` is computed and compared in SQL: a -infinity cursor_value is below it
 * there, and JavaScript has no Date for -infinity.
 */
async function readSnapshot(
  pg: Client,
  pairs: readonly Pair[],
  config: Config,
): Promise<(Stored | Error)[]> {
  await pg.query('BEGIN ISOLATION LEVEL REPEATABLE READ');
  try {
    const control = await pg.query<{ checkpoints: boolean; failures: boolean }>(
      `SELECT to_regclass('mongo_pg_sync.checkpoints') IS NOT NULL AS checkpoints,
              to_regclass('mongo_pg_sync.failed_documents') IS NOT NULL AS failures`,
    );
    const { checkpoints, failures } = control.rows[0] ?? { checkpoints: false, failures: false };
    const stored: (Stored | Error)[] = [];
    for (const pair of pairs) {
      await pg.query('SAVEPOINT pair');
      try {
        const overlapMs = pair.overlapMs ?? config.sync.overlapMs;
        const checkpoint = checkpoints
          ? (
              await pg.query<{ from_ms: number }>(
                `SELECT ceil(extract(epoch FROM cursor_value - $3 * interval '1 millisecond') * 1000)::float8 AS from_ms
                   FROM mongo_pg_sync.checkpoints WHERE source = $1 AND target_table = $2`,
                [pair.source, pair.table, overlapMs],
              )
            ).rows[0]
          : undefined;
        // All rows and records count without a checkpoint (NULL start).
        const start = checkpoint
          ? `(SELECT cursor_value - $3 * interval '1 millisecond' FROM mongo_pg_sync.checkpoints
               WHERE source = $1 AND target_table = $2)`
          : 'NULL::timestamptz';
        const params = checkpoint ? [pair.source, pair.table, overlapMs] : [pair.source];
        const { rows: found } = await pg.query<{ n: string; due: string }>(
          `SELECT count(*) AS n,
                  count(*) FILTER (WHERE ${start} IS NULL OR _sync_version < ${start}) AS due
             FROM ${tableIdent(pair.table)} WHERE _sync_source = $1`,
          params,
        );
        let failedDue = 0;
        if (failures) {
          const { rows: recorded } = await pg.query<{ n: string }>(
            `SELECT count(*) AS n FROM mongo_pg_sync.failed_documents
              WHERE source = $1 AND target_table = $2
                AND (${start} IS NULL OR cursor_value < ${start})`,
            checkpoint ? params : [pair.source, pair.table],
          );
          failedDue = Number(recorded[0]?.n ?? 0);
        }
        await pg.query('RELEASE SAVEPOINT pair');
        stored.push({
          rows: Number(found[0]?.n ?? 0),
          rowsDue: Number(found[0]?.due ?? 0),
          failedDue,
          from: checkpoint?.from_ms,
        });
      } catch (err) {
        await pg.query('ROLLBACK TO SAVEPOINT pair');
        await pg.query('RELEASE SAVEPOINT pair');
        stored.push(err instanceof Error ? err : new Error(errorText(err)));
      }
    }
    await pg.query('COMMIT');
    return stored;
  } catch (err) {
    await pg.query('ROLLBACK').catch(() => undefined);
    throw err;
  }
}

/**
 * The MongoDB counts of one pair, in the counting session. First waitForMember
 * (limit maxReplicationWaitMs), then two aggregates computed by the server.
 * They get neither maxTimeMS nor a timer: their single reply is the whole
 * count, which can take longer than the limit on a large collection. The stop
 * signal aborts them.
 */
async function countPair(
  db: Db,
  session: ClientSession,
  pair: Pair,
  config: Config,
  bounds: CycleBounds,
  stored: Stored,
  signal: AbortSignal,
): Promise<Counts | typeof STOPPED> {
  const collection = db.collection(pair.collection);
  const options = {
    readPreference: config.mongo.readPreference,
    maxReplicationWaitMs: config.sync.maxReplicationWaitMs,
  };
  if ((await waitForMember(collection, session, options, signal)) === STOPPED) return STOPPED;
  const read = { session, readConcern: { level: 'majority' as const }, ...options, signal };
  const u = upperBound(bounds, config.sync.safetyMarginMs, pair.safetyMarginMs);
  const [all] = await collection
    .aggregate<{ n: number }>([{ $group: { _id: null, n: { $sum: 1 } } }], read)
    .toArray();
  const [copied] = await collection
    .aggregate<{ usable: number; due: number; nextRun: number }>(
      copiedCounts(pair.cursor, u, stored.from),
      read,
    )
    .toArray();
  const total = all?.n ?? 0;
  return {
    rows: stored.rows,
    total,
    checkpoint: stored.from !== undefined,
    rowsDue: stored.rowsDue,
    failedDue: stored.failedDue,
    due: copied?.due ?? 0,
    nextRun: copied?.nextRun ?? 0,
    noCursor: total - (copied?.usable ?? 0),
  };
}

/**
 * The documents sync copies or records: those the scan's filter matches and
 * whose cursor path, read as readPath reads it, gives a valid date. Of these:
 * due (below `from`, or up to U without a checkpoint) and the ones up to U that
 * the next run reads. The next scan starts at $gte `from`: a document below it
 * is never read again, a late write above it still is. `from` is in epoch
 * milliseconds, the instant PostgreSQL compared with (rounded up: Date has no
 * smaller unit, and a cursor below a fraction is below its ceiling).
 */
export function copiedCounts(cursor: string, u: Date, from: number | undefined): Document[] {
  const value = '$value';
  const usable = {
    $and: [
      { $eq: [{ $type: value }, 'date'] },
      { $gte: [value, MIN_DATE] },
      { $lte: [value, MAX_DATE] },
    ],
  };
  // Nothing is below a -infinity start.
  const below = from === -Infinity ? false : { $lt: [value, new Date(from ?? 0)] };
  const due = from === undefined ? { $lte: [value, u] } : below;
  const nextRun = from === undefined ? false : { $and: [{ $not: [below] }, { $lte: [value, u] }] };
  const sumIf = (condition: unknown) => ({ $sum: { $cond: [condition, 1, 0] } });
  return [
    { $match: { [cursor]: { $type: 'date', $not: { $type: 'array' } } } },
    // Missing when the path gives nothing: the field is then left out.
    { $project: { _id: 0, value: readPathExpression(cursor) } },
    {
      $group: {
        _id: null,
        usable: sumIf(usable),
        due: sumIf({ $and: [usable, due] }),
        nextRun: sumIf({ $and: [usable, nextRun] }),
      },
    },
  ];
}

/**
 * readPath (src/row.ts) as an aggregation expression: a numeric step indexes
 * an array, any step reads an own field of an embedded document, anything
 * else gives missing. A plain "$a.b" path differs: it maps over arrays and
 * never indexes them.
 */
export function readPathExpression(path: string): unknown {
  let expression: unknown = '$$ROOT';
  for (const step of path.split('.')) {
    const field = {
      $cond: [
        { $eq: [{ $type: '$$step' }, 'object'] },
        { $getField: { field: { $literal: step }, input: '$$step' } },
        '$$REMOVE',
      ],
    };
    const index = /^\d+$/.test(step) && Number(step) < 2 ** 31 ? Number(step) : undefined;
    const inArray = index === undefined ? '$$REMOVE' : { $arrayElemAt: ['$$step', index] };
    expression = {
      $let: { vars: { step: expression }, in: { $cond: [{ $isArray: '$$step' }, inArray, field] } },
    };
  }
  return expression;
}

/**
 * Consistent when rows <= total and rowsDue + failedDue >= due. Only rows and
 * records below the next scan's start count against due: a recent row would
 * otherwise make up for an older lost one.
 */
export function verdict(c: Counts): { ok: boolean; text: string } {
  const more = c.rows > c.total;
  const fewer = c.rowsDue + c.failedDue < c.due;
  const numbers =
    `rows ${String(c.rows)} ${more ? '>' : '<='} documents ${String(c.total)}; ` +
    `${c.checkpoint ? "below the next scan's start" : 'no checkpoint, all'}: ` +
    `rows ${String(c.rowsDue)} + failure records ${String(c.failedDue)} ` +
    `${fewer ? '<' : '>='} due ${String(c.due)}; ` +
    `the next run reads ${String(c.nextRun)}; without a usable cursor date ${String(c.noCursor)}`;
  if (more) {
    return {
      ok: false,
      text:
        `more rows than documents (${numbers}): documents were deleted in MongoDB, ` +
        'or a document whose key changed left its old row',
    };
  }
  if (fewer) {
    return {
      ok: false,
      text:
        `fewer rows and failure records than documents due (${numbers}): documents were lost, ` +
        'or several documents have one key (also from different sources)',
    };
  }
  return { ok: true, text: `consistent (${numbers})` };
}
