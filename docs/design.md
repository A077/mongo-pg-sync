# Design

Status: accepted, implementation in progress.

## Problem

Reporting queries (joins, aggregates over long periods) are slow or awkward on
operational MongoDB collections. mongo-pg-sync copies selected collections to
PostgreSQL tables incrementally: each cycle reads only documents whose cursor
field (for example `updatedAt`) has moved since the last one.

## Flow of one cycle

```
primary:   hello -> wall clock now + operationTime T
           upper bound U = now - safetyMargin          (one U for the whole cycle)

for each syncOrder group, in order
  for each source in the group, for each table it feeds, in parallel
    secondary: find { cursor: { $gte: checkpoint - overlap, $lte: U } }
               sort (cursor, _id), majority read, not older than T
    for each batch:
      convert documents to rows
      PostgreSQL transaction: upsert rows + record failures + move checkpoint
```

If a pair fails, its group finishes and later groups do not start in that cycle.

## Configuration

Changes from the first draft: a `sync` block with timing settings, and
`readPreference`. Everything in `sync` has a default; `overlapMs` and
`safetyMarginMs` can also be set per source.

```json
{
  "mongo": {
    "uriEnv": "MONGO_URI",
    "readPreference": "secondaryPreferred",
    "sources": {
      "customers": { "collection": "customers", "cursor": "updatedAt" },
      "orders": { "collection": "orders", "cursor": "updatedAt" },
      "visits": { "collection": "visits", "cursor": "createdAt" }
    }
  },
  "postgres": {
    "uriEnv": "PG_URI",
    "tables": {
      "customers": {
        "key": ["id"],
        "from": [{ "source": "customers", "map": { "id": "_id", "country": "address.country" } }]
      },
      "actions": {
        "key": ["source", "source_id"],
        "from": [
          { "source": "orders", "convert": { "name": "toAction", "params": { "type": "order" } } },
          { "source": "visits", "convert": { "name": "toAction", "params": { "type": "visit" } } }
        ]
      }
    }
  },
  "syncOrder": [["customers"], ["orders", "visits"]],
  "sync": {
    "batchSize": 1000,
    "intervalMs": 30000,
    "safetyMarginMs": 10000,
    "overlapMs": 300000,
    "maxReplicationWaitMs": 30000
  }
}
```

A converter is a module `converters/<name>` that exports `columns(params)` and
`convert(doc, params)`. Declaring columns lets startup validation find a missing
column before any data is read. One document produces exactly one row.

Startup validation reports all problems at once, in two steps:

1. Without a connection: JSON shape, unknown source, source missing from or
   repeated in `syncOrder`, missing converter, key column not produced by a mapping.
2. With PostgreSQL: missing table or column, no unique constraint on `key`,
   missing bookkeeping columns.

## Target tables

Users create and own the target tables. The tool never runs DDL on them. Each
one needs two bookkeeping columns:

- `_sync_version timestamptz not null`: the document's cursor value.
- `_sync_source text not null`: the source name; lets reconcile count rows per
  source in a many-to-one table.

The tool creates its own schema, `mongo_pg_sync`, with `checkpoints` and
`failed_documents`.

## Correctness

**Ordering and equal timestamps.** A scan is one MongoDB cursor sorted by
`(cursor, _id)` and consumed in batches. There is no "greater than the last
value" condition between batches, so equal timestamps cannot fall into a gap.
A new scan starts with `>=`, never `>`. This also avoids comparing `_id` values
of different types, which a MongoDB range filter silently excludes.
Cost: after a crash, a large group with one timestamp is read again.
Each source needs an index on `{ cursor: 1, _id: 1 }`.

**Upsert.** `INSERT ... ON CONFLICT (key) DO UPDATE` applies only if the incoming
version is newer, or equal with different values. Older versions are ignored,
and re-reading the overlap does not rewrite unchanged rows.

**Checkpoint.** One per (source, table), holding the cursor value of the last
document committed. It is saved in the batch transaction and never moves back.

### Replication lag and late writes

Three mechanisms, each for a different problem:

| Mechanism | Protects against | Does not protect against |
|---|---|---|
| Causal read: the secondary must reach the primary's `operationTime` T before it answers | Replication lag of any length. A lagging secondary makes the scan wait, not return an incomplete result. After `maxReplicationWaitMs` the scan fails and the checkpoint stays. | Documents not written anywhere yet |
| Upper bound U = primary clock - `safetyMarginMs` | Reading the "hot" end of the range, where a write with an earlier timestamp may still be in flight. Also application clocks running ahead: such documents wait until U passes them. | Writes later than the margin |
| Overlap: start at checkpoint - `overlapMs` | Writes that become visible late: application clocks running behind, slow requests, long transactions | Writes later than margin + overlap |

A document that becomes visible `d` after its own cursor value is picked up if
`d <= safetyMarginMs + overlapMs`. The defaults give 5 min 10 s, above MongoDB's
default 60 s transaction limit. The host running the sync never supplies a time,
so its clock does not matter.

Why the bound alone is not enough: it is taken from the primary. If a secondary
is further behind than the margin, documents below U are still missing there.
Subtracting measured lag instead would be simpler, but lag can change between
the measurement and the read, and the read may go to another node.

Cost: every scan needs the primary for one small command, and re-reads the
overlap window. With no primary, the sync pauses.

Two limits remain. If two writers with different clocks update one document, the
later write can carry the lower timestamp and lose the version comparison.
And a write later than margin + overlap is found only by a full re-read
(`run --full`).

### Failed documents

If conversion throws, or PostgreSQL rejects the row's data (wrong type, null,
constraint), the document is written to `failed_documents` with source, table,
`_id`, cursor and error, in the same transaction as its batch. The rest of the
batch is saved and the checkpoint moves on. Document contents are not stored.
Connection and other infrastructure errors are not document failures: they roll
the batch back.

A failure is removed when the document later succeeds. `run --retry-failed`
re-reads recorded documents by `_id`, for use after fixing a converter. A run
with unresolved failures exits with a non-zero code.

Documents whose cursor field is missing or not a date never match a range
filter. `reconcile` counts and reports them.

### Shutdown

On SIGTERM or SIGINT: stop reading, finish the batch being committed, close
connections, exit. A hard kill rolls back the open transaction.

## CLI

| Command | Action |
|---|---|
| `run` | One cycle. `--full` ignores checkpoints, `--retry-failed` as above |
| `run --watch` | A cycle every `intervalMs` |
| `run --dry-run` | Reads and converts, writes nothing, prints counts and errors |
| `validate` | Both validation steps |
| `reconcile` | Compares counts per (source, table) |

While MongoDB is being written to, counts cannot match exactly. Reconcile
therefore checks a range: rows + failures must lie between the number of
documents up to U and the total. It compares counts, not contents.

## Tests

Integration tests run against a real 3-node replica set and PostgreSQL.

Lag test: write B, let the secondary replicate it, stop replication on that
secondary, write A with an earlier cursor, wait past the margin, sync from that
secondary, resume replication, sync again. The naive version (same bound, plain
secondary read, no overlap) moves its checkpoint past A and never copies it.
Ours must wait or fail without moving the checkpoint, then copy A. The overlap
is set to 0 in both, so that the test proves the causal read and not the overlap.

## Versions

Checked on 2026-12-31.

| Component | Version | Note |
|---|---|---|
| Node.js | 26 LTS | CI also runs 24 LTS |
| TypeScript | 6.0.3 | 7.1.2 is out, but typescript-eslint and ts-jest do not accept 7 yet |
| mongodb driver | 8.0.0 | Released 2026-12-21 |
| MongoDB | 9.0 | Compatibility with driver 8.0.0 to be confirmed by the tests; fallback 8.0 |
| PostgreSQL | 18 | 19.0 is six weeks old |
| pg / zod / jest | 8.23 / 4.6 / 30.5 | |

## Not in version 1

- Deletes: a document removed from MongoDB stays in PostgreSQL.
- Change streams and a web UI.
- One document to several rows.
- Sharded clusters and standalone servers: a replica set is required.
- With a `createdAt` cursor, later edits of a document are not copied.
- After a mapping change, existing rows are updated only by `run --full`.
- Foreign keys between target tables are not recommended: a parent updated
  after U is not copied until the next cycle, so its child row would fail.
