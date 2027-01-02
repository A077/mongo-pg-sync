# Design

Status: accepted, implementation in progress.

## Problem

Reporting queries (joins, aggregates over long periods) are slow or awkward on
operational MongoDB collections. mongo-pg-sync copies selected collections to
PostgreSQL tables incrementally: each cycle reads only documents whose cursor
field (for example `updatedAt`) has moved since the last one.

## Flow of one cycle

```
primary:   hello -> wall clock now + operationTime T + cluster time
           upper bound U = now - safetyMargin          (one U for the whole cycle)

for each syncOrder group, in order
  for each source in the group, for each table it feeds, in parallel
    secondary: findOne {} (_id only), not older than T, maxTimeMS = maxReplicationWait
    secondary: find { cursor: { $gte: checkpoint - overlap, $lte: U } }
               sort (cursor, _id), majority read, not older than T
    for each batch:
      convert documents to rows
      PostgreSQL transaction: upsert rows + record failures + move checkpoint
```

If a pair fails, its group finishes and later groups do not start in that cycle.

Each pair of the running group has its own PostgreSQL connection, closed when
the pair ends. The connections of a group are opened one after another before
its pairs start: PostgreSQL's connection limits are approximate for backends
that start together, so two simultaneous connections can both be refused where
one would fit. The connection that validated
the config stays open: it creates the control tables before the first group and
counts unresolved failures after the last. If the server ended it meanwhile (the
count fails with no SQLSTATE, class 08, or 57P01-57P03), the count runs once more
on a new connection, opened after the lost one is closed and closed afterwards.
In `run --watch` each cycle opens its own connection for these two steps, and
no PostgreSQL connection is open between cycles. At most (largest group, counted in
pairs) + 1 connections are open at once. A pair whose connection cannot be
opened (for example at `max_connections`) is a failed pair. A group's lines are
printed when the whole group has finished, in config order, so the output does
not depend on timing.

## Configuration

Changes from the first draft: a `sync` block with timing settings, and
`readPreference`. Everything in `sync` has a default; `overlapMs` and
`safetyMarginMs` can also be set per source, and replace the global value for
that source. The time settings (`intervalMs`, `safetyMarginMs`, `overlapMs`,
`maxReplicationWaitMs`) are at most 2147483647 ms: a longer Node timer fires at
once, and a margin that gives an invalid date would make the scan match nothing
without an error.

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

Connection strings are read only from the variables named by `uriEnv`. The
MongoDB string must name the database (`mongodb://host:27017/app`); without one
the tool refuses to start instead of using the driver's default `test`.

A converter is a module `converters/<name>` that exports `columns(params)` and
`convert(doc, params)`. Declaring columns lets startup validation find a missing
column before any data is read. One document produces exactly one row.

Startup validation reports all problems at once, in two steps:

1. Without a connection: JSON shape, unknown source, source missing from or
   repeated in `syncOrder`, missing converter, key column not produced by a mapping.
2. With PostgreSQL: missing table or column, no unique constraint on `key`,
   missing bookkeeping columns, a written column that is generated or
   `GENERATED ALWAYS AS IDENTITY` (PostgreSQL refuses a value for it).

## Target tables

Users create and own the target tables. The tool never runs DDL on them. Each
one needs two bookkeeping columns:

- `_sync_version timestamptz not null`: the document's cursor value.
- `_sync_source text not null`: the source name; lets reconcile count rows per
  source in a many-to-one table.

The tool creates its own schema, `mongo_pg_sync`, with `checkpoints` and
`failed_documents`, at the start of `run`. Creation is idempotent and safe
when two runs start together: `IF NOT EXISTS` alone is not (the second session
fails on a catalog unique index), so a duplicate-object error is retried.
Both tables name the target table as written in the config.

## Correctness

**Ordering and equal timestamps.** A scan is one MongoDB cursor sorted by
`(cursor, _id)` and consumed in batches. There is no "greater than the last
value" condition between batches, so equal timestamps cannot fall into a gap.
A new scan starts with `>=`, never `>`. This also avoids comparing `_id` values
of different types, which a MongoDB range filter silently excludes.
Cost: after a crash, a large group with one timestamp is read again.
Each source needs an index on `{ cursor: 1, _id: 1 }`.

**Row building.** For a `map` entry, each column reads a dotted path (`a.b.c`;
a numeric step indexes an array). A missing field gives NULL. A NULL key column
makes the document fail: a NULL never conflicts, so every run would insert
another row. Values follow these rules, at any depth:

| BSON value | Non-JSON column | Inside JSON (json / jsonb column) |
|---|---|---|
| ObjectId | 24-character hex text | hex string |
| Date | timestamptz with milliseconds | ISO 8601 string |
| Int64, Decimal128 | exact digits (bigint, numeric) | JSON number with all digits; NaN and Infinity as strings |
| Int32, Double, Boolean, String | as text, read by the column type | JSON number, boolean, string; NaN and Infinity as strings |
| String stored with invalid UTF-8 | U+FFFD in place of the bad bytes (the driver reads without UTF-8 validation) | the same, as a JSON string |
| Binary subtype 4 (UUID) | uuid text | UUID string |
| Other binary | bytea | base64 string |
| Buffer or Uint8Array (from a converter) | as other binary: bytea | base64 string |
| Object or array | JSON text | JSON |
| Array, in an array column (`text[]`, `int[]`, `bytea[]`, ...) | a PostgreSQL array; each element by the rules of this column, nested arrays as further dimensions | - |
| Anything else (Timestamp, regular expression, ...) | canonical Extended JSON | canonical Extended JSON |

A value that is not an array, in an array column, is passed as text and read
as an array literal. The batch goes to PostgreSQL as one json parameter
expanded by `json_to_record`, which declares only the written columns with
their types: each value is parsed by the column type's input function, so
numbers never pass through a JavaScript double, there is no limit of 65535
parameters per statement, and columns that are not written keep their
defaults (`json_populate_record` would run every other column's input with
NULL, which a `NOT NULL` domain refuses).

**Converters.** For a `convert` entry the row is the plain object returned by
`convert(doc, params)`. The columns written are the ones `columns(params)`
returned at startup validation; a declared column missing from the result gives
NULL, and a NULL key column makes the document fail, as for `map`. Returned
values follow the table above, for every column kind; a BSON Binary keeps its
own rules. Without the Buffer rule, a bytea column would accept a Buffer's
Extended JSON text as bytes without a word. `_id`, the cursor value and the
version are copied before `convert` runs, so a converter that changes the
document (even the cursor's Date object in place) cannot move the checkpoint or
change a version.

A converter fault concerns one document, which is recorded as failed while its
neighbours are saved: `convert` throws (any value), returns something that is
not a plain object (null, an array, a Promise), returns a column it did not
declare, or returns a function, symbol, Set or Promise value, at any depth (a
Promise there is usually a missing `await`). A getter or a Proxy anywhere in the
result is a fault too: it runs converter code on every read. Before any of
these checks, every Promise in the returned value (also in Map keys and values,
Set elements and properties of objects that are not plain) gets a rejection
handler, so its later rejection cannot end the process, whichever fault is
reported. A cyclic result fails its document. Converters run synchronously
inside the tool's process: an exception or a rejection that a converter starts
without returning it (a timer, an event handler, a Promise reachable only
through a Proxy or a getter) ends the process as Node does.

**Several sources, one table.** Each (source, table) pair has its own checkpoint
and failures, and `_sync_source` names the source of each row. The version rule
does not look at the source: if two sources produce the same key, the row holds
the newer version, whichever source it came from. To keep one row per source,
the key must include the source, as `["source", "source_id"]` in the example.
At equal versions `_sync_source` is one of the compared values, so the two rows
always differ, and each source overwrites the other's row on every re-read of
the overlap.

**Upsert.** `INSERT ... ON CONFLICT (key) DO UPDATE` applies only if the incoming
version is newer, or equal with different values (compared by their text form,
so json columns work). Older versions are ignored, and re-reading the overlap
does not rewrite unchanged rows. When one batch holds several documents with
the same key, the one with the higher cursor wins, then the later one in scan
order.

**Checkpoint.** One per (source, table), holding the cursor value of the last
document committed. It is saved in the batch transaction and never moves back
(`GREATEST` with the stored value, also against an older or concurrent run).

**Pairs at the same time.** The pairs of a group write in parallel. Checkpoints
and failed documents of a pair are rows that no other pair of a run writes. In
a target table fed by several sources, the upsert's row locks order the
writers: a conflicting insert waits for the other transaction, then applies the
version condition to the committed row, so the newer version wins in any order.
The statement inserts its rows in key order, so two single-statement batches
lock the rows of one table in the same order. A batch that runs several
statements (split by size, or halved after a data error) may not; a deadlock
(40P01) then fails one pair, like any other infrastructure error.

### Replication lag and late writes

Three mechanisms, each for a different problem:

| Mechanism | Protects against | Does not protect against |
|---|---|---|
| Causal read: the secondary must reach the primary's `operationTime` T before it answers | Replication lag of any length, with every `readPreference` (on the primary the read waits until T is majority-committed). A lagging secondary makes the read wait, not return an incomplete result. After `maxReplicationWaitMs` the pair fails and the checkpoint stays. | Documents not written anywhere yet |
| Upper bound U = primary clock - `safetyMarginMs` | Reading the "hot" end of the range, where a write with an earlier timestamp may still be in flight. Also application clocks running ahead: such documents wait until U passes them. | Writes later than the margin |
| Overlap: start at checkpoint - `overlapMs` | Writes that become visible late: application clocks running behind, slow requests, long transactions | Writes later than margin + overlap |

A document that becomes visible `d` after its own cursor value is picked up if
`d <= safetyMarginMs + overlapMs`. The defaults give 5 min 10 s, above MongoDB's
default 60 s transaction limit. The host running the sync never supplies a time,
so its clock does not matter.

The bounds come from one `hello` on the primary before the first group: its
`localTime`, `operationTime` and `$clusterTime` from the same reply serve every
pair of every group, also a group that starts minutes later. The reply must have a
non-empty `setName`, `isWritablePrimary: true` and an `operationTime` (the
driver's own test for a primary), and a `$clusterTime` that the driver's session
accepts; a direct connection to a secondary, a
standalone server or a mongos ends the run with exit code 1 before any pair
starts, as does a set without a reachable primary.

Each pair reads in a session with causal consistency, whose operation time is
set to T and whose cluster time is the reply's `$clusterTime`, with read concern
majority. Without the cluster time, a member that does not know a time as late
as T yet refuses the read at once (code 72) instead of waiting for it.

The read has two steps. First a small `findOne({})` on the collection, `_id`
only, with `maxTimeMS` = `maxReplicationWaitMs`: it answers once a member of the
read preference has reached T, and the server ends it at the limit, so a wait
that fails leaves an operation for at most the limit and never a cursor. Only
that timeout (code 50) becomes the error that the member is behind the primary.
It does not use the scan's filter or sort, which without an index could use up
the limit by themselves. A stop signal aborts it on the client; the pair then
counts as stopped, not failed, and the read on the member ends at its limit.

Then the scan's `find`, in the same session: it may go to another member, so it
keeps T and the cluster time. `maxReplicationWaitMs` limits only the wait for
its first reply; once the scan has started it may take any time. `maxTimeMS`
cannot do this, because the server counts it over all getMores of the cursor.
The limit is a client timer that aborts the find, and a stop signal aborts it
the same way. Only such an aborted scan can leave something on the member past the limit: the
find keeps waiting there while the member is behind, and once the member has
caught up, an idle cursor that stays open until the server's cursor timeout.
An error during the scan closes its cursor before the session ends.

Why the bound alone is not enough: it is taken from the primary. If a secondary
is further behind than the margin, documents below U are still missing there.
Subtracting measured lag instead would be simpler, but lag can change between
the measurement and the read, and the read may go to another node.

Cost: every cycle needs the primary for one small command, and every scan
re-reads the overlap window. With no primary, a cycle fails before any pair
starts.

Two limits remain. If two writers with different clocks update one document, the
later write can carry the lower timestamp and lose the version comparison.
And a write later than margin + overlap is found only by a full re-read
(`run --full`).

### Failed documents

If conversion fails (a `map` key column is NULL, or a converter fault), or PostgreSQL rejects the row's data (SQLSTATE class 22,
data exception, class 23, integrity constraint violation, or 54000, as for a
value over the index row size), the document is written
to `failed_documents` with source, table, `_id` as canonical Extended JSON,
cursor and error, in the same transaction as its batch. The rest of the batch
is saved and the checkpoint moves on. A rejected statement is split in halves
under savepoints until each bad row stands alone: one bad row in 1000 costs at
most 21 upsert statements (one, then two per halving). Deferrable constraints
are switched to immediate inside the batch transaction, so a deferred foreign
key fails on its row, not at COMMIT. Connection and other infrastructure
errors, a deadlock (40P01) included, are not document failures: they roll the
batch back and fail the pair. There is no automatic retry.

A cursor date before 4714-11-24 BC, the earliest `timestamptz`, cannot be a row
version or a checkpoint. Such a document is recorded with cursor `-infinity`
and an error that names the cursor field, not the date; it never moves the
checkpoint, and a batch of only such documents writes no checkpoint while the
scan goes on.

Document contents are not stored on purpose. The error is the SQLSTATE and
PostgreSQL's message, without its detail ("Failing row contains ...", "Key
(...)=(...)") and context. Some messages quote the rejected value themselves
(`invalid input syntax for type integer: "abc"`); those are stored as they are.
A converter fault is stored as `converter "<name>": ` followed by what went
wrong, with the text of what `convert` threw. Every error is cleaned before it
is stored: first each NUL character is removed (PostgreSQL refuses U+0000 in
text, which would fail the pair at the same document on every run), then both
connection strings and their passwords are replaced with `***` (a converter can
read them from the environment, and a quoted value may be one), in any letter
case, longest first. Each is also replaced in its JSON-escaped form (as
`JSON.stringify` writes it, without the quotes): a document id, and a converter
error that quotes a document as JSON, escape a double quote, a backslash or a
control character, so a password holding one is not there in its raw form.
Only the raw form and the form after one JSON escaping are cut; text escaped
twice or encoded in another way (base64, URL encoding) can still hold a
secret. In this order, a NUL inside a connection string cannot hide it. The
`document_id` column is not cleaned: retry needs the exact id.

The line printed for a failed pair is redacted the same way, in the raw forms
only. There the letter case matters: an error that is not a data error (class
42, such as 42P01 for a regclass column) is not recorded as a failed document,
it fails the pair and is printed. PostgreSQL folds an unquoted name to lower
case before quoting it in such a message (`relation "postgres://u:secretpw@h/db"
does not exist`), and cuts the name to 63 bytes: when the cut falls inside a
password, the printed line keeps the beginning of the password, up to the cut.

A failure is removed when the same or a newer version of the document later
succeeds. A run with unresolved failures exits with a non-zero code.

**`run --retry-failed`**, for use after fixing a converter or a table, reads the
recorded failures of the configured pairs again by `_id`: no scan, and no
checkpoint is created or moved. A retried document may be newer than U; a
checkpoint moved past it would skip documents no scan has read yet, and the
next scan reads it again anyway. Groups, parallel pairs and connections are as
in a normal run. The records are read in pages of `batchSize`, ordered by
`document_id`, each page after the last id of the previous one, so each record
is tried once per run, also one that fails again. Per page: the records, then a
`hello` on the primary, then one causal find by `_id` with the scan's read
options, read to its end, then one transaction with the scan's conversion,
upsert, savepoint split and failure recording. The `hello` comes after the
records were read: a record written by another run names a document that
exists at that T.

| Current document | Result | Record |
|---|---|---|
| converts and PostgreSQL accepts the row (also unchanged or older) | retried successfully | removed, also when its cursor is now lower than the recorded one |
| fails again | still failing | stays; error and cursor replaced as in a normal run |
| has no single valid cursor date | cannot be copied | stays |
| does not exist | gone | removed |
| not found, but the stored id may not be exact | not found | stays |

A found document answers the record whose text equals its own `_id` text. An
id text is parsed as canonical Extended JSON (a relaxed parse would turn an
Int64 above 2^53 into another number); a text that cannot be parsed is "not
found". Finding nothing proves a document gone only if its text is exact: not
when it holds U+FFFD, or a `$numberLong` that a double may have produced (a
double 2^60 is stored as `{"$numberLong":"1152921504606847000"}`, another
number). A removal never deletes a record that another run replaced after the
retry read it (its `xmin` changed), except under the rule above (a recorded
version up to the one that succeeded). A pair whose collection does not exist
removes nothing and fails: every record would look gone.

Documents whose cursor field is missing, not a date, or an array never match
the scan's filter. A nested cursor path that crosses an array (`meta.updatedAt`
with `meta` an array of objects) does match it, but gives no single date: such
a document is counted as skipped. Neither kind is copied or recorded;
`reconcile` counts and reports them.

### Shutdown

On SIGTERM or SIGINT: every running pair stops reading and finishes the batch
being committed; later groups do not start; connections are closed; exit with
code 0. `run --retry-failed` stops the same way, page by page. `run --watch`
stops its running cycle the same way, or ends its wait between cycles at once,
and exits with 0 whatever earlier cycles reported. `reconcile` stops, says that
not every pair was checked, and exits with 1. A second signal, or a hard kill,
ends the process at once; PostgreSQL rolls back the open transaction.

## CLI

| Command | Action |
|---|---|
| `run --config <path>` | One cycle |
| `run ... --full` | One cycle that ignores the checkpoints: every pair scans from the beginning, with the same U, causal read and batch transaction. The stored checkpoint never moves back, so an interrupted full run leaves it as it was |
| `run ... --retry-failed` | Reads the recorded failures again (see "Failed documents") |
| `run ... --dry-run` | Alone, with `--full` or with `--retry-failed`: reads and converts what the same command would read, writes nothing |
| `run --config <path> --watch` | A cycle every `intervalMs` |
| `validate --config <path> [--offline]` | Both validation steps |
| `reconcile --config <path>` | Compares counts per (source, table) |

`--full` and `--retry-failed` exclude each other; `--watch` takes none of the
other run options; `--offline` is only for `validate`. Wrong usage exits with 2.

**Dry run.** Every PostgreSQL connection of a dry run starts with `SET
default_transaction_read_only = on` (not the client's options: a connection
string's own `options` replaces them), so PostgreSQL refuses any write: no row,
failure record, checkpoint, control schema or table. This is a session
setting, so a dry run and reconcile need a direct connection or a pooler in
session mode; a pooler in transaction mode could hand the setting to another
client. Missing control tables
mean no checkpoint and no failures. Each pair prints documents read, converted,
failed and skipped, then at most 10 failed documents (id and error) and how
many more there are. Each such line is cleaned like a stored error, then every
control character (C0, DEL, C1, U+2028, U+2029) becomes a space, then it is
shortened: in another order a password could be broken apart before it is
found, or its start left. PostgreSQL is not asked to accept the rows, so its
rejections are not found. The exit code is 1 when a pair failed or a document
failed to convert; failures recorded by earlier runs do not count. With
`--retry-failed` it also reports gone and not found documents, and removes
nothing.

**Watch.** The config and the converters are read and validated once, at
start. A cycle starts `intervalMs` after the previous one started (at once if
that one took longer), measured on a monotonic clock; cycles never overlap.
Each cycle takes its own `hello` (its own U, T and cluster time) and starts
with a line with its number and the primary's clock, or the failure of the
`hello`. Start-up problems exit with 1: an invalid config, PostgreSQL or
MongoDB unreachable, or the first cycle's `hello` failing. After that no cycle
failure ends the watch (a failed pair, no primary, PostgreSQL refusing
connections): it is printed and the next cycle runs at its time. The MongoDB
client stays open between cycles.

**Reconcile** writes nothing: read-only connections as in a dry run, no control
tables created. For each pair:

- from: the pair's checkpoint minus its `overlapMs` (the source's own value
  when set). The next scan starts there, so a document below it is never read
  again, while a late write above it still is;
- rows: rows of the table with `_sync_source` = the source; rowsDue: those
  with `_sync_version` below from;
- failedDue: failure records of the pair with a cursor below from;
- total: all documents of the collection;
- due: documents that sync copies or records (the scan's filter matches and the
  cursor path, read as a row reads it, gives a valid date) whose cursor is
  below from.

Without a checkpoint all rows and all records count, and due is the documents
up to U. from is computed and compared in PostgreSQL (a -infinity cursor is
below it) and MongoDB gets the same instant.

A pair is consistent when rows <= total and rowsDue + failedDue >= due. The
line shows both comparisons with their numbers. Only rows and records below
from count against due: with all rows, each document updated since from (50
documents updated in the last 5 minutes, with an `overlapMs` of 5 minutes)
would hide one lost older row. The range "rows + failures between the
documents up to U and the total" gave false alarms in three normal situations:
a document copied once whose newer version failed has a row and a failure
record; documents between the last checkpoint and U are not due yet on a live
system; a write that becomes visible late can have a cursor below the
checkpoint, and the next overlap copies it. Also reported, without changing
the verdict: documents up to U that the next run reads (some are copied
already), and documents without a usable cursor date (missing, not a date, an
array, or a path that crosses an array), which sync never copies. "Fewer" can
mean lost documents or several documents with one key (also from different
sources); "more" can mean documents deleted in MongoDB or a document whose key
changed, whose old row stays.

Each of these can still hide one lost row: a document with both a row and a
failure record below from; a row of a document deleted in MongoDB, or whose
key changed; a failure record of a document that no longer exists; an old row
of a document updated to a cursor at or above from and not copied again yet.
One alarm is not a lost row: a document whose cursor went down below from
after a version at or above from was copied or recorded gives "fewer", because
sync never copies that version.

The reads come in this order, which keeps the rule true while sync and writers
run: rows, failures and checkpoints of all pairs in one PostgreSQL REPEATABLE
READ snapshot (each pair under its own savepoint, so an error costs only that
pair); then the `hello` on the primary; then the MongoDB counts, computed by
the server, causal and majority at its T. A pair that cannot be checked is
printed like a failed pair and does not stop the others. Exit 0 when all pairs
are consistent, 1 otherwise. Reconcile compares counts, not contents, so a row
with wrong values is not found. A count that goes to a member
further behind than the one that answered the wait waits until that member
reaches T, or until a stop signal.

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
| MongoDB | 9.0 | Works with driver 8.0.0 (integration tests). The client passes Node's `os` module as `runtimeAdapters.os`: without it the driver loads `os` with a dynamic `import()`, and where that fails (Jest) its handshake has empty metadata, which 9.0 refuses |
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
