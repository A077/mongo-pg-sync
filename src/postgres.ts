import { Client } from 'pg';
import { formatPath, quoteList, type Problem } from './problem';
import { connectionSecrets, errorText, isAmbiguousUri, redact } from './secrets';
import type { ResolvedTable } from './validate-offline';

export type ConnectResult = { ok: true; client: Client } | { ok: false; message: string };

/**
 * Connects with the connection string held in env[uriEnv]. The two messages
 * that carry pg's error text (malformed string, failed connect) go through
 * redact(), so neither the string nor its password reaches the output whatever
 * pg puts into its errors; the unset/empty message holds only the variable name.
 */
export async function connectPostgres(
  uriEnv: string,
  env: NodeJS.ProcessEnv,
  options: { readOnly?: boolean } = {},
): Promise<ConnectResult> {
  const uri = env[uriEnv];
  if (uri === undefined || uri === '') {
    return {
      ok: false,
      message: `environment variable ${uriEnv} is ${uri === undefined ? 'not set' : 'empty'}; it must hold the PostgreSQL connection string (postgres.uriEnv)`,
    };
  }
  const secrets = connectionSecrets(uri);
  // Not refused up front: "?application_name=a@b" is valid. Only a failure is
  // reported without host, port or driver text, which may hold password pieces.
  const ambiguous = isAmbiguousUri(uri);
  const ambiguousMessage =
    `cannot connect to PostgreSQL with the connection string in ${uriEnv}. It is ambiguous: an "@" ` +
    'comes after the first "/", "?" or "#", so part of a password may have been read as host or ' +
    'port. "/", "?", "#" and "@" in a password must be percent-encoded (%2F, %3F, %23, %40).';

  let client: Client;
  try {
    client = new Client({
      connectionString: uri,
      connectionTimeoutMillis: 10000,
      application_name: 'mongo-pg-sync',
    });
  } catch (err) {
    if (ambiguous) return { ok: false, message: ambiguousMessage };
    return {
      ok: false,
      message: redact(
        `${uriEnv} does not hold a valid PostgreSQL connection string: ${errorText(err)}`,
        secrets,
      ),
    };
  }
  // Without a listener, an error after connect (server restart) would crash the
  // process and print the raw error.
  client.on('error', () => undefined);

  try {
    await client.connect();
  } catch (err) {
    // pg leaves the socket open after some failures (an authentication error
    // from the server), which would keep the process alive until the server
    // times the connection out.
    await client.end().catch(() => undefined);
    if (ambiguous) return { ok: false, message: ambiguousMessage };
    const target = `${client.host}:${String(client.port)}`;
    return {
      ok: false,
      message: redact(
        `cannot connect to PostgreSQL at ${target} (from ${uriEnv}): ${errorText(err)}`,
        secrets,
      ),
    };
  }
  if (options.readOnly === true) {
    // The first statement, not the client's options: a connection string's own
    // "options" parameter replaces the client's. PostgreSQL then refuses every
    // write (25006), whatever statement asks for it.
    try {
      await client.query('SET default_transaction_read_only = on');
    } catch (err) {
      await client.end().catch(() => undefined);
      return {
        ok: false,
        message: redact(
          `cannot make the PostgreSQL connection read-only (from ${uriEnv}): ${errorText(err)}`,
          secrets,
        ),
      };
    }
  }
  return { ok: true, client };
}

/** "schema.table" or "table", as the config allows; each part is used exactly as written. */
export function splitTableName(name: string): { schema: string | null; relname: string } {
  const dot = name.indexOf('.');
  return dot === -1
    ? { schema: null, relname: name }
    : { schema: name.slice(0, dot), relname: name.slice(dot + 1) };
}

export function quoteIdent(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

/**
 * The table as an SQL name. It resolves like the quote_ident() form that
 * validatePostgres looks up: an unqualified name goes through search_path.
 */
export function tableIdent(name: string): string {
  const { schema, relname } = splitTableName(name);
  return schema === null ? quoteIdent(relname) : `${quoteIdent(schema)}.${quoteIdent(relname)}`;
}

/** Type OIDs are fixed for built-in types. */
const TIMESTAMPTZ_OID = 1184;
const TEXT_OID = 25;
/** Written by the tool itself on every upsert. */
const BOOKKEEPING_COLUMNS = ['_sync_version', '_sync_source'];

interface ColumnRow {
  attnum: number;
  attname: string;
  typid: number;
  typmod: number;
  type: string;
  attnotnull: boolean;
  atthasdef: boolean;
  attidentity: string;
  attgenerated: string;
}

interface IndexRow {
  index_name: string;
  conname: string | null;
  indisvalid: boolean;
  indimmediate: boolean;
  indisexclusion: boolean;
  indnkeyatts: number;
  indkey: number[];
  partial: boolean;
  has_exprs: boolean;
}

const RELKIND_NAMES: Record<string, string> = {
  i: 'index',
  I: 'partitioned index',
  S: 'sequence',
  t: 'TOAST table',
  v: 'view',
  m: 'materialized view',
  c: 'composite type',
  f: 'foreign table',
};

/** Checks every target table; collects all problems before returning. */
export async function validatePostgres(
  client: Client,
  tables: readonly ResolvedTable[],
): Promise<Problem[]> {
  const problems: Problem[] = [];
  for (const table of tables) {
    problems.push(...(await validateTable(client, table)));
  }
  return problems;
}

async function validateTable(client: Client, table: ResolvedTable): Promise<Problem[]> {
  const problems: Problem[] = [];
  const tablePath = formatPath(['postgres', 'tables', table.name]);
  const report = (path: string, message: string) => problems.push({ path, message });

  const { schema, relname } = splitTableName(table.name);

  // quote_ident keeps the names case-sensitive; an unqualified name goes
  // through search_path exactly as in any other statement.
  const rel = await client.query<{ oid: number | null; relkind: string; schemas: string[] }>(
    `SELECT c.oid::int AS oid, c.relkind, current_schemas(false)::text[] AS schemas
       FROM (SELECT to_regclass(CASE WHEN $1::text IS NULL THEN quote_ident($2)
                                     ELSE quote_ident($1) || '.' || quote_ident($2) END) AS oid) r
       LEFT JOIN pg_class c ON c.oid = r.oid`,
    [schema, relname],
  );
  const relRow = rel.rows[0];
  if (relRow === undefined || relRow.oid === null) {
    const where =
      schema === null
        ? `in the schemas of search_path (${quoteList(relRow?.schemas ?? [])})`
        : `in schema "${schema}"`;
    report(tablePath, `table "${relname}" does not exist ${where}`);
    return problems;
  }
  if (relRow.relkind !== 'r' && relRow.relkind !== 'p') {
    const kind = RELKIND_NAMES[relRow.relkind] ?? `relation of kind ${relRow.relkind}`;
    const article = /^[aeiou]/i.test(kind) ? 'an' : 'a';
    report(tablePath, `"${table.name}" is ${article} ${kind}, not a table`);
    return problems;
  }

  const columnRows = (
    await client.query<ColumnRow>(
      `SELECT attnum, attname, atttypid::int AS typid, atttypmod AS typmod,
              format_type(atttypid, atttypmod) AS type,
              attnotnull, atthasdef, attidentity::text, attgenerated::text
         FROM pg_attribute
        WHERE attrelid = $1 AND attnum > 0 AND NOT attisdropped
        ORDER BY attnum`,
      [relRow.oid],
    )
  ).rows;
  const columns = new Map(columnRows.map((c) => [c.attname, c]));

  for (const entry of table.entries) {
    for (const column of entry.columns ?? []) {
      const found = columns.get(column);
      if (found === undefined) {
        report(
          entry.columnPath(column),
          `${entry.label} writes column "${column}", which does not exist in table "${table.name}"`,
        );
        continue;
      }
      // Both refuse an explicit value in INSERT (428C9); BY DEFAULT identity accepts one.
      const refused =
        found.attgenerated !== ''
          ? 'a generated column'
          : found.attidentity === 'a'
            ? 'an identity column GENERATED ALWAYS'
            : undefined;
      if (refused !== undefined) {
        report(
          entry.columnPath(column),
          `${entry.label} writes column "${column}", ${refused}; PostgreSQL refuses a value for it`,
        );
      }
    }
  }

  checkBookkeeping(columns.get('_sync_version'), {
    name: '_sync_version',
    typid: TIMESTAMPTZ_OID,
    ddl: 'timestamptz',
    expected: 'timestamptz (timestamp with time zone)',
    path: tablePath,
    report,
  });
  checkBookkeeping(columns.get('_sync_source'), {
    name: '_sync_source',
    typid: TEXT_OID,
    ddl: 'text',
    expected: 'text',
    path: tablePath,
    report,
  });

  for (const column of columnRows) {
    const mayBeOmitted =
      !column.attnotnull ||
      column.atthasdef ||
      column.attidentity !== '' ||
      column.attgenerated !== '';
    if (mayBeOmitted || BOOKKEEPING_COLUMNS.includes(column.attname)) continue;
    const notWriting = table.entries.filter(
      (e) => e.columns !== null && !e.columns.includes(column.attname),
    );
    if (notWriting.length === 0) continue;
    const who =
      notWriting.length === table.entries.length
        ? 'nothing in the config writes it'
        : `${notWriting.map((e) => e.label).join(', ')} ${notWriting.length === 1 ? 'does' : 'do'} not write it`;
    report(
      tablePath,
      `column "${column.attname}" is NOT NULL without a default, identity or generated value, and ${who}`,
    );
  }

  const keyAttnums: number[] = [];
  for (const keyColumn of table.key) {
    const column = columns.get(keyColumn);
    // A missing key column is already reported above as a missing column.
    if (column === undefined) return problems;
    keyAttnums.push(column.attnum);
  }
  checkUniqueKey(await loadUniqueIndexes(client, relRow.oid), table, keyAttnums, report);
  return problems;
}

function checkBookkeeping(
  column: ColumnRow | undefined,
  spec: {
    name: string;
    typid: number;
    ddl: string;
    expected: string;
    path: string;
    report: (path: string, message: string) => void;
  },
): void {
  const { name, path, report } = spec;
  if (column === undefined) {
    report(path, `bookkeeping column "${name}" is missing; add "${name} ${spec.ddl} not null"`);
    return;
  }
  if (column.typid !== spec.typid) {
    report(path, `bookkeeping column "${name}" has type ${column.type}; expected ${spec.expected}`);
  } else if (spec.typid === TIMESTAMPTZ_OID && column.typmod >= 0 && column.typmod < 3) {
    // MongoDB dates have millisecond precision; rounding them would break the
    // version comparison of the upsert.
    report(
      path,
      `bookkeeping column "${name}" has type ${column.type}, which drops the milliseconds of the cursor value; use timestamptz without a precision`,
    );
  }
  if (!column.attnotnull) {
    report(path, `bookkeeping column "${name}" allows NULL; declare it NOT NULL`);
  }
}

async function loadUniqueIndexes(client: Client, tableOid: number): Promise<IndexRow[]> {
  const result = await client.query<IndexRow>(
    `SELECT ic.relname AS index_name, con.conname, i.indisvalid, i.indimmediate, i.indisexclusion,
            i.indnkeyatts::int AS indnkeyatts, i.indkey::int2[] AS indkey,
            i.indpred IS NOT NULL AS partial, i.indexprs IS NOT NULL AS has_exprs
       FROM pg_index i
       JOIN pg_class ic ON ic.oid = i.indexrelid
       LEFT JOIN pg_constraint con
              ON con.conindid = i.indexrelid AND con.conrelid = i.indrelid AND con.contype IN ('p', 'u')
      WHERE i.indrelid = $1 AND i.indisunique
      ORDER BY ic.relname`,
    [tableOid],
  );
  return result.rows;
}

/**
 * Mirrors how PostgreSQL picks arbiter indexes for ON CONFLICT (column list):
 * a unique index whose key columns (INCLUDE columns do not count), as a set,
 * equal the listed columns, that is valid, not an exclusion index (UNIQUE ...
 * WITHOUT OVERLAPS), and has no predicate and no expression. A deferrable
 * one also matches, but then the INSERT fails, so it is a problem even when a
 * usable index exists. Each case is pinned by
 * test/integration/postgres-validation.test.ts, which runs the real statement.
 */
function checkUniqueKey(
  indexes: readonly IndexRow[],
  table: ResolvedTable,
  keyAttnums: readonly number[],
  report: (path: string, message: string) => void,
): void {
  const keyPath = formatPath(['postgres', 'tables', table.name, 'key']);
  const keySet = new Set(keyAttnums);
  const columnList = `(${table.key.map((k) => `"${k}"`).join(', ')})`;
  let usable = false;
  const notUsable: string[] = [];

  for (const index of indexes) {
    const keyPart = index.indkey.slice(0, index.indnkeyatts);
    const plain = new Set(keyPart.filter((attnum) => attnum !== 0));
    const sameColumns = plain.size === keySet.size && [...plain].every((a) => keySet.has(a));
    const name =
      index.conname === null ? `index "${index.index_name}"` : `constraint "${index.conname}"`;

    if (index.has_exprs) {
      // An index on expressions only shares no column with the key; naming it
      // in the hint of an unrelated key would mislead.
      if (plain.size > 0 && [...plain].every((a) => keySet.has(a))) {
        notUsable.push(`${name} is on an expression`);
      }
      continue;
    }
    if (!sameColumns) continue;
    if (index.indisexclusion) {
      notUsable.push(`${name} uses WITHOUT OVERLAPS (an exclusion constraint)`);
    } else if (!index.indisvalid) {
      notUsable.push(
        `${name} is invalid (left by a failed CREATE INDEX CONCURRENTLY; drop and recreate it)`,
      );
    } else if (index.partial) {
      notUsable.push(`${name} is partial (has a WHERE clause)`);
    } else if (!index.indimmediate) {
      report(
        keyPath,
        `${name} on ${columnList} is deferrable; PostgreSQL rejects INSERT ... ON CONFLICT ${columnList} while a deferrable unique constraint matches it, even next to a usable one`,
      );
    } else {
      usable = true;
    }
  }

  if (!usable) {
    const hint = notUsable.length === 0 ? '' : `; not usable: ${notUsable.join('; ')}`;
    report(
      keyPath,
      `table "${table.name}" has no unique constraint or unique index on exactly ${columnList}, which INSERT ... ON CONFLICT needs${hint}`,
    );
  }
}
