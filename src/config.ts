import { readFileSync } from 'node:fs';
import { z } from 'zod';
import { formatPath, quoteList, type Problem } from './problem';

const nonEmpty = z.string().min(1, { error: 'must not be empty' });
/**
 * The longest delay a Node timer accepts (a longer one fires at once). Also
 * keeps a margin from giving an invalid date, which would make $lte match
 * nothing without an error.
 */
const MAX_MS = 2147483647;
const millis = z.int().min(0).max(MAX_MS);
const positiveMillis = z.int().min(1).max(MAX_MS);
const positive = z.int().min(1);

const envName = z.string().regex(/^[A-Za-z_][A-Za-z0-9_]*$/, {
  error: 'must be an environment variable name (letters, digits, "_")',
});

/** "table" or "schema.table"; each part is used exactly as written (case-sensitive). */
const tableName = z.string().regex(/^[^.]+(\.[^.]+)?$/, {
  error: 'table name must be "table" or "schema.table"',
});

/** z.refine passes on any truthy return, so the check returns a boolean and the text goes in error. */
function atLeastOne(what: string) {
  return z.refine<Record<string, unknown>>((value) => Object.keys(value).length > 0, {
    error: `define at least one ${what}`,
  });
}

const sourceSchema = z.strictObject({
  collection: nonEmpty,
  cursor: nonEmpty,
  overlapMs: millis.optional(),
  safetyMarginMs: millis.optional(),
});

const fromSchema = z
  .strictObject({
    source: nonEmpty,
    map: z.record(nonEmpty, nonEmpty).check(atLeastOne('column')).optional(),
    convert: z
      .strictObject({
        name: nonEmpty,
        params: z.record(z.string(), z.unknown()).default({}),
      })
      .optional(),
  })
  .check(
    z.refine((entry) => (entry.map === undefined) !== (entry.convert === undefined), {
      error: (issue) => {
        const entry = issue.input as { map?: unknown; convert?: unknown };
        return entry.map === undefined
          ? 'set exactly one of "map" or "convert" (neither is set)'
          : 'set exactly one of "map" or "convert" (both are set)';
      },
    }),
  );

const tableSchema = z.strictObject({
  key: z
    .array(nonEmpty)
    .min(1, { error: 'list at least one key column' })
    .check(
      z.refine((key) => new Set(key).size === key.length, {
        error: 'key lists the same column twice',
      }),
    ),
  from: z.array(fromSchema).min(1, { error: 'list at least one source' }),
});

const syncSchema = z.strictObject({
  batchSize: positive.default(1000),
  intervalMs: positiveMillis.default(30000),
  safetyMarginMs: millis.default(10000),
  overlapMs: millis.default(300000),
  maxReplicationWaitMs: positiveMillis.default(30000),
});

export const configSchema = z.strictObject({
  mongo: z.strictObject({
    uriEnv: envName,
    readPreference: z.enum([
      'primary',
      'primaryPreferred',
      'secondary',
      'secondaryPreferred',
      'nearest',
    ]),
    sources: z.record(nonEmpty, sourceSchema).check(atLeastOne('source')),
  }),
  postgres: z.strictObject({
    uriEnv: envName,
    tables: z.record(tableName, tableSchema).check(atLeastOne('table')),
  }),
  syncOrder: z
    .array(z.array(nonEmpty).min(1, { error: 'a group must list at least one source' }))
    .min(1, { error: 'list at least one group of sources' }),
  // prefault, not default: an omitted or partial block still gets every
  // field default applied by the inner schema.
  sync: syncSchema.prefault({}),
});

export type Config = z.infer<typeof configSchema>;
export type TableConfig = Config['postgres']['tables'][string];
export type FromEntry = TableConfig['from'][number];

export type LoadResult = { ok: true; config: Config } | { ok: false; problems: Problem[] };

/** Thrown when the config file cannot be read or is not JSON; the message names the path. */
export class ConfigFileError extends Error {}

export function readConfigFile(path: string): unknown {
  let text: string;
  try {
    text = readFileSync(path, 'utf8');
  } catch (err) {
    const code = (err as NodeJS.ErrnoException).code;
    const reason =
      code === 'ENOENT'
        ? 'file not found'
        : code === 'EISDIR'
          ? 'it is a directory'
          : (err as Error).message;
    throw new ConfigFileError(`cannot read config file ${path}: ${reason}`);
  }
  // Editors on Windows often save JSON with a byte order mark, which JSON.parse rejects.
  if (text.startsWith('\uFEFF')) text = text.slice(1);
  try {
    return JSON.parse(text);
  } catch (err) {
    throw new ConfigFileError(`config file ${path} is not valid JSON: ${(err as Error).message}`);
  }
}

export function parseConfig(data: unknown): LoadResult {
  const result = configSchema.safeParse(data, { error: issueMessage });
  if (result.success) return { ok: true, config: result.data };
  return { ok: false, problems: result.error.issues.flatMap(toProblems) };
}

/** Error map: replaces Zod's generic wording where it would confuse a config author. */
function issueMessage(issue: z.core.$ZodRawIssue): string | undefined {
  if (issue.code === 'invalid_type' && issue.input === undefined) return 'is required';
  if (issue.code === 'invalid_type') {
    return `expected ${issue.expected}, got ${describeJson(issue.input)}`;
  }
  if (issue.code === 'invalid_value') {
    return `must be one of ${quoteList(issue.values.map(String))}, got ${JSON.stringify(issue.input)}`;
  }
  if (issue.code === 'too_small' && issue.origin === 'number') {
    return `must be ${issue.inclusive === false ? 'greater than' : 'at least'} ${String(issue.minimum)}`;
  }
  if (issue.code === 'too_big' && issue.origin === 'number') {
    return `must be ${issue.inclusive === false ? 'less than' : 'at most'} ${String(issue.maximum)}`;
  }
  return undefined;
}

/** Keys of the object schema found at a config path (record keys and array indexes are skipped). */
function allowedKeysAt(path: readonly PropertyKey[]): string[] {
  let schema: z.ZodType = configSchema;
  const unwrap = () => {
    while (
      schema instanceof z.ZodOptional ||
      schema instanceof z.ZodDefault ||
      schema instanceof z.ZodPrefault
    ) {
      schema = schema.unwrap() as z.ZodType;
    }
  };
  for (const segment of path) {
    unwrap();
    if (schema instanceof z.ZodObject) {
      const next = (schema.shape as Record<string, z.ZodType | undefined>)[String(segment)];
      if (next === undefined) return [];
      schema = next;
    } else if (schema instanceof z.ZodRecord) {
      schema = schema.valueType as z.ZodType;
    } else if (schema instanceof z.ZodArray) {
      schema = schema.element as z.ZodType;
    } else {
      return [];
    }
  }
  unwrap();
  return schema instanceof z.ZodObject ? Object.keys(schema.shape) : [];
}

function describeJson(value: unknown): string {
  if (value === null) return 'null';
  if (Array.isArray(value)) return 'array';
  if (typeof value === 'number' && !Number.isInteger(value)) return `number ${String(value)}`;
  return typeof value;
}

function toProblems(issue: z.core.$ZodIssue): Problem[] {
  if (issue.code === 'unrecognized_keys') {
    // Strict objects: list the allowed keys, so a typo is easy to spot.
    const allowed = quoteList(allowedKeysAt(issue.path));
    return issue.keys.map((key) => ({
      path: formatPath([...issue.path, key]),
      message: `unknown key "${key}"; allowed keys: ${allowed}`,
    }));
  }
  if (issue.code === 'invalid_key') {
    return issue.issues.map((inner) => ({ path: formatPath(issue.path), message: inner.message }));
  }
  return [{ path: formatPath(issue.path), message: issue.message }];
}
