import { BSON } from 'mongodb';

/** A document cannot be turned into a row; the message never holds document values. */
export class RowError extends Error {}

export interface ColumnSpec {
  name: string;
  /** Dotted path in the document. */
  path: string;
  /**
   * json: a json or jsonb column, the value is embedded as JSON. array: an
   * array column, a mapped array becomes a JSON array of element texts.
   * text: anything else, the value is a JSON string.
   */
  kind: 'text' | 'json' | 'array';
  /** The column's type as format_type gives it. */
  type: string;
}

export interface RowSpec {
  source: string;
  key: readonly string[];
  columns: readonly ColumnSpec[];
}

/**
 * The row as one JSON object for json_to_record: every scalar value of a
 * column that is not json or jsonb is a JSON string that PostgreSQL parses
 * with the type's input function, so numbers never pass through a JavaScript double.
 */
export function buildRowJson(doc: unknown, spec: RowSpec, version: Date): string {
  const parts: string[] = [];
  for (const column of spec.columns) {
    const value = readPath(doc, column.path);
    if ((value === null || value === undefined) && spec.key.includes(column.name)) {
      // A NULL key never conflicts, so every run would insert another row.
      throw new RowError(
        `key column "${column.name}" is NULL: path "${column.path}" is missing or null`,
      );
    }
    let json: string;
    if (column.kind === 'json') {
      json = value === undefined ? 'null' : jsonText(value);
    } else if (column.kind === 'array' && Array.isArray(value)) {
      json = arrayJson(value);
    } else {
      json = textJson(value);
    }
    parts.push(`${JSON.stringify(column.name)}:${json}`);
  }
  parts.push(`"_sync_version":${JSON.stringify(timestampText(version))}`);
  parts.push(`"_sync_source":${JSON.stringify(spec.source)}`);
  return `{${parts.join(',')}}`;
}

function textJson(value: unknown): string {
  const text = columnText(value);
  return text === null ? 'null' : JSON.stringify(text);
}

/**
 * json_to_record fills an array column from a JSON array and passes each
 * string element to the element type's input function, so elements get the
 * text of a scalar column (bytea as \x hex, years above 9999). Nested arrays
 * are further dimensions.
 */
function arrayJson(values: readonly unknown[]): string {
  return `[${values.map((v) => (Array.isArray(v) ? arrayJson(v) : textJson(v))).join(',')}]`;
}

/** Reads a dotted path as MongoDB does: numeric steps index arrays; a missing step gives undefined. */
export function readPath(doc: unknown, path: string): unknown {
  let value = doc;
  for (const step of path.split('.')) {
    if (Array.isArray(value) && /^\d+$/.test(step)) {
      value = value[Number(step)];
    } else if (isPlainObject(value) && Object.hasOwn(value, step)) {
      value = value[step];
    } else {
      return undefined;
    }
  }
  return value;
}

/** Text for a non-JSON column, read by the column type's input function; null for SQL NULL. */
export function columnText(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  switch (typeof value) {
    case 'string':
      return value;
    case 'number':
      return Object.is(value, -0) ? '-0' : String(value);
    case 'bigint':
    case 'boolean':
      return String(value);
  }
  if (value instanceof Date) return timestampText(value);
  const bson = bsonValue(value);
  if (bson !== undefined) {
    if (bson.kind === 'binary') return `\\x${bson.binary.toString('hex')}`;
    return bson.text;
  }
  if (Array.isArray(value) || isPlainObject(value)) return jsonText(value);
  return extendedJson(value);
}

/** JSON text of any value, applying the value rules at every depth. */
export function jsonText(value: unknown): string {
  if (value === null || value === undefined) return 'null';
  switch (typeof value) {
    case 'string':
      return JSON.stringify(value);
    case 'number':
      if (!Number.isFinite(value)) return JSON.stringify(String(value));
      return Object.is(value, -0) ? '-0' : JSON.stringify(value);
    case 'bigint':
      return value.toString();
    case 'boolean':
      return String(value);
  }
  if (value instanceof Date) {
    if (Number.isNaN(value.getTime())) throw new RowError(invalidDate);
    return JSON.stringify(value.toISOString());
  }
  if (Array.isArray(value)) return `[${value.map(jsonText).join(',')}]`;
  const bson = bsonValue(value);
  if (bson !== undefined) {
    switch (bson.kind) {
      case 'binary':
        return JSON.stringify(bson.binary.toString('base64'));
      case 'number':
        // Decimal128 NaN and Infinity have no JSON number form.
        return /^-?\d/.test(bson.text) ? bson.text : JSON.stringify(bson.text);
      case 'text':
        return JSON.stringify(bson.text);
    }
  }
  if (isPlainObject(value)) {
    const members = Object.entries(value)
      .filter(([, v]) => v !== undefined)
      .map(([k, v]) => `${JSON.stringify(k)}:${jsonText(v)}`);
    return `{${members.join(',')}}`;
  }
  return extendedJson(value);
}

const invalidDate = 'date outside the range JavaScript can represent';

/**
 * PostgreSQL timestamptz input for a date, with milliseconds. toISOString is
 * not used: PostgreSQL reads neither its "+012345" nor its "-000001" years.
 */
export function timestampText(date: Date): string {
  if (Number.isNaN(date.getTime())) throw new RowError(invalidDate);
  const pad = (n: number, width = 2) => String(n).padStart(width, '0');
  const year = date.getUTCFullYear();
  const bc = year <= 0;
  return (
    `${pad(bc ? 1 - year : year, 4)}-${pad(date.getUTCMonth() + 1)}-${pad(date.getUTCDate())} ` +
    `${pad(date.getUTCHours())}:${pad(date.getUTCMinutes())}:${pad(date.getUTCSeconds())}.` +
    `${pad(date.getUTCMilliseconds(), 3)}+00${bc ? ' BC' : ''}`
  );
}

type BsonValue =
  { kind: 'binary'; binary: BSON.Binary } | { kind: 'number' | 'text'; text: string };

/** BSON classes are recognised by _bsontype, which bson keeps stable across copies of the library. */
function bsonValue(value: object): BsonValue | undefined {
  const type = (value as { _bsontype?: unknown })._bsontype;
  switch (type) {
    case 'ObjectId':
      return { kind: 'text', text: (value as BSON.ObjectId).toHexString() };
    case 'Decimal128':
      return { kind: 'number', text: (value as BSON.Decimal128).toString() };
    case 'Long':
      return { kind: 'number', text: (value as BSON.Long).toString() };
    case 'Int32':
    case 'Double': {
      const n = (value as BSON.Int32 | BSON.Double).valueOf();
      return { kind: 'number', text: Object.is(n, -0) ? '-0' : String(n) };
    }
    case 'Binary': {
      const binary = value as BSON.Binary;
      if (binary.sub_type === BSON.Binary.SUBTYPE_UUID && binary.length() === 16) {
        return { kind: 'text', text: binary.toUUID().toHexString() };
      }
      return { kind: 'binary', binary };
    }
  }
  return undefined;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value) as unknown;
  return proto === Object.prototype || proto === null;
}

/** Types without a rule (Timestamp, regular expression, MinKey, ...) keep all their information. */
function extendedJson(value: unknown): string {
  return BSON.EJSON.stringify(value, { relaxed: false });
}
