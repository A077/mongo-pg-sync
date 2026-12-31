import { types } from 'node:util';
import { BSON } from 'mongodb';

/** A document cannot be turned into a row; the message never holds document values. */
export class RowError extends Error {}

/** A value no rule covers and no column can hold; only a converter can return one. */
class NotStorable extends Error {
  constructor(readonly what: 'function' | 'symbol') {
    super(what);
  }
}

export interface ColumnSpec {
  name: string;
  /**
   * Dotted path in the document, for a "map" entry. Undefined for a "convert"
   * entry: the value is the converter result's own property of this name.
   */
  path?: string;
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
 * `source` is the document for "map" columns, the converter's plain-object
 * result for "convert" columns; both follow the same value rules.
 */
export function buildRowJson(source: unknown, spec: RowSpec, version: Date): string {
  const parts: string[] = [];
  for (const column of spec.columns) {
    const value =
      column.path === undefined ? ownValue(source, column.name) : readPath(source, column.path);
    if ((value === null || value === undefined) && spec.key.includes(column.name)) {
      // A NULL key never conflicts, so every run would insert another row.
      const reason =
        column.path === undefined
          ? 'convert() returned null or no value for it'
          : `path "${column.path}" is missing or null`;
      throw new RowError(`key column "${column.name}" is NULL: ${reason}`);
    }
    let json: string;
    try {
      if (column.kind === 'json') {
        json = value === undefined ? 'null' : jsonText(value);
      } else if (column.kind === 'array' && Array.isArray(value)) {
        json = arrayJson(value);
      } else {
        json = textJson(value);
      }
    } catch (err) {
      if (!(err instanceof NotStorable)) throw err;
      throw new RowError(`column "${column.name}" holds a ${err.what}, which cannot be stored`);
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

function ownValue(source: unknown, name: string): unknown {
  return isPlainObject(source) && Object.hasOwn(source, name) ? source[name] : undefined;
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
    case 'function':
      throw new NotStorable('function');
    case 'symbol':
      throw new NotStorable('symbol');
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
    case 'function':
      throw new NotStorable('function');
    case 'symbol':
      throw new NotStorable('symbol');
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
        // Decimal128 NaN and Infinity have no JSON number form, and the text
        // of an object posing as a BSON number could hold more JSON.
        return JSON_NUMBER.test(bson.text) ? bson.text : JSON.stringify(bson.text);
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

/** The number grammar of JSON (RFC 8259); every finite Decimal128 text matches it. */
const JSON_NUMBER = /^-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?$/;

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

/**
 * BSON classes are recognised by _bsontype, which bson keeps stable across
 * copies of the library. A Buffer or Uint8Array follows the rule of a BSON
 * Binary of the generic subtype.
 */
function bsonValue(value: object): BsonValue | undefined {
  const type = (value as { _bsontype?: unknown })._bsontype;
  switch (type) {
    case 'ObjectId':
      return { kind: 'text', text: (value as BSON.ObjectId).toHexString() };
    // String() once: the toString() of an object posing as one of these may
    // return a value that answers differently each time it becomes a string.
    case 'Decimal128':
      return { kind: 'number', text: String((value as { toString(): unknown }).toString()) };
    case 'Long':
      return { kind: 'number', text: String((value as { toString(): unknown }).toString()) };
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
  // A Buffer or Uint8Array from a converter. Without this rule it would become
  // Extended JSON text, which a bytea column accepts as bytes without a word.
  // isUint8Array also recognises arrays of another realm (a Jest sandbox).
  if (types.isUint8Array(value)) return { kind: 'binary', binary: new BSON.Binary(value) };
  return undefined;
}

export function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value) as unknown;
  return proto === Object.prototype || proto === null;
}

/** Types without a rule (Timestamp, regular expression, MinKey, ...) keep all their information. */
function extendedJson(value: object): string {
  return BSON.EJSON.stringify(value, { relaxed: false });
}
