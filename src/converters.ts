import { statSync } from 'node:fs';
import { join } from 'node:path';
import { errorText } from './secrets';

/** Module contract from the design: one document in, one row out. */
export interface Converter {
  columns(params: Record<string, unknown>): unknown;
  convert(doc: unknown, params: Record<string, unknown>): unknown;
}

/** A "convert" entry ready to run: the module, its params, and the columns validation checked. */
export interface ConvertSpec {
  name: string;
  converter: Converter;
  params: Record<string, unknown>;
  columns: readonly string[];
}

export type ConverterResult =
  { ok: true; converter: Converter; file: string } | { ok: false; message: string };

/**
 * An allowlist rather than a check for "/" and "..": it also refuses names that
 * are special on Windows (drive prefixes like "C:x", alternate data streams).
 */
const SAFE_NAME = /^[A-Za-z0-9_-]+$/;

export function convertersDir(configDir: string): string {
  return join(configDir, 'converters');
}

/** Loads converters/<name>.js through Node's require; distinguishes every way loading can fail. */
export function loadConverter(dir: string, name: string): ConverterResult {
  if (!SAFE_NAME.test(name)) {
    return {
      ok: false,
      message: `converter name "${name}" is refused: use the file name of a module inside ${dir} (letters, digits, "_" and "-" only)`,
    };
  }
  const file = join(dir, `${name}.js`);
  let isFile = false;
  try {
    isFile = statSync(file).isFile();
  } catch {
    // Missing file or folder: reported below together with the expected path.
  }
  if (!isFile) {
    return { ok: false, message: `converter "${name}" not found: expected file ${file}` };
  }

  let loaded: unknown;
  try {
    // eslint-disable-next-line @typescript-eslint/no-require-imports -- converters are user modules resolved at run time
    loaded = require(file);
  } catch (err) {
    return {
      ok: false,
      message: `converter "${name}" threw while loading ${file}: ${errorText(err)}`,
    };
  }

  const exports =
    (typeof loaded === 'object' || typeof loaded === 'function') && loaded !== null
      ? (loaded as Record<string, unknown>)
      : {};
  const missing = ['columns', 'convert'].filter((fn) => typeof exports[fn] !== 'function');
  if (missing.length > 0) {
    const found = Object.keys(exports);
    return {
      ok: false,
      message:
        `converter "${name}" has wrong exports: it must export functions columns(params) and convert(doc, params); ` +
        `missing: ${missing.join(', ')}; found: ${found.length === 0 ? '(nothing)' : found.join(', ')}`,
    };
  }
  return { ok: true, converter: exports as unknown as Converter, file };
}

export type ColumnsResult = { ok: true; columns: string[] } | { ok: false; message: string };

export function converterColumns(
  name: string,
  converter: Converter,
  params: Record<string, unknown>,
): ColumnsResult {
  let columns: unknown;
  try {
    // A copy: the converter keeps the array it returned and could change it later.
    const returned = converter.columns(params);
    columns = Array.isArray(returned) ? [...(returned as unknown[])] : returned;
  } catch (err) {
    return {
      ok: false,
      message: `converter "${name}": columns() threw for these params: ${errorText(err)}`,
    };
  }
  if (
    !Array.isArray(columns) ||
    columns.length === 0 ||
    !columns.every((c): c is string => typeof c === 'string' && c !== '')
  ) {
    return {
      ok: false,
      message: `converter "${name}": columns() must return a non-empty array of column names, got ${describeValue(columns)}`,
    };
  }
  const duplicate = columns.find((c, i) => columns.indexOf(c) !== i);
  if (duplicate !== undefined) {
    return {
      ok: false,
      message: `converter "${name}": columns() returns column "${duplicate}" twice`,
    };
  }
  return { ok: true, columns };
}

function describeValue(value: unknown): string {
  // JSON.stringify returns undefined for undefined and functions, despite its type.
  const json = JSON.stringify(value) as string | undefined;
  return json ?? String(value);
}
