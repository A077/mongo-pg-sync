/** The whole connection string, raw and percent-decoded. */
export function wholeStringSecrets(uri: string): string[] {
  return [...new Set([uri, safeDecode(uri)])].filter((s) => s !== '');
}

/**
 * Strings that must never be printed for a connection string: the whole value
 * and its password, raw and percent-decoded. The password is cut out by hand
 * instead of with URL, so it is found in malformed strings too.
 */
export function connectionSecrets(uri: string): string[] {
  const candidates = [uri];
  const afterScheme = uri.indexOf('://');
  const rest = afterScheme === -1 ? uri : uri.slice(afterScheme + 3);
  const at = rest.lastIndexOf('@');
  if (at !== -1) {
    const userinfo = rest.slice(0, at);
    const colon = userinfo.indexOf(':');
    if (colon !== -1) candidates.push(userinfo.slice(colon + 1));
  }
  for (const match of uri.matchAll(/[?&]password=([^&#]*)/g)) {
    if (match[1] !== undefined) candidates.push(match[1]);
  }
  const withDecoded = candidates.flatMap((value) => [value, safeDecode(value)]);
  return [...new Set(withDecoded)].filter((s) => s !== '');
}

/**
 * True when an "@" comes after the first "/", "?" or "#" that follows "://".
 * The driver splits userinfo from host at that first delimiter, so an
 * unencoded one of these characters in a password turns password pieces into
 * host, port or path (postgres://u:2024/Summer@h/db is read as host "u", port 2024).
 * Without "://", any "@" counts: pg takes most of postgresql:u:2024/x@h/db as
 * the database name, which the server then prints in "database ... does not exist".
 */
export function isAmbiguousUri(uri: string): boolean {
  const scheme = uri.indexOf('://');
  if (scheme === -1) return uri.includes('@');
  const rest = uri.slice(scheme + 3);
  const delimiter = rest.search(/[/?#]/);
  return delimiter !== -1 && rest.includes('@', delimiter);
}

/**
 * Replaces each secret with "***", in any letter case: PostgreSQL folds an
 * unquoted name to lower case before it quotes the name in a message (42P01).
 * Longest first, across every list given, so a secret inside another one (a
 * password inside its connection string, one password the start of the
 * other) does not leave the rest of the longer one behind.
 */
export function redact(text: string, secrets: readonly string[]): string {
  const longestFirst = secrets.filter((s) => s !== '').sort((a, b) => b.length - a.length);
  if (longestFirst.length === 0) return text;
  // Secrets are literal text; a function as replacement keeps "$&" in it literal too.
  const pattern = new RegExp(longestFirst.map(escapeRegExp).join('|'), 'gi');
  return text.replace(pattern, () => '***');
}

function escapeRegExp(text: string): string {
  return text.replace(/[\\^$.*+?()[\]{}|]/g, '\\$&');
}

/**
 * The useful part of any thrown value, without a stack. Never throws: a
 * converter can throw anything, also an object that String() refuses
 * (Object.create(null)) or one whose properties throw when read.
 */
export function errorText(err: unknown): string {
  try {
    return describeThrown(err);
  } catch {
    return 'a value that cannot be turned into text';
  }
}

function describeThrown(err: unknown): string {
  // Checked by shape, not instanceof: errors from another realm (Node core
  // errors seen inside a Jest sandbox) fail instanceof Error.
  if (typeof err !== 'object' || err === null || !('message' in err)) return String(err);
  const { message, errors, code, name } = err as {
    message: unknown;
    errors?: unknown;
    code?: unknown;
    name?: unknown;
  };
  if (typeof message === 'string' && message !== '') return message;
  // Node reports a refused localhost connection as an AggregateError with an
  // empty message (one attempt per address family).
  if (Array.isArray(errors)) {
    const inner = errors.map(describeThrown).filter((m) => m !== '');
    if (inner.length > 0) return [...new Set(inner)].join('; ');
  }
  if (typeof code === 'string') return code;
  return typeof name === 'string' ? name : 'unknown error';
}

function safeDecode(value: string): string {
  try {
    return decodeURIComponent(value);
  } catch {
    return value;
  }
}
