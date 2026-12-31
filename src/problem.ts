/** One validation problem: where in the config it is and what is wrong. */
export interface Problem {
  path: string;
  message: string;
}

const IDENTIFIER = /^[A-Za-z_$][A-Za-z0-9_$]*$/;

/**
 * Formats a config path the way a user would write it in JavaScript:
 * postgres.tables.actions.from[1].source. Keys that are not plain identifiers
 * (for example "sales.orders") are quoted, so the path stays unambiguous.
 */
export function formatPath(segments: readonly PropertyKey[]): string {
  let out = '';
  for (const segment of segments) {
    if (typeof segment === 'number') {
      out += `[${String(segment)}]`;
    } else {
      const key = String(segment);
      if (IDENTIFIER.test(key)) {
        out += out === '' ? key : `.${key}`;
      } else {
        out += `[${JSON.stringify(key)}]`;
      }
    }
  }
  return out;
}

export function quoteList(names: readonly string[]): string {
  return names.length === 0 ? '(none)' : names.map((n) => JSON.stringify(n)).join(', ');
}
