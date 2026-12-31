import type { Config } from './config';
import { converterColumns, loadConverter, type ConvertSpec } from './converters';
import { formatPath, quoteList, type Problem } from './problem';

export const RESERVED_PREFIX = '_sync_';

/** Columns one "from" entry writes, with the config path to blame for each. */
export interface ResolvedEntry {
  /** null when the converter could not be loaded; that is already a problem. */
  columns: string[] | null;
  /** Config path reported when a column of this entry is missing in PostgreSQL. */
  columnPath: (column: string) => string;
  /** How the entry is named in messages, e.g. `from[1] (source "visits")`. */
  label: string;
  /**
   * For a "convert" entry whose converter loaded and whose columns() succeeded:
   * what run calls, with exactly the columns checked here.
   */
  convert?: ConvertSpec;
}

export interface ResolvedTable {
  name: string;
  key: string[];
  entries: ResolvedEntry[];
}

export interface OfflineResult {
  problems: Problem[];
  tables: ResolvedTable[];
}

/**
 * Cross-reference checks that need no connection. Every rule runs on the whole
 * config, so one run reports all problems.
 */
export function validateOffline(config: Config, convertersDir: string): OfflineResult {
  const problems: Problem[] = [];
  const report = (path: PropertyKey[], message: string) => {
    problems.push({ path: formatPath(path), message });
  };
  const sourceNames = Object.keys(config.mongo.sources);
  const usedBy = new Map<string, string[]>();
  const tables: ResolvedTable[] = [];

  for (const [tableName, table] of Object.entries(config.postgres.tables)) {
    const tablePath = ['postgres', 'tables', tableName];
    const firstIndexOfSource = new Map<string, number>();
    const entries: ResolvedEntry[] = [];

    table.from.forEach((entry, index) => {
      const entryPath = [...tablePath, 'from', index];
      const label = `from[${String(index)}] (source "${entry.source}")`;

      if (!sourceNames.includes(entry.source)) {
        report(
          [...entryPath, 'source'],
          `unknown source "${entry.source}"; defined sources: ${quoteList(sourceNames)}`,
        );
      } else {
        const tablesOfSource = usedBy.get(entry.source) ?? [];
        if (!tablesOfSource.includes(tableName)) tablesOfSource.push(tableName);
        usedBy.set(entry.source, tablesOfSource);
      }

      const first = firstIndexOfSource.get(entry.source);
      if (first === undefined) {
        firstIndexOfSource.set(entry.source, index);
      } else {
        report(
          [...entryPath, 'source'],
          `source "${entry.source}" already feeds this table at from[${String(first)}]; ` +
            'checkpoints are kept per source and table, so a source may appear only once per table',
        );
      }

      let columns: string[] | null = null;
      let ready: ConvertSpec | undefined;
      let columnPath: (column: string) => string;
      if (entry.map !== undefined) {
        columns = Object.keys(entry.map);
        columnPath = (column) => formatPath([...entryPath, 'map', column]);
        for (const column of columns) {
          if (column.startsWith(RESERVED_PREFIX)) {
            report(
              [...entryPath, 'map', column],
              `column "${column}" is reserved: columns starting with "${RESERVED_PREFIX}" are filled by the tool`,
            );
          }
        }
      } else {
        // The schema guarantees exactly one of map / convert.
        const convert = entry.convert as NonNullable<typeof entry.convert>;
        const namePath = [...entryPath, 'convert', 'name'];
        columnPath = () => formatPath(namePath);
        const loaded = loadConverter(convertersDir, convert.name);
        if (!loaded.ok) {
          report(namePath, loaded.message);
        } else {
          const result = converterColumns(convert.name, loaded.converter, convert.params);
          if (!result.ok) {
            report([...entryPath, 'convert', 'params'], result.message);
          } else {
            columns = result.columns;
            ready = {
              name: convert.name,
              converter: loaded.converter,
              params: convert.params,
              columns,
            };
            for (const column of columns) {
              if (column.startsWith(RESERVED_PREFIX)) {
                report(
                  namePath,
                  `converter "${convert.name}" produces reserved column "${column}": columns starting with "${RESERVED_PREFIX}" are filled by the tool`,
                );
              }
            }
          }
        }
      }

      if (columns !== null) {
        for (const keyColumn of table.key) {
          if (!columns.includes(keyColumn)) {
            report(
              entryPath,
              `key column "${keyColumn}" is not produced by this entry; it produces: ${quoteList(columns)}`,
            );
          }
        }
      }

      entries.push({ columns, columnPath, label, convert: ready });
    });

    tables.push({ name: tableName, key: table.key, entries });
  }

  const firstPosition = new Map<string, string>();
  config.syncOrder.forEach((group, groupIndex) => {
    group.forEach((source, index) => {
      const path = ['syncOrder', groupIndex, index];
      if (!sourceNames.includes(source)) {
        report(path, `unknown source "${source}"; defined sources: ${quoteList(sourceNames)}`);
        return;
      }
      const first = firstPosition.get(source);
      if (first !== undefined) {
        report(path, `source "${source}" is listed more than once (first at ${first})`);
      } else {
        firstPosition.set(source, formatPath(path));
      }
    });
  });

  for (const [source, tableNames] of usedBy) {
    if (!firstPosition.has(source)) {
      report(
        ['syncOrder'],
        `source "${source}" feeds ${tableNames.map((t) => `table "${t}"`).join(', ')} but is not listed in any group`,
      );
    }
  }

  for (const source of sourceNames) {
    if (!usedBy.has(source)) {
      report(['mongo', 'sources', source], `source "${source}" is not used by any table`);
    }
  }

  return { problems, tables };
}
