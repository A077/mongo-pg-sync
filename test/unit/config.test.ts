import { join } from 'node:path';
import { ConfigFileError, parseConfig, readConfigFile, type Config } from '../../src/config';
import { FIXTURES, exampleConfig, messagesOf, type ExampleConfig } from './helpers';

describe('config schema', () => {
  it('accepts the example config from the design', () => {
    const result = parseConfig(exampleConfig());
    expect(result).toEqual({ ok: true, config: expect.any(Object) as unknown });
    if (!result.ok) return;
    const config: Config = result.config;
    expect(config.postgres.tables.actions?.from[0]?.convert).toEqual({
      name: 'toAction',
      params: { type: 'order' },
    });
  });

  it('applies every sync default when the block is omitted', () => {
    const data = exampleConfig();
    delete data.sync;
    const result = parseConfig(data);
    expect(result.ok && result.config.sync).toEqual({
      batchSize: 1000,
      intervalMs: 30000,
      safetyMarginMs: 10000,
      overlapMs: 300000,
      maxReplicationWaitMs: 30000,
    });
  });

  it('fills the missing fields of a partial sync block with defaults', () => {
    const data = exampleConfig();
    data.sync = { batchSize: 50 };
    const result = parseConfig(data);
    expect(result.ok && result.config.sync).toEqual({
      batchSize: 50,
      intervalMs: 30000,
      safetyMarginMs: 10000,
      overlapMs: 300000,
      maxReplicationWaitMs: 30000,
    });
  });

  it('accepts overlapMs and safetyMarginMs per source', () => {
    const data = exampleConfig();
    data.mongo.sources.orders = {
      collection: 'orders',
      cursor: 'updatedAt',
      overlapMs: 0,
      safetyMarginMs: 2000,
    };
    const result = parseConfig(data);
    expect(result.ok && result.config.mongo.sources.orders).toEqual({
      collection: 'orders',
      cursor: 'updatedAt',
      overlapMs: 0,
      safetyMarginMs: 2000,
    });
  });

  it('refuses a time setting above 2147483647 ms, the longest Node timer, and accepts that value', () => {
    const data = exampleConfig();
    const over = 2147483648;
    data.sync = {
      intervalMs: over,
      safetyMarginMs: over,
      overlapMs: over,
      maxReplicationWaitMs: over,
    };
    data.mongo.sources.orders = {
      collection: 'orders',
      cursor: 'updatedAt',
      overlapMs: over,
      safetyMarginMs: over,
    };
    expect(messagesOf(parseConfig(data))).toEqual([
      'mongo.sources.orders.overlapMs: must be at most 2147483647',
      'mongo.sources.orders.safetyMarginMs: must be at most 2147483647',
      'sync.intervalMs: must be at most 2147483647',
      'sync.safetyMarginMs: must be at most 2147483647',
      'sync.overlapMs: must be at most 2147483647',
      'sync.maxReplicationWaitMs: must be at most 2147483647',
    ]);

    const max = 2147483647;
    data.sync = { intervalMs: max, safetyMarginMs: max, overlapMs: max, maxReplicationWaitMs: max };
    data.mongo.sources.orders = {
      collection: 'orders',
      cursor: 'updatedAt',
      overlapMs: max,
      safetyMarginMs: max,
    };
    expect(parseConfig(data).ok).toBe(true);
  });

  it('reports an unknown key with its path and the allowed keys', () => {
    const data = exampleConfig();
    data.sync = { overlapMS: 1000 };
    expect(messagesOf(parseConfig(data))).toEqual([
      'sync.overlapMS: unknown key "overlapMS"; allowed keys: "batchSize", "intervalMs", "safetyMarginMs", "overlapMs", "maxReplicationWaitMs"',
    ]);
  });

  it('reports an unknown key inside a source, a from entry and the top level', () => {
    const data = exampleConfig();
    data.mongo.sources.orders = { collection: 'orders', cursor: 'updatedAt', batchSize: 5 };
    data.postgres.tables.customers.from[0] = {
      source: 'customers',
      map: { id: '_id' },
      params: {},
    };
    data.syncorder = [];
    expect(messagesOf(parseConfig(data))).toEqual([
      'mongo.sources.orders.batchSize: unknown key "batchSize"; allowed keys: "collection", "cursor", "overlapMs", "safetyMarginMs"',
      'postgres.tables.customers.from[0].params: unknown key "params"; allowed keys: "source", "map", "convert"',
      'syncorder: unknown key "syncorder"; allowed keys: "mongo", "postgres", "syncOrder", "sync"',
    ]);
  });

  it('requires exactly one of map / convert in a from entry', () => {
    const data = exampleConfig();
    data.postgres.tables.customers.from[0] = { source: 'customers' };
    data.postgres.tables.actions.from[0] = {
      source: 'orders',
      map: { source: 'kind' },
      convert: { name: 'toAction' },
    };
    expect(messagesOf(parseConfig(data))).toEqual([
      'postgres.tables.customers.from[0]: set exactly one of "map" or "convert" (neither is set)',
      'postgres.tables.actions.from[0]: set exactly one of "map" or "convert" (both are set)',
    ]);
  });

  it('defaults converter params to an empty object', () => {
    const data = exampleConfig();
    data.postgres.tables.actions.from[0] = { source: 'orders', convert: { name: 'toAction' } };
    const result = parseConfig(data);
    expect(result.ok && result.config.postgres.tables.actions?.from[0]?.convert?.params).toEqual(
      {},
    );
  });

  it('reports missing, mistyped and out-of-range values with readable messages', () => {
    const data = exampleConfig();
    delete (data.mongo as Partial<typeof data.mongo>).uriEnv;
    data.mongo.readPreference = 'secondaryPrefered';
    data.sync = { batchSize: 0, intervalMs: 1.5 };
    data.postgres.tables.customers.key = 'id';
    expect(messagesOf(parseConfig(data))).toEqual([
      'mongo.uriEnv: is required',
      'mongo.readPreference: must be one of "primary", "primaryPreferred", "secondary", "secondaryPreferred", "nearest", got "secondaryPrefered"',
      'postgres.tables.customers.key: expected array, got string',
      'sync.batchSize: must be at least 1',
      'sync.intervalMs: expected int, got number 1.5',
    ]);
  });

  it('refuses a table name with more than one dot', () => {
    const data = exampleConfig();
    data.postgres.tables['db.sales.orders'] = data.postgres.tables.customers;
    expect(messagesOf(parseConfig(data))).toEqual([
      'postgres.tables["db.sales.orders"]: table name must be "table" or "schema.table"',
    ]);
  });

  it('refuses duplicate key columns and empty lists', () => {
    const data = exampleConfig();
    data.postgres.tables['sales.orders'] = { key: ['id', 'id'], from: [] };
    data.syncOrder = [[]];
    expect(messagesOf(parseConfig(data))).toEqual([
      'postgres.tables["sales.orders"].key: key lists the same column twice',
      'postgres.tables["sales.orders"].from: list at least one source',
      'syncOrder[0]: a group must list at least one source',
    ]);
  });

  it('refuses an empty sources object', () => {
    const data = exampleConfig();
    data.mongo.sources = {};
    expect(messagesOf(parseConfig(data))).toEqual(['mongo.sources: define at least one source']);
  });

  it('refuses an empty tables object', () => {
    const data = exampleConfig();
    data.postgres.tables = {} as ExampleConfig['postgres']['tables'];
    expect(messagesOf(parseConfig(data))).toEqual(['postgres.tables: define at least one table']);
  });

  it('refuses an empty map', () => {
    const data = exampleConfig();
    data.postgres.tables.customers.from[0] = { source: 'customers', map: {} };
    expect(messagesOf(parseConfig(data))).toEqual([
      'postgres.tables.customers.from[0].map: define at least one column',
    ]);
  });

  it('refuses a uriEnv that is not an environment variable name', () => {
    const data = exampleConfig();
    data.postgres.uriEnv = 'postgres://localhost/db';
    expect(messagesOf(parseConfig(data))).toEqual([
      'postgres.uriEnv: must be an environment variable name (letters, digits, "_")',
    ]);
  });
});

describe('config file', () => {
  const dir = join(FIXTURES, 'files');

  it('names the path when the file does not exist', () => {
    const path = join(dir, 'missing.json');
    expect(() => readConfigFile(path)).toThrow(
      new ConfigFileError(`cannot read config file ${path}: file not found`),
    );
  });

  it('names the path when the file is not JSON', () => {
    const path = join(dir, 'broken.json');
    expect(() => readConfigFile(path)).toThrow(
      new RegExp(`^config file ${escape(path)} is not valid JSON: .+`),
    );
  });

  it('accepts a file saved with a byte order mark', () => {
    const path = join(dir, 'bom.json');
    expect(readConfigFile(path)).toEqual({ a: 1 });
  });
});

function escape(text: string): string {
  return text.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
}
