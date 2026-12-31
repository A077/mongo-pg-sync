import { sep } from 'node:path';
import { parseConfig, type Config } from '../../src/config';
import { validateOffline } from '../../src/validate-offline';
import { CONVERTERS, exampleConfig, lines, type ExampleConfig } from './helpers';

function check(data: ExampleConfig): string[] {
  const parsed = parseConfig(data);
  if (!parsed.ok) throw new Error(`fixture has a shape error: ${JSON.stringify(parsed.problems)}`);
  return lines(validateOffline(parsed.config, CONVERTERS).problems);
}

const DEFINED = 'defined sources: "customers", "orders", "visits"';

describe('offline validation', () => {
  it('finds nothing wrong in the example config and resolves converter columns', () => {
    const parsed = parseConfig(exampleConfig());
    const result = validateOffline((parsed as { config: Config }).config, CONVERTERS);
    expect(result.problems).toEqual([]);
    expect(
      result.tables.map((t) => ({
        name: t.name,
        key: t.key,
        entries: t.entries.map((e) => [e.label, e.columns]),
      })),
    ).toEqual([
      {
        name: 'customers',
        key: ['id'],
        entries: [['from[0] (source "customers")', ['id', 'country']]],
      },
      {
        name: 'actions',
        key: ['source', 'source_id'],
        entries: [
          ['from[0] (source "orders")', ['source', 'source_id', 'occurred_at']],
          ['from[1] (source "visits")', ['source', 'source_id', 'occurred_at']],
        ],
      },
    ]);
  });

  it('reports an unknown source in from and lists the defined ones', () => {
    const data = exampleConfig();
    data.postgres.tables.actions.from[1] = {
      source: 'visit',
      convert: { name: 'toAction', params: { type: 'visit' } },
    };
    expect(check(data)).toEqual([
      `postgres.tables.actions.from[1].source: unknown source "visit"; ${DEFINED}`,
      'mongo.sources.visits: source "visits" is not used by any table',
    ]);
  });

  it('reports a source in syncOrder that is not defined', () => {
    const data = exampleConfig();
    data.syncOrder = [['customers'], ['orders', 'visits', 'payments']];
    expect(check(data)).toEqual([`syncOrder[1][2]: unknown source "payments"; ${DEFINED}`]);
  });

  it('reports a source used by a table but absent from syncOrder', () => {
    const data = exampleConfig();
    data.syncOrder = [['customers'], ['orders']];
    expect(check(data)).toEqual([
      'syncOrder: source "visits" feeds table "actions" but is not listed in any group',
    ]);
  });

  it('reports a source listed twice in syncOrder', () => {
    const data = exampleConfig();
    data.syncOrder = [
      ['customers', 'orders'],
      ['orders', 'visits'],
    ];
    expect(check(data)).toEqual([
      'syncOrder[1][0]: source "orders" is listed more than once (first at syncOrder[0][1])',
    ]);
  });

  it('reports a missing converter', () => {
    const data = exampleConfig();
    data.postgres.tables.actions.from[0] = { source: 'orders', convert: { name: 'toOrder' } };
    const [problem] = check(data);
    expect(problem).toMatch(
      /^postgres\.tables\.actions\.from\[0\]\.convert\.name: converter "toOrder" not found: expected file .*toOrder\.js$/,
    );
  });

  it('reports a converter whose columns() throws on its params, at the params path', () => {
    const data = exampleConfig();
    data.postgres.tables.actions.from[1] = { source: 'visits', convert: { name: 'toAction' } };
    expect(check(data)).toEqual([
      'postgres.tables.actions.from[1].convert.params: converter "toAction": columns() threw for these params: params.type must be a string',
    ]);
  });

  it('reports a key column that a mapping does not produce', () => {
    const data = exampleConfig();
    data.postgres.tables.customers.from[0] = { source: 'customers', map: { country: 'country' } };
    expect(check(data)).toEqual([
      'postgres.tables.customers.from[0]: key column "id" is not produced by this entry; it produces: "country"',
    ]);
  });

  it('reports a key column that a converter does not produce', () => {
    const data = exampleConfig();
    data.postgres.tables.actions.key = ['source', 'id'];
    expect(check(data)).toEqual([
      'postgres.tables.actions.from[0]: key column "id" is not produced by this entry; it produces: "source", "source_id", "occurred_at"',
      'postgres.tables.actions.from[1]: key column "id" is not produced by this entry; it produces: "source", "source_id", "occurred_at"',
    ]);
  });

  it('reports a mapping that writes a reserved _sync_ column', () => {
    const data = exampleConfig();
    data.postgres.tables.customers.from[0] = {
      source: 'customers',
      map: { id: '_id', _sync_version: 'updatedAt' },
    };
    expect(check(data)).toEqual([
      'postgres.tables.customers.from[0].map._sync_version: column "_sync_version" is reserved: columns starting with "_sync_" are filled by the tool',
    ]);
  });

  it('reports a converter that produces a reserved _sync_ column', () => {
    const data = exampleConfig();
    data.postgres.tables.customers.from[0] = { source: 'customers', convert: { name: 'reserved' } };
    expect(check(data)).toEqual([
      'postgres.tables.customers.from[0].convert.name: converter "reserved" produces reserved column "_sync_source": columns starting with "_sync_" are filled by the tool',
    ]);
  });

  it('reports the same source twice in one table', () => {
    const data = exampleConfig();
    data.postgres.tables.actions.from[1] = {
      source: 'orders',
      convert: { name: 'toAction', params: { type: 'refund' } },
    };
    expect(check(data)).toEqual([
      'postgres.tables.actions.from[1].source: source "orders" already feeds this table at from[0]; checkpoints are kept per source and table, so a source may appear only once per table',
      'mongo.sources.visits: source "visits" is not used by any table',
    ]);
  });

  it('allows one source to feed several tables', () => {
    const data = exampleConfig();
    data.postgres.tables.order_ids = {
      key: ['id'],
      from: [{ source: 'orders', map: { id: '_id' } }],
    };
    expect(check(data)).toEqual([]);
  });

  it('reports a defined source that no table uses', () => {
    const data = exampleConfig();
    data.mongo.sources.payments = { collection: 'payments', cursor: 'updatedAt' };
    data.syncOrder = [['customers'], ['orders', 'visits'], ['payments']];
    expect(check(data)).toEqual([
      'mongo.sources.payments: source "payments" is not used by any table',
    ]);
  });

  it('reports every mistake of a config at once', () => {
    const data = exampleConfig();
    data.mongo.sources.payments = { collection: 'payments', cursor: 'updatedAt' };
    data.postgres.tables.customers = {
      key: ['id'],
      from: [
        { source: 'customer', map: { id: '_id', _sync_source: 'x' } },
        { source: 'customer', map: { country: 'address.country' } },
      ],
    };
    data.postgres.tables.actions.from = [
      { source: 'orders', convert: { name: 'toOrder' } },
      { source: 'visits', convert: { name: '../toAction' } },
      { source: 'orders', convert: { name: 'wrongExports' } },
    ];
    data.syncOrder = [
      ['customers', 'orders'],
      ['orders', 'refunds'],
    ];

    expect(check(data)).toEqual([
      `postgres.tables.customers.from[0].source: unknown source "customer"; defined sources: "customers", "orders", "visits", "payments"`,
      'postgres.tables.customers.from[0].map._sync_source: column "_sync_source" is reserved: columns starting with "_sync_" are filled by the tool',
      `postgres.tables.customers.from[1].source: unknown source "customer"; defined sources: "customers", "orders", "visits", "payments"`,
      'postgres.tables.customers.from[1].source: source "customer" already feeds this table at from[0]; checkpoints are kept per source and table, so a source may appear only once per table',
      'postgres.tables.customers.from[1]: key column "id" is not produced by this entry; it produces: "country"',
      `postgres.tables.actions.from[0].convert.name: converter "toOrder" not found: expected file ${CONVERTERS}${sep}toOrder.js`,
      `postgres.tables.actions.from[1].convert.name: converter name "../toAction" is refused: use the file name of a module inside ${CONVERTERS} (letters, digits, "_" and "-" only)`,
      'postgres.tables.actions.from[2].source: source "orders" already feeds this table at from[0]; checkpoints are kept per source and table, so a source may appear only once per table',
      'postgres.tables.actions.from[2].convert.name: converter "wrongExports" has wrong exports: it must export functions columns(params) and convert(doc, params); missing: convert; found: columns, transform',
      'syncOrder[1][0]: source "orders" is listed more than once (first at syncOrder[0][1])',
      `syncOrder[1][1]: unknown source "refunds"; defined sources: "customers", "orders", "visits", "payments"`,
      'syncOrder: source "visits" feeds table "actions" but is not listed in any group',
      'mongo.sources.customers: source "customers" is not used by any table',
      'mongo.sources.payments: source "payments" is not used by any table',
    ]);
  });
});
