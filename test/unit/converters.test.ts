import { join } from 'node:path';
import { converterColumns, loadConverter } from '../../src/converters';
import { CONVERTERS } from './helpers';

function load(name: string) {
  return loadConverter(CONVERTERS, name);
}

describe('converter loading', () => {
  it('loads a .js converter with a plain require and calls both functions', () => {
    const result = load('toAction');
    if (!result.ok) throw new Error(result.message);
    expect(result.file).toBe(join(CONVERTERS, 'toAction.js'));
    expect(converterColumns('toAction', result.converter, { type: 'order' })).toEqual({
      ok: true,
      columns: ['source', 'source_id', 'occurred_at'],
    });
    expect(
      result.converter.convert(
        { _id: 7, updatedAt: '2026-01-01T00:00:00Z' },
        {
          type: 'order',
        },
      ),
    ).toEqual({ source: 'order', source_id: '7', occurred_at: '2026-01-01T00:00:00Z' });
  });

  it.each(['../toAction', '..', 'sub/toAction', 'sub\\toAction', 'C:toAction', 'toAction.js', ''])(
    'refuses the name %j, which could leave the converters folder',
    (name) => {
      expect(load(name)).toEqual({
        ok: false,
        message: `converter name "${name}" is refused: use the file name of a module inside ${CONVERTERS} (letters, digits, "_" and "-" only)`,
      });
    },
  );

  it('reports a missing file with the path it expected', () => {
    expect(load('toOrder')).toEqual({
      ok: false,
      message: `converter "toOrder" not found: expected file ${join(CONVERTERS, 'toOrder.js')}`,
    });
  });

  it('reports a converter that throws while loading', () => {
    expect(load('throwsOnLoad')).toEqual({
      ok: false,
      message: `converter "throwsOnLoad" threw while loading ${join(CONVERTERS, 'throwsOnLoad.js')}: cannot find lookup table`,
    });
  });

  it('reports wrong exports and lists what the module has', () => {
    expect(load('wrongExports')).toEqual({
      ok: false,
      message:
        'converter "wrongExports" has wrong exports: it must export functions columns(params) and convert(doc, params); missing: convert; found: columns, transform',
    });
  });

  it('reports columns() throwing on the given params', () => {
    const result = load('toAction');
    if (!result.ok) throw new Error(result.message);
    expect(converterColumns('toAction', result.converter, { kind: 'order' })).toEqual({
      ok: false,
      message:
        'converter "toAction": columns() threw for these params: params.type must be a string',
    });
  });

  it('reports columns() returning something other than column names', () => {
    const result = load('columnsNotArray');
    if (!result.ok) throw new Error(result.message);
    expect(converterColumns('columnsNotArray', result.converter, {})).toEqual({
      ok: false,
      message:
        'converter "columnsNotArray": columns() must return a non-empty array of column names, got "id"',
    });
  });

  it('keeps its own copy of the columns, so the converter cannot change them later', () => {
    const returned = ['id', 'name'];
    const converter = { columns: () => returned, convert: () => ({}) };
    const result = converterColumns('changing', converter, {});
    returned.push('extra');
    returned[0] = 'other';
    expect(result).toEqual({ ok: true, columns: ['id', 'name'] });
  });
});
