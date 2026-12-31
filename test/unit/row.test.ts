import { BSON, Binary, Decimal128, Long, ObjectId, Timestamp, UUID } from 'mongodb';
import {
  RowError,
  buildRowJson,
  columnText,
  jsonText,
  readPath,
  timestampText,
} from '../../src/row';

describe('readPath', () => {
  const doc = { a: { b: { c: 1 } }, list: [{ name: 'x' }], nil: null };

  it('reads nested fields and array positions', () => {
    expect(readPath(doc, 'a.b.c')).toBe(1);
    expect(readPath(doc, 'list.0.name')).toBe('x');
  });

  it('gives undefined for a missing step, a step through a scalar or an inherited property', () => {
    expect(readPath(doc, 'a.x.c')).toBeUndefined();
    expect(readPath(doc, 'a.b.c.d')).toBeUndefined();
    expect(readPath(doc, 'nil.x')).toBeUndefined();
    expect(readPath(doc, 'list.name')).toBeUndefined();
    expect(readPath(doc, 'constructor')).toBeUndefined();
  });
});

describe('columnText (non-JSON columns)', () => {
  it.each<[string, unknown, string | null]>([
    ['null', null, null],
    ['undefined', undefined, null],
    ['string', 'a\u0000b', 'a\u0000b'],
    ['boolean', true, 'true'],
    ['double', 0.1, '0.1'],
    ['negative zero', -0, '-0'],
    ['NaN', NaN, 'NaN'],
    ['infinity', -Infinity, '-Infinity'],
    ['bigint above 2^53', 9007199254740993n, '9007199254740993'],
    ['Long', Long.fromString('-9223372036854775808'), '-9223372036854775808'],
    ['ObjectId', new ObjectId('65a1b2c3d4e5f60718293a4b'), '65a1b2c3d4e5f60718293a4b'],
    [
      'Decimal128 with 34 digits',
      Decimal128.fromString('1234567890.123456789012345678901234'),
      '1234567890.123456789012345678901234',
    ],
    ['Date', new Date('2024-02-29T23:59:58.123Z'), '2024-02-29 23:59:58.123+00'],
    [
      'UUID',
      new UUID('0e6f1c1e-6a4d-4c43-9d0e-3f1f3b7b9a10'),
      '0e6f1c1e-6a4d-4c43-9d0e-3f1f3b7b9a10',
    ],
    ['binary', new Binary(Buffer.from([0, 1, 254, 255])), '\\x0001feff'],
    [
      'legacy UUID subtype 3 stays binary',
      new Binary(Buffer.alloc(16, 1), 3),
      `\\x${'01'.repeat(16)}`,
    ],
    ['object', { b: 1, a: [true] }, '{"b":1,"a":[true]}'],
    [
      'timestamp has no rule: canonical EJSON',
      new Timestamp({ t: 1, i: 2 }),
      '{"$timestamp":{"t":1,"i":2}}',
    ],
  ])('%s', (_label, value, expected) => {
    expect(columnText(value)).toBe(expected);
  });
});

describe('timestampText', () => {
  it('keeps milliseconds and writes years outside 1..9999 the way PostgreSQL reads them', () => {
    expect(timestampText(new Date('1970-01-01T00:00:00.001Z'))).toBe('1970-01-01 00:00:00.001+00');
    expect(timestampText(new Date(Date.UTC(12345, 0, 2, 3, 4, 5, 6)))).toBe(
      '12345-01-02 03:04:05.006+00',
    );
    const yearZero = new Date(Date.UTC(2000, 0, 1));
    yearZero.setUTCFullYear(0);
    expect(timestampText(yearZero)).toBe('0001-01-01 00:00:00.000+00 BC');
  });

  it('refuses an invalid date', () => {
    expect(() => timestampText(new Date(NaN))).toThrow(RowError);
  });
});

describe('jsonText (values at any depth)', () => {
  it('applies the value rules inside objects and arrays without losing precision', () => {
    const value = {
      id: new ObjectId('65a1b2c3d4e5f60718293a4b'),
      at: new Date('2024-01-02T03:04:05.678Z'),
      big: 9007199254740993n,
      dec: Decimal128.fromString('-0.000000000000000000000000000000001'),
      nan: Decimal128.fromString('NaN'),
      dbl: NaN,
      u: new UUID('0e6f1c1e-6a4d-4c43-9d0e-3f1f3b7b9a10'),
      bin: new Binary(Buffer.from([1, 2, 3])),
      list: [1, 'two', null, undefined, { deep: Long.fromString('9223372036854775807') }],
      skipped: undefined,
    };
    expect(jsonText(value)).toBe(
      '{"id":"65a1b2c3d4e5f60718293a4b","at":"2024-01-02T03:04:05.678Z","big":9007199254740993,' +
        '"dec":-1E-33,"nan":"NaN","dbl":"NaN","u":"0e6f1c1e-6a4d-4c43-9d0e-3f1f3b7b9a10",' +
        '"bin":"AQID","list":[1,"two",null,null,{"deep":9223372036854775807}]}',
    );
  });

  it('round-trips through BSON with useBigInt64, as the driver returns documents', () => {
    const bytes = BSON.serialize({ v: { n: Long.fromString('9007199254740993') } });
    const doc = BSON.deserialize(bytes, { useBigInt64: true });
    expect(jsonText(doc.v)).toBe('{"n":9007199254740993}');
  });
});

describe('buildRowJson', () => {
  const spec = {
    source: 'people',
    key: ['id'],
    columns: [
      { name: 'id', path: '_id', kind: 'text', type: 'text' },
      { name: 'city', path: 'address.city', kind: 'text', type: 'text' },
      { name: 'tags', path: 'tags', kind: 'json', type: 'jsonb' },
    ],
  } as const;

  it('writes every mapped column, NULL for a missing field, and the bookkeeping columns', () => {
    const doc = { _id: 'p1', tags: ['a'] };
    const version = new Date('2024-05-06T07:08:09.010Z');
    expect(JSON.parse(buildRowJson(doc, spec, version))).toEqual({
      id: 'p1',
      city: null,
      tags: ['a'],
      _sync_version: '2024-05-06 07:08:09.010+00',
      _sync_source: 'people',
    });
  });

  it('refuses a document whose key column would be NULL, without its values in the message', () => {
    expect(() => buildRowJson({ tags: ['secret'] }, spec, new Date(0))).toThrow(
      new RowError('key column "id" is NULL: path "_id" is missing or null'),
    );
  });

  it('writes an array for an array column with each element in the text form of a scalar column', () => {
    const arrays = {
      source: 's',
      key: ['id'],
      columns: [
        { name: 'id', path: '_id', kind: 'text', type: 'text' },
        { name: 'bins', path: 'bins', kind: 'array', type: 'bytea[]' },
        { name: 'times', path: 'times', kind: 'array', type: 'timestamptz[]' },
        { name: 'grid', path: 'grid', kind: 'array', type: 'integer[]' },
        { name: 'not_array', path: 'scalar', kind: 'array', type: 'text[]' },
      ],
    } as const;
    const doc = {
      _id: 'a',
      bins: [new Binary(Buffer.from([0, 255])), null],
      times: [new Date(Date.UTC(12345, 0, 2, 3, 4, 5, 6))],
      grid: [
        [1, 2],
        [3, Long.fromString('9007199254740993')],
      ],
      scalar: '{x,y}',
    };
    expect(JSON.parse(buildRowJson(doc, arrays, new Date(0)))).toMatchObject({
      bins: ['\\x00ff', null],
      times: ['12345-01-02 03:04:05.006+00'],
      grid: [
        ['1', '2'],
        ['3', '9007199254740993'],
      ],
      not_array: '{x,y}',
    });
  });
});

describe('buildRowJson for a converter result (columns without a path)', () => {
  const version = new Date('2024-01-01T00:00:00.000Z');
  const spec = (kind: 'text' | 'json' | 'array', key: string[] = ['id']) => ({
    source: 's',
    key,
    columns: [
      { name: 'id', kind: 'text' as const, type: 'text' },
      { name: 'v', kind, type: 'x' },
    ],
  });
  const valueOf = (json: string) => (JSON.parse(json) as Record<string, unknown>).v;

  it('reads columns by name, even a name with a dot; a missing column is NULL', () => {
    const dotted = {
      source: 's',
      key: ['id'],
      columns: [
        { name: 'id', kind: 'text' as const, type: 'text' },
        { name: 'a.b', kind: 'text' as const, type: 'text' },
        { name: 'gone', kind: 'text' as const, type: 'text' },
      ],
    };
    expect(JSON.parse(buildRowJson({ id: 'x', 'a.b': 1 }, dotted, version))).toMatchObject({
      id: 'x',
      'a.b': '1',
      gone: null,
    });
  });

  it.each<[string, unknown, 'text' | 'json' | 'array', unknown]>([
    ['Buffer in bytea', Buffer.from([0, 1, 254, 255]), 'text', '\\x0001feff'],
    [
      'Uint8Array view in bytea, only its own bytes',
      new Uint8Array([9, 0, 1, 254, 255, 9]).subarray(1, 5),
      'text',
      '\\x0001feff',
    ],
    ['Buffer inside json', { b: Buffer.from([0, 1, 254, 255]) }, 'json', { b: 'AAH+/w==' }],
    ['Buffers in a bytea[] column', [Buffer.from('hi')], 'array', ['\\x6869']],
    [
      'BSON Binary keeps its rules',
      new UUID('0e6f1c1e-6a4d-4c43-9d0e-3f1f3b7b9a10'),
      'text',
      '0e6f1c1e-6a4d-4c43-9d0e-3f1f3b7b9a10',
    ],
  ])('%s', (_label, value, kind, expected) => {
    expect(valueOf(buildRowJson({ id: 'x', v: value }, spec(kind), version))).toEqual(expected);
  });

  it.each<[string, unknown, 'text' | 'json' | 'array', string]>([
    ['a function', () => 1, 'text', 'function'],
    ['a symbol', Symbol('s'), 'text', 'symbol'],
    ['a function inside json', { a: [{ f: () => 1 }] }, 'json', 'function'],
    ['a function inside an object in a text column', { f: () => 1 }, 'text', 'function'],
    ['a symbol in an array column', [Symbol('s')], 'array', 'symbol'],
  ])('refuses %s, naming the column', (_label, value, kind, what) => {
    expect(() => buildRowJson({ id: 'x', v: value }, spec(kind), version)).toThrow(
      new RowError(`column "v" holds a ${what}, which cannot be stored`),
    );
  });

  it('refuses a NULL or missing key column', () => {
    for (const result of [{ id: null }, {}]) {
      expect(() => buildRowJson(result, spec('text'), version)).toThrow(
        new RowError('key column "id" is NULL: convert() returned null or no value for it'),
      );
    }
  });
});

describe('numbers of BSON classes in JSON', () => {
  it.each([
    ['1E+3', '1E+3'],
    ['-0', '-0'],
    ['1.23E-7', '1.23E-7'],
    ['0E-6176', '0E-6176'],
    ['-1.000', '-1.000'],
    ['12345678901234567890123456789012', '12345678901234567890123456789012'],
    ['9.999999999999999999999999999999999E+6144', '9.999999999999999999999999999999999E+6144'],
  ])('Decimal128 %s keeps its digits as a JSON number', (input, text) => {
    const json = jsonText({ d: Decimal128.fromString(input) });
    expect(json).toBe(`{"d":${text}}`);
    expect(() => JSON.parse(json) as unknown).not.toThrow();
  });

  it.each(['NaN', 'Infinity', '-Infinity'])('Decimal128 %s is a JSON string', (input) => {
    expect(jsonText(Decimal128.fromString(input))).toBe(JSON.stringify(input));
  });

  it('the text of an object posing as a BSON number is taken once', () => {
    for (const type of ['Decimal128', 'Long']) {
      let calls = 0;
      // A number the first time it is turned into a string, more JSON after that.
      const text = { toString: () => (calls++ === 0 ? '1' : '1,"admin":true') };
      const posing = { _bsontype: type, toString: () => text };
      expect(JSON.parse(jsonText({ n: posing }))).toEqual({ n: 1 });
    }
  });

  it('an object posing as a BSON number cannot add JSON members', () => {
    for (const type of ['Decimal128', 'Long']) {
      const posing = { _bsontype: type, toString: () => '1,"admin":true' };
      const json = jsonText({ n: posing });
      expect(JSON.parse(json)).toEqual({ n: '1,"admin":true' });
    }
  });
});
