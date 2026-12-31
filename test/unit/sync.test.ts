import { connectionSecrets } from '../../src/secrets';
import { bySize, isDataError, storedErrorText } from '../../src/sync';

/** A deterministic sequence, so a failure can be repeated. */
function lengths(seed: number, count: number, max: number): number[] {
  let state = seed;
  return Array.from({ length: count }, () => {
    state = (state * 1103515245 + 12345) % 2 ** 31;
    return 1 + (state % max);
  });
}

describe('bySize', () => {
  it.each([
    [1, 7],
    [2, 10],
    [3, 25],
    [4, 64],
  ])(
    'keeps every row in order, and no part is above the limit unless it is one row (seed %i, limit %i)',
    (seed, limit) => {
      const rows = lengths(seed, 200, 40).map((n, i) => ({ id: i, json: 'x'.repeat(n) }));
      const parts = bySize(rows, limit);

      expect(parts.flat().map((r) => r.id)).toEqual(rows.map((r) => r.id));
      for (const part of parts) {
        expect(part.length).toBeGreaterThan(0);
        const text = `[${part.map((r) => r.json).join(',')}]`;
        if (part.length > 1) expect(text.length).toBeLessThanOrEqual(limit);
      }
      // A part ends only where the next row would not have fitted.
      for (let i = 0; i + 1 < parts.length; i++) {
        const [next] = parts[i + 1] ?? [];
        const grown = [...(parts[i] ?? []), next].map((r) => r?.json ?? '');
        expect(`[${grown.join(',')}]`.length).toBeGreaterThan(limit);
      }
    },
  );

  it('gives a row larger than the limit a part of its own', () => {
    const rows = ['ab', 'x'.repeat(50), 'cd', 'ef'].map((json, id) => ({ id, json }));
    expect(bySize(rows, 10).map((part) => part.map((r) => r.id))).toEqual([[0], [1], [2, 3]]);
  });

  it('gives no part for no rows', () => {
    expect(bySize([], 10)).toEqual([]);
  });
});

describe('isDataError', () => {
  it.each([
    ['22P02', true],
    ['23503', true],
    ['54000', true],
    ['54001', false],
    ['54011', false],
    ['57P01', false],
    ['42501', false],
  ])('SQLSTATE %s: %s', (code, expected) => {
    expect(isDataError({ code })).toBe(expected);
  });
});

describe('storedErrorText', () => {
  const uri = 'postgres://app:Pw-secret-1@db:5432/reporting';

  it('removes every NUL before redacting, so a NUL inside a connection string cannot hide it', () => {
    const broken = `cannot reach postgres://app:Pw-se\u0000cret-1@db:5432/reporting \u0000`;
    expect(storedErrorText(broken, connectionSecrets(uri))).toBe('cannot reach *** ');
  });

  it('redacts the password alone', () => {
    expect(storedErrorText('bad value "Pw-secret-1"', connectionSecrets(uri))).toBe(
      'bad value "***"',
    );
  });
});
