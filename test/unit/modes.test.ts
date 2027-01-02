import { join } from 'node:path';
import { USAGE, main } from '../../src/cli';
import { verdict, type Counts } from '../../src/reconcile';
import { exactIdText, parseStoredId } from '../../src/retry';
import { connectionLost } from '../../src/run';
import { connectionSecrets } from '../../src/secrets';
import { documentId, failureLine, storedErrorText } from '../../src/sync';
import { FIXTURES } from './helpers';

async function run(args: string[]) {
  const out: string[] = [];
  const err: string[] = [];
  const code = await main(args, {}, { out: (l) => out.push(l), err: (l) => err.push(l) });
  return { code, out, err };
}

describe('command line of run, reconcile and validate', () => {
  it.each([
    [
      ['run', '--config', 'x.json', '--full', '--retry-failed'],
      '--full and --retry-failed cannot be used together',
    ],
    [
      ['run', '--config', 'x.json', '--retry-failed', '--full'],
      '--full and --retry-failed cannot be used together',
    ],
    [
      ['run', '--config', 'x.json', '--watch', '--full'],
      '--watch and --full cannot be used together',
    ],
    [
      ['run', '--config', 'x.json', '--watch', '--retry-failed'],
      '--watch and --retry-failed cannot be used together',
    ],
    [
      ['run', '--config', 'x.json', '--dry-run', '--watch'],
      '--watch and --dry-run cannot be used together',
    ],
    [['validate', '--config', 'x.json', '--full'], '--full is only for run'],
    [['validate', '--config', 'x.json', '--retry-failed'], '--retry-failed is only for run'],
    [['validate', '--config', 'x.json', '--dry-run'], '--dry-run is only for run'],
    [['validate', '--config', 'x.json', '--watch'], '--watch is only for run'],
    [['reconcile', '--config', 'x.json', '--full'], '--full is only for run'],
    [['reconcile', '--config', 'x.json', '--dry-run'], '--dry-run is only for run'],
    [['reconcile', '--config', 'x.json', '--watch'], '--watch is only for run'],
    [['reconcile', '--config', 'x.json', '--retry-failed'], '--retry-failed is only for run'],
    [['run', '--config', 'x.json', '--offline'], '--offline is only for validate'],
    [['reconcile', '--config', 'x.json', '--offline'], '--offline is only for validate'],
    [['reconcile'], 'missing --config <path>'],
    [['reconcile', '--config', 'x.json', 'extra'], 'unexpected argument "extra"'],
  ])('%j exits 2 with a message naming the options and the usage line', async (args, message) => {
    expect(await run(args)).toEqual({ code: 2, out: [], err: [message, USAGE] });
  });

  it('the usage line names every command and option', () => {
    expect(USAGE).toBe(
      'usage: mongo-pg-sync validate --config <path> [--offline]' +
        ' | mongo-pg-sync run --config <path> [--full | --retry-failed] [--dry-run]' +
        ' | mongo-pg-sync run --config <path> --watch' +
        ' | mongo-pg-sync reconcile --config <path>',
    );
  });

  it.each([
    [['run', '--full']],
    [['run', '--retry-failed']],
    [['run', '--dry-run']],
    [['run', '--full', '--dry-run']],
    [['run', '--retry-failed', '--dry-run']],
    [['run', '--watch']],
    [['reconcile']],
  ])('%j is accepted: it goes on to read the config', async (args) => {
    const path = join(FIXTURES, 'nope.json');
    const [command, ...options] = args as [string, ...string[]];
    expect(await run([command, '--config', path, ...options])).toEqual({
      code: 1,
      out: [`Config: ${path}`],
      err: [`cannot read config file ${path}: file not found`],
    });
  });
});

describe('failureLine', () => {
  // The password holds a newline (%0A in the string): replacing control
  // characters before the secrets are cut would leave it whole in the line.
  const uri = 'postgres://app:Pw%0Asecret-9@db:5432/reporting';
  const secrets = connectionSecrets(uri);

  it('cuts secrets before it replaces control characters', () => {
    expect(failureLine('"x"', 'bad value Pw\nsecret-9 here', secrets)).toBe(
      '"x": bad value *** here',
    );
  });

  it('cuts secrets before it shortens: a password at the cut leaves no start behind', () => {
    // Cut first at 300 code points, the line would end in "Pw\ns".
    const error = `${'e'.repeat(290)} Pw\nsecret-9 ${'t'.repeat(50)}`;
    const line = failureLine('"x"', error, secrets);
    expect(line).not.toContain('Pw');
    expect(line.endsWith('...')).toBe(true);
    expect(Array.from(line).length).toBe(303);
  });

  it('cleans the id too, and replaces C0, DEL, C1, U+2028 and U+2029 with spaces', () => {
    expect(failureLine('"Pw\nsecret-9"', 'a\tb\u007fc\u0085d\u2028e\u2029f\u0000g', secrets)).toBe(
      '"***": a b c d e fg',
    );
  });

  // documentId and JSON.stringify escape these characters, so the raw password
  // is not in the text; its escaped form is.
  it.each([
    ['a line break', 'Pw%0Asecret-9', 'Pw\nsecret-9'],
    ['a double quote', 'Pw%22secret-9', 'Pw"secret-9'],
    ['a backslash', 'Pw%5Csecret-9', 'Pw\\secret-9'],
  ])(
    'cuts a password with %s also in its escaped form, in the id and in the error',
    (_l, encoded, raw) => {
      const keys = connectionSecrets(`postgres://app:${encoded}@db:5432/reporting`);
      const id = documentId({ _id: `id ${raw} end` });
      const error = `converter saw ${JSON.stringify({ _id: raw })}`;
      expect(failureLine(id, error, keys)).toBe('"id *** end": converter saw {"_id":"***"}');
      expect(storedErrorText(error, keys)).toBe('converter saw {"_id":"***"}');
    },
  );

  it('shortens by code points, never splitting a surrogate pair', () => {
    const line = failureLine('"x"', '😀'.repeat(400), []);
    expect(Array.from(line).length).toBe(303);
    expect(line).toBe(`"x": ${'😀'.repeat(295)}...`);
  });
});

describe('stored id texts', () => {
  it.each([
    ['"abc"', true],
    ['{"$oid":"65a1b2c3d4e5f60718293a4b"}', true],
    ['{"$numberLong":"9007199254740993"}', true],
    ['{"$numberLong":"5"}', true],
    ['{"$numberLong":"3000000000"}', true],
    ['{"$numberLong":"1152921504606847000"}', false],
    ['{"a":{"$numberLong":"1152921504606847000"}}', false],
    ['[1,{"$numberLong":"1152921504606847000"}]', false],
    ['"ab\uFFFDc"', false],
    ['{"k\uFFFD":1}', false],
    ['{"a":["x","\uFFFD"]}', false],
  ])('%s: a lookup that finds nothing is proof of absence: %s', (text, proof) => {
    expect(exactIdText(JSON.parse(text))).toBe(proof);
    expect(parseStoredId(text)?.proof).toBe(proof);
  });

  it('parses $numberLong as an Int64, not as a JavaScript number', () => {
    const parsed = parseStoredId('{"$numberLong":"9007199254740993"}');
    expect(String(parsed?.id)).toBe('9007199254740993');
    expect(typeof parsed?.id).toBe('object');
  });

  it('gives undefined for a text EJSON refuses', () => {
    expect(parseStoredId('{"$date":{"$numberLong":"NaN"}}')).toBeUndefined();
    expect(parseStoredId('not json')).toBeUndefined();
  });
});

describe('reconcile verdict', () => {
  const base: Counts = {
    rows: 5,
    total: 5,
    checkpoint: true,
    rowsDue: 5,
    failedDue: 0,
    due: 5,
    nextRun: 0,
    noCursor: 0,
  };

  it.each([
    ['equal counts', {}, true],
    ['a row and a failure record of one document', { failedDue: 1 }, true],
    ['documents not due yet', { rows: 5, total: 7, rowsDue: 3, due: 3, nextRun: 4 }, true],
    ['fewer rows below the start than due', { rowsDue: 4 }, false],
    [
      'recent rows do not make up for a missing older row',
      { rows: 9, total: 10, rowsDue: 4, due: 5 },
      false,
    ],
    [
      'a failure record below the start makes up for a missing row',
      { rowsDue: 4, failedDue: 1 },
      true,
    ],
    ['more rows than documents', { rows: 6 }, false],
  ])('%s', (_label, change, ok) => {
    expect(verdict({ ...base, ...change }).ok).toBe(ok);
  });

  it('shows the counts it compared', () => {
    expect(verdict({ ...base, rows: 9, total: 10, rowsDue: 4, nextRun: 5 }).text).toBe(
      "fewer rows and failure records than documents due (rows 9 <= documents 10; below the next scan's start: rows 4 + failure records 0 < due 5; the next run reads 5; without a usable cursor date 0): documents were lost, or several documents have one key (also from different sources)",
    );
    expect(verdict({ ...base, rows: 6, checkpoint: false, rowsDue: 6 }).text).toBe(
      'more rows than documents (rows 6 > documents 5; no checkpoint, all: rows 6 + failure records 0 >= due 5; the next run reads 0; without a usable cursor date 0): documents were deleted in MongoDB, or a document whose key changed left its old row',
    );
    expect(verdict(base).text).toBe(
      "consistent (rows 5 <= documents 5; below the next scan's start: rows 5 + failure records 0 >= due 5; the next run reads 0; without a usable cursor date 0)",
    );
  });
});

describe('connectionLost', () => {
  it.each([
    [new Error('Connection terminated unexpectedly'), true],
    [new Error('Client has encountered a connection error and is not queryable'), true],
    [{ code: '57P01' }, true],
    [{ code: '57P02' }, true],
    [{ code: '57P03' }, true],
    [{ code: '08006' }, true],
    [{ code: '08P01' }, true],
    [{ code: '57014' }, false],
    [{ code: '42P01' }, false],
    [{ code: '40P01' }, false],
  ])('%j: %s', (err, lost) => {
    expect(connectionLost(err)).toBe(lost);
  });
});
