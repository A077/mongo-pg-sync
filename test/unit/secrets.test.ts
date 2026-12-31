import { connectionSecrets, errorText, isAmbiguousUri, redact } from '../../src/secrets';

describe('isAmbiguousUri', () => {
  it.each([
    ['"/" in the password', 'postgres://u:2024/x@localhost/db', true],
    ['no "://" and an "@"', 'postgresql:user:2024/x@localhost/db', true],
    ['no "://", no "@"', 'postgresql:localhost/db', false],
    ['an "@" in the query only', 'postgres://u:pw@h/db?application_name=a@b', true],
    ['a plain string', 'postgres://u:pw@h:5432/db', false],
    ['mongodb, "/" in the password', 'mongodb://u:2024/x@h/app', true],
  ])('%s', (_label, uri, expected) => {
    expect(isAmbiguousUri(uri)).toBe(expected);
  });
});

describe('connection string secrets', () => {
  it('redacts the whole string and the password, raw and decoded', () => {
    const uri = 'postgres://app:p%40ss-w0rd@db:5432/reporting';
    const text = `failed: ${uri}; tried p@ss-w0rd and p%40ss-w0rd`;
    expect(redact(text, connectionSecrets(uri))).toBe('failed: ***; tried *** and ***');
  });

  it('finds the password of a malformed string that URL cannot parse', () => {
    const uri = 'postgres://app:se/cr#et@db:notaport/reporting';
    expect(redact('x se/cr#et y', connectionSecrets(uri))).toBe('x *** y');
  });

  it('finds a password given as a query parameter', () => {
    const uri = 'postgres://db/reporting?user=app&password=hunter22&sslmode=require';
    expect(redact('auth hunter22', connectionSecrets(uri))).toBe('auth ***');
  });

  it('describes an AggregateError with an empty message through its inner errors', () => {
    const err = new AggregateError(
      [
        new Error('connect ECONNREFUSED ::1:5432'),
        new Error('connect ECONNREFUSED 127.0.0.1:5432'),
      ],
      '',
    );
    expect(errorText(err)).toBe(
      'connect ECONNREFUSED ::1:5432; connect ECONNREFUSED 127.0.0.1:5432',
    );
  });
});

describe('redact', () => {
  it('a PostgreSQL password that is a prefix of the MongoDB password leaves no rest behind', () => {
    // In the order the CLI collects them: PostgreSQL first, then MongoDB.
    const secrets = [
      ...connectionSecrets('postgres://sync:admin@pg:5432/reporting'),
      ...connectionSecrets('mongodb://app:admin2024@mongo:27017/app'),
    ];
    expect(redact('cannot reach mongodb://app:admin2024@other:27017/app', secrets)).toBe(
      'cannot reach mongodb://app:***@other:27017/app',
    );
  });

  it('matches in any letter case: PostgreSQL folds an unquoted name to lower case', () => {
    const uri = 'postgres://U:SecretPW@h/db';
    expect(
      redact('relation "postgres://u:secretpw@h/db" does not exist', connectionSecrets(uri)),
    ).toBe('relation "***" does not exist');
    expect(redact('tried SECRETPW and secretPw', connectionSecrets(uri))).toBe('tried *** and ***');
  });

  it('treats a secret and the replacement as literal text', () => {
    const password = 'a.b*c(d)[e]$^|+?{2}\\$&';
    expect(redact(`x ${password} y`, [password])).toBe('x *** y');
    expect(redact(`x ${password.toUpperCase()} y`, [password])).toBe('x *** y');
    // "." and "*" match only themselves.
    expect(redact('aXbbbc(d)[e]$^|+?{2}\\$&', [password])).toBe('aXbbbc(d)[e]$^|+?{2}\\$&');
    expect(redact('cost: $1 and $&', ['secret'])).toBe('cost: $1 and $&');
  });

  it('ignores an empty secret', () => {
    expect(redact('text', ['', 'x'])).toBe('te***t');
  });
});

describe('errorText of values that resist being turned into text', () => {
  it.each<[string, () => unknown, string]>([
    ['null', () => null, 'null'],
    ['a string', () => 'plain', 'plain'],
    [
      'an object without toString',
      (): unknown => Object.create(null) as unknown,
      'a value that cannot be turned into text',
    ],
    [
      'an object whose message getter throws',
      () => ({
        get message(): string {
          throw new Error('no');
        },
      }),
      'a value that cannot be turned into text',
    ],
    [
      'a proxy that throws on every operation',
      () =>
        new Proxy(
          {},
          {
            has() {
              throw new Error('no');
            },
            get(): never {
              throw new Error('no');
            },
          },
        ),
      'a value that cannot be turned into text',
    ],
  ])('%s', (_label, make, expected) => {
    expect(errorText(make())).toBe(expected);
  });
});
