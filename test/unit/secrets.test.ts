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
