import { Binary, Long, MongoClient, Timestamp, type ClientSession } from 'mongodb';
import { MONGO_CLIENT_OPTIONS, checkHello, upperBound } from '../../src/mongo';

const WHERE = 'h1:27017 (from MONGO_URI)';
const T = new Timestamp({ t: 978307200, i: 1 });
const CLUSTER_TIME = {
  clusterTime: new Timestamp({ t: 978307200, i: 2 }),
  signature: { hash: new Binary(Buffer.alloc(20)), keyId: Long.fromNumber(0) },
};
const NO_TIMES = `${WHERE}: the primary's hello reply has no operationTime, no usable $clusterTime or no valid localTime`;

// A session of a client that never connects: advanceClusterTime decides
// whether a $clusterTime is usable.
let client: MongoClient;
let session: ClientSession;

beforeAll(() => {
  client = new MongoClient('mongodb://127.0.0.1:1/app', MONGO_CLIENT_OPTIONS);
  session = client.startSession({ causalConsistency: true });
});

afterAll(async () => {
  await session.endSession();
  await client.close();
});

function reply(fields: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    ok: 1,
    setName: 'rs',
    isWritablePrimary: true,
    secondary: false,
    localTime: new Date('2001-01-01T00:00:00Z'),
    operationTime: T,
    $clusterTime: CLUSTER_TIME,
    ...fields,
  };
}

describe('upperBound', () => {
  const hello = { localTime: new Date('2001-01-01T00:00:00Z') };

  it("is the primary's clock minus the global margin", () => {
    expect(upperBound(hello, 10000)).toEqual(new Date('2000-12-31T23:59:50Z'));
  });

  it("is the primary's clock minus the source's own margin when it has one", () => {
    expect(upperBound(hello, 10000, 2500)).toEqual(new Date('2000-12-31T23:59:57.500Z'));
    expect(upperBound(hello, 10000, 0)).toEqual(new Date('2001-01-01T00:00:00Z'));
  });
});

describe('checkHello', () => {
  it("gives the primary's clock, operationTime and $clusterTime of the same reply", () => {
    expect(checkHello(reply(), WHERE, session)).toEqual({
      localTime: new Date('2001-01-01T00:00:00Z'),
      operationTime: T,
      clusterTime: CLUSTER_TIME,
    });
  });

  it.each([
    [
      'a secondary',
      reply({ isWritablePrimary: false, secondary: true }),
      `${WHERE} is not the primary of the replica set (isWritablePrimary is false); connect to the replica set (replicaSet=...), not directly to one secondary`,
    ],
    [
      'a standalone server',
      reply({ setName: undefined, operationTime: undefined }),
      `${WHERE} is a standalone server; mongo-pg-sync needs a replica set, whose primary gives the clock and the operation time of each run`,
    ],
    [
      'a mongos',
      reply({ setName: undefined, msg: 'isdbgrid' }),
      `${WHERE} is a mongos; mongo-pg-sync needs a replica set (sharded clusters are not supported)`,
    ],
    [
      'an empty setName',
      reply({ setName: '' }),
      `${WHERE} is a standalone server; mongo-pg-sync needs a replica set, whose primary gives the clock and the operation time of each run`,
    ],
    ['no operationTime', reply({ operationTime: undefined }), NO_TIMES],
    ['no $clusterTime', reply({ $clusterTime: undefined }), NO_TIMES],
    [
      'a $clusterTime without a signature',
      reply({ $clusterTime: { clusterTime: CLUSTER_TIME.clusterTime } }),
      NO_TIMES,
    ],
    ['an invalid localTime', reply({ localTime: new Date(NaN) }), NO_TIMES],
  ])('refuses %s', (_label, hello, message) => {
    expect(checkHello(hello, WHERE, session)).toBe(message);
  });
});
