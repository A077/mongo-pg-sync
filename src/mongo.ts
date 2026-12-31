import * as os from 'node:os';
import {
  MongoClient,
  Timestamp,
  type ClientSession,
  type ClusterTime,
  type Db,
  type Document,
  type MongoClientOptions,
} from 'mongodb';
import { connectionSecrets, errorText, isAmbiguousUri, redact } from './secrets';

/**
 * Without runtimeAdapters.os the driver loads "os" with a dynamic import(),
 * which fails where import() is unavailable (Jest without
 * --experimental-vm-modules); the handshake then carries empty client metadata,
 * which MongoDB 9.0 refuses ("Missing required sub-document 'driver'").
 */
export const MONGO_CLIENT_OPTIONS: MongoClientOptions = {
  appName: 'mongo-pg-sync',
  serverSelectionTimeoutMS: 10000,
  runtimeAdapters: { os },
};

export type MongoConnectResult =
  { ok: true; client: MongoClient; db: Db } | { ok: false; message: string };

/**
 * Connects with the connection string held in env[uriEnv], with the secret
 * rules of connectPostgres: driver text goes through redact(), and an ambiguous
 * string fails without host, port or driver text.
 */
export async function connectMongo(
  uriEnv: string,
  env: NodeJS.ProcessEnv,
): Promise<MongoConnectResult> {
  const uri = env[uriEnv];
  if (uri === undefined || uri === '') {
    return {
      ok: false,
      message: `environment variable ${uriEnv} is ${uri === undefined ? 'not set' : 'empty'}; it must hold the MongoDB connection string (mongo.uriEnv)`,
    };
  }
  const secrets = connectionSecrets(uri);
  const ambiguous = isAmbiguousUri(uri);
  const ambiguousMessage =
    `cannot connect to MongoDB with the connection string in ${uriEnv}. It is ambiguous: an "@" ` +
    'comes after the first "/", "?" or "#", so part of a password may have been read as host or ' +
    'port. "/", "?", "#" and "@" in a password must be percent-encoded (%2F, %3F, %23, %40).';

  let client: MongoClient;
  try {
    client = new MongoClient(uri, MONGO_CLIENT_OPTIONS);
  } catch (err) {
    if (ambiguous) return { ok: false, message: ambiguousMessage };
    return {
      ok: false,
      message: redact(
        `${uriEnv} does not hold a valid MongoDB connection string: ${errorText(err)}`,
        secrets,
      ),
    };
  }

  // The driver falls back to the database "test"; writing to the wrong
  // database without a word is worse than refusing to start.
  const database = databaseName(uri);
  if (database === '') {
    await client.close().catch(() => undefined);
    return {
      ok: false,
      message: `the connection string in ${uriEnv} names no database; put it after the hosts, as in mongodb://host:27017/app`,
    };
  }

  try {
    await client.connect();
  } catch (err) {
    await client.close().catch(() => undefined);
    if (ambiguous) return { ok: false, message: ambiguousMessage };
    const hosts = client.options.hosts.map(String).join(',');
    return {
      ok: false,
      message: redact(
        `cannot connect to MongoDB at ${hosts} (from ${uriEnv}): ${errorText(err)}`,
        secrets,
      ),
    };
  }
  return { ok: true, client, db: client.db(database) };
}

/**
 * The path of a string the driver has accepted. The driver refuses an
 * unescaped "/", "?" or "@" in userinfo and hosts, so the first "/" or "?"
 * after "://" ends the hosts.
 */
function databaseName(uri: string): string {
  const rest = uri.slice(uri.indexOf('://') + 3);
  const end = rest.search(/[/?]/);
  if (end === -1 || rest[end] === '?') return '';
  const path = rest.slice(end + 1).split('?')[0] ?? '';
  try {
    return decodeURIComponent(path);
  } catch {
    return path;
  }
}

/**
 * Taken once per run from one hello reply of the primary; every pair of every
 * group uses the same values.
 */
export interface CycleBounds {
  /** The primary's wall clock. */
  localTime: Date;
  /** The primary's operationTime: each scan waits until its member has reached it. */
  operationTime: Timestamp;
  /**
   * The primary's $clusterTime, sent with each read: a member that does not
   * know a time as late as T yet refuses a read after T at once (code 72)
   * instead of waiting for it.
   */
  clusterTime: ClusterTime;
}

/**
 * U, the upper bound of every scan: the primary's clock minus the safety
 * margin, the source's own margin replacing the global one. The clock of the
 * sync host is never used.
 */
export function upperBound(
  hello: { localTime: Date },
  safetyMarginMs: number,
  sourceMarginMs?: number,
): Date {
  return new Date(hello.localTime.getTime() - (sourceMarginMs ?? safetyMarginMs));
}

/**
 * The bounds from a hello reply, or why the server cannot give them. The test
 * is the driver's own one for a replica set primary (sdam/server_description.js):
 * a mongos replies msg "isdbgrid" and gives its own host's clock, a standalone
 * server has no setName and no operationTime, a direct connection to a
 * secondary replies isWritablePrimary false. The $clusterTime is usable when
 * `session` accepts it: the driver checks its fields.
 */
export function checkHello(
  reply: Document,
  where: string,
  session: ClientSession,
): CycleBounds | string {
  if (reply.msg === 'isdbgrid') {
    return `${where} is a mongos; mongo-pg-sync needs a replica set (sharded clusters are not supported)`;
  }
  if (typeof reply.setName !== 'string' || reply.setName === '') {
    return `${where} is a standalone server; mongo-pg-sync needs a replica set, whose primary gives the clock and the operation time of each run`;
  }
  if (reply.isWritablePrimary !== true) {
    return `${where} is not the primary of the replica set (isWritablePrimary is false); connect to the replica set (replicaSet=...), not directly to one secondary`;
  }
  const { localTime, operationTime } = reply;
  const clusterTime = reply.$clusterTime as ClusterTime;
  const missing = `${where}: the primary's hello reply has no operationTime, no usable $clusterTime or no valid localTime`;
  // An invalid date would make every scan's $lte match nothing, without an error.
  if (
    !(operationTime instanceof Timestamp) ||
    !(localTime instanceof Date) ||
    Number.isNaN(localTime.getTime())
  ) {
    return missing;
  }
  try {
    session.advanceClusterTime(clusterTime);
  } catch {
    return missing;
  }
  return { localTime, operationTime, clusterTime };
}

export type BoundsResult = { ok: true; bounds: CycleBounds } | { ok: false; message: string };

/**
 * One hello on the primary. Messages follow the redaction rule of
 * connectMongo. An aborted signal ends the wait for a primary; the caller
 * checks the signal before the result.
 */
export async function readCycleBounds(
  client: MongoClient,
  uriEnv: string,
  env: NodeJS.ProcessEnv,
  signal: AbortSignal,
): Promise<BoundsResult> {
  const secrets = connectionSecrets(env[uriEnv] ?? '');
  const hosts = client.options.hosts.map(String).join(',');
  let reply: Document;
  try {
    reply = await client.db('admin').command({ hello: 1 }, { readPreference: 'primary', signal });
  } catch (err) {
    return {
      ok: false,
      message: redact(
        `cannot reach the primary at ${hosts} (from ${uriEnv}) for the clock and operation time of the run: ${errorText(err)}`,
        secrets,
      ),
    };
  }
  // Used only to check the $clusterTime; it never sends a command.
  const session = client.startSession();
  const checked = checkHello(reply, `${hosts} (from ${uriEnv})`, session);
  await session.endSession();
  if (typeof checked === 'string') return { ok: false, message: redact(checked, secrets) };
  return { ok: true, bounds: checked };
}
