import * as os from 'node:os';
import { MongoClient, type Db, type MongoClientOptions } from 'mongodb';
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
