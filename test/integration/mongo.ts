import { connect as tcpConnect } from 'node:net';
import { MongoDBContainer, type StartedMongoDBContainer } from '@testcontainers/mongodb';
import { BSON } from 'mongodb';

export const MONGO_USER = 'app_user';
export const MONGO_PASSWORD = 'Mongo-pw-4k2q';
export const MONGO_DATABASE = 'app';

/** A single-node replica set, with authentication unless auth is false. */
export async function startMongo(auth = true): Promise<StartedMongoDBContainer> {
  const container = new MongoDBContainer('mongo:9.0');
  if (auth) container.withUsername(MONGO_USER).withPassword(MONGO_PASSWORD);
  return container.start();
}

function hostOf(container: StartedMongoDBContainer): string {
  return `${container.getHost()}:${String(container.getMappedPort(27017))}`;
}

/**
 * The replica set advertises the container's own host name, which the host
 * cannot resolve, so the tests connect directly to the one member.
 */
export function mongoUri(
  container: StartedMongoDBContainer,
  password = MONGO_PASSWORD,
  database = MONGO_DATABASE,
): string {
  return `mongodb://${MONGO_USER}:${encodeURIComponent(password)}@${hostOf(container)}/${database}?authSource=admin&directConnection=true`;
}

export function mongoUriWithoutAuth(container: StartedMongoDBContainer): string {
  return `mongodb://${hostOf(container)}/${MONGO_DATABASE}?directConnection=true`;
}

/**
 * Inserts a document over the wire protocol (OP_MSG) after replacing the bytes
 * of `marker` in its BSON with `bytes`. The driver cannot do this: it encodes
 * every JavaScript string as valid UTF-8. Needs a server without authentication.
 */
export async function insertRaw(
  container: StartedMongoDBContainer,
  collection: string,
  doc: Record<string, unknown>,
  marker: string,
  bytes: number[],
): Promise<void> {
  const body = Buffer.from(
    BSON.serialize({ insert: collection, documents: [doc], $db: MONGO_DATABASE }),
  );
  const at = body.indexOf(Buffer.from(marker));
  if (at === -1 || bytes.length !== Buffer.byteLength(marker)) throw new Error('bad marker');
  Buffer.from(bytes).copy(body, at);
  const header = Buffer.alloc(21);
  header.writeInt32LE(header.length + body.length, 0);
  header.writeInt32LE(1, 4); // requestID
  header.writeInt32LE(0, 8); // responseTo
  header.writeInt32LE(2013, 12); // OP_MSG
  header.writeUInt32LE(0, 16); // flagBits
  header[20] = 0; // section kind 0: the command document
  const reply = await new Promise<Buffer>((resolve, reject) => {
    const socket = tcpConnect(container.getMappedPort(27017), container.getHost(), () => {
      socket.write(Buffer.concat([header, body]));
    });
    socket.once('error', reject);
    socket.once('data', (data) => {
      socket.end();
      resolve(data);
    });
  });
  const result = BSON.deserialize(reply.subarray(21));
  if (result.ok !== 1 || result.n !== 1)
    throw new Error(`raw insert failed: ${JSON.stringify(result)}`);
}
