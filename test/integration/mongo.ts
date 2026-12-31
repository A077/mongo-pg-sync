import { connect as tcpConnect, createServer, type AddressInfo, type Server } from 'node:net';
import { MongoDBContainer, type StartedMongoDBContainer } from '@testcontainers/mongodb';
import { BSON, MongoClient } from 'mongodb';
import { GenericContainer, Wait, type StartedTestContainer } from 'testcontainers';
import { MONGO_CLIENT_OPTIONS } from '../../src/mongo';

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

export interface ReplicaSet {
  container: StartedTestContainer;
  /** The primary, the only readable secondary, a hidden secondary. */
  members: [number, number, number];
  /** A mongod without --replSet in the same container. */
  standalonePort: number;
  /** The replica set, database "app", without authentication. */
  uri: string;
}

/** Ports that were free on the host a moment ago; all held open together, so they differ. */
async function freePorts(count: number): Promise<number[]> {
  const servers = await Promise.all(
    Array.from(
      { length: count },
      () =>
        new Promise<Server>((resolve) => {
          const server = createServer().listen(0, '127.0.0.1', () => {
            resolve(server);
          });
        }),
    ),
  );
  const ports = servers.map((s) => (s.address() as AddressInfo).port);
  await Promise.all(servers.map((s) => new Promise((resolve) => s.close(resolve))));
  return ports;
}

/**
 * A 3-member replica set the host can reach: one container, each mongod on a
 * host port mapped to the same port number, so the member addresses
 * (127.0.0.1:<port>) are valid inside the container and on the host. The
 * second member is the only readable secondary; the third is hidden and keeps
 * a majority while replication to the second is stopped (failpoint
 * stopReplProducer, hence enableTestCommands). Chaining is off, so the hidden
 * member always replicates from the primary. A standalone mongod runs beside them.
 * The host ports are only known to be free when chosen: start no other
 * container while this one starts.
 */
export async function startReplicaSet(): Promise<ReplicaSet> {
  const [p0, p1, p2, standalonePort] = (await freePorts(4)) as [number, number, number, number];
  const members: [number, number, number] = [p0, p1, p2];
  const mongod = (port: number, replSet: boolean) =>
    `mkdir -p /data/${String(port)} && mongod ${replSet ? '--replSet rs ' : ''}--port ${String(port)} ` +
    `--bind_ip_all --dbpath /data/${String(port)} --wiredTigerCacheSizeGB 0.25 ` +
    `--setParameter enableTestCommands=1 &`;
  const script = [...members.map((p) => mongod(p, true)), mongod(standalonePort, false), 'wait'];
  const container = await new GenericContainer('mongo:9.0')
    .withEntrypoint(['bash', '-c'])
    .withCommand([script.join(' ')])
    .withExposedPorts(...[...members, standalonePort].map((p) => ({ container: p, host: p })))
    .withWaitStrategy(Wait.forListeningPorts())
    .start();
  const direct = new MongoClient(
    `mongodb://127.0.0.1:${String(p0)}/?directConnection=true`,
    MONGO_CLIENT_OPTIONS,
  );
  try {
    await direct.connect();
    await direct.db('admin').command({
      replSetInitiate: {
        _id: 'rs',
        members: members.map((p, i) => ({
          _id: i,
          host: `127.0.0.1:${String(p)}`,
          priority: i === 0 ? 1 : 0,
          hidden: i === 2,
        })),
        settings: { chainingAllowed: false },
      },
    });
    const deadline = Date.now() + 60000;
    for (;;) {
      // Right after replSetInitiate the command can still fail (not yet initialized).
      const status = await direct
        .db('admin')
        .command({ replSetGetStatus: 1 })
        .catch(() => ({ members: [] }));
      const states = (status.members as { stateStr: string }[]).map((m) => m.stateStr);
      if (states.join() === 'PRIMARY,SECONDARY,SECONDARY') break;
      if (Date.now() > deadline) throw new Error(`replica set not ready: ${states.join()}`);
      await new Promise((resolve) => setTimeout(resolve, 200));
    }
  } catch (err) {
    await container.stop();
    throw err;
  } finally {
    await direct.close();
  }
  const uri = `mongodb://127.0.0.1:${String(p0)},127.0.0.1:${String(p1)}/${MONGO_DATABASE}?replicaSet=rs`;
  return { container, members, standalonePort, uri };
}
