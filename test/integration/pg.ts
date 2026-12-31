import { PostgreSqlContainer, type StartedPostgreSqlContainer } from '@testcontainers/postgresql';
import { Client } from 'pg';

export const PG_USER = 'sync_user';
export const PG_PASSWORD = 'Pw-7f3k9-secret';
export const PG_DATABASE = 'reporting';

export async function startPostgres(): Promise<StartedPostgreSqlContainer> {
  return new PostgreSqlContainer('postgres:18')
    .withUsername(PG_USER)
    .withPassword(PG_PASSWORD)
    .withDatabase(PG_DATABASE)
    .start();
}

/** application_name lets a test find this connection in pg_stat_activity. */
export async function connect(uri: string, applicationName?: string): Promise<Client> {
  const client = new Client({ connectionString: uri, application_name: applicationName });
  client.on('error', () => undefined);
  await client.connect();
  return client;
}

/** Waits until a backend with this application_name waits for a lock; returns its pid. */
export async function waitForLockWait(admin: Client, applicationName: string): Promise<number> {
  const deadline = Date.now() + 30000;
  while (Date.now() < deadline) {
    const { rows } = await admin.query<{ pid: number }>(
      `SELECT pid FROM pg_stat_activity
        WHERE application_name = $1 AND wait_event_type = 'Lock' AND state = 'active'`,
      [applicationName],
    );
    if (rows[0] !== undefined) return rows[0].pid;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error(`no backend of ${applicationName} waited for a lock within 30 s`);
}

/** Waits until no backend with this application_name is left. */
export async function waitForNoBackend(admin: Client, applicationName: string): Promise<void> {
  const deadline = Date.now() + 30000;
  while (Date.now() < deadline) {
    const { rows } = await admin.query<{ n: number }>(
      'SELECT count(*)::int AS n FROM pg_stat_activity WHERE application_name = $1',
      [applicationName],
    );
    if (rows[0]?.n === 0) return;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error(`a backend of ${applicationName} is still there after 30 s`);
}

/** Polls until check() is true; fails with `what` after 30 s. */
export async function until(what: string, check: () => Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 30000;
  while (Date.now() < deadline) {
    if (await check()) return;
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error(`not within 30 s: ${what}`);
}

/**
 * Waits until a backend of mongo-pg-sync waits for a lock in the upsert into
 * this table; returns its pid. All pairs share one application_name, so the
 * statement tells them apart.
 */
export async function waitForUpsertLockWait(admin: Client, table: string): Promise<number> {
  let pid: number | undefined;
  await until(`an upsert into ${table} waits for a lock`, async () => {
    const { rows } = await admin.query<{ pid: number }>(
      `SELECT pid FROM pg_stat_activity
        WHERE application_name = 'mongo-pg-sync' AND wait_event_type = 'Lock'
          AND state = 'active' AND query LIKE $1`,
      [`INSERT INTO "${table}" AS target%`],
    );
    pid = rows[0]?.pid;
    return pid !== undefined;
  });
  return pid as number;
}

/** Backends with this application_name. */
export async function backendCount(admin: Client, applicationName: string): Promise<number> {
  const { rows } = await admin.query<{ n: number }>(
    'SELECT count(*)::int AS n FROM pg_stat_activity WHERE application_name = $1',
    [applicationName],
  );
  return rows[0]?.n ?? 0;
}
