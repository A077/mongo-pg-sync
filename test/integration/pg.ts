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

export async function connect(uri: string): Promise<Client> {
  const client = new Client({ connectionString: uri });
  await client.connect();
  return client;
}
