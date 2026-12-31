import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import type { LoadResult } from '../../src/config';
import type { Problem } from '../../src/problem';

export const FIXTURES = join(__dirname, '..', 'fixtures');
export const CONFIG_PATH = join(FIXTURES, 'config.json');
export const CONVERTERS = join(FIXTURES, 'converters');

interface LooseTable {
  key: unknown;
  from: unknown[];
}

/** The design's example config, loosely typed so tests can break any part of it. */
export interface ExampleConfig {
  [key: string]: unknown;
  mongo: { uriEnv: string; readPreference: string; sources: Record<string, unknown> };
  postgres: {
    uriEnv: string;
    tables: { customers: LooseTable; actions: LooseTable } & Record<string, unknown>;
  };
  syncOrder: unknown[];
  sync?: Record<string, unknown>;
}

export function exampleConfig(): ExampleConfig {
  return JSON.parse(readFileSync(CONFIG_PATH, 'utf8')) as ExampleConfig;
}

export function lines(problems: readonly Problem[]): string[] {
  return problems.map((p) => `${p.path}: ${p.message}`);
}

export function messagesOf(result: LoadResult): string[] {
  return result.ok ? [] : lines(result.problems);
}
