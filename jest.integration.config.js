/** @type {import('jest').Config} */
module.exports = {
  testEnvironment: 'node',
  // Keep the transform cache inside the project (node_modules is ignored by git).
  cacheDirectory: '<rootDir>/node_modules/.cache/jest',
  roots: ['<rootDir>/test/integration'],
  transform: { '^.+\\.ts$': ['ts-jest', { tsconfig: 'tsconfig.json' }] },
  // Each file starts its own PostgreSQL container; running files one at a time
  // keeps Docker load predictable.
  maxWorkers: 1,
  testTimeout: 120000,
};
