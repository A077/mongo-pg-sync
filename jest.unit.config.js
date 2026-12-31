/** @type {import('jest').Config} */
module.exports = {
  testEnvironment: 'node',
  // Keep the transform cache inside the project (node_modules is ignored by git).
  cacheDirectory: '<rootDir>/node_modules/.cache/jest',
  roots: ['<rootDir>/test/unit'],
  transform: { '^.+\\.ts$': ['ts-jest', { tsconfig: 'tsconfig.json' }] },
};
