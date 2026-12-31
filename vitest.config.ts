
 // packages/object-cache/vitest.config.ts

 import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    // Ensures a Node.js environment for backend/banking logic
    environment: "node",

    // Enable globals like 'describe' and 'it' if you prefer them over explicit imports
    globals: true,

    // Coverage configuration for audit and compliance reports
    coverage: {
      provider: "v8",
      reporter: ["text", "json", "html"],
      include: ["src/**/*.ts"],
      exclude: ["**/*.spec.ts", "src/index.ts"],
      thresholds: {
        lines: 90,
        functions: 90,
        branches: 85,
        statements: 90,
      },
    },

    // Fast fail in banking CI pipelines to save resources
    bail: 1,

    // Restore mocks between tests to prevent data leakage in shared state tests
    restoreMocks: true,

    // Performance: parallel execution for large suites
    // parallel: true,
  },
});
