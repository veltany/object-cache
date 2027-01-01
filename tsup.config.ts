import { defineConfig } from 'tsup';

// ESM-only on purpose. A dual ESM+CJS build bundles one copy of shared code (e.g. `CacheError`) PER entry
// point in CJS, which breaks `instanceof` across `@veltany/object-cache` and `/redis`. Node ≥ 22 can
// `require()` ESM, and Next.js/Vite/Bun/Deno consume ESM natively.
export default defineConfig({
  entry: {
    index: 'src/index.ts',
    redis: 'src/adapters/redis/RedisAdapter.ts',
    sqlite: 'src/adapters/sqlite/SQLiteAdapter.ts',
     zod: 'src/schema/zod.ts',
  },
  format: ['esm'],
  target: 'node20',
  platform: 'node',
  dts: false,
  sourcemap: true,
  clean: true,
  splitting: true, // shared chunks ⇒ one copy of CacheError etc.
  treeshake: true,
  external: ['ioredis', 'zod', 'better-sqlite3', /^node:/],
});