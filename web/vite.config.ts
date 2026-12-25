import react from '@vitejs/plugin-react';
import { defineConfig } from 'vitest/config';

// Dựng ra ../sorter-dist và CẤT VÀO GIT: Railway chỉ chạy `npm ci && node src/index.js`, không dựng giao diện.
export default defineConfig({
  base: '/sap-xep/',
  plugins: [react()],
  worker: { format: 'es' },
  build: { target: 'es2022', outDir: '../sorter-dist', emptyOutDir: true },
  server: { port: 5240, strictPort: true, proxy: { '/sap-xep/api': 'http://localhost:5241' } },
  test: { include: ['src/**/*.test.ts'] },
});
