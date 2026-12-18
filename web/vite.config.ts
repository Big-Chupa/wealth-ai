import { defineConfig } from 'vite';

const proxy = {
  '/api': {
    target: process.env.WEALTH_AI_BACKEND_URL ?? 'http://127.0.0.1:8109',
    rewrite: (path: string) => path.replace(/^\/api(?=\/|$)/, ''),
  },
};

export default defineConfig({
  server: { host: '127.0.0.1', port: 5173, strictPort: true, proxy },
  preview: { host: '127.0.0.1', port: 4173, strictPort: true, proxy },
});
