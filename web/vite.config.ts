import { fileURLToPath, URL } from 'node:url'
import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import tailwindcss from '@tailwindcss/vite'

// The production bundle is written straight into the directory that Go embeds.
// Dev mode runs Vite on its own port and only proxies API/auth flows to the
// local Go server. `/static` must NOT be proxied anymore: the React frontend
// itself is served under that base, and proxying it made the dev frontend
// transparently render whatever was listening on the backend port (previously
// the old app.js, now potentially a stale server or mockup).
export default defineConfig({
  plugins: [react(), tailwindcss()],
  // 产物直接写入 Go embed 目录（cmd/server/static）。Go server 只在
  // /static/ 下挂载 embed 内容，因此资源 base 必须指向 /static/，
  // 否则 index.html 引用的 /assets/* 会 404。
  base: '/static/',
  resolve: {
    alias: {
      '@': fileURLToPath(new URL('./src', import.meta.url)),
    },
  },
  server: {
    port: 5173,
    proxy: {
      '/api': {
        target: process.env.VITE_PROXY_TARGET || 'http://localhost:8080',
        changeOrigin: true,
      },
      '/api/auth': {
        target: process.env.VITE_PROXY_TARGET || 'http://localhost:8080',
        changeOrigin: true,
      },
    },
  },
  build: {
    outDir: 'dist',
    emptyOutDir: true,
    sourcemap: false,
  },
})
