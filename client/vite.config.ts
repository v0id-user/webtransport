import react from '@vitejs/plugin-react'
import { defineConfig } from 'vite'

// https://vite.dev/config/
export default defineConfig({
  plugins: [react()],
  server: {
    // The Go server's -allowed-origins default names this exact port, so fail
    // loudly rather than silently drifting to 5174 and getting rejected.
    port: 5173,
    strictPort: true,
  },
})
