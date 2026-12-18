export const APP_CONFIG = {
  apiBaseUrl: '/api',
  requestTimeoutMs: 15000,
  readOnlyPreview: import.meta.env.VITE_READ_ONLY_PREVIEW === '1',
} as const;
