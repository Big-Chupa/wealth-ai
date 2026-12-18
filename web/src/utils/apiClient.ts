import { create } from 'axios';
import { APP_CONFIG } from '../config/env';

export const apiClient = create({
  baseURL: APP_CONFIG.apiBaseUrl,
  timeout: APP_CONFIG.requestTimeoutMs,
  headers: { 'X-Wealth-AI-Web': '1' },
});

apiClient.interceptors.request.use((request) => {
  const safeMethod = ['get', 'head', 'options'].includes(request.method?.toLowerCase() ?? 'get');
  const authRoute = request.url === '/auth/login' || request.url === '/auth/logout';
  if (APP_CONFIG.readOnlyPreview && !safeMethod && !authRoute) throw new Error('Read-only preview.');
  return request;
});
