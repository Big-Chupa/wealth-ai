import { APP_CONFIG } from '../../config/env';
import type { BackendEvent } from './backendApi';

export type ConnectionStatus = 'connecting' | 'reconnecting' | 'live' | 'offline';

interface LiveStreamOptions {
  onEvent: (event: BackendEvent) => void;
  onStatusChange: (status: ConnectionStatus) => void;
  onAuthenticationRequired: () => void;
  onReconnect: () => void;
  onError: (error: Error) => void;
}

function isBackendEvent(value: unknown): value is BackendEvent {
  return (
    typeof value === 'object' &&
    value !== null &&
    'type' in value &&
    typeof value.type === 'string'
  );
}

function dispatchFrame(frame: string, options: LiveStreamOptions): boolean {
  const data = frame
    .split('\n')
    .filter((line) => line.startsWith('data:'))
    .map((line) => line.slice(5).trimStart())
    .join('\n');

  if (!data) {
    return false;
  }

  try {
    const parsed: unknown = JSON.parse(data);
    if (!isBackendEvent(parsed)) {
      throw new Error('The backend sent an invalid event payload.');
    }
    options.onEvent(parsed);
    if (parsed.type === 'heartbeat') {
      options.onStatusChange('live');
    }
    return true;
  } catch (error) {
    options.onError(
      error instanceof Error ? error : new Error('Could not parse a backend event.')
    );
    return false;
  }
}

export function createLiveStreamService(options: LiveStreamOptions) {
  let stopped = true;
  let authenticationBlocked = false;
  let generation = 0;
  let retryCount = 0;
  let hasConnected = false;
  let controller: AbortController | null = null;
  let retryTimer: ReturnType<typeof setTimeout> | null = null;

  const clearRetry = () => {
    if (retryTimer) {
      clearTimeout(retryTimer);
      retryTimer = null;
    }
  };

  const scheduleRetry = () => {
    if (stopped || authenticationBlocked || retryTimer) {
      return;
    }

    const baseDelay = Math.min(1000 * 2 ** retryCount, 30000);
    const delay = baseDelay + Math.floor(Math.random() * 250);
    retryCount += 1;
    retryTimer = setTimeout(() => {
      retryTimer = null;
      connect();
    }, delay);
  };

  const connect = () => {
    if (stopped || authenticationBlocked) {
      return;
    }

    const currentGeneration = ++generation;
    const nextController = new AbortController();
    controller = nextController;
    let watchdog: ReturnType<typeof setTimeout> | undefined;
    const armWatchdog = () => {
      clearTimeout(watchdog);
      watchdog = setTimeout(() => nextController.abort(), 40000);
    };
    armWatchdog();
    options.onStatusChange(retryCount === 0 ? 'connecting' : 'reconnecting');

    void (async () => {
      try {
        const response = await fetch(`${APP_CONFIG.apiBaseUrl}/stream`, {
          method: 'GET',
          headers: { Accept: 'text/event-stream' },
          credentials: 'same-origin',
          cache: 'no-store',
          signal: nextController.signal,
        });

        if (currentGeneration !== generation || stopped) {
          return;
        }
        if (response.status === 401) {
          authenticationBlocked = true;
          options.onStatusChange('offline');
          options.onAuthenticationRequired();
          return;
        }
        if (!response.ok) {
          throw new Error(`The event stream returned HTTP ${response.status}.`);
        }
        if (!response.body) {
          throw new Error('This runtime does not support a streamed event response.');
        }

        if (hasConnected) {
          options.onReconnect();
        }
        hasConnected = true;

        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        let buffer = '';

        while (currentGeneration === generation && !stopped) {
          const { done, value } = await reader.read();
          if (done) {
            break;
          }

          buffer = (buffer + decoder.decode(value, { stream: true })).replace(/\r\n/g, '\n');
          if (buffer.length > 512000) throw new Error('The event stream frame exceeded the size limit.');
          let frameBoundary = buffer.indexOf('\n\n');
          while (frameBoundary !== -1) {
            const frame = buffer.slice(0, frameBoundary);
            buffer = buffer.slice(frameBoundary + 2);
            if (dispatchFrame(frame, options)) {
              retryCount = 0;
              armWatchdog();
            }
            frameBoundary = buffer.indexOf('\n\n');
          }
        }

        if (currentGeneration === generation && !stopped) {
          throw new Error('The backend event stream closed unexpectedly.');
        }
      } catch (error) {
        if (currentGeneration !== generation || stopped) {
          return;
        }
        const streamError =
          error instanceof Error ? error : new Error('The backend event stream failed.');
        options.onError(streamError);
        options.onStatusChange('reconnecting');
        scheduleRetry();
      } finally {
        clearTimeout(watchdog);
      }
    })();
  };

  return {
    start() {
      if (!stopped) {
        return;
      }
      stopped = false;
      connect();
    },
    restart() {
      stopped = false;
      authenticationBlocked = false;
      clearRetry();
      generation += 1;
      controller?.abort();
      controller = null;
      retryCount = 0;
      connect();
    },
    stop() {
      stopped = true;
      generation += 1;
      clearRetry();
      controller?.abort();
      controller = null;
    },
  };
}
