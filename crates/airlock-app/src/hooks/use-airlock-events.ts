/**
 * React hooks for listening to Airlock daemon events.
 *
 * These hooks provide a way to subscribe to real-time events from the daemon
 * and trigger refreshes when relevant events occur.
 *
 * Supports three modes:
 * - Tauri: native event system
 * - Browser + airlock-web: SSE via /api/events
 * - Browser without backend: 3s polling fallback
 */

import { useEffect, useCallback, useRef } from 'react';
import { isTauri } from '@/lib/tauri';

// =============================================================================
// SSE singleton for browser mode with airlock-web
// =============================================================================

type SSECallback = (data: Record<string, unknown>) => void;

let sseEventSource: EventSource | null = null;
let sseConnecting = false;
const sseListeners = {
  all: new Set<SSECallback>(),
  typed: new Map<string, Set<SSECallback>>(),
};

function ensureSSE(): void {
  if (sseEventSource || sseConnecting || isTauri) return;
  sseConnecting = true;

  const es = new EventSource('/api/events');

  es.onopen = () => {
    sseConnecting = false;
    sseEventSource = es;
  };

  es.onmessage = (e) => {
    try {
      const data = JSON.parse(e.data) as Record<string, unknown>;
      // Dispatch to ALL listeners
      sseListeners.all.forEach((cb) => cb(data));
      // Dispatch to type-specific listeners
      const eventType = data.type as string | undefined;
      if (eventType) {
        sseListeners.typed.get(eventType)?.forEach((cb) => cb(data));
      }
    } catch {
      // ignore parse errors
    }
  };

  es.onerror = () => {
    sseConnecting = false;
    sseEventSource = null;
    es.close();
    // Auto-reconnect after 3s
    setTimeout(() => ensureSSE(), 3000);
  };
}

function addSSEListener(type: string | null, cb: SSECallback): () => void {
  ensureSSE();
  if (type === null) {
    sseListeners.all.add(cb);
    return () => { sseListeners.all.delete(cb); };
  }
  if (!sseListeners.typed.has(type)) {
    sseListeners.typed.set(type, new Set());
  }
  sseListeners.typed.get(type)!.add(cb);
  return () => { sseListeners.typed.get(type)?.delete(cb); };
}

/** Map airlock:// event names to SSE event type strings */
function eventNameToType(eventName: string): string | null {
  const mapping: Record<string, string> = {
    'airlock://run-created': 'RunCreated',
    'airlock://run-updated': 'RunUpdated',
    'airlock://job-started': 'JobStarted',
    'airlock://job-completed': 'JobCompleted',
    'airlock://step-started': 'StepStarted',
    'airlock://step-completed': 'StepCompleted',
    'airlock://run-completed': 'RunCompleted',
    'airlock://log-chunk': 'LogChunk',
    'airlock://event': null, // all events
  };
  // Try exact match first
  if (eventName in mapping) return mapping[eventName] ?? null;
  return null;
}

/** Check if SSE is available (airlock-web backend running) */
function isSSEAvailable(): boolean {
  // If we already have a connection or are connecting, it's available
  if (sseEventSource || sseConnecting) return true;
  // Try to connect - the ensureSSE will handle failures gracefully
  return false;
}

// Event types matching the Rust AirlockEvent enum
export interface RunCreatedEvent {
  repo_id: string;
  run_id: string;
  branch: string;
}

export interface RunUpdatedEvent {
  repo_id: string;
  run_id: string;
  status: string;
}

export interface JobStartedEvent {
  repo_id: string;
  run_id: string;
  job_key: string;
}

export interface JobCompletedEvent {
  repo_id: string;
  run_id: string;
  job_key: string;
  status: string;
}

export interface StepStartedEvent {
  repo_id: string;
  run_id: string;
  job_key: string;
  step_name: string;
}

export interface StepCompletedEvent {
  repo_id: string;
  run_id: string;
  job_key: string;
  step_name: string;
  status: string;
  branch: string;
}

export interface RunCompletedEvent {
  repo_id: string;
  run_id: string;
  success: boolean;
  branch: string;
}

export interface LogChunkEvent {
  repo_id: string;
  run_id: string;
  job_key: string;
  step_name: string;
  stream: 'stdout' | 'stderr';
  content: string;
}

// Union type for all events
export type AirlockEventPayload =
  | ({ type: 'run_created' } & RunCreatedEvent)
  | ({ type: 'run_updated' } & RunUpdatedEvent)
  | ({ type: 'job_started' } & JobStartedEvent)
  | ({ type: 'job_completed' } & JobCompletedEvent)
  | ({ type: 'step_started' } & StepStartedEvent)
  | ({ type: 'step_completed' } & StepCompletedEvent)
  | ({ type: 'run_completed' } & RunCompletedEvent)
  | ({ type: 'log_chunk' } & LogChunkEvent);

// Event names for specific event types
export const AIRLOCK_EVENTS = {
  ALL: 'airlock://event',
  RUN_CREATED: 'airlock://run-created',
  RUN_UPDATED: 'airlock://run-updated',
  JOB_STARTED: 'airlock://job-started',
  JOB_COMPLETED: 'airlock://job-completed',
  STEP_STARTED: 'airlock://step-started',
  STEP_COMPLETED: 'airlock://step-completed',
  RUN_COMPLETED: 'airlock://run-completed',
  LOG_CHUNK: 'airlock://log-chunk',
} as const;

/**
 * Hook for listening to a specific Airlock event.
 *
 * @param eventName - The event name to listen for
 * @param callback - Function called when the event is received
 *
 * @example
 * ```tsx
 * useAirlockEvent('airlock://run-created', (event) => {
 *   console.log('New run created:', event.payload.run_id);
 * });
 * ```
 */
export function useAirlockEvent<T>(eventName: string, callback: (payload: T) => void): void {
  const callbackRef = useRef(callback);
  callbackRef.current = callback;

  useEffect(() => {
    if (isTauri) {
      // Tauri: use native event system
      let unlisten: (() => void) | undefined;
      import('@tauri-apps/api/event').then(({ listen }) => {
        listen<T>(eventName, (event) => {
          callbackRef.current(event.payload);
        }).then((unlistenFn) => {
          unlisten = unlistenFn;
        });
      });
      return () => { unlisten?.(); };
    }

    // Browser: use SSE
    const type = eventNameToType(eventName);
    const removeListener = addSSEListener(type, (data) => {
      callbackRef.current(data as T);
    });
    return removeListener;
  }, [eventName]);
}

/**
 * Options for useRefreshOnEvents hook.
 */
export interface RefreshOnEventsOptions {
  /** Filter events by repo_id */
  repoId?: string | null;
  /** Filter events by run_id */
  runId?: string | null;
  /** Filter events by job_key */
  jobKey?: string | null;
  /** Filter events by step_name */
  stepName?: string | null;
  /** Event types to listen for (defaults to all refresh-worthy events) */
  events?: string[];
  /** Debounce time in ms (default: 100) */
  debounceMs?: number;
}

/**
 * Hook that triggers a refresh callback when relevant events occur.
 *
 * This hook is designed to be used with data fetching hooks to automatically
 * refresh data when the daemon reports relevant changes.
 *
 * @param refresh - The refresh function to call
 * @param options - Options to filter which events trigger refresh
 *
 * @example
 * ```tsx
 * const { runs, refresh } = useRuns(repoId);
 *
 * // Auto-refresh when runs change for this repo
 * useRefreshOnEvents(refresh, { repoId });
 * ```
 */
export function useRefreshOnEvents(refresh: () => void, options: RefreshOnEventsOptions = {}): void {
  const {
    repoId,
    runId,
    jobKey,
    stepName,
    events = [
      AIRLOCK_EVENTS.RUN_CREATED,
      AIRLOCK_EVENTS.RUN_UPDATED,
      AIRLOCK_EVENTS.RUN_COMPLETED,
      AIRLOCK_EVENTS.JOB_COMPLETED,
      AIRLOCK_EVENTS.STEP_COMPLETED,
    ],
    debounceMs = 100,
  } = options;

  const refreshRef = useRef(refresh);
  refreshRef.current = refresh;

  const debounceTimer = useRef<ReturnType<typeof setTimeout> | null>(null);

  // Debounced refresh
  const debouncedRefresh = useCallback(() => {
    if (debounceTimer.current) {
      clearTimeout(debounceTimer.current);
    }
    debounceTimer.current = setTimeout(() => {
      refreshRef.current();
    }, debounceMs);
  }, [debounceMs]);

  // Filter function to check if event matches our criteria
  const shouldRefresh = useCallback(
    (payload: Record<string, unknown>) => {
      // Check repo_id filter
      if (repoId && payload.repo_id !== repoId) {
        return false;
      }
      // Check run_id filter
      if (runId && payload.run_id !== runId) {
        return false;
      }
      // Check job_key filter
      if (jobKey && payload.job_key !== jobKey) {
        return false;
      }
      // Check step_name filter
      if (stepName && payload.step_name !== stepName) {
        return false;
      }
      return true;
    },
    [repoId, runId, jobKey, stepName]
  );

  useEffect(() => {
    if (isTauri) {
      // Tauri: use native event system
      const unlistenPromises: Promise<() => void>[] = [];

      import('@tauri-apps/api/event').then(({ listen }) => {
        for (const eventName of events) {
          const promise = listen<Record<string, unknown>>(eventName, (event) => {
            if (shouldRefresh(event.payload)) {
              debouncedRefresh();
            }
          });
          unlistenPromises.push(promise);
        }
      });

      return () => {
        Promise.all(unlistenPromises).then((unlistenFns) => {
          unlistenFns.forEach((unlisten) => unlisten());
        });
        if (debounceTimer.current) {
          clearTimeout(debounceTimer.current);
        }
      };
    }

    // Browser: use SSE for real-time events
    const removers: (() => void)[] = [];

    // Listen to ALL events via SSE and filter locally
    const removeAll = addSSEListener(null, (data) => {
      if (shouldRefresh(data)) {
        debouncedRefresh();
      }
    });
    removers.push(removeAll);

    // If SSE is not available, also set up polling fallback
    if (!isSSEAvailable()) {
      const interval = setInterval(() => {
        refreshRef.current();
      }, 3000);
      removers.push(() => clearInterval(interval));
    }

    return () => {
      removers.forEach((r) => r());
      if (debounceTimer.current) {
        clearTimeout(debounceTimer.current);
      }
    };
  }, [events, shouldRefresh, debouncedRefresh]);
}

/**
 * Hook for listening to log chunk events for a specific step in a job.
 *
 * This hook is optimized for streaming log output from a running step.
 *
 * @param repoId - Repository ID to filter
 * @param runId - Run ID to filter
 * @param jobKey - Job key to filter
 * @param stepName - Step name to filter
 * @param onChunk - Callback when a log chunk is received
 */
export function useLogChunkEvents(
  repoId: string,
  runId: string,
  jobKey: string,
  stepName: string,
  onChunk: (chunk: LogChunkEvent) => void
): void {
  const callbackRef = useRef(onChunk);
  callbackRef.current = onChunk;

  useEffect(() => {
    if (isTauri) {
      // Tauri: use native event system
      let unlisten: (() => void) | undefined;

      import('@tauri-apps/api/event').then(({ listen }) => {
        listen<LogChunkEvent>(AIRLOCK_EVENTS.LOG_CHUNK, (event) => {
          const chunk = event.payload;
          if (
            chunk.repo_id === repoId &&
            chunk.run_id === runId &&
            chunk.job_key === jobKey &&
            chunk.step_name === stepName
          ) {
            callbackRef.current(chunk);
          }
        }).then((unlistenFn) => {
          unlisten = unlistenFn;
        });
      });

      return () => { unlisten?.(); };
    }

    // Browser: use SSE for log chunks
    const removeListener = addSSEListener('LogChunk', (data) => {
      const chunk = data as unknown as LogChunkEvent;
      if (
        chunk.repo_id === repoId &&
        chunk.run_id === runId &&
        chunk.job_key === jobKey &&
        chunk.step_name === stepName
      ) {
        callbackRef.current(chunk);
      }
    });
    return removeListener;
  }, [repoId, runId, jobKey, stepName]);
}
