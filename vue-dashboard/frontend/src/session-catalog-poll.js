// Pacing policy for the background session-catalog poll.
//
// Kept as pure functions (no Vue, no timers) so the cadence decision is
// testable on its own — the composable in composables/useSessionCatalog.js
// only turns the number this module returns into a setTimeout.

/** Lifecycles the server is expected to move on its own within seconds. */
export const TRANSITIONAL_LIFECYCLES = Object.freeze(["Starting", "Stopping"]);

/** Lifecycles that change without any operator action (runtime/watchdog driven). */
export const LIVE_LIFECYCLES = Object.freeze(["Active", "Scheduled", "Starting", "Stopping"]);

export const FAST_POLL_MS = 2000;
export const LIVE_POLL_MS = 5000;
export const IDLE_POLL_MS = 15000;
export const MAX_BACKOFF_MS = 60000;

export function hasLifecycle(sessions, lifecycles) {
  if (!Array.isArray(sessions)) return false;
  return sessions.some((session) => lifecycles.includes(session?.lifecycle));
}

export function nextPollDelay({ sessions = [], hidden = false, consecutiveFailures = 0 } = {}) {
  if (hidden) return null;
  if (consecutiveFailures > 0) return Math.min(MAX_BACKOFF_MS, LIVE_POLL_MS * 2 ** consecutiveFailures);
  if (hasLifecycle(sessions, TRANSITIONAL_LIFECYCLES)) return FAST_POLL_MS;
  if (hasLifecycle(sessions, LIVE_LIFECYCLES)) return LIVE_POLL_MS;
  return IDLE_POLL_MS;
}
