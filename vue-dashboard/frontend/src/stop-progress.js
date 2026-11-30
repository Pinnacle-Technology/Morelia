import { reactive } from "vue";
import { loadSessionDetail } from "./session-detail-api";
import { retryFinalization } from "./session-api";

const STORAGE_KEY = "morelia.pending-stop";
export const BUSY_STOP_PHASES = ["stopping", "recovering", "merging", "verifying"];
const MESSAGES = {
  stopping: "Waiting for the devices and recording writers to stop.",
  recovering: "Preparing recording files and attaching PVFS metadata where needed. Original recordings are retained.",
  merging: "Combining recording segments into the finished outputs.",
  verifying: "Checking the finished outputs before making them available.",
  ready: "The experiment has stopped and all required recordings are ready.",
  attention: "Completion needs attention. Review the reported issues and recording diagnostics.",
};

export function shouldObserveCompletion(session) {
  const phase = session?.completion?.phase;
  return phase ? BUSY_STOP_PHASES.includes(phase) || phase === "attention"
    : String(session?.lifecycle ?? session?.status ?? "").toLowerCase() === "stopping";
}

export function describeStopProgress(snapshot) {
  const completion = snapshot?.completion ?? snapshot?.session?.completion;
  const warnings = Array.isArray(completion?.warnings) ? completion.warnings : [];
  const blockers = Array.isArray(completion?.blockers) ? completion.blockers : [];
  const known = Object.hasOwn(MESSAGES, completion?.phase ?? "");
  const counts = [completion?.outputs_total, completion?.outputs_ready, completion?.components_total, completion?.components_verified];
  const hasId = typeof completion?.id === "string" ? completion.id.trim().length > 0
    : Number.isSafeInteger(completion?.id) && completion.id > 0;
  const invalidReady = completion?.phase === "ready" && !(hasId
    && completion.release_confirmed === true && completion.inventory_frozen === true
    && counts.every((count) => Number.isSafeInteger(count) && count >= 0)
    && completion.outputs_ready === completion.outputs_total
    && completion.components_verified === completion.components_total
    && Array.isArray(completion.blockers) && completion.blockers.length === 0);
  const stopping = String(snapshot?.session?.status ?? "").toLowerCase() === "stopping"
    || snapshot?.activeStop === true;
  const phase = invalidReady ? "attention" : known ? completion.phase : stopping ? "stopping" : "attention";
  return {
    phase,
    message: (!known || invalidReady) && phase === "attention"
      ? "Recording completion is unavailable. Completion is not confirmed. Check again or review the session."
      : phase === "ready" && warnings.length
        ? "The experiment has stopped and recordings are ready with warnings. Review the reported recording gaps or loss."
        : MESSAGES[phase],
    completionId: completion?.id ?? null,
    outputsTotal: completion?.outputs_total ?? null,
    outputsReady: completion?.outputs_ready ?? null,
    componentsTotal: completion?.components_total ?? null,
    componentsVerified: completion?.components_finalized ?? completion?.components_verified ?? null,
    validationScope: completion?.outputs?.some(output => output.validation_scope === "catalog") ? "catalog" : null,
    combineSelected: completion?.outputs?.some(output => output.pvfs_finalization_mode === "merge" || output.sink_type === "edf") ?? false,
    inventoryFrozen: completion?.inventory_frozen === true,
    warnings, blockers,
    retryable: known && !invalidReady && phase === "attention" && completion.retryable === true,
    startBlocked: completion?.start_blocked ?? null,
  };
}

export function createStopProgress({ load = loadSessionDetail, finalize = retryFinalization, storage = () => globalThis.sessionStorage, pollMs = 2000, timeoutMs = 15000 } = {}) {
  const state = reactive({ active: false, sessionId: null, reviewingReady: false, ...describeStopProgress(null), retryPending: false });
  let generation = 0;
  let timer;
  let request;
  let mutation;
  const reviewed = new Map();

  function persist(id) {
    try {
      if (id === null) storage()?.removeItem(STORAGE_KEY);
      else storage()?.setItem(STORAGE_KEY, String(id));
    } catch { /* Monitoring also works when browser storage is unavailable. */ }
  }

  function cancelPoll() {
    clearTimeout(timer);
    request?.abort();
    request = null;
  }

  function attention(message) {
    Object.assign(state, { phase: "attention", message, retryable: false });
  }

  async function check() {
    if (!state.active || request) return;
    clearTimeout(timer);
    const current = generation;
    const controller = new AbortController();
    request = controller;
    let deadline;
    try {
      const snapshot = await Promise.race([
        load(state.sessionId, { signal: controller.signal }),
        new Promise((_, reject) => {
          deadline = setTimeout(() => { controller.abort(); reject(new Error("Status request timed out.")); }, timeoutMs);
        }),
      ]);
      if (current !== generation) return;
      const progress = describeStopProgress(snapshot);
      if (mutation?.kind === "stop" && !snapshot?.completion && !snapshot?.session?.completion) {
        progress.phase = "stopping";
        progress.message = MESSAGES.stopping;
      }
      Object.assign(state, progress);
    } catch {
      if (current === generation) attention("Connection to the status service was lost. Completion is not confirmed. Status checks will continue automatically.");
    } finally {
      clearTimeout(deadline);
      if (current === generation) {
        request = null;
        if (state.active && state.phase !== "ready") timer = setTimeout(check, pollMs);
      }
    }
  }

  function begin(sessionId) {
    cancelPoll();
    mutation?.controller.abort();
    mutation = null;
    generation += 1;
    Object.assign(state, { active: true, sessionId: String(sessionId), reviewingReady: false, ...describeStopProgress({ session: { status: "stopping" } }), retryPending: false });
    persist(sessionId);
  }

  async function submit(command, kind) {
    const current = generation;
    const controller = new AbortController();
    const pending = { controller, kind };
    mutation = pending;
    let deadline;
    try {
      const result = await Promise.race([
        command({ signal: controller.signal }),
        new Promise((_, reject) => {
          deadline = setTimeout(() => {
            controller.abort();
            reject(new Error("The request has not been confirmed. Status checks will continue; do not submit another Stop."));
          }, timeoutMs);
        }),
      ]);
      return pending.confirmedReady ? {} : result;
    } catch (error) {
      if (pending.confirmedReady) return {};
      throw error;
    } finally {
      clearTimeout(deadline);
      if (current === generation && mutation === pending) {
        mutation = null;
        state.retryPending = false;
        if (state.phase !== "ready") void check();
      }
    }
  }

  async function run(sessionId, command) {
    if (state.active) throw new Error("A stop is already being monitored.");
    begin(sessionId);
    reviewed.delete(String(sessionId));
    const result = submit(command, "stop");
    void check();
    return result;
  }

  async function retryRecovery() {
    if (!state.active || !state.retryable || mutation) return;
    const current = generation;
    state.retryPending = true;
    try {
      await submit((options) => finalize(state.sessionId, options), "finalize");
    } catch (error) {
      if (current === generation && state.phase === "attention") {
        state.message = error?.problem?.detail ?? error?.message ?? "Recovery retry could not be confirmed. Status checks will continue.";
      }
    }
  }

  function dismiss() {
    if (!["ready", "attention"].includes(state.phase)) return;
    generation += 1;
    cancelPoll();
    if (mutation && state.phase === "ready") mutation.confirmedReady = true;
    mutation?.controller.abort();
    mutation = null;
    reviewed.set(state.sessionId, `${state.completionId}:${state.phase}`);
    state.active = false;
    persist(null);
  }

  function restore() {
    if (state.active) return;
    try {
      const id = storage()?.getItem(STORAGE_KEY);
      if (id) { begin(id); void check(); }
    } catch { /* Catalog observation can restore monitoring without storage. */ }
  }

  function observe(sessionId, completion = null) {
    if (state.active || reviewed.get(String(sessionId)) === `${completion?.id ?? null}:${completion?.phase ?? "attention"}`) return;
    begin(sessionId);
    if (completion) Object.assign(state, describeStopProgress({ completion }));
    void check();
  }

  function open(sessionId, completion = null) {
    if (state.active) return;
    reviewed.delete(String(sessionId));
    observe(sessionId, completion);
    state.reviewingReady = state.phase === "ready";
  }

  function dispose() {
    generation += 1;
    cancelPoll();
    mutation?.controller.abort();
    mutation = null;
  }

  return { state, run, check, retryRecovery, dismiss, restore, observe, open, dispose };
}

export const stopProgress = createStopProgress();
