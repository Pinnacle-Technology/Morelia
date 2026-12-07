import { requestJson } from "./api-client";
import { parseApiTimestamp } from "./datetime";
import { normalizeSession } from "./session-utils";
import { durationSecondsFromMinutes, maxDurationSeconds, validateDurationSeconds } from "./session-timing";

export async function loadSessionCatalog() {
  let rows;
  try {
    rows = await requestJson("/api/v1/sessions/catalog");
  } catch {
    return loadLegacySessionCatalog();
  }
  if (!Array.isArray(rows) || rows.some((row) => row?.session?.id == null)) {
    throw new TypeError("The session catalog API returned an unexpected response shape.");
  }
  return {
    sessions: rows.map((row) => ({
      ...normalizeSession(row.session, row),
      releaseConfirmed: row.release_confirmed,
      completion: row.blocking_completion ?? null,
    })),
    state: "live",
    error: "",
  };
}

async function loadLegacySessionCatalog() {
  const [storedResult, fleetResult] = await Promise.allSettled([
    requestJson("/api/v1/sessions/"),
    requestJson("/api/v1/sessions/overview"),
  ]);

  if (storedResult.status === "rejected") {
    throw storedResult.reason instanceof Error
      ? storedResult.reason
      : new Error("Could not load sessions.");
  }

  const storedSessions = storedResult.value;
  const fleet = fleetResult.status === "fulfilled" ? fleetResult.value : null;

  if (!Array.isArray(storedSessions)) {
    throw new TypeError("The session API returned an unexpected response shape.");
  }

  if (fleet && !Array.isArray(fleet.sessions)) {
    throw new TypeError("The session overview API returned an unexpected response shape.");
  }

  const fleetById = new Map((fleet?.sessions ?? []).map((session) => [String(session.id), session]));
  return {
    sessions: storedSessions.map((session) => {
      const overview = fleetById.get(String(session.id));
      const completion = overview?.completion ?? session.completion ?? null;
      return { ...normalizeSession(session, overview), releaseConfirmed: completion?.release_confirmed, completion };
    }),
    state: fleetResult.status === "fulfilled" ? "live" : "degraded",
    error: fleetResult.status === "fulfilled"
      ? ""
      : fleetResult.reason instanceof Error ? fleetResult.reason.message : "Session overview is unavailable.",
  };
}

// The template-scoped name the backend would mint for a run with no label.
// This is placeholder text only; create() recomputes the authoritative number.
export async function loadSessionNameSuggestion(sourceTemplateId) {
  const query = new URLSearchParams({ source_template_id: sourceTemplateId });
  const response = await requestJson(`/api/v1/sessions/name-suggestion?${query}`);
  return typeof response?.name === "string" ? response.name : "";
}

const FILE_SINK_TYPES = new Set(["csv", "edf", "pvfs"]);

/** Whether a sink type writes a file, and therefore needs a destination. */
export function isFileSink(sinkType) {
  return FILE_SINK_TYPES.has(sinkType);
}

/**
 * Compose one file sink's absolute destination from a chosen folder and name.
 *
 * The extension follows the SINK TYPE rather than anything typed, so a template
 * carrying an EDF sink can never be sent a path ending ".csv", and a name that
 * already spells the extension is not doubled. Returns "" while either half is
 * missing — which is what the start-run form gates its submit on.
 */
export function composeSinkLocation(folder, name, sinkType) {
  const trimmedFolder = String(folder ?? "").trim().replace(/[\\/]+$/, "");
  if (!trimmedFolder || !isFileSink(sinkType)) return "";
  // Separators in a filename would silently make it a subfolder that may not
  // exist; the folder half is the only place a path is chosen.
  const cleanName = String(name ?? "").trim().replace(/[\\/]/g, "-");
  const stem = cleanName.toLowerCase().endsWith(`.${sinkType}`)
    ? cleanName.slice(0, -(sinkType.length + 1))
    : cleanName;
  if (!stem) return "";
  // Read the separator off the folder itself rather than tracking the host's
  // os.sep: a Windows path is unambiguous ("C:\data" can only join with "\").
  const separator = trimmedFolder.includes("\\") ? "\\" : "/";
  return `${trimmedFolder}${separator}${stem}.${sinkType}`;
}

const SCHEDULE_DATE_TIME = /^(?<date>\d{4}-\d{2}-\d{2})(?:[T ](?<hour>[01]\d|2[0-3]):(?<minute>[0-5]\d)(?::[0-5]\d(?:\.\d+)?)?(?<zone>Z|[+-]\d{2}:?\d{2})?)?$/i;
export const DEFAULT_DEVICE_GRACE_MINUTES = 2;

function validateDeviceGraceSeconds(seconds, startAt) {
  if (!Number.isSafeInteger(seconds) || seconds < 0) {
    throw new TypeError("Device wait must be a nonnegative whole number of seconds.");
  }
  if (seconds > maxDurationSeconds(startAt)) {
    throw new TypeError("The device wait deadline exceeds the supported date range.");
  }
  return seconds;
}

export function deviceGraceSecondsFromMinutes(minutes, startAt) {
  const value = typeof minutes === "string" && /^\d+$/.test(minutes.trim()) ? Number(minutes) : minutes;
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new TypeError("Enter zero or more whole minutes for the device wait.");
  }
  return validateDeviceGraceSeconds(value * 60, startAt);
}

export function parseScheduledStart(value, now = new Date(), { assumeUtc = false } = {}) {
  const error = "Scheduled start must be a valid future time within the supported date range.";
  let scheduled;
  if (value instanceof Date) {
    scheduled = new Date(value.getTime());
  } else {
    const parts = typeof value === "string" && SCHEDULE_DATE_TIME.exec(value)?.groups;
    if (!parts) throw new TypeError(error);
    const day = Number(parts.date.slice(-2));
    if (new Date(parts.date + "T00:00:00Z").getUTCDate() !== day) {
      throw new TypeError(error);
    }
    scheduled = assumeUtc ? parseApiTimestamp(value) : new Date(value);
    const localTime = !assumeUtc && parts.hour !== undefined && !parts.zone;
    if (localTime && (scheduled.getDate() !== day || scheduled.getHours() !== Number(parts.hour)
        || scheduled.getMinutes() !== Number(parts.minute))) {
      throw new TypeError(error);
    }
  }
  if (!Number.isFinite(scheduled.getTime()) || scheduled <= now || scheduled.getUTCFullYear() > 9999) {
    throw new TypeError(error);
  }
  return scheduled;
}

/** Build the only request shape the compact template-run form may submit. */
export function buildTemplateRunPayload({
  template,
  assignments,
  name = "",
  experimentId = "",
  notes = "",
  scheduleAt = "",
  deviceGraceMinutes = DEFAULT_DEVICE_GRACE_MINUTES,
  durationMinutes,
  pvfsFinalizationMode = "separate",
  now = new Date(),
} = {}) {
  if (template?.state !== "ACTIVE") throw new TypeError("The selected template is not ACTIVE.");
  if (!template.templateId || !template.registeredHash) {
    throw new TypeError("The selected template revision has no registered identity.");
  }

  const flows = template.content?.device_flows ?? [];
  if (!Array.isArray(assignments) || assignments.length !== flows.length) {
    throw new TypeError("Every template flow needs a device assignment.");
  }

  const runAssignments = assignments.map((assignment) => {
    const flowIndex = Number(assignment.flowIndex);
    const deviceConfigId = Number(assignment.deviceConfigId);
    if (!Number.isInteger(flowIndex) || !Number.isInteger(deviceConfigId) || deviceConfigId <= 0) {
      throw new TypeError("Every template flow needs a valid device assignment.");
    }
    const flow = flows[flowIndex];
    if (!flow) throw new TypeError("A device assignment refers to an unknown template flow.");
    // `assignment.sinks` runs parallel to the template flow's own sink list —
    // the operator edits a destination per sink, never the type or the order,
    // both of which the frozen snapshot owns.
    const edited = Array.isArray(assignment.sinks) ? assignment.sinks : [];
    const sinkLocations = (flow.sinks ?? []).flatMap((sink, sinkIndex) => {
      // Sinks addressed positionally, and only file sinks may carry a location:
      // the backend rejects one on a plot or an Influx sink outright
      // (session_config._locations_by_index).
      if (!isFileSink(sink?.sink_type)) return [];
      const location = composeSinkLocation(
        edited[sinkIndex]?.folder,
        edited[sinkIndex]?.name,
        sink.sink_type,
      );
      // Every file sink in the snapshot must arrive with a location — the
      // backend has no "allocate this one for me" path on a template run — so a
      // blank here is a hole in the form's gating, not an omission to forward.
      if (!location) {
        throw new TypeError("Every file sink needs an output folder and a filename.");
      }
      return [{ sink_index: sinkIndex, sink_location: location }];
    });
    return {
      flow_index: flowIndex,
      device_config_id: deviceConfigId,
      sink_locations: sinkLocations,
    };
  });

  const payload = {
    source_template_id: template.templateId,
    expected_template_hash: template.registeredHash,
    assignments: runAssignments,
  };
  if (!["separate", "merge"].includes(pvfsFinalizationMode)) {
    throw new TypeError("PVFS segment handling must be separate or merge.");
  }
  if (pvfsFinalizationMode === "merge") payload.pvfs_finalization_mode = "merge";
  const cleanName = name.trim();
  const cleanExperimentId = experimentId.trim();
  const cleanNotes = notes.trim();
  if (cleanName) payload.name = cleanName;
  if (cleanExperimentId) payload.experiment_id = cleanExperimentId;
  if (cleanNotes) payload.notes = cleanNotes;
  payload.execution = { mode: "immediate" };
  if (scheduleAt) {
    const start = parseScheduledStart(scheduleAt, now);
    payload.execution = {
      mode: "scheduled",
      start_at: start.toISOString(),
      device_grace_seconds: deviceGraceSecondsFromMinutes(deviceGraceMinutes, start),
    };
  }
  if (durationMinutes !== undefined) {
    payload.execution.duration_seconds = durationSecondsFromMinutes(durationMinutes, payload.execution.start_at ?? now);
  }
  return payload;
}

/** A run is pinned to the exact ACTIVE revision the form originally loaded. */
export function templateRevisionChanged(loaded, current) {
  return (
    !current ||
    current.state !== "ACTIVE" ||
    loaded?.templateId !== current.templateId ||
    loaded?.registeredHash !== current.registeredHash
  );
}

export function validateTemplateRunPayload(payload) {
  if (!payload || typeof payload !== "object") throw new TypeError("A template run payload is required.");
  if (!payload.source_template_id || !/^[0-9a-f]{64}$/.test(payload.expected_template_hash ?? "")) {
    throw new TypeError("A registered template ID and hash are required.");
  }
  if (!Array.isArray(payload.assignments) || !payload.assignments.length) {
    throw new TypeError("At least one device assignment is required.");
  }
  for (const assignment of payload.assignments) {
    if (!Number.isInteger(assignment.flow_index) || !Number.isInteger(assignment.device_config_id)) {
      throw new TypeError("Every template flow needs a valid device assignment.");
    }
  }
  if (!payload.execution || !["immediate", "scheduled"].includes(payload.execution.mode)) {
    throw new TypeError("An immediate or scheduled execution mode is required.");
  }
  let startAt = new Date();
  if (payload.execution.mode === "scheduled") {
    startAt = parseScheduledStart(payload.execution.start_at, startAt, { assumeUtc: true });
    const grace = Object.hasOwn(payload.execution, "device_grace_seconds")
      ? payload.execution.device_grace_seconds : DEFAULT_DEVICE_GRACE_MINUTES * 60;
    validateDeviceGraceSeconds(grace, startAt);
  } else if (payload.execution.start_at != null) {
    throw new TypeError("An immediate run cannot have a scheduled start time.");
  } else if (Object.hasOwn(payload.execution, "device_grace_seconds")) {
    throw new TypeError("Device wait only applies to a scheduled run.");
  }
  if (Object.hasOwn(payload.execution, "duration_seconds")) {
    validateDurationSeconds(payload.execution.duration_seconds, startAt);
  }
}

/** Create and start now, or create one durable schedule, through one command. */
export async function createTemplateRun(payload, { idempotencyKey, force = false } = {}) {
  validateTemplateRunPayload(payload);
  const key = idempotencyKey || globalThis.crypto?.randomUUID?.();
  if (!key) throw new TypeError("An idempotency key is required to create a run.");
  return requestJson("/api/v1/session-runs", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ ...payload, idempotency_key: key, force: Boolean(force) }),
  });
}

export async function stopSession(sessionId, { force = false, signal } = {}) {
  return requestJson(`/api/v1/sessions/${encodeURIComponent(sessionId)}/commands/stop`, {
    method: "POST",
    signal,
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ force: Boolean(force) }),
  });
}

export async function retryFinalization(sessionId, { signal } = {}) {
  return requestJson(`/api/v1/sessions/${encodeURIComponent(sessionId)}/commands/finalize`, {
    method: "POST",
    signal,
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({}),
  });
}

export async function recoverSession(sessionId, { deviceId, action = "restart" } = {}) {
  const target = String(deviceId ?? "").trim();
  if (!target) throw new TypeError("A recovery target device is required.");
  if (action !== "restart") throw new TypeError("Restart is the only supported recovery action.");
  return requestJson(`/api/v1/sessions/${encodeURIComponent(sessionId)}/commands/recover`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ device_id: target, action }),
  });
}
