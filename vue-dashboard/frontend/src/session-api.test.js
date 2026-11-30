import { afterEach, expect, it, vi } from "vitest";
import {
  createTemplateRun,
  loadSessionCatalog,
  loadSessionNameSuggestion,
  parseScheduledStart,
  stopSession,
  retryFinalization,
} from "./session-api";

afterEach(() => {
  vi.useRealTimers();
  vi.restoreAllMocks();
});

it("retains authoritative completion on completed catalog rows", async () => {
  const completion = { id: 3, phase: "recovering", start_blocked: true };
  vi.stubGlobal("fetch", vi.fn(async (url) => ({ ok: true, json: async () => url.endsWith("/sessions/")
    ? [{ id: 7, status: "completed", device_flows: [] }]
    : { sessions: [{ id: 7, completion }] } })));
  expect((await loadSessionCatalog()).sessions[0]).toMatchObject({ lifecycle: "Completed", completion });
});

it("retains stored completion if the overview is unavailable", async () => {
  const completion = { id: 3, phase: "attention", start_blocked: true };
  vi.stubGlobal("fetch", vi.fn(async (url) => {
    if (!url.endsWith("/sessions/")) throw new Error("offline");
    return { ok: true, json: async () => [{ id: 7, status: "completed", device_flows: [], completion }] };
  }));
  expect((await loadSessionCatalog()).sessions[0].completion).toEqual(completion);
});

it("requests explicit finalization recovery independently of Stop", async () => {
  const completion = { id: 3, phase: "recovering" };
  const fetchMock = vi.fn(async () => ({ ok: true, json: async () => ({ completion }) }));
  const signal = new AbortController().signal;
  vi.stubGlobal("fetch", fetchMock);
  await expect(retryFinalization("7/8", { signal })).resolves.toEqual({ completion });
  expect(fetchMock).toHaveBeenCalledWith("/api/v1/sessions/7%2F8/commands/finalize", expect.objectContaining({ method: "POST", body: "{}", signal }));
});

it("maps overview incident context into the attention card model", async () => {
  vi.stubGlobal("fetch", vi.fn(async (url) => ({
    ok: true,
    json: async () => url.endsWith("/sessions/")
      ? [{
          id: 7,
          name: "attention-card",
          status: "active",
          device_flows: [],
        }]
      : {
          running_count: 1,
          total_count: 1,
          sessions: [{
            id: 7,
            name: "attention-card",
            status: "active",
            health: "failed",
            phase: "running",
            attention_reason: "stream unhealthy",
            attention_since: "2026-08-19T18:42:00+00:00",
          }],
        },
  })));

  const catalog = await loadSessionCatalog();

  expect(catalog.sessions[0]).toMatchObject({
    attentionReason: "stream unhealthy",
    attentionSince: "2026-08-19T18:42:00+00:00",
  });
});

it("requests a name suggestion for the selected template", async () => {
  const fetchMock = vi.fn(async () => ({
    ok: true,
    json: async () => ({ name: "sleep analysis • Run 2" }),
  }));
  vi.stubGlobal("fetch", fetchMock);

  await expect(loadSessionNameSuggestion("template revision/2")).resolves.toBe(
    "sleep analysis • Run 2",
  );
  expect(fetchMock.mock.calls[0][0]).toBe(
    "/api/v1/sessions/name-suggestion?source_template_id=template+revision%2F2",
  );
});

it("stops through the guarded route without force", async () => {
  const fetchMock = vi.fn(async () => ({ ok: true, json: async () => ({ status: "stopped" }) }));
  vi.stubGlobal("fetch", fetchMock);
  await stopSession(7);
  expect(fetchMock.mock.calls[0][0]).toBe("/api/v1/sessions/7/commands/stop");
  expect(fetchMock.mock.calls[0][1].body).toBe('{"force":false}');
});

const TEMPLATE_RUN_PAYLOAD = {
  source_template_id: "tmpl-14",
  expected_template_hash: "a".repeat(64),
  assignments: [{ flow_index: 0, device_config_id: 17, sink_locations: [] }],
  execution: { mode: "immediate" },
};

it.each([null, true, false, "60", 0, -1, 1.5, Number.MAX_SAFE_INTEGER + 1])("rejects invalid duration %s before making a request", async (duration) => {
  const fetchMock = vi.fn();
  vi.stubGlobal("fetch", fetchMock);
  await expect(createTemplateRun({ ...TEMPLATE_RUN_PAYLOAD,
    execution: { mode: "immediate", duration_seconds: duration },
  }, { idempotencyKey: "invalid-duration" })).rejects.toThrow(/duration/i);
  expect(fetchMock).not.toHaveBeenCalled();
});

it.each([
  { mode: "scheduled" },
  { mode: "scheduled", start_at: "invalid" },
  { mode: "scheduled", start_at: "2030-02-30T12:00Z" },
  { mode: "scheduled", start_at: "2029-01-01T00:00:00Z" },
  { mode: "scheduled", start_at: "2029-01-01T00:00:00Z", duration_seconds: 60 },
  { mode: "immediate", start_at: "2030-01-01T00:00:00Z" },
])("rejects an invalid run start before making a request: %j", async (execution) => {
  vi.setSystemTime(new Date("2029-01-01T00:00:00Z"));
  const fetchMock = vi.fn();
  vi.stubGlobal("fetch", fetchMock);
  await expect(createTemplateRun({ ...TEMPLATE_RUN_PAYLOAD, execution })).rejects.toThrow(/start/i);
  expect(fetchMock).not.toHaveBeenCalled();
});

it.each([null, true, "60", 0, -1, 1.5, Number.MAX_SAFE_INTEGER + 1])("rejects invalid scheduled duration %s", async (duration) => {
  vi.setSystemTime(new Date("2029-01-01T00:00:00Z"));
  const fetchMock = vi.fn();
  vi.stubGlobal("fetch", fetchMock);
  await expect(createTemplateRun({ ...TEMPLATE_RUN_PAYLOAD,
    execution: { mode: "scheduled", start_at: "2030-01-01T00:00:00Z", duration_seconds: duration },
  })).rejects.toThrow(/duration/i);
  expect(fetchMock).not.toHaveBeenCalled();
});

it.each(["9999-12-31T23:59:57.999", "9999-12-31T18:59:57.999-05:00"])("checks the duration bound at scheduled instant %s", async (start_at) => {
  const fetchMock = vi.fn(async () => ({ ok: true, json: async () => ({ id: 41 }) }));
  vi.stubGlobal("fetch", fetchMock);
  const execution = { mode: "scheduled", start_at, duration_seconds: 2, device_grace_seconds: 0 };
  await createTemplateRun({ ...TEMPLATE_RUN_PAYLOAD, execution }, { idempotencyKey: "last-two-seconds" });
  await expect(createTemplateRun({ ...TEMPLATE_RUN_PAYLOAD,
    execution: { ...execution, duration_seconds: 3 },
  })).rejects.toThrow(/deadline/i);
  expect(fetchMock).toHaveBeenCalledTimes(1);
});

it.each([null, true, "60", -1, 1.5])("rejects invalid device wait seconds %s", async (seconds) => {
  const fetchMock = vi.fn();
  vi.stubGlobal("fetch", fetchMock);
  await expect(createTemplateRun({ ...TEMPLATE_RUN_PAYLOAD,
    execution: { mode: "scheduled", start_at: "9999-12-31T23:59:00Z", device_grace_seconds: seconds },
  })).rejects.toThrow(/device wait/i);
  expect(fetchMock).not.toHaveBeenCalled();
});

it("rejects device waits on immediate runs and deadlines outside the scheduled date range", async () => {
  const send = (execution) => createTemplateRun({ ...TEMPLATE_RUN_PAYLOAD, execution }, { idempotencyKey: "device-wait" });
  const fetchMock = vi.fn(async () => ({ ok: true, json: async () => ({ id: 41 }) }));
  vi.stubGlobal("fetch", fetchMock);
  await expect(send({ mode: "immediate", device_grace_seconds: 0 })).rejects.toThrow(/scheduled run/i);
  const scheduled = { mode: "scheduled", start_at: "9999-12-31T23:59:57Z" };
  await expect(send({ ...scheduled, device_grace_seconds: 3 })).rejects.toThrow(/device wait deadline/i);
  await expect(send(scheduled)).rejects.toThrow(/device wait deadline/i);
  await send({ ...scheduled, device_grace_seconds: 2 });
  expect(fetchMock).toHaveBeenCalledTimes(1);
});

it("interprets the date-time input in the operator's local timezone", () => {
  const expected = new Date(2030, 6, 12, 10, 30);
  const now = new Date("2029-01-01T00:00:00Z");
  expect(parseScheduledStart("2030-07-12T10:30", now)).toEqual(expected);
  expect(() => parseScheduledStart("9999-12-31T23:59:59-01:00", now)).toThrow(/range/i);
});

it.each([
  { mode: "immediate", duration_seconds: 1800 },
  { mode: "scheduled", start_at: "2030-01-01T00:00:00Z", duration_seconds: 1800 },
])("preserves timing and identity across an identical retry: %j", async (execution) => {
  vi.setSystemTime(new Date("2029-01-01T00:00:00Z"));
  const fetchMock = vi.fn(async () => ({ ok: true, json: async () => ({ id: 41 }) }));
  vi.stubGlobal("fetch", fetchMock);
  const payload = { ...TEMPLATE_RUN_PAYLOAD, execution };
  await createTemplateRun(payload, { idempotencyKey: "timed-retry" });
  await createTemplateRun(payload, { idempotencyKey: "timed-retry" });
  expect(fetchMock.mock.calls[0][1].body).toBe(fetchMock.mock.calls[1][1].body);
  expect(JSON.parse(fetchMock.mock.calls[0][1].body)).toMatchObject({
    execution, idempotency_key: "timed-retry",
  });
});

it("creates and starts through one idempotent command", async () => {
  const fetchMock = vi.fn(async () => ({ ok: true, json: async () => ({ id: 41, status: "active" }) }));
  vi.stubGlobal("fetch", fetchMock);

  await expect(
    createTemplateRun(TEMPLATE_RUN_PAYLOAD, { idempotencyKey: "request-key-41" }),
  ).resolves.toMatchObject({ id: 41, status: "active" });

  expect(fetchMock).toHaveBeenCalledTimes(1);
  expect(fetchMock.mock.calls[0][0]).toBe("/api/v1/session-runs");
  expect(JSON.parse(fetchMock.mock.calls[0][1].body)).toMatchObject({
    execution: { mode: "immediate" },
    idempotency_key: "request-key-41",
  });
});

it("schedules through the same single command", async () => {
  vi.setSystemTime(new Date("2026-08-07T00:00:00Z"));
  const fetchMock = vi.fn(async () => ({ ok: true, json: async () => ({ id: 42, status: "scheduled" }) }));
  vi.stubGlobal("fetch", fetchMock);

  await expect(
    createTemplateRun(
      {
        ...TEMPLATE_RUN_PAYLOAD,
        execution: {
          mode: "scheduled",
          start_at: "2026-08-08T12:00:00.000Z",
        },
      },
      { idempotencyKey: "request-key-42" },
    ),
  ).resolves.toMatchObject({ id: 42, status: "scheduled" });

  expect(fetchMock).toHaveBeenCalledTimes(1);
  expect(fetchMock.mock.calls[0][0]).toBe("/api/v1/session-runs");
});

it("validates before create and makes no request for an invalid run", async () => {
  const fetchMock = vi.fn();
  vi.stubGlobal("fetch", fetchMock);

  await expect(
    createTemplateRun({ ...TEMPLATE_RUN_PAYLOAD, assignments: [] }),
  ).rejects.toThrow(/device assignment/i);
  expect(fetchMock).not.toHaveBeenCalled();
});

it("surfaces a definite rejection without exposing a session", async () => {
  const fetchMock = vi.fn(async () => ({
    ok: false,
    status: 409,
    json: async () => ({ code: "device_claim_conflict", detail: "The selected device is busy." }),
  }));
  vi.stubGlobal("fetch", fetchMock);

  const error = await createTemplateRun(TEMPLATE_RUN_PAYLOAD, { idempotencyKey: "request-key-43" }).catch(
    (reason) => reason,
  );

  expect(error.session).toBeUndefined();
  expect(error.problem.code).toBe("device_claim_conflict");
  expect(fetchMock).toHaveBeenCalledTimes(1);
});
