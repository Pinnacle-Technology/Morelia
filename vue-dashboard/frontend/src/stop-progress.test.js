import { afterEach, describe, expect, it, vi } from "vitest";
import { BUSY_STOP_PHASES, createStopProgress, describeStartBlock, describeStopProgress, shouldObserveCompletion } from "./stop-progress";

const snapshot = (phase = "stopping", extra = {}) => ({
  session: { id: 7, status: phase === "stopping" ? "stopping" : "completed" },
  completion: { id: 12, phase, release_confirmed: phase !== "stopping", inventory_frozen: phase !== "stopping",
    outputs_total: 2, outputs_ready: phase === "ready" ? 2 : 0, components_total: 4,
    components_verified: phase === "ready" ? 4 : 1, warnings: [], blockers: [], retryable: false,
    start_blocked: phase === "stopping", ...extra },
});
let controller;
afterEach(() => { controller?.dispose(); vi.useRealTimers(); });

describe("authoritative recording completion", () => {
  it("allows Start after device release even when an older response still blocks on file recovery", () => {
    const released = snapshot("attention", { start_blocked: true });
    const stopping = snapshot("stopping");
    const idle = { active: false };
    expect(describeStartBlock([released], idle)).toBe("");
    expect(describeStartBlock([], { active: true, ...describeStopProgress(released) })).toBe("");
    expect(describeStopProgress(released)).toMatchObject({ phase: "attention", startBlocked: false });
    expect(describeStartBlock([released, stopping], idle)).toContain("device release");
    expect(describeStartBlock([released], { active: true, ...describeStopProgress(stopping) })).toContain("device release");
    expect(describeStartBlock([snapshot("attention", { start_blocked: true, release_confirmed: undefined })], idle))
      .toBe("A previous experiment is blocking Start. Review its recording completion.");
    expect(describeStartBlock([snapshot("attention")], idle)).toBe("");
  });

  it.each([...BUSY_STOP_PHASES, "attention", "ready"])("uses backend %s even after acquisition completes", (phase) => {
    expect(describeStopProgress(snapshot(phase)).phase).toBe(phase);
  });

  it("accepts verified recordings with known loss and earlier failed integrity", () => {
    const data = snapshot("ready", { warnings: [{ code: "sample_loss", message: "12 samples were lost." }] });
    data.operations = [{ command: "stop", state: "failed", details: { output_integrity_confirmed: false } }];
    data.sinks = [{ output: { sample_loss: 12, artifact_state: "not_required" } }];
    expect(describeStopProgress(data)).toMatchObject({ phase: "ready", startBlocked: false, warnings: data.completion.warnings });
    expect(describeStopProgress(data).message).toContain("ready with warnings");
  });

  it.each([
    { release_confirmed: false }, { release_confirmed: undefined },
    { inventory_frozen: false }, { inventory_frozen: undefined },
    { id: null }, { id: "" }, { id: " " }, { id: undefined },
    { outputs_total: undefined }, { outputs_ready: undefined },
    { components_total: undefined }, { components_verified: undefined },
    { outputs_ready: 1 }, { components_verified: 3 },
    { outputs_total: -1, outputs_ready: -1 }, { components_total: 0.5, components_verified: 0.5 },
    { outputs_total: "2", outputs_ready: "2" },
    { blockers: undefined }, { blockers: null }, { blockers: [{ code: "missing_output" }] },
  ])("rejects contradictory or incomplete ready evidence: %j", (extra) => {
    const progress = describeStopProgress(snapshot("ready", extra));
    expect(progress.phase).toBe("attention");
    expect(progress.message).toContain("not confirmed");
    expect(progress.retryable).toBe(false);
  });

  it("accepts explicit verified zero inventory without inventing required files", () => {
    expect(describeStopProgress(snapshot("ready", {
      outputs_total: 0, outputs_ready: 0, components_total: 0, components_verified: 0,
    })).phase).toBe("ready");
  });

  it("validates the same finalized count that the dialog displays", () => {
    expect(describeStopProgress(snapshot("ready", { components_finalized: 4, components_verified: undefined })))
      .toMatchObject({ phase: "ready", componentsVerified: 4 });
    expect(describeStopProgress(snapshot("ready", { components_finalized: 3, components_verified: 4 })))
      .toMatchObject({ phase: "attention", componentsVerified: 3 });
  });

  it("lets a legacy ready response finish monitoring without an admission flag", () => {
    expect(describeStopProgress(snapshot("ready", { start_blocked: undefined })))
      .toMatchObject({ phase: "ready", startBlocked: false });
    expect(describeStopProgress(snapshot("ready", { release_confirmed: false, start_blocked: undefined })))
      .toMatchObject({ phase: "attention", startBlocked: null });
  });

  it("requires release proof even with explicit zero inventory", () => {
    expect(describeStopProgress(snapshot("ready", {
      release_confirmed: false, outputs_total: 0, outputs_ready: 0, components_total: 0, components_verified: 0,
    })).phase).toBe("attention");
  });

  it("does not describe recovery as restoring lost samples", () => {
    expect(describeStopProgress(snapshot("recovering")).message).toContain("attaching PVFS metadata");
  });

  it.each(["completed", "cancelled", "active"])("never infers ready from %s without completion", (status) => {
    expect(describeStopProgress({ session: { status }, sinks: [{ output: { artifact_state: "not_required", canonical_path: "one.pvfs", component_count: 1 } }] }).phase).toBe("attention");
  });

  it("retains legacy stopping as unconfirmed and rejects unknown completion phases", () => {
    expect(describeStopProgress({ session: { status: "stopping" } }).phase).toBe("stopping");
    expect(describeStopProgress({ activeStop: true }).phase).toBe("stopping");
    expect(describeStopProgress(snapshot("unexpected")).phase).toBe("attention");
  });

  it("reports distinct component/output counts and backend blockers", () => {
    expect(describeStopProgress(snapshot("attention", { retryable: true, blockers: [{ code: "missing", message: "Output is missing." }] })))
      .toMatchObject({ outputsTotal: 2, outputsReady: 0, componentsTotal: 4, componentsVerified: 1, retryable: true, inventoryFrozen: true });
  });

  it("discovers unfinished completion from a completed catalog row", () => {
    expect(shouldObserveCompletion({ lifecycle: "Completed", completion: snapshot("recovering").completion })).toBe(true);
    expect(shouldObserveCompletion({ lifecycle: "Completed", completion: snapshot("attention").completion })).toBe(true);
    expect(shouldObserveCompletion({ lifecycle: "Completed", completion: snapshot("ready").completion })).toBe(false);
  });
});

function setup(load, options = {}) {
  vi.useFakeTimers();
  const saved = new Map();
  const storage = { setItem: (key, value) => saved.set(key, value), getItem: (key) => saved.get(key), removeItem: (key) => saved.delete(key) };
  controller = createStopProgress({ load, storage: () => storage, pollMs: 100, timeoutMs: 500, ...options });
  return { storage, saved };
}

it("polls through the file phases and prevents dismissal while hardware is stopping", async () => {
  const load = vi.fn();
  for (const phase of [...BUSY_STOP_PHASES, "ready"]) load.mockResolvedValueOnce(snapshot(phase));
  const { saved } = setup(load);
  await controller.run(7, async () => ({}));
  for (const phase of BUSY_STOP_PHASES) {
    expect(controller.state.phase).toBe(phase);
    if (phase === "stopping") controller.dismiss();
    expect(controller.state.active).toBe(true);
    await vi.advanceTimersByTimeAsync(100);
  }
  expect(controller.state.phase).toBe("ready");
  controller.dismiss();
  expect(controller.state.active).toBe(false);
  expect(saved.size).toBe(0);
});

it("starts polling before a slow Stop response and preserves ready at command timeout", async () => {
  const load = vi.fn().mockResolvedValue(snapshot("ready"));
  setup(load);
  const result = controller.run(7, () => new Promise(() => {}));
  const rejection = expect(result).rejects.toThrow("not been confirmed");
  expect(load).toHaveBeenCalledTimes(1);
  await vi.advanceTimersByTimeAsync(1);
  expect(controller.state.phase).toBe("ready");
  await vi.advanceTimersByTimeAsync(500);
  await rejection;
  expect(controller.state.phase).toBe("ready");
});

it("returns cleanly when closing a verified stop aborts its outstanding command", async () => {
  setup(vi.fn().mockResolvedValue(snapshot("ready")));
  const stop = controller.run(7, ({ signal }) => new Promise((_, reject) => {
    signal.addEventListener("abort", () => reject(new Error("Stop request aborted")));
  }));
  await vi.advanceTimersByTimeAsync(0);
  expect(controller.state).toMatchObject({ phase: "ready", reviewing: false });
  controller.dismiss();
  await expect(stop).resolves.toEqual({});
  controller.open(7, snapshot("ready").completion);
  expect(controller.state).toMatchObject({ active: true, reviewing: true });
});

it("continues watching a busy phase after a Stop timeout without changing it to attention", async () => {
  const command = vi.fn(() => new Promise(() => {}));
  const load = vi.fn().mockResolvedValue(snapshot("recovering"));
  setup(load);
  const rejection = expect(controller.run(7, command)).rejects.toThrow("not been confirmed");
  await vi.advanceTimersByTimeAsync(1501);
  await rejection;
  expect(controller.state.phase).toBe("recovering");
  expect(load.mock.calls.length).toBeGreaterThan(5);
  expect(command).toHaveBeenCalledTimes(1);
});

it("keeps polling through a connection failure without reissuing Stop or retrying recovery", async () => {
  const load = vi.fn().mockRejectedValueOnce(new Error("offline")).mockResolvedValue(snapshot("ready"));
  const command = vi.fn().mockResolvedValue({});
  const finalize = vi.fn();
  setup(load, { finalize });
  await controller.run(7, command);
  expect(controller.state.phase).toBe("attention");
  await vi.advanceTimersByTimeAsync(100);
  expect(controller.state.phase).toBe("ready");
  expect(command).toHaveBeenCalledTimes(1);
  expect(finalize).not.toHaveBeenCalled();
});

it("separates Check again from explicit recovery and refuses duplicate retries", async () => {
  const load = vi.fn().mockResolvedValue(snapshot("attention", { retryable: true }));
  let finish;
  const finalize = vi.fn(() => new Promise((resolve) => { finish = resolve; }));
  setup(load, { finalize });
  await controller.run(7, async () => ({}));
  await controller.check();
  expect(finalize).not.toHaveBeenCalled();
  const retry = controller.retryRecovery();
  await controller.retryRecovery();
  expect(finalize).toHaveBeenCalledTimes(1);
  expect(controller.state.retryPending).toBe(true);
  load.mockResolvedValue(snapshot("recovering"));
  finish({ completion: snapshot("recovering").completion });
  await retry;
  await vi.advanceTimersByTimeAsync(0);
  expect(controller.state.phase).toBe("recovering");
});

it("does not send recovery when the backend says it is not retryable", async () => {
  const finalize = vi.fn();
  setup(vi.fn().mockResolvedValue(snapshot("attention")), { finalize });
  await controller.run(7, async () => ({}));
  await controller.retryRecovery();
  expect(finalize).not.toHaveBeenCalled();
});

it("aborts a hung read and keeps checking until a later response confirms ready", async () => {
  const load = vi.fn().mockImplementationOnce(() => new Promise(() => {})).mockResolvedValue(snapshot("ready"));
  setup(load);
  await controller.run(7, async () => ({}));
  await vi.advanceTimersByTimeAsync(501);
  expect(controller.state.phase).toBe("attention");
  expect(load.mock.calls[0][1].signal.aborted).toBe(true);
  await vi.advanceTimersByTimeAsync(100);
  expect(controller.state.phase).toBe("ready");
});

it("does not invent attention or completion from elapsed finalization time", async () => {
  setup(vi.fn().mockResolvedValue(snapshot("verifying")));
  await controller.run(7, async () => ({}));
  await vi.advanceTimersByTimeAsync(130000);
  expect(controller.state.phase).toBe("verifying");
});

it("restores the saved session after reload and remains unconfirmed while offline", async () => {
  const { storage } = setup(vi.fn().mockRejectedValue(new Error("offline")));
  storage.setItem("morelia.pending-stop", "7");
  controller.restore();
  await vi.advanceTimersByTimeAsync(0);
  expect(controller.state).toMatchObject({ active: true, sessionId: "7", phase: "attention" });
});

it("keeps a released session with a recording issue out of automatic Stop monitoring", () => {
  const released = snapshot("attention", { release_confirmed: true, start_blocked: true });
  const load = vi.fn().mockResolvedValue(released);
  setup(load);
  controller.observe(7, released.completion);
  expect(controller.state.active).toBe(false);
  expect(load).not.toHaveBeenCalled();
  expect(describeStartBlock([released], controller.state)).toBe("");
  controller.open(7, released.completion);
  expect(controller.state).toMatchObject({ active: true, reviewing: true, phase: "attention" });
});

it("checks a saved stop before showing the dialog and clears the marker for a released session", async () => {
  let finish;
  const load = vi.fn(() => new Promise(resolve => { finish = resolve; }));
  const { storage } = setup(load);
  storage.setItem("morelia.pending-stop", "7");
  controller.restore();
  expect(load).toHaveBeenCalledTimes(1);
  expect(controller.state.active).toBe(false);
  finish(snapshot("attention", { release_confirmed: true, start_blocked: true }));
  await vi.advanceTimersByTimeAsync(1000);
  expect(controller.state.active).toBe(false);
  expect(storage.getItem("morelia.pending-stop")).toBeUndefined();
  expect(load).toHaveBeenCalledTimes(1);
});

it("starts a new status read after remount and ignores the old read", async () => {
  let finishOld;
  const load = vi.fn()
    .mockImplementationOnce(() => new Promise(resolve => { finishOld = resolve; }))
    .mockResolvedValue(snapshot("stopping"));
  const { storage } = setup(load);
  storage.setItem("morelia.pending-stop", "7");
  controller.restore();
  controller.dispose();
  controller.restore();
  await vi.advanceTimersByTimeAsync(0);
  expect(load).toHaveBeenCalledTimes(2);
  expect(controller.state).toMatchObject({ active: true, phase: "stopping", startBlocked: true });
  finishOld(snapshot("ready"));
  await vi.advanceTimersByTimeAsync(0);
  expect(controller.state).toMatchObject({ active: true, phase: "stopping", startBlocked: true });
  expect(storage.getItem("morelia.pending-stop")).toBe("7");
});

it("closes a restored offline monitor when its next read confirms device release", async () => {
  const load = vi.fn().mockRejectedValueOnce(new Error("offline"))
    .mockResolvedValue(snapshot("attention", { release_confirmed: true, start_blocked: true }));
  const { storage } = setup(load);
  storage.setItem("morelia.pending-stop", "7");
  controller.restore();
  await vi.advanceTimersByTimeAsync(0);
  expect(controller.state).toMatchObject({ active: true, phase: "attention" });
  await vi.advanceTimersByTimeAsync(1000);
  expect(load).toHaveBeenCalledTimes(2);
  expect(controller.state.active).toBe(false);
  expect(storage.getItem("morelia.pending-stop")).toBeUndefined();
});

it("leaves a new tab free during catalog recovery and allows explicit review", async () => {
  setup(vi.fn().mockResolvedValue(snapshot("merging")));
  controller.observe(7, snapshot("merging").completion);
  expect(controller.state.active).toBe(false);
  controller.open(7, snapshot("merging").completion);
  expect(controller.state).toMatchObject({ active: true, sessionId: "7", phase: "merging" });
  controller.dismiss();
  expect(controller.state.active).toBe(false);
});

it("lets the operator reopen completion after reviewing session diagnostics", async () => {
  const completion = snapshot("attention", { retryable: true }).completion;
  setup(vi.fn().mockResolvedValue({ completion }));
  controller.open(7, completion);
  await vi.advanceTimersByTimeAsync(0);
  controller.dismiss();
  controller.observe(7, completion);
  expect(controller.state.active).toBe(false);
  controller.open(7, completion);
  expect(controller.state).toMatchObject({ active: true, retryable: true });
});

it("resumes monitoring when the backend revokes a previously confirmed release", () => {
  setup(vi.fn().mockResolvedValue(snapshot("ready")));
  controller.open(7, snapshot("ready").completion);
  controller.dismiss();
  const revoked = snapshot("attention", { start_blocked: true, release_confirmed: false }).completion;
  controller.observe(7, revoked);
  expect(controller.state).toMatchObject({ active: true, phase: "attention", startBlocked: true });
});

it("ignores an old status response after dismissal and monitoring another session", async () => {
  let finish;
  const load = vi.fn().mockImplementationOnce(() => new Promise((resolve) => { finish = resolve; })).mockResolvedValue(snapshot("recovering"));
  setup(load);
  controller.observe(7);
  await vi.advanceTimersByTimeAsync(501);
  controller.dismiss();
  controller.open(8, snapshot("recovering").completion);
  finish(snapshot("ready"));
  await vi.advanceTimersByTimeAsync(0);
  expect(controller.state).toMatchObject({ sessionId: "8", phase: "recovering" });
});

it("ignores late command rejection after dismissal and monitoring another session", async () => {
  let fail;
  setup(vi.fn().mockResolvedValue(snapshot("attention", { start_blocked: true, release_confirmed: false })));
  const old = controller.run(7, () => new Promise((_, reject) => { fail = reject; }));
  const rejected = expect(old).rejects.toThrow("old request");
  await vi.advanceTimersByTimeAsync(0);
  controller.dismiss();
  controller.open(8, snapshot("recovering").completion);
  fail(new Error("old request"));
  await rejected;
  expect(controller.state.sessionId).toBe("8");
  expect(controller.state.message).not.toContain("old request");
});
