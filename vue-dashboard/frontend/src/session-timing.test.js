import { describe, expect, it } from "vitest";
import { durationSecondsFromMinutes, maxDurationSeconds, sessionTiming, sessionStopExplanation, validateDurationSeconds } from "./session-timing";

const start = "2026-09-23T12:00:00Z";
const at = (seconds) => Date.parse(start) + seconds * 1000;
const recorded = (first = start, last = "2026-09-23T12:00:15Z") => [
  { source_id: "source", sink_id: "csv", first_sample_at: first, last_sample_at: last },
];
const run = { lifecycle: "Active", durationSeconds: 60, startedAt: start, recordingBounds: recorded() };

describe("recorded span and display countdown", () => {
  it("counts a scheduled run from the first data even when dispatch is late", () => {
    const scheduled = {
      lifecycle: "Scheduled",
      scheduledTime: "2026-09-23T10:00:00Z",
      durationSeconds: 30 * 60,
      startedAt: null,
      recordingBounds: [],
    };
    const dispatch = Date.parse("2026-09-23T10:01:00Z");
    expect(sessionTiming(scheduled, dispatch)).toMatchObject({
      limitLabel: "0h 30m 00s", remainingLabel: "Waiting for scheduled start",
      recordedLabel: "Waiting for scheduled start", deadlineMs: null,
    });
    expect(sessionTiming({ ...scheduled, lifecycle: "Starting" }, dispatch)).toMatchObject({
      remainingLabel: "Waiting for data", deadlineMs: null,
    });
    const active = { ...scheduled, lifecycle: "Active", startedAt: "2026-09-23T10:02:00Z" };
    expect(sessionTiming(active, Date.parse("2026-09-23T10:30:00Z"))).toMatchObject({
      remainingLabel: "0h 02m 00s", deadlineMs: Date.parse("2026-09-23T10:32:00Z"),
    });
  });

  it("starts the countdown on arrival while recording can still be pending", () => {
    expect(sessionTiming({ ...run, recordingBounds: [] }, at(20)))
      .toMatchObject({ remainingLabel: "0h 00m 40s", recordedLabel: "Waiting for recording" });
    expect(sessionTiming({ ...run, startedAt: null }, at(20)))
      .toMatchObject({ remainingLabel: "Waiting for data", recordedLabel: "0h 00m 15s" });
  });

  it("keeps receipt timing independent of legacy sample timestamps", () => {
    expect(sessionTiming({ ...run, startedAt: "2026-09-23T12:00:10Z" }, at(20)))
      .toMatchObject({ remainingLabel: "0h 00m 50s", recordedLabel: "0h 00m 15s" });
  });

  it("does not arm a duration before the first data arrival", () => {
    expect(sessionTiming({ ...run, startedAt: null, recordingBounds: [] }, at(120))).toEqual({
      timed: true, deadlineMs: null, recordedLabel: "Waiting for data",
      limitLabel: "0h 01m 00s", remainingLabel: "Waiting for data",
      firstSampleAt: null, lastSampleAt: null,
    });
  });

  it("keeps the recorded span fixed during an outage while remaining time decreases", () => {
    expect(sessionTiming(run, at(20))).toMatchObject({ recordedLabel: "0h 00m 15s", remainingLabel: "0h 00m 40s" });
    expect(sessionTiming({ ...run, health: "Recovering" }, at(45))).toMatchObject({
      recordedLabel: "0h 00m 15s", remainingLabel: "0h 00m 15s", deadlineMs: at(60),
    });
  });

  it("ignores replacement process start and restores the same deadline after reload", () => {
    const recovered = { ...run, runtimes: [{ started_at: "2026-09-23T12:00:50Z" }] };
    expect(sessionTiming(recovered, at(55)).remainingLabel).toBe("0h 00m 05s");
    expect(sessionTiming(JSON.parse(JSON.stringify(recovered)), at(56)).remainingLabel).toBe("0h 00m 04s");
  });

  it("clamps remaining time and never claims completion from elapsed time", () => {
    expect(sessionTiming(run, at(120))).toMatchObject({
      remainingLabel: "Duration reached; awaiting stop confirmation", recordedLabel: "0h 00m 15s",
    });
    expect(run.lifecycle).toBe("Active");
  });

  it("shows final drain samples beyond the limit and does not tick completed spans", () => {
    const completed = { ...run, lifecycle: "Completed", recordingBounds: recorded(start, "2026-09-23T12:01:04Z") };
    expect(sessionTiming(completed, at(90))).toMatchObject({ recordedLabel: "0h 01m 04s", remainingLabel: "Run ended" });
    expect(sessionTiming(completed, at(300)).recordedLabel).toBe("0h 01m 04s");
  });

  it("keeps unlimited timing and unknown legacy timing honest", () => {
    expect(sessionTiming({ ...run, durationSeconds: null }, at(90))).toMatchObject({
      timed: false, recordedLabel: "0h 00m 15s", remainingLabel: null, limitLabel: "Unlimited",
    });
    expect(sessionTiming({ lifecycle: "Completed", createdAt: start }, at(90))).toMatchObject({
      recordedLabel: "Recording timing unavailable", deadlineMs: null,
    });
  });

  it("preserves a real zero-length recording span and rejects reversed evidence", () => {
    expect(sessionTiming({ ...run, recordingBounds: recorded(start, start) }).recordedLabel).toBe("0h 00m 00s");
    expect(sessionTiming({ ...run, recordingBounds: recorded(start, "2026-09-23T11:59:59Z") }).recordedLabel).toBe("Recording timing unavailable");
  });

  it("uses all saved bounds and never substitutes session arrival for missing bounds", () => {
    const recordingBounds = [...recorded(), ...recorded("2026-09-23T11:59:55Z", "2026-09-23T12:00:20Z")];
    expect(sessionTiming({ ...run, recordingBounds }).recordedLabel).toBe("0h 00m 25s");
    expect(sessionTiming({ ...run, lifecycle: "Completed", recordingBounds: [], endedAt: "2026-09-23T12:00:15Z" }).recordedLabel)
      .toBe("Recording timing unavailable");
  });

  it("accepts durations above the signed 32-bit range", () => {
    expect(validateDurationSeconds(2147483648)).toBe(2147483648);
    expect(durationSecondsFromMinutes(35791395)).toBe(2147483700);
    expect(sessionTiming({ ...run, durationSeconds: 2147483648 }, at(0)).timed).toBe(true);
  });

  it("rejects durations that lose integer precision", () => {
    expect(() => validateDurationSeconds(Number.MAX_SAFE_INTEGER + 1)).toThrow();
    expect(() => durationSecondsFromMinutes(Number.MAX_SAFE_INTEGER)).toThrow();
  });

  it.each(["9999-12-31T23:59:57.123Z", "9999-12-31T18:59:57.123-05:00"])("uses Python's datetime boundary from %s", (started) => {
    expect(maxDurationSeconds(started)).toBe(2);
    expect(validateDurationSeconds(2, started)).toBe(2);
    expect(() => validateDurationSeconds(3, started)).toThrow(/Python's datetime maximum/);
    expect(maxDurationSeconds("9999-12-31T23:59:59.999Z")).toBe(0);
  });

  it("validates minutes and displayed durations against their start time", () => {
    const started = "9999-12-31T23:58:59Z";
    expect(durationSecondsFromMinutes(1, started)).toBe(60);
    expect(() => durationSecondsFromMinutes(2, started)).toThrow(/Python's datetime maximum/);
    expect(sessionTiming({ ...run, startedAt: started }, Date.parse("9999-12-31T23:59:30Z")).timed).toBe(true);
    expect(sessionTiming({ ...run, startedAt: "9999-12-31T23:59:01Z" }).timed).toBe(false);
  });
});

describe("stop explanation from operation evidence", () => {
  const stopped = { ...run, lifecycle: "Completed" };
  const stop = (reason, extra = {}) => ({ command: "stop", state: "succeeded", created_at: "2026-09-23T12:00:30Z",
    details: { stop_reason: reason }, ...extra });

  it("distinguishes early user stop, deadline stop and missing evidence", () => {
    expect(sessionStopExplanation(stopped, [stop("user_stop")])).toBe("Stopped by user before duration ended");
    expect(sessionStopExplanation(stopped, [stop("duration_ended")])).toBe("Requested duration ended");
    expect(sessionStopExplanation(stopped, [])).toBeNull();
  });

  it("explains a pre-start schedule cancellation without inventing samples", () => {
    expect(sessionStopExplanation({ lifecycle: "Completed", scheduledTime: "2026-09-23T13:00:00Z" }, [stop("user_stop")]))
      .toBe("Stopped by user before scheduled start");
  });

  it("preserves failed and forced results without calling them clean", () => {
    expect(sessionStopExplanation({ ...run, lifecycle: "Stopping" }, [stop("user_stop", { state: "uncertain" })]))
      .toContain("shutdown uncertain");
    expect(sessionStopExplanation(stopped, [stop("duration_ended", {
      details: { stop_reason: "duration_ended", shutdown_result: { forced_termination: true } },
    })])).toContain("unclean shutdown; output integrity is not confirmed");
  });

  it("does not infer session-wide completion from one teardown receipt", () => {
    const explanation = sessionStopExplanation(stopped, [stop("duration_ended", {
      state: "failed",
      details: { stop_reason: "duration_ended", teardown_confirmed: true, output_integrity_confirmed: false },
    })]);
    expect(explanation).toContain("Requested duration ended — shutdown failed");
    expect(explanation).toContain("output integrity is not confirmed");
    expect(explanation).not.toContain("completed with warnings");
  });

  it("explains a successful scheduled stop with recording warnings", () => {
    const explanation = sessionStopExplanation(stopped, [stop("duration_ended", {
      details: { stop_reason: "duration_ended", warnings: [
        { code: "unclean_shutdown", message: "Final recording samples could not be verified." },
      ] },
    })]);
    expect(explanation).toContain("Requested duration ended — completed with warnings");
    expect(explanation).toContain("Final recording samples could not be verified");
    expect(explanation).not.toContain("failed");
  });
});
