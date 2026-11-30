import { createSSRApp } from "vue";
import { renderToString } from "@vue/server-renderer";
import { expect, it } from "vitest";
import StopProgressDialog from "./StopProgressDialog.vue";
import { describeStopProgress } from "../stop-progress";

const render = (phase, extra = {}, reviewingReady = false) => renderToString(createSSRApp(StopProgressDialog, {
  progress: { reviewingReady, ...describeStopProgress({ completion: {
    id: 1, phase, release_confirmed: true, inventory_frozen: true,
    components_total: 1, components_verified: 1, outputs_total: 1, outputs_ready: 1,
    warnings: [], blockers: [], ...extra,
  } }) },
}));

it.each(["stopping", "recovering", "merging", "verifying"])("keeps %s busy without close or retry controls", async (phase) => {
  const html = await render(phase);
  expect(html).toContain("stop-progress__spinner");
  expect(html).toContain("Work continues on the server");
  expect(html).not.toContain("<button");
  expect(html).not.toContain("%");
});

it("shows frozen component and output counts separately", async () => {
  const html = await render("verifying", { inventory_frozen: true, components_verified: 3, components_total: 5, outputs_ready: 1, outputs_total: 2 });
  expect(html).toContain("3 of 5 recording components finalized");
  expect(html).not.toContain("Recording inventory is still being confirmed.");
  expect(html).toContain("1 of 2 required outputs ready");
});

it("does not present provisional inventory as a final count", async () => {
  const html = await render("stopping", { inventory_frozen: false, components_verified: 0, components_total: 0 });
  expect(html).toContain("inventory is still being confirmed");
  expect(html).not.toContain("0 of 0");
});

it("stops animation at attention and separates diagnostics, checking and recovery", async () => {
  const html = await render("attention", { retryable: true, blockers: [{ code: "missing", message: "Output is missing." }] });
  expect(html).not.toContain("stop-progress__spinner");
  for (const label of ["View session", "Check again", "Retry recovery", "Output is missing."]) expect(html).toContain(label);
});

it("hides recovery when retry is unavailable", async () => {
  expect(await render("attention", { retryable: false })).not.toContain("Retry recovery");
});

it("shows verified completion with warnings without requesting confirmation", async () => {
  const html = await render("ready", { warnings: [{ code: "sample_loss", message: "12 samples were lost." }] });
  expect(html).toContain("Completed with warnings");
  expect(html).toContain("12 samples were lost.");
  expect(html).not.toContain("<button");
  expect(html).not.toContain("stop-progress__spinner");
});

it("lets the operator close a completed recording summary opened for review", async () => {
  expect(await render("ready", {}, true)).toContain("Close");
});

it("describes catalog checks and omits combining for separate PVFS files", async () => {
  const html = await render("verifying", { outputs: [{ sink_type: "pvfs", validation_scope: "catalog", pvfs_finalization_mode: "separate" }] });
  expect(html).toContain("Samples are not individually audited");
  expect(html).not.toContain("Combine</li>");
  const merged = await render("verifying", { outputs: [{ sink_type: "pvfs", pvfs_finalization_mode: "merge" }] });
  expect(merged).toContain("Combine</li>");
});
