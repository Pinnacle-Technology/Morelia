import { createSSRApp } from "vue";
import { renderToString } from "@vue/server-renderer";
import { expect, it, vi } from "vitest";
import DevicesPage from "./DevicesPage.vue";

const fixture = vi.hoisted(() => ({ snapshot: null }));
// Controller behavior is exercised separately. Feed a snapshot at setup time
// to inspect the real page/child templates without a browser or live hardware.
vi.mock("../device-scan", () => ({
  createDeviceScanController: ({ onUpdate }) => {
    onUpdate(fixture.snapshot);
    return { refresh() {}, dispose() {} };
  },
}));

function snapshot(probeState) {
  return { scanId: "visible-scan", scannedAt: "2026-09-28T16:00:00Z", warnings: [],
    scanState: probeState === "complete" ? "complete" : "probing", total: 1,
    completed: probeState === "complete" ? 1 : 0,
    devices: [{ id: "serial", scanKey: "device:SERIAL", hardwareId: "SERIAL", port: "COM1", name: "Attached POD",
      type: probeState === "complete" ? "pod8401hr" : "unknown",
      availability: probeState === "complete" ? "available" : "unverified",
      probeState, status: "unconfigured", endpoints: [] }] };
}

it.each([["queued", "Waiting"], ["probing", "Checking"]])("renders %s inventory while the scan is unfinished", async (state, label) => {
  fixture.snapshot = snapshot(state);
  const html = await renderToString(createSSRApp(DevicesPage));
  expect(html).toContain("Checked 0 of 1 devices");
  expect(html).toContain("Attached POD");
  expect(html).toContain(label);
  expect(html).not.toContain("Not found");
  expect(html).toContain('aria-disabled="true"');
});

it("renders completed rows without a pending label", async () => {
  fixture.snapshot = snapshot("complete");
  const html = await renderToString(createSSRApp(DevicesPage));
  expect(html).toContain("pod8401hr");
  expect(html).not.toContain("Checking");
  expect(html).toContain('aria-disabled="false"');
});

it("renders a completed failed probe as unavailable", async () => {
  fixture.snapshot = snapshot("complete");
  fixture.snapshot.devices[0].availability = "unavailable";
  const html = await renderToString(createSSRApp(DevicesPage));
  expect(html).toContain("Unavailable");
  expect(html).not.toContain("Unverified");
  expect(html).not.toContain("Checking");
});

it("keeps names for thirteen claimed devices in a closed disclosure below one warning", async () => {
  fixture.snapshot = snapshot("complete");
  fixture.snapshot.warnings = [{ transport: "d2xx", code: "busy_identity_unavailable", message: "Skipped 13 already open FTDI endpoints." }];
  const freeDevice = fixture.snapshot.devices[0];
  for (let i = 1; i <= 13; i++) {
    fixture.snapshot.devices.push({ ...freeDevice, id: i, scanKey: `config:${i}`, nickname: `Rig ${i}`, status: "claimed" });
  }
  const html = await renderToString(createSSRApp(DevicesPage));
  const notice = html.match(/<section[^>]*aria-label="Scan warnings"[\s\S]*?<\/section>/)[0];
  expect(notice.match(/<li\b/g)).toHaveLength(1);
  expect(notice).toContain("Devices claimed by runs (13)");
  expect(notice).toContain("Rig 1, Rig 2, …");
  expect(notice).toContain(Array.from({ length: 13 }, (_, i) => `Rig ${i + 1}`).join(", "));
  expect(notice).not.toMatch(/<details[^>]*\bopen\b/);
  expect(notice).not.toContain(freeDevice.name);
});
