import { readFileSync } from "node:fs";
import { createRenderer, createSSRApp, ssrContextKey } from "vue";
import { renderToString } from "@vue/server-renderer";
import { afterEach, describe, expect, it, vi } from "vitest";
import StartRunDialog from "./StartRunDialog.vue";
import * as templates from "../templates-api";
import * as planner from "../template-planner-api";
import * as devices from "../devices-api";
import * as filesystem from "../filesystem-api";
import * as experiments from "../experiments-api";
import * as sessions from "../session-api";
import {
  buildTemplateRunPayload,
  composeSinkLocation,
  isFileSink,
  templateRevisionChanged,
} from "../session-api";

// A template's stored sink_location is a FOLDER, not a file path — a template is
// a reusable recipe, so its destination means "put this run's output here".
// See templateSinksForFlow in template-import-utils.js.
const ACTIVE_TEMPLATE = {
  templateId: "tmpl-14",
  registeredHash: "a".repeat(64),
  state: "ACTIVE",
  content: {
    policy: "recommend",
    device_flows: [
      {
        nickname: "Left cortex",
        device_template_path: "device-templates/pod8206hr.toml",
        sinks: [
          { sink_name: "disk", sink_type: "csv", sink_location: "C:/template" },
          { sink_name: "live", sink_type: "plot" },
        ],
      },
    ],
  },
};

const RESOLVED = [
  {
    flowIndex: 0,
    deviceConfigId: 17,
    sinks: [{ folder: "D:/runs/run-19", name: "left" }, {}],
  },
];

const startRunSource = readFileSync(new URL("./StartRunDialog.vue", import.meta.url), "utf8");

describe("opening the run dialog", () => {
  let app;
  const props = { templateId: ACTIVE_TEMPLATE.templateId };
  const selected = { ...ACTIVE_TEMPLATE, name: "Cortex recording", runnable: true };

  function mount(template = selected) {
    vi.stubGlobal("window", { addEventListener() {}, removeEventListener() {} });
    vi.spyOn(templates, "loadSessionTemplate").mockResolvedValue(template);
    vi.spyOn(templates, "loadDeviceTemplates").mockResolvedValue([]);
    vi.spyOn(experiments, "loadExperiments").mockResolvedValue([{ id: "exp-7", name: "Sleep study" }]);
    vi.spyOn(filesystem, "browseDirectories").mockResolvedValue({ path: "C:/runs", exists: true, writable: true });
    vi.spyOn(sessions, "loadSessionNameSuggestion").mockResolvedValue("Run 1");
    const renderer = createRenderer({
      createComment: () => ({}), insert() {}, remove() {}, parentNode: () => null, nextSibling: () => null,
    });
    app = renderer.createApp({ ...StartRunDialog, render: () => null }, props);
    app.provide(ssrContextKey, {});
    return app.mount({}).$.setupState;
  }

  afterEach(() => {
    app?.unmount();
    vi.restoreAllMocks();
    vi.unstubAllGlobals();
  });

  it("shows the editable form through a slow scan and keeps edits through a failed scan and retry", async () => {
    const pendingPlan = Promise.withResolvers();
    const plan = vi.spyOn(planner, "loadAssignmentPlan").mockReturnValueOnce(pendingPlan.promise);
    const pool = vi.spyOn(devices, "loadDevicePool").mockResolvedValue({
      devices: [{ id: 17, configurationHash: "hash", status: "free", availability: "available" }],
    });
    const flow = { ...selected.content.device_flows[0], device_template_content_hash: "hash" };
    const form = mount({ ...selected, content: { ...selected.content, device_flows: [flow] } });
    await vi.waitFor(() => expect(plan).toHaveBeenCalledOnce());
    const html = () => renderToString(createSSRApp({ ...StartRunDialog, setup: () => form }, props));
    const searching = await html();
    expect(searching).toContain("Cortex recording");
    expect(searching).toContain("Searching for devices…");
    expect(searching).toContain("Sink filename");
    expect(searching).toMatch(/<option value="exp-7"[^>]*>\s*Sleep study\s*<\/option>/);
    expect(searching).not.toContain("No free device");
    expect(form.submitDisabled).toBe(true);
    expect(pool).not.toHaveBeenCalled();
    form.name = "Edited during scan";
    form.experimentId = "exp-7";
    form.setSinkName(0, 0, "my-recording");
    form.openFolderPicker(0, 0);
    await form.chooseFolder("D:/recordings");

    pendingPlan.reject(new Error("Scanner disconnected"));
    await vi.waitFor(() => expect(form.scanState).toBe("error"));
    expect(await html()).toContain("Scanner disconnected");
    expect(form.submitDisabled).toBe(true);
    plan.mockResolvedValue({ scan_id: "planned-scan", assignments: [{ flow_index: 0, device_config_id: 17 }] });
    await form.rescanDevices();
    expect(pool).toHaveBeenCalledOnce();
    expect(pool).toHaveBeenLastCalledWith("planned-scan");
    await form.rescanDevices();
    expect(pool).toHaveBeenCalledTimes(2);
    expect(pool).toHaveBeenLastCalledWith(undefined);
    expect(plan).toHaveBeenCalledTimes(2);
    expect(form.assignments[0].deviceConfigId).toBe(17);
    expect(form.sinkLocation(0, 0)).toBe("D:/recordings/my-recording.csv");
    expect(form.name).toBe("Edited during scan");
    expect(form.submitDisabled).toBe(false);
    expect(form.payload().experiment_id).toBe("exp-7");
  });

  it("skips device discovery when the template cannot run", async () => {
    const plan = vi.spyOn(planner, "loadAssignmentPlan");
    const form = mount({ ...selected, runnable: false });
    await vi.waitFor(() => expect(form.stale).toBe(true));
    expect(plan).not.toHaveBeenCalled();
    expect(form.submitDisabled).toBe(true);
  });

  it("applies one folder to all file outputs and allows individual overrides", async () => {
    const flows = Array.from({ length: 20 }, (_, index) => ({
      ...selected.content.device_flows[0],
      sinks: [
        { sink_type: "plot", sink_name: "live" },
        { sink_type: "csv", sink_location: "C:/original/" + index },
        { sink_type: "edf", sink_location: "C:/other" },
      ],
    }));
    vi.spyOn(planner, "loadAssignmentPlan").mockResolvedValue({ assignments: [] });
    vi.spyOn(devices, "loadDevicePool").mockResolvedValue({ devices: [] });
    const form = mount({ ...selected, content: { ...selected.content, device_flows: flows } });
    await vi.waitFor(() => expect(form.loadState).toBe("ready"));
    const plotFolder = form.sinkEdit(0, 0).folder;
    for (const { flowIndex } of form.assignments) {
      form.setSinkName(flowIndex, 1, "recording-" + flowIndex);
      form.setSinkName(flowIndex, 2, "signals-" + flowIndex);
    }

    form.folderPickerTarget = "all";
    await form.chooseFolder("D:/experiment");
    for (const { flowIndex } of form.assignments) {
      expect(form.sinkLocation(flowIndex, 1)).toBe("D:/experiment/recording-" + flowIndex + ".csv");
      expect(form.sinkLocation(flowIndex, 2)).toBe("D:/experiment/signals-" + flowIndex + ".edf");
      expect(form.sinkEdit(flowIndex, 0).folder).toBe(plotFolder);
    }
    form.setSinkName(1, 1, "recording-0");
    expect(form.blockedReason).toContain("Two outputs use D:/experiment/recording-0.csv");
    form.openFolderPicker(1, 1);
    await form.chooseFolder("D:/separate");
    expect(form.blockedReason).not.toContain("Two outputs");
    expect(form.sinkLocation(1, 1)).toBe("D:/separate/recording-0.csv");
    expect(form.sinkLocation(0, 1)).toBe("D:/experiment/recording-0.csv");
  });
});

it("defaults PVFS segments to separate and sends an explicit merge preference", () => {
  const inputs = { template: ACTIVE_TEMPLATE, assignments: RESOLVED };
  expect(buildTemplateRunPayload(inputs).pvfs_finalization_mode).toBeUndefined();
  expect(buildTemplateRunPayload({ ...inputs, pvfsFinalizationMode: "merge" }).pvfs_finalization_mode).toBe("merge");
  expect(() => buildTemplateRunPayload({ ...inputs, pvfsFinalizationMode: "other" })).toThrow(/segment handling/i);
});

describe("run duration", () => {
  it("converts whole minutes once and includes them in the retry fingerprint", () => {
    const inputs = { template: ACTIVE_TEMPLATE, assignments: RESOLVED };
    const timed = buildTemplateRunPayload({ ...inputs, durationMinutes: "30" });
    expect(timed.execution).toEqual({ mode: "immediate", duration_seconds: 1800 });
    expect(JSON.stringify(timed)).toBe(JSON.stringify(buildTemplateRunPayload({ ...inputs, durationMinutes: 30 })));
    expect(JSON.stringify(timed)).not.toBe(JSON.stringify(buildTemplateRunPayload({ ...inputs, durationMinutes: 31 })));
    expect(buildTemplateRunPayload(inputs).execution).toEqual({ mode: "immediate" });
  });

  it.each(["", "1.5", "1e2", null, true, 0, -1, Number.MAX_SAFE_INTEGER + 1])("refuses invalid whole minutes %s", (minutes) => {
    expect(() => buildTemplateRunPayload({ template: ACTIVE_TEMPLATE, assignments: RESOLVED, durationMinutes: minutes }))
      .toThrow(/whole minutes/i);
  });

  it("submits the selected start instant and duration together", () => {
    const payload = buildTemplateRunPayload({
      template: ACTIVE_TEMPLATE,
      assignments: RESOLVED,
      scheduleAt: "2026-11-24T10:00:00-06:00",
      durationMinutes: "30",
      now: new Date("2026-11-23T12:00:00Z"),
    });
    expect(payload.execution).toEqual({
      mode: "scheduled",
      start_at: "2026-11-24T16:00:00.000Z",
      device_grace_seconds: 120,
      duration_seconds: 1800,
    });
  });
});

describe("scheduled device wait", () => {
  const inputs = {
    template: ACTIVE_TEMPLATE, assignments: RESOLVED,
    scheduleAt: "2030-01-01T10:00:00Z", now: new Date("2029-01-01T00:00:00Z"),
  };

  it.each([[0, 0], ["3", 180], [1441, 86460]])("stores %s minutes as %i seconds", (minutes, seconds) => {
    expect(buildTemplateRunPayload({ ...inputs, deviceGraceMinutes: minutes }).execution.device_grace_seconds)
      .toBe(seconds);
  });

  it.each(["", "1.5", "1e2", null, true, -1])("requires nonnegative whole minutes (%s)", (minutes) => {
    expect(() => buildTemplateRunPayload({ ...inputs, deviceGraceMinutes: minutes })).toThrow(/device wait/i);
  });

  it("omits the wait when switching back to an immediate run", () => {
    expect(buildTemplateRunPayload({ ...inputs, scheduleAt: "", deviceGraceMinutes: "" }).execution)
      .toEqual({ mode: "immediate" });
  });
});

describe("sink destination composition", () => {
  it("takes the extension from the sink type, not from what was typed", () => {
    expect(composeSinkLocation("D:/runs", "left", "csv")).toBe("D:/runs/left.csv");
    // A name that already spells the extension is not doubled...
    expect(composeSinkLocation("D:/runs", "left.csv", "csv")).toBe("D:/runs/left.csv");
    // ...and one carrying the WRONG extension is corrected to the sink's own,
    // so a template's EDF sink can never be sent a path ending ".csv".
    expect(composeSinkLocation("D:/runs", "left.csv", "edf")).toBe("D:/runs/left.csv.edf");
  });

  it("joins with the separator the folder itself uses and trims a trailing one", () => {
    expect(composeSinkLocation("C:\\data\\runs", "left", "pvfs")).toBe("C:\\data\\runs\\left.pvfs");
    expect(composeSinkLocation("D:/runs/", "left", "csv")).toBe("D:/runs/left.csv");
  });

  it("returns nothing while either half is missing or the sink writes no file", () => {
    expect(composeSinkLocation("", "left", "csv")).toBe("");
    expect(composeSinkLocation("D:/runs", "", "csv")).toBe("");
    expect(composeSinkLocation("D:/runs", "live", "plot")).toBe("");
    expect(isFileSink("plot")).toBe(false);
    expect(isFileSink("csv")).toBe(true);
  });

  it("keeps a typed name from turning into a folder path", () => {
    expect(composeSinkLocation("D:/runs", "a/b", "csv")).toBe("D:/runs/a-b.csv");
  });
});

describe("compact template-run payload", () => {
  it("rechecks run eligibility before configuring hardware in an open dialog", () => {
    const configureStart = startRunSource.indexOf("async function configureDevice");
    const configureEnd = startRunSource.indexOf("// --- Submit", configureStart);
    const configureSource = startRunSource.slice(configureStart, configureEnd);
    expect(configureSource.indexOf("await revisionIsCurrent()")).toBeGreaterThan(-1);
    expect(configureSource.indexOf("await revisionIsCurrent()")).toBeLessThan(
      configureSource.indexOf("createDeviceConfigFromTemplate"),
    );
  });

  it("only enables an exact device-template match for immediate runs", () => {
    expect(startRunSource).toContain("matchesFlowTemplate(device, flowIndex)");
    expect(startRunSource).toContain(
      ':selectable="(device) => isPreferenceSelectable(device, assignment.flowIndex)"',
    );
    expect(startRunSource).toContain(
      "assignments.value.filter((assignment) => !assignmentReadyForMode(assignment)).length",
    );
  });

  it("validates host output folders before issuing the atomic command", () => {
    expect(startRunSource).toContain("await validateOutputFolders(");
    expect(startRunSource).toContain("Boolean(folderValidationError.value)");
    expect(startRunSource).toContain("await verifyOutputFolders().catch(() => {})");
    expect(startRunSource.indexOf("await validateOutputFolders(")).toBeLessThan(
      startRunSource.indexOf("createTemplateRun(requestPayload"),
    );
    expect(startRunSource).not.toContain("Save as Draft");
    expect(startRunSource).not.toContain('value="draft"');
  });

  it("copies invisible template identity and sends only run-owned fields", () => {
    const payload = buildTemplateRunPayload({
      template: ACTIVE_TEMPLATE,
      assignments: RESOLVED,
      name: "  Cortical run 019  ",
      experimentId: "study-3",
      notes: "  second cohort  ",
    });

    expect(payload).toEqual({
      source_template_id: "tmpl-14",
      expected_template_hash: "a".repeat(64),
      assignments: [
        {
          flow_index: 0,
          device_config_id: 17,
          // Only the file sink gets a location. The backend rejects one on a
          // plot sink outright (session_config._locations_by_index).
          sink_locations: [{ sink_index: 0, sink_location: "D:/runs/run-19/left.csv" }],
        },
      ],
      name: "Cortical run 019",
      experiment_id: "study-3",
      notes: "second cohort",
      execution: { mode: "immediate" },
    });
    expect(payload).not.toHaveProperty("content");
    expect(payload).not.toHaveProperty("source_template_snapshot");
    expect(payload).not.toHaveProperty("policy");
    expect(payload).not.toHaveProperty("device_flows");
  });

  it("addresses each sink positionally, independent of the others", () => {
    const twoFileSinks = {
      ...ACTIVE_TEMPLATE,
      content: {
        ...ACTIVE_TEMPLATE.content,
        device_flows: [
          {
            ...ACTIVE_TEMPLATE.content.device_flows[0],
            sinks: [
              { sink_name: "disk", sink_type: "csv" },
              { sink_name: "live", sink_type: "plot" },
              { sink_name: "archive", sink_type: "edf" },
            ],
          },
        ],
      },
    };

    const payload = buildTemplateRunPayload({
      template: twoFileSinks,
      assignments: [
        {
          flowIndex: 0,
          deviceConfigId: 17,
          sinks: [
            { folder: "D:/fast", name: "left" },
            {},
            { folder: "E:/archive", name: "left-archive" },
          ],
        },
      ],
    });

    expect(payload.assignments[0].sink_locations).toEqual([
      { sink_index: 0, sink_location: "D:/fast/left.csv" },
      { sink_index: 2, sink_location: "E:/archive/left-archive.edf" },
    ]);
  });

  it("refuses a file sink with no resolvable destination", () => {
    // The backend has no "allocate this one for me" path on a template run:
    // every file sink in the snapshot must arrive with an explicit location.
    expect(() =>
      buildTemplateRunPayload({
        template: ACTIVE_TEMPLATE,
        assignments: [{ flowIndex: 0, deviceConfigId: 17, sinks: [{ folder: "", name: "left" }, {}] }],
      }),
    ).toThrow(/file sink needs an output folder/i);

    expect(() =>
      buildTemplateRunPayload({
        template: ACTIVE_TEMPLATE,
        assignments: [{ flowIndex: 0, deviceConfigId: 17, sinks: [] }],
      }),
    ).toThrow(/file sink needs an output folder/i);
  });

  it("rejects incomplete assignments and invalid schedules before create", () => {
    expect(() =>
      buildTemplateRunPayload({
        template: ACTIVE_TEMPLATE,
        assignments: [{ flowIndex: 0, deviceConfigId: null, sinks: RESOLVED[0].sinks }],
      }),
    ).toThrow(/device assignment/i);

    expect(() =>
      buildTemplateRunPayload({
        template: ACTIVE_TEMPLATE,
        assignments: RESOLVED,
        scheduleAt: "2020-01-01T00:00",
        now: new Date("2026-08-04T12:00:00Z"),
      }),
    ).toThrow(/future/i);
  });

  it("serializes a future schedule while fallback remains server-owned", () => {
    const payload = buildTemplateRunPayload({
      template: ACTIVE_TEMPLATE,
      assignments: RESOLVED,
      scheduleAt: "2026-08-05T09:30:00Z",
      now: new Date("2026-08-04T12:00:00Z"),
    });

    expect(payload.execution).toEqual({
      mode: "scheduled",
      start_at: "2026-08-05T09:30:00.000Z",
      device_grace_seconds: 120,
    });
  });
});

describe("template revision guard", () => {
  it("treats a state or registered-hash change as stale", () => {
    expect(templateRevisionChanged(ACTIVE_TEMPLATE, { ...ACTIVE_TEMPLATE })).toBe(false);
    expect(templateRevisionChanged(ACTIVE_TEMPLATE, { ...ACTIVE_TEMPLATE, state: "CHANGED" })).toBe(true);
    expect(
      templateRevisionChanged(ACTIVE_TEMPLATE, {
        ...ACTIVE_TEMPLATE,
        registeredHash: "b".repeat(64),
      }),
    ).toBe(true);
  });
});
