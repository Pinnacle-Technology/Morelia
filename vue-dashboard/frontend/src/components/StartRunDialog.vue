<script setup>
// Starting a run from a registered template, as a modal over the template it
// starts from. The template owns the configuration — stream count, sink types,
// sink order, recovery — and this collects only what belongs to one run: which
// physical device fills each flow, where each file sink writes, and the run's
// own metadata.
//
// Device assignment is a live scan rather than a typed device_config_id: the id
// is an internal key an operator has no way to know, and the pool already
// carries everything needed to choose (name, hardware id, port, whether it is
// free). The planner's suggestion arrives pre-selected, so the common case is a
// glance rather than a decision.
import { computed, onMounted, onBeforeUnmount, ref, watch } from "vue";
import { AlertTriangle, FolderPen, Info, RefreshCw, X } from "@lucide/vue";
import BaseButton from "./BaseButton.vue";
import DeviceScanTable from "./DeviceScanTable.vue";
import DeviceTemplateDriftDialog from "./DeviceTemplateDriftDialog.vue";
import FolderPickerDialog from "./FolderPickerDialog.vue";
import GuardedDialog from "./GuardedDialog.vue";
import ScanWarnings from "./ScanWarnings.vue";
import StatusBadge from "./StatusBadge.vue";
import {
  DEFAULT_DEVICE_GRACE_MINUTES,
  buildTemplateRunPayload,
  composeSinkLocation,
  createTemplateRun,
  deviceGraceSecondsFromMinutes,
  isFileSink,
  loadSessionNameSuggestion,
  parseScheduledStart,
  templateRevisionChanged,
} from "../session-api";
import {
  createDeviceConfigFromTemplate,
  editDeviceConfig,
  isDeviceSelectable,
  loadDeviceConfig,
  loadDevicePool,
} from "../devices-api";
import { browseDirectories } from "../filesystem-api";
import { loadExperiments } from "../experiments-api";
import { outputFolder, validateOutputFolders } from "../sink-location-recovery";
import { durationSecondsFromMinutes, maxDurationSeconds } from "../session-timing";
import { compatiblePoolDevicesForFlow, deviceTypeForFlow, loadAssignmentPlan } from "../template-planner-api";
import {
  canRunTemplate,
  loadDeviceTemplates,
  loadSessionTemplate,
  templateStateHint,
} from "../templates-api";
import {
  compareParameters,
  defaultRunFileStem,
  normalizeTemplateRef,
  sessionNameFromSuggestion,
} from "../template-import-utils";

const props = defineProps({
  templateId: { type: String, required: true },
  initialTemplate: { type: Object, default: null },
  startBlockedReason: { type: String, default: "" },
});
const emit = defineEmits(["cancel", "created", "open-session", "template-stale"]);

const template = ref(null);
const loadedRevision = ref(null);
const assignmentPlan = ref(null);
const assignments = ref([]);
const loadState = ref("loading");
const submitState = ref("idle");
const loadError = ref("");
const submitError = ref("");
const folderValidationError = ref("");
const nameSuggestion = ref("");
const stale = ref(false);

const name = ref("");
const experimentId = ref("");
const experiments = ref([]);
const experimentListState = ref("loading");
const notes = ref("");
const pvfsFinalizationMode = ref("separate");
const pvfsHelpHovered = ref(false);
const pvfsHelpFocused = ref(false);
const pvfsHelpPinned = ref(false);
const pvfsHelpButton = ref(null);
const pvfsHelpOpen = computed(() => pvfsHelpHovered.value || pvfsHelpFocused.value || pvfsHelpPinned.value);
const startMode = ref("now");
const stopMode = ref("manual");
const isScheduled = computed(() => startMode.value === "scheduled");
const durationMinutes = ref(30);
const deviceGraceMinutes = ref(DEFAULT_DEVICE_GRACE_MINUTES);
const scheduleAt = ref("");
const scheduleNow = ref(Date.now());
const scheduleFormatter = new Intl.DateTimeFormat(undefined, {
  year: "numeric", month: "short", day: "numeric",
  hour: "numeric", minute: "2-digit", timeZoneName: "short",
});
const requestIdentity = ref({ fingerprint: "", key: "" });

// Device discovery is a live serial scan, so the assignment step gets an
// explicit rescan for hardware plugged in after the dialog opened.
const devices = ref([]);
const deviceTemplates = ref([]);
const scanState = ref("idle");
const scanError = ref("");
const scanWarnings = ref([]);
let loadVersion = 0;
let folderCheckVersion = 0;
const checkingFolders = ref(false);

const folderPickerTarget = ref(null);
const configuringHardware = new Set();
const reconfigurationReview = ref(null);
const reconfigurationBusy = ref(false);
const reconfigurationError = ref("");
// A rejected create carrying the backend's proposed alternative path, so a
// collision is one click to resolve rather than a path to retype.
const collision = ref(null);
const claimConflict = ref(null);
const forceClaimDialog = ref(false);

const flows = computed(() => template.value?.content?.device_flows ?? []);
const submitting = computed(() => submitState.value === "creating");
const currentClaimConflict = computed(() => {
  if (!claimConflict.value) return null;
  try {
    return claimConflict.value.fingerprint === JSON.stringify(payload()) ? claimConflict.value : null;
  } catch {
    return null;
  }
});

// The template's sinks per flow, in the shape this form edits around them.
//
// Deliberately walks `flow.sinks` unfiltered: a position in this list IS the
// `sink_index` the payload sends, and the backend resolves that index against
// the frozen snapshot's own sink list (session_config._locations_by_index). Any
// view that dropped or reordered an entry would silently address the wrong sink.
//
// A template's stored sink_location is read as a FOLDER, not a file path — a
// template is a reusable recipe, so its destination means "put this run's output
// here"; taking it as an exact filename would make the second run from that
// template fail with SinkLocationExists. Same reading as templateSinksForFlow().
const templateSinks = computed(() =>
  flows.value.map((flow) =>
    (flow.sinks ?? []).map((sink) => {
      const sinkName = (sink.sink_name ?? "").trim();
      return {
        sink_type: sink.sink_type,
        // A name that merely equals the type is the backend's own default
        // written out, not a name anybody chose — keeping it would pin a file
        // called "csv.csv".
        sink_name: sinkName === sink.sink_type ? "" : sinkName,
        sink_folder: (sink.sink_location ?? "").trim(),
      };
    }),
  ),
);

function describeError(error, fallback) {
  return error?.problem?.detail ?? error?.message ?? fallback;
}

function naturalList(items) {
  if (items.length < 2) return items[0] ?? "";
  if (items.length === 2) return `${items[0]} and ${items[1]}`;
  return `${items.slice(0, -1).join(", ")}, and ${items.at(-1)}`;
}

function assignmentWarningMessage(warning) {
  if (typeof warning === "string") return warning;
  if (!warning || typeof warning !== "object") return "A device assignment needs your attention.";
  if (warning.code !== "identity_unavailable") {
    return warning.message || "A device assignment needs your attention.";
  }

  const flowIndex = Number.isInteger(warning.flow_index) ? warning.flow_index : 0;
  const flowLabel = flows.value[flowIndex]?.nickname || `Stream ${flowIndex + 1}`;
  const requested = warning.requested_hardware_id || "the requested device";
  const alternatives = Array.isArray(warning.alternatives)
    ? warning.alternatives.map((device) => {
      const identity = device.hardware_id
        ? `device ${device.hardware_id}`
        : `device configuration ${device.device_config_id}`;
      return device.port ? `${identity} on ${device.port}` : identity;
    })
    : [];

  if (!alternatives.length) {
    return `${flowLabel} requests hardware ${requested}, but it isn't currently available. Connect it or make it free, then rescan.`;
  }
  return `${flowLabel} requests hardware ${requested}, but it isn't currently available. Available alternatives are ${naturalList(alternatives)}. Choose one below, or rescan when ${requested} is available.`;
}

function assignmentWarningKey(warning, index) {
  if (!warning || typeof warning !== "object") return `${index}:${String(warning)}`;
  return `${warning.code || "warning"}:${warning.flow_index ?? index}`;
}

function deviceFor(configId) {
  return configId == null ? null : devices.value.find((device) => device.id === configId) ?? null;
}

function plannerAssignment(flowIndex) {
  return assignmentPlan.value?.assignments?.find((item) => item.flow_index === flowIndex) ?? null;
}

// --- Device candidates per flow --------------------------------------------

function matchesFlowTemplate(device, flowIndex) {
  const requiredHash = flows.value[flowIndex]?.device_template_content_hash;
  return Boolean(requiredHash) && requiredHash === device.configurationHash;
}

function deviceTemplateForFlow(flowIndex) {
  const required = normalizeTemplateRef(flows.value[flowIndex]?.device_template_path);
  return deviceTemplates.value.find(
    (template) => normalizeTemplateRef(template.file_path) === required,
  ) ?? null;
}

function requiredDeviceType(flowIndex) {
  return deviceTypeForFlow(assignmentPlan.value, flowIndex) ?? deviceTemplateForFlow(flowIndex)?.type ?? null;
}

// One device cannot fill two flows of one run, so a device taken by another
// flow leaves this flow's list entirely rather than sitting there un-tickable.
function candidateDevices(flowIndex) {
  // Rank, high to low: the device this flow's template asks for, any other free
  // device, then present-but-unconfigured hardware. sort() is stable, so the
  // pool's own ordering survives within each band.
  const rank = (device) => {
    if (!isPreferenceSelectable(device, flowIndex)) return 0;
    return matchesFlowTemplate(device, flowIndex) ? 2 : 1;
  };
  return compatiblePoolDevicesForFlow(devices.value, {
    flowIndex,
    assignments: assignments.value,
    deviceType: requiredDeviceType(flowIndex),
    scheduled: isScheduled.value,
  }).sort((a, b) => rank(b) - rank(a));
}

function isPreferenceSelectable(device, flowIndex) {
  if (!isScheduled.value) {
    return (
      isDeviceSelectable(device) &&
      device.availability === "available" &&
      matchesFlowTemplate(device, flowIndex)
    );
  }
  return device?.id != null && device.status !== "unconfigured";
}

function annotateFor(flowIndex) {
  return (device) => {
    if (!matchesFlowTemplate(device, flowIndex)) {
      if (isScheduled.value) {
        return "Template settings will be applied at the scheduled start";
      }
      return "Configuration does not match the required device template";
    }
    const planned = plannerAssignment(flowIndex);
    if (planned && planned.device_config_id === device.id) {
      return planned.match ? `Planner: ${planned.match} match` : "Planner suggestion";
    }
    if (matchesFlowTemplate(device, flowIndex)) return "Matches the required device template";
    return "";
  };
}

function configureLabelFor(flowIndex) {
  return (device) => {
    if (device.status === "unconfigured") return "Configure";
    if (
      !isScheduled.value &&
      device.configId != null &&
      device.status === "free" &&
      !matchesFlowTemplate(device, flowIndex)
    ) {
      return "Apply template settings";
    }
    return "";
  };
}

function assignDevice(flowIndex, device) {
  const assignment = assignments.value[flowIndex];
  if (!assignment || !isPreferenceSelectable(device, flowIndex)) return;
  // Radio semantics: re-clicking the assigned device clears it, which is the
  // only way to undo an assignment without picking a different one.
  assignment.deviceConfigId = assignment.deviceConfigId === device.id ? null : device.id;
}

// --- Sink destinations ------------------------------------------------------

const sessionNamePreview = computed(() =>
  sessionNameFromSuggestion(nameSuggestion.value, name.value),
);

function defaultFileOrdinal(flowIndex, sinkIndex) {
  const targetType = templateSinks.value[flowIndex]?.[sinkIndex]?.sink_type;
  const targetConfigId = assignments.value[flowIndex]?.deviceConfigId;
  let ordinal = 0;
  for (let currentFlow = 0; currentFlow <= flowIndex; currentFlow += 1) {
    if (assignments.value[currentFlow]?.deviceConfigId !== targetConfigId) continue;
    const sinks = templateSinks.value[currentFlow] ?? [];
    const lastSink = currentFlow === flowIndex ? sinkIndex : sinks.length - 1;
    for (let currentSink = 0; currentSink <= lastSink; currentSink += 1) {
      if (isFileSink(sinks[currentSink]?.sink_type) && sinks[currentSink].sink_type === targetType) {
        ordinal += 1;
      }
    }
  }
  return Math.max(ordinal, 1);
}

// The filename this sink writes when the operator types nothing: the
// hyphenated template/session/run identity followed by device code and name.
function defaultSinkName(flowIndex, sinkIndex) {
  const device = deviceFor(assignments.value[flowIndex]?.deviceConfigId);
  if (!device) return "";
  const sinks = templateSinks.value[flowIndex] ?? [];
  const sink = sinks[sinkIndex];
  if (!sink) return "";
  return defaultRunFileStem(
    sessionNamePreview.value,
    device,
    defaultFileOrdinal(flowIndex, sinkIndex),
  );
}

function sinkName(flowIndex, sinkIndex) {
  const typed = (assignments.value[flowIndex]?.sinks?.[sinkIndex]?.name ?? "").trim();
  return typed || defaultSinkName(flowIndex, sinkIndex);
}

// The rows are driven by `templateSinks` (which the backend indexes against)
// while the edits live on `assignments`. A revision that drifts mid-form
// replaces the first before this dialog unmounts, so every read of the second
// goes through a guard rather than assuming the two are still the same length.
function sinkEdit(flowIndex, sinkIndex) {
  return assignments.value[flowIndex]?.sinks?.[sinkIndex] ?? null;
}

function setSinkName(flowIndex, sinkIndex, value) {
  const sink = sinkEdit(flowIndex, sinkIndex);
  if (sink) sink.name = value;
}

function sinkLocation(flowIndex, sinkIndex) {
  const sink = templateSinks.value[flowIndex]?.[sinkIndex];
  if (!sink) return "";
  return composeSinkLocation(
    assignments.value[flowIndex]?.sinks?.[sinkIndex]?.folder,
    sinkName(flowIndex, sinkIndex),
    sink.sink_type,
  );
}

// Unlike the template wizard — where a blank folder means "let the backend
// place it" — a template run must supply an explicit path for every file sink
// (session_config._locations_by_index rejects a create that omits one). So an
// unresolved destination here is a blocker, not a default.
function flowSinksResolved(flowIndex) {
  return (templateSinks.value[flowIndex] ?? []).every(
    (sink, sinkIndex) => !isFileSink(sink.sink_type) || Boolean(sinkLocation(flowIndex, sinkIndex)),
  );
}

function flowReady(flowIndex) {
  const assignment = assignments.value[flowIndex];
  return assignmentReadyForMode(assignment) && flowSinksResolved(flowIndex);
}

// A folder column is never wide enough for an absolute path, and plain ellipsis
// truncates the wrong end. The trailing segments are what name a destination.
const FOLDER_TAIL_BUDGET = 24;

function shortFolder(path) {
  if (!path) return "";
  const separator = path.includes("\\") ? "\\" : "/";
  const segments = path.split(separator).filter(Boolean);
  if (segments.length <= 2) return path;
  const tail = segments.slice(-2).join(separator);
  return `…${separator}${tail.length <= FOLDER_TAIL_BUDGET ? tail : segments[segments.length - 1]}`;
}

function openFolderPicker(flowIndex, sinkIndex) {
  folderPickerTarget.value = { flowIndex, sinkIndex };
}

const fileOutputs = computed(() => assignments.value.flatMap(({ flowIndex, sinks }) =>
  sinks.flatMap((edit, sinkIndex) => isFileSink(templateSinks.value[flowIndex]?.[sinkIndex]?.sink_type)
    ? [{ flowIndex, sinkIndex, edit }]
    : []),
));

const folderPickerFolder = computed(() => {
  const target = folderPickerTarget.value;
  if (!target) return "";
  if (target === "all") {
    const firstFolder = fileOutputs.value[0]?.edit.folder;
    return fileOutputs.value.every(({ edit }) => edit.folder === firstFolder) ? firstFolder ?? "" : "";
  }
  return sinkEdit(target.flowIndex, target.sinkIndex)?.folder ?? "";
});

async function chooseFolder(path) {
  const target = folderPickerTarget.value;
  if (!target) return;
  if (target === "all") {
    for (const { edit } of fileOutputs.value) edit.folder = path;
  } else {
    const sink = sinkEdit(target.flowIndex, target.sinkIndex);
    if (sink) sink.folder = path;
  }
  folderPickerTarget.value = null;
  await verifyOutputFolders().catch(() => {});
}

const duplicateOutput = computed(() => {
  const seen = new Set();
  for (const { flowIndex, sinkIndex } of fileOutputs.value) {
    const location = sinkLocation(flowIndex, sinkIndex);
    if (!location) continue;
    const key = /^(?:[a-z]:[\\/]|[\\/]{2})/i.test(location)
      ? location.replace(/\\/g, "/").toLowerCase()
      : location;
    if (seen.has(key)) return location;
    seen.add(key);
  }
  return "";
});

async function verifyOutputFolders() {
  const version = ++folderCheckVersion;
  checkingFolders.value = true;
  try {
    await validateOutputFolders(fileOutputs.value.map(({ edit }) => edit.folder), browseDirectories);
    if (version === folderCheckVersion) folderValidationError.value = "";
  } catch (error) {
    if (version === folderCheckVersion) {
      folderValidationError.value = describeError(error, "An output folder is unavailable on the session host.");
    }
    throw error;
  } finally {
    if (version === folderCheckVersion) checkingFolders.value = false;
  }
}

// The backend refuses to overwrite an explicit path but proposes a free one
// alongside the refusal (SinkLocationExists.suggested_location). Applying it
// writes back through the same folder + name fields the operator edits, so what
// they see afterwards is still the whole truth about where the file goes.
function applySuggestedLocation() {
  const conflict = collision.value;
  if (!conflict) return;
  const sink = assignments.value[conflict.flowIndex]?.sinks?.[conflict.sinkIndex];
  const sinkType = templateSinks.value[conflict.flowIndex]?.[conflict.sinkIndex]?.sink_type;
  if (!sink || !sinkType) return;
  const folder = outputFolder(conflict.suggested);
  if (folder) sink.folder = folder;
  const file = conflict.suggested.split(/[\\/]/).pop() ?? "";
  sink.name = file.toLowerCase().endsWith(`.${sinkType}`)
    ? file.slice(0, -(sinkType.length + 1))
    : file;
  collision.value = null;
  submitError.value = "";
}

// --- Gating -----------------------------------------------------------------

function assignmentReadyForMode(assignment) {
  if (!assignment?.deviceConfigId) return false;
  if (isScheduled.value) return true;
  const device = deviceFor(assignment.deviceConfigId);
  return Boolean(device) && isPreferenceSelectable(device, assignment.flowIndex);
}

const unassignedCount = computed(
  () => assignments.value.filter((assignment) => !assignmentReadyForMode(assignment)).length,
);
const unresolvedSinkCount = computed(
  () => assignments.value.filter((assignment) => !flowSinksResolved(assignment.flowIndex)).length,
);
const scheduledStart = computed(() => {
  if (!isScheduled.value) return { date: undefined, error: "" };
  if (!scheduleAt.value) return { error: "Pick a start time to schedule this run." };
  try {
    return { date: parseScheduledStart(scheduleAt.value, new Date(scheduleNow.value)), error: "" };
  } catch (error) {
    return { error: error.message };
  }
});
const maxTimingMinutes = computed(() => Math.floor(maxDurationSeconds(scheduledStart.value.date) / 60));
const deviceGraceError = computed(() => {
  if (!isScheduled.value) return "";
  try {
    deviceGraceSecondsFromMinutes(deviceGraceMinutes.value, scheduledStart.value.date);
    return "";
  } catch (error) {
    return error.message;
  }
});
const durationError = computed(() => {
  if (stopMode.value !== "duration") return "";
  try {
    durationSecondsFromMinutes(durationMinutes.value, scheduledStart.value.date);
    return "";
  } catch (error) {
    return error.message;
  }
});

const timingSummary = computed(() => {
  if (scheduledStart.value.error || deviceGraceError.value || durationError.value) return "";
  const start = isScheduled.value
    ? `Scheduled for ${scheduleFormatter.format(scheduledStart.value.date)}.`
    : "Starts now.";
  const stop = stopMode.value === "duration"
    ? `Stops ${durationMinutes.value} ${Number(durationMinutes.value) === 1 ? "minute" : "minutes"} after the first data arrives.`
    : "Runs until you stop it.";
  if (!isScheduled.value) return `${start} ${stop}`;
  const minutes = Number(deviceGraceMinutes.value);
  const wait = minutes === 0 ? "Cancels immediately if no device is available."
    : `Waits up to ${minutes} ${minutes === 1 ? "minute" : "minutes"} for a device.`;
  return `${start} ${wait} ${stop}`;
});

const submitDisabled = computed(
  () =>
    Boolean(props.startBlockedReason) ||
    loadState.value !== "ready" ||
    checkingFolders.value ||
    submitting.value ||
    stale.value ||
    !assignments.value.length ||
    unassignedCount.value > 0 ||
    unresolvedSinkCount.value > 0 ||
    Boolean(duplicateOutput.value) ||
    Boolean(folderValidationError.value) ||
    Boolean(scheduledStart.value.error || deviceGraceError.value || durationError.value),
);

// Why Start is disabled, in the operator's terms, ordered by what they should
// deal with first rather than by how the checks happen to be written.
const blockedReason = computed(() => {
  if (!submitDisabled.value || loadState.value !== "ready" || submitting.value) return "";
  if (props.startBlockedReason) return props.startBlockedReason;
  if (stale.value) return "";
  if (duplicateOutput.value) return "Two outputs use " + duplicateOutput.value + ". Change one filename or folder.";
  if (unassignedCount.value) {
    if (scanState.value === "scanning") return "Checking which devices are available for this run…";
    return `Assign a device to ${unassignedCount.value} more stream${unassignedCount.value === 1 ? "" : "s"}.`;
  }
  if (unresolvedSinkCount.value) return "Every file sink needs a folder and a filename.";
  if (folderValidationError.value) return folderValidationError.value;
  if (scheduledStart.value.error) return scheduledStart.value.error;
  if (deviceGraceError.value) return deviceGraceError.value;
  if (durationError.value) return durationError.value;
  return "";
});

const submitLabel = computed(() => {
  if (submitState.value === "creating") return "Creating session…";
  if (isScheduled.value) return "Schedule session";
  return "Start session";
});

// --- Load -------------------------------------------------------------------

function resetAssignments() {
  assignments.value = flows.value.map((_, flowIndex) => ({
    flowIndex,
    deviceConfigId: null,
    sinks: (templateSinks.value[flowIndex] ?? []).map((sink) => ({
      folder: sink.sink_folder,
      name: "",
    })),
  }));
}

function returnToCurrentTemplate(guidance = "") {
  stale.value = true;
  submitError.value = guidance || templateStateHint(template.value) || "This template revision can no longer start a run.";
}

async function rescanDevices() {
  if (scanState.value === "scanning") return;
  const version = loadVersion;
  scanState.value = "scanning";
  scanError.value = "";
  scanWarnings.value = [];
  try {
    const reference = template.value.reference || template.value.templateId;
    const initialPlan = assignmentPlan.value ? null : await loadAssignmentPlan(reference);
    if (version !== loadVersion) return;
    const pool = await loadDevicePool(initialPlan?.scan_id);
    if (version !== loadVersion) return;
    scanWarnings.value = pool.warnings ?? [];
    devices.value = pool.devices;
    if (initialPlan) {
      assignmentPlan.value = initialPlan;
      for (const assignment of assignments.value) {
        assignment.deviceConfigId = plannerAssignment(assignment.flowIndex)?.device_config_id ?? null;
      }
    }
    // The planner ranks by physical compatibility and may suggest a config
    // whose settings belong to another template. Do not leave that row looking
    // selected once the pool gives us the configuration hashes needed to tell.
    for (const assignment of assignments.value) {
      const selected = deviceFor(assignment.deviceConfigId);
      if (selected && !isPreferenceSelectable(selected, assignment.flowIndex)) {
        assignment.deviceConfigId = null;
      }
    }
    scanState.value = "ready";
  } catch (reason) {
    if (version !== loadVersion) return;
    // The previous list stays on screen: a live scan takes a couple of seconds,
    // and blanking the table would make an already-assigned device flicker out.
    scanState.value = "error";
    scanError.value = reason?.problem?.detail ?? reason?.message ?? "Device scan is unavailable.";
  }
}

async function loadExperimentOptions() {
  experimentListState.value = "loading";
  try {
    experiments.value = await loadExperiments();
    experimentListState.value = "ready";
  } catch {
    experimentListState.value = "error";
  }
}

async function load(initialTemplate = null) {
  const version = ++loadVersion;
  ++folderCheckVersion;
  checkingFolders.value = false;
  assignmentPlan.value = null;
  assignments.value = [];
  devices.value = [];
  deviceTemplates.value = [];
  scanState.value = "idle";
  nameSuggestion.value = "";
  loadState.value = "loading";
  loadError.value = "";
  submitError.value = "";
  folderValidationError.value = "";
  stale.value = false;
  collision.value = null;
  try {
    const selected = initialTemplate?.templateId === props.templateId
      ? initialTemplate
      : await loadSessionTemplate(props.templateId);
    if (version !== loadVersion) return;
    template.value = selected;
    loadedRevision.value = selected;
    if (!canRunTemplate(selected)) {
      loadState.value = "ready";
      returnToCurrentTemplate(templateStateHint(selected));
      return;
    }
    resetAssignments();
    loadState.value = "preparing";
    rescanDevices();
    const [suggestionResult, folderResult, deviceTemplateResult] = await Promise.allSettled([
      loadSessionNameSuggestion(selected.templateId),
      browseDirectories(),
      loadDeviceTemplates(),
    ]);
    if (version !== loadVersion) return;
    nameSuggestion.value = suggestionResult.status === "fulfilled" ? suggestionResult.value : "";
    if (folderResult.status === "fulfilled") {
      for (const assignment of assignments.value) {
        for (const sink of assignment.sinks) {
          if (!sink.folder) sink.folder = folderResult.value.path ?? "";
        }
      }
    }
    deviceTemplates.value = deviceTemplateResult.status === "fulfilled" ? deviceTemplateResult.value : [];
    loadState.value = "ready";
    await verifyOutputFolders().catch(() => {});
  } catch (error) {
    if (version !== loadVersion) return;
    template.value = null;
    loadError.value = describeError(error, "This template run could not be prepared.");
    loadState.value = "error";
  }
}

async function reviewDeviceReconfiguration(flowIndex, device) {
  const requiredTemplate = deviceTemplateForFlow(flowIndex);
  if (!requiredTemplate || device.configId == null) {
    scanError.value = "This device cannot be updated because its saved config or required template is unavailable.";
    return;
  }
  const key = `${flowIndex}:${device.hardwareId}`;
  if (configuringHardware.has(key)) return;
  configuringHardware.add(key);
  scanError.value = "";
  reconfigurationError.value = "";
  try {
    if (!(await revisionIsCurrent())) return;
    const config = await loadDeviceConfig(device.configId);
    reconfigurationReview.value = {
      flowIndex,
      device,
      template: requiredTemplate,
      rows: compareParameters(
        requiredTemplate.content?.parameters ?? {},
        config.parameters ?? {},
      ),
    };
  } catch (error) {
    scanError.value = describeError(error, "The device settings could not be compared with this stream's template.");
  } finally {
    configuringHardware.delete(key);
  }
}

function closeReconfigurationReview() {
  if (reconfigurationBusy.value) return;
  reconfigurationReview.value = null;
  reconfigurationError.value = "";
}

async function applyRequiredTemplate() {
  const review = reconfigurationReview.value;
  if (!review || reconfigurationBusy.value) return;
  reconfigurationBusy.value = true;
  reconfigurationError.value = "";
  try {
    if (!(await revisionIsCurrent())) {
      reconfigurationReview.value = null;
      return;
    }
    await editDeviceConfig(review.device.configId, {
      parameters: review.template.content?.parameters ?? {},
      source_template: review.template.file_path ?? review.template.name,
    });
    await rescanDevices();
    const configured = devices.value.find(
      (candidate) =>
        candidate.configId === review.device.configId &&
        isPreferenceSelectable(candidate, review.flowIndex),
    );
    if (!configured) {
      reconfigurationError.value =
        "The settings were saved, but the device is no longer available to assign. Scan again when it is ready.";
      return;
    }
    const assignment = assignments.value[review.flowIndex];
    if (assignment) assignment.deviceConfigId = configured.id;
    reconfigurationReview.value = null;
  } catch (error) {
    reconfigurationError.value = describeError(
      error,
      "The required template settings could not be applied to this device.",
    );
  } finally {
    reconfigurationBusy.value = false;
  }
}

function chooseReconfiguration(choice) {
  if (choice === "template") {
    applyRequiredTemplate();
    return;
  }
  closeReconfigurationReview();
}

// An unconfigured compatible row is created from this stream's template. An
// existing mismatched config takes the guarded rewrite path above instead.
async function configureDevice(flowIndex, device) {
  if (device.status !== "unconfigured") {
    await reviewDeviceReconfiguration(flowIndex, device);
    return;
  }
  const template = deviceTemplateForFlow(flowIndex);
  const hardwareId = device.hardwareId;
  const port = device.port;
  if (!template || !hardwareId) {
    scanError.value = "This device cannot be configured because the stream template or hardware details are unavailable.";
    return;
  }
  const key = `${flowIndex}:${hardwareId}`;
  if (configuringHardware.has(key)) return;
  configuringHardware.add(key);
  scanError.value = "";
  try {
    if (!(await revisionIsCurrent())) return;
    await createDeviceConfigFromTemplate({
      template_name: template.name,
      hardware_id: hardwareId,
      port,
        connection: device.connection || { preference: "auto" },
      nickname: device.nickname,
    });
    await rescanDevices();
    const configured = devices.value.find(
      (candidate) =>
        candidate.hardwareId === hardwareId &&
        candidate.type === requiredDeviceType(flowIndex) &&
        isPreferenceSelectable(candidate, flowIndex),
    );
    if (configured) {
      const assignment = assignments.value[flowIndex];
      if (assignment) assignment.deviceConfigId = configured.id;
    } else {
      scanError.value = "The device was configured, but it was not available to assign after the rescan.";
    }
  } catch (error) {
    scanError.value = describeError(error, "The selected device could not be configured from this stream's template.");
  } finally {
    configuringHardware.delete(key);
  }
}

// --- Submit -----------------------------------------------------------------

async function revisionIsCurrent() {
  const current = await loadSessionTemplate(props.templateId);
  template.value = current;
  if (!canRunTemplate(current)) {
    returnToCurrentTemplate(templateStateHint(current));
    return false;
  }
  if (!templateRevisionChanged(loadedRevision.value, current)) return true;
  returnToCurrentTemplate(templateStateHint(current));
  return false;
}

function payload() {
  return buildTemplateRunPayload({
    template: loadedRevision.value,
    // The composed name is passed rather than the raw field: a blank field
    // means "use the generated default", and the default is what the operator
    // has been reading in the placeholder all along.
    assignments: assignments.value.map((assignment) => ({
      flowIndex: assignment.flowIndex,
      deviceConfigId: assignment.deviceConfigId,
      sinks: assignment.sinks.map((sink, sinkIndex) => ({
        folder: sink.folder,
        name: sinkName(assignment.flowIndex, sinkIndex),
      })),
    })),
    name: name.value,
    experimentId: experimentId.value,
    notes: notes.value,
    pvfsFinalizationMode: pvfsFinalizationMode.value,
    scheduleAt: isScheduled.value ? scheduleAt.value : "",
    deviceGraceMinutes: isScheduled.value ? deviceGraceMinutes.value : undefined,
    durationMinutes: stopMode.value === "duration" ? durationMinutes.value : undefined,
  });
}

// A refused path comes back with the coordinates the client submitted, because
// a template run addresses sinks positionally and the operator never sees a
// sink name to match on.
function readCollision(problem) {
  if (problem?.code !== "sink_location_exists" || !problem.suggested_location) return null;
  if (!Number.isInteger(problem.flow_index) || !Number.isInteger(problem.sink_index)) return null;
  return {
    flowIndex: problem.flow_index,
    sinkIndex: problem.sink_index,
    suggested: problem.suggested_location,
  };
}

function readClaimConflict(problem, fingerprint) {
  if (problem?.code !== "device_claim_conflict") return null;
  const claimedSessionId = Number(problem.claimed_session_id);
  if (!Number.isSafeInteger(claimedSessionId) || claimedSessionId <= 0) return null;
  return { claimedSessionId: String(claimedSessionId), fingerprint };
}

function openBlockingSession() {
  if (currentClaimConflict.value) emit("open-session", currentClaimConflict.value.claimedSessionId);
}

function confirmOwnershipSwitch() {
  forceClaimDialog.value = false;
  submit({ force: true });
}

async function submit({ force = false } = {}) {
  if (submitDisabled.value) return;
  submitError.value = "";
  collision.value = null;
  claimConflict.value = null;
  submitState.value = "creating";
  try {
    // The template may have drifted after this form loaded. Check immediately
    // before create; the backend repeats the same ID/hash check atomically.
    if (!(await revisionIsCurrent())) return;
    // Template defaults can name a drive or folder that disappeared after the
    // template was authored. The picker validates operator choices, but seeded
    // values need the same host-side check. This gate deliberately precedes
    // run creation so an unusable destination cannot reach the atomic command.
    await verifyOutputFolders();
    // One command either starts now or stores the future schedule. A definite
    // pre-dispatch failure returns here without creating a session.
    const requestPayload = payload();
    const fingerprint = JSON.stringify(requestPayload);
    if (requestIdentity.value.fingerprint !== fingerprint) {
      requestIdentity.value = {
        fingerprint,
        key: globalThis.crypto?.randomUUID?.() ?? `${Date.now()}-${Math.random()}`,
      };
    }
    const result = await createTemplateRun(requestPayload, {
      idempotencyKey: requestIdentity.value.key,
      force,
    });
    submitState.value = "complete";
    // Keep the lifecycle returned by the atomic start command. The detail page
    // uses it as its initial snapshot instead of jumping straight from this
    // dialog to whatever the first status poll happens to report.
    emit("created", result);
  } catch (error) {
    if (/template/i.test(error?.problem?.code ?? "")) {
      submitState.value = "stale";
      stale.value = true;
      submitError.value = describeError(error, "The template changed before this run could be created.");
      return;
    }
    submitState.value = "error";
    collision.value = readCollision(error?.problem);
    claimConflict.value = readClaimConflict(error?.problem, requestIdentity.value.fingerprint);
    submitError.value = describeError(error, "The run could not be created.");
  } finally {
    if (submitState.value === "creating") submitState.value = "idle";
  }
}

function closePvfsHelp() {
  if (pvfsHelpButton.value?.parentElement.contains(document.activeElement)) {
    pvfsHelpButton.value.focus();
  }
  pvfsHelpPinned.value = false;
  pvfsHelpHovered.value = false;
  pvfsHelpFocused.value = false;
}

// Esc closes the dialog, but only when it is the frontmost one — otherwise
// dismissing the folder picker would take the whole run form with it.
function onKeydown(event) {
  if (event.key !== "Escape") return;
  if (folderPickerTarget.value || reconfigurationReview.value) return;
  if (pvfsHelpOpen.value) {
    closePvfsHelp();
    return;
  }
  emit("cancel");
}

onMounted(() => {
  load(props.initialTemplate);
  loadExperimentOptions();
  window.addEventListener("keydown", onKeydown);
});
onBeforeUnmount(() => {
  ++loadVersion;
  window.removeEventListener("keydown", onKeydown);
});
watch(isScheduled, (scheduled, _, onCleanup) => {
  if (!scheduled) return;
  scheduleNow.value = Date.now();
  const timer = window.setInterval(() => { scheduleNow.value = Date.now(); }, 1000);
  onCleanup(() => window.clearInterval(timer));
});
watch(() => props.templateId, () => load());
</script>

<template>
  <div class="dialog-backdrop" role="presentation" @mousedown.self="emit('cancel')">
    <section class="dialog start-run" role="dialog" aria-modal="true" aria-labelledby="start-run-title">
      <header>
        <div>
          <h2 id="start-run-title">Start a new session</h2>
        </div>
        <button class="icon-button" type="button" aria-label="Close dialog" @click="emit('cancel')"><X :size="19" /></button>
      </header>

      <div class="dialog__content">
        <p v-if="loadState === 'loading'" class="empty-state" aria-busy="true">Loading template…</p>
        <div v-else-if="loadError" class="form-notice" role="alert">
          <AlertTriangle :size="18" />
          <span>{{ loadError }}</span>
          <BaseButton variant="secondary" @click="load()"><RefreshCw :size="16" /> Retry</BaseButton>
        </div>

        <template v-else-if="template">
          <section class="run-banner" aria-label="Selected template">
            <div>
              <span class="section-kicker">Selected template</span>
              <h3>{{ template.name }}</h3>
              <p>
                {{ flows.length }} stream{{ flows.length === 1 ? "" : "s" }} ·
                {{ flows.reduce((total, flow) => total + (flow.sinks?.length ?? 0), 0) }} sinks ·
                {{ template.content?.policy || "No recovery policy" }}
              </p>
            </div>
            <StatusBadge :value="stale ? 'Stale' : 'Ready'" compact />
          </section>

          <section class="run-section">
            <div class="section-heading">
              <h3>Run details</h3>
            </div>
            <div class="form-grid metadata-grid">
              <label class="field">
                <span>Session label (optional)</span>
                <input v-model="name" :placeholder="nameSuggestion || 'Generated after create'" />
              </label>
              <div class="field">
                <label for="run-experiment">Experiment (optional)</label>
                <select id="run-experiment" v-model="experimentId" :disabled="experimentListState !== 'ready'">
                  <option value="">{{ experimentListState === 'loading' ? 'Loading experiments…' : 'No experiment' }}</option>
                  <option v-for="experiment in experiments" :key="experiment.id" :value="experiment.id">
                    {{ experiment.name }}
                  </option>
                </select>
                <small v-if="experimentListState === 'error'" role="status">
                  Couldn't load experiments. <button type="button" class="table-action" @click="loadExperimentOptions">Retry</button>
                </small>
              </div>
              <label class="field field--wide">
                <span>Notes (optional)</span>
                <textarea v-model="notes" placeholder="Add a note for this run…" />
              </label>
              <div v-if="flows.some(flow => flow.sinks?.some(sink => sink.sink_type === 'pvfs'))" class="field--wide">
                <div class="pvfs-option">
                  <label>
                    <input v-model="pvfsFinalizationMode" type="checkbox" true-value="merge" false-value="separate" />
                    Combine PVFS continuation segments
                  </label>
                  <div class="pvfs-help-space">
                    <div class="pvfs-help" @pointerenter="pvfsHelpHovered = $event.pointerType !== 'touch'" @pointerleave="pvfsHelpHovered = false">
                      <button ref="pvfsHelpButton" type="button" class="icon-button" aria-label="About PVFS continuation segments"
                        aria-describedby="pvfs-help-text" aria-controls="pvfs-segment-help" :aria-expanded="pvfsHelpOpen"
                        @focus="pvfsHelpFocused = true" @blur="pvfsHelpFocused = false"
                        @click="pvfsHelpPinned ? closePvfsHelp() : pvfsHelpPinned = true">
                        <Info :size="16" aria-hidden="true" />
                      </button>
                      <div v-show="pvfsHelpOpen" id="pvfs-segment-help">
                        <p id="pvfs-help-text">
                          If a recording continues in multiple files, check this box to combine its segments into one file after the run.
                          Combining takes extra processing time. Leave it unchecked to keep each segment with its recording metadata.
                        </p>
                        <button v-if="pvfsHelpPinned" type="button" class="icon-button" aria-label="Close PVFS help" @click="closePvfsHelp">
                          <X :size="16" aria-hidden="true" />
                        </button>
                      </div>
                    </div>
                  </div>
                </div>
              </div>
            </div>
            <fieldset class="run-mode">
              <legend>Start</legend>
              <label><input v-model="startMode" type="radio" name="run-start-mode" value="now" />Start now</label>
              <label><input v-model="startMode" type="radio" name="run-start-mode" value="scheduled" />Schedule for later</label>
            </fieldset>
            <div v-if="isScheduled" class="schedule-row">
              <label class="field">
                <span>Scheduled start ({{ scheduleFormatter.resolvedOptions().timeZone }})</span>
                <input v-model="scheduleAt" type="datetime-local" :aria-invalid="Boolean(scheduledStart.error)" aria-describedby="run-schedule-hint" />
                <small id="run-schedule-hint">{{ scheduledStart.error || 'The scheduler applies the template settings to a free device of the required type.' }}</small>
              </label>
              <label class="field">
                <span>Device wait after scheduled start (minutes)</span>
                <input v-model="deviceGraceMinutes" type="number" min="0" :max="maxTimingMinutes" step="1" :aria-invalid="Boolean(deviceGraceError)" aria-describedby="run-device-wait-hint" />
                <small id="run-device-wait-hint">{{ deviceGraceError || 'If a compatible device stays unavailable, the scheduler cancels the run when this wait ends. Enter 0 to cancel immediately.' }}</small>
              </label>
            </div>
            <fieldset class="run-mode">
              <legend>Stop</legend>
              <label><input v-model="stopMode" type="radio" name="run-stop-mode" value="manual" />Stop manually</label>
              <label><input v-model="stopMode" type="radio" name="run-stop-mode" value="duration" />Stop after a duration</label>
            </fieldset>
            <label v-if="stopMode === 'duration'" class="field duration-field">
              <span>Run duration (minutes)</span>
              <input v-model="durationMinutes" type="number" min="1" :max="maxTimingMinutes" step="1" :aria-invalid="Boolean(durationError)" aria-describedby="run-duration-hint" />
              <small id="run-duration-hint">{{ durationError || 'Enter whole minutes. The timer starts when the first data arrives and continues during data gaps. You can stop early.' }}</small>
            </label>
          </section>

          <p
            v-for="(warning, warningIndex) in assignmentPlan?.warnings ?? []"
            :key="assignmentWarningKey(warning, warningIndex)"
            class="form-notice"
          >
            <AlertTriangle :size="18" /> {{ assignmentWarningMessage(warning) }}
          </p>

          <!-- One run section owns every template flow. Each flow is a sub-card:
               the device that fills it, then where that device's sinks write.
               Sink type, order and count come from the frozen revision and are
               shown, never offered. -->
          <section class="run-section">
            <div class="section-heading dataflow-heading">
              <div><span class="section-kicker">Dataflow Details</span><h3>Devices and sinks connection</h3></div>
              <BaseButton v-if="fileOutputs.length" variant="secondary" size="small" @click="folderPickerTarget = 'all'">
                <FolderPen :size="16" aria-hidden="true" /> Choose save folder for all devices…
              </BaseButton>
            </div>

            <div class="flow-stack">
              <article
                v-for="assignment in assignments"
                :key="assignment.flowIndex"
                class="flow-card"
                :aria-labelledby="`stream-${assignment.flowIndex}-title`"
              >
                <div class="flow-card__heading">
                  <div>
                    <div class="flow-card__kicker-row">
                      <h4 :id="`stream-${assignment.flowIndex}-title`" class="section-kicker">
                        Stream {{ assignment.flowIndex + 1 }}
                      </h4>
                      <StatusBadge compact :value="!assignmentPlan && scanState === 'scanning' ? 'Checking' : flowReady(assignment.flowIndex) ? 'Ready' : 'Needs setup'" />
                    </div>
                    <strong
                      v-if="flows[assignment.flowIndex]?.nickname && flows[assignment.flowIndex]?.nickname !== `Stream ${assignment.flowIndex + 1}`"
                      class="flow-nickname"
                    >
                      {{ flows[assignment.flowIndex].nickname }}
                    </strong>
                    <p>Requires <code>{{ flows[assignment.flowIndex]?.device_template_path || "any device" }}</code></p>
                  </div>
                </div>

                <DeviceScanTable
                  :group="`flow-${assignment.flowIndex}`"
                  :devices="candidateDevices(assignment.flowIndex)"
                  :selected="assignment.deviceConfigId == null ? [] : [assignment.deviceConfigId]"
                  :annotate="annotateFor(assignment.flowIndex)"
                  :configure-label="configureLabelFor(assignment.flowIndex)"
                  :selectable="(device) => isPreferenceSelectable(device, assignment.flowIndex)"
                  :scanning="scanState === 'scanning'"
                  :scan-error="scanState === 'error' ? scanError : ''"
                  :empty-message="scanState === 'scanning' ? 'Searching for devices…' : 'No free device is available for this stream.'"
                  @toggle="assignDevice(assignment.flowIndex, $event)"
                  @configure="configureDevice(assignment.flowIndex, $event)"
                  @rescan="rescanDevices"
                >
                  <template #heading><h4>Pick a device for this stream</h4></template>
                  <template #notices>
                    <ScanWarnings :warnings="scanWarnings" :devices="devices" />
                  </template>
                </DeviceScanTable>

                <h4 class="sink-heading">Sink destinations</h4>
                <div class="table-wrap sink-table-wrap">
                  <table class="data-table sink-table">
                    <thead><tr><th>Sink type</th><th>Name</th><th>Folder</th></tr></thead>
                    <tbody>
                      <tr v-if="!templateSinks[assignment.flowIndex]?.length"><td colspan="3">This stream has no sinks.</td></tr>
                      <tr v-for="(sink, sinkIndex) in templateSinks[assignment.flowIndex] ?? []" :key="sinkIndex">
                        <!-- Locked by the template: rendered as a value, not a
                             control, so there is nothing to try and fail to change. -->
                        <td><span class="sink-locked">{{ sink.sink_type }}</span></td>
                        <td>
                          <div v-if="isFileSink(sink.sink_type)" class="sink-name">
                            <input
                              :value="sinkEdit(assignment.flowIndex, sinkIndex)?.name ?? ''"
                              class="sink-control"
                              aria-label="Sink filename"
                              :placeholder="defaultSinkName(assignment.flowIndex, sinkIndex) || 'Assign a device first'"
                              :title="sinkName(assignment.flowIndex, sinkIndex)"
                              @input="setSinkName(assignment.flowIndex, sinkIndex, $event.target.value)"
                            />
                            <span class="sink-extension">.{{ sink.sink_type }}</span>
                          </div>
                          <span v-else class="sink-muted">{{ sink.sink_name || sink.sink_type }}</span>
                        </td>
                        <td>
                          <button
                            v-if="isFileSink(sink.sink_type)"
                            type="button"
                            class="sink-control sink-folder-tile"
                            :class="{ 'sink-folder-tile--empty': !sinkEdit(assignment.flowIndex, sinkIndex)?.folder }"
                            :aria-label="`Change folder for ${sink.sink_type} sink`"
                            :title="sinkLocation(assignment.flowIndex, sinkIndex) || 'Choose a folder for this sink'"
                            @click="openFolderPicker(assignment.flowIndex, sinkIndex)"
                          >
                            <span class="sink-folder-path">{{ shortFolder(sinkEdit(assignment.flowIndex, sinkIndex)?.folder) || "Choose a folder…" }}</span>
                            <FolderPen :size="16" class="sink-folder-icon" />
                          </button>
                          <span v-else class="sink-muted">No file output</span>
                        </td>
                      </tr>
                    </tbody>
                  </table>
                </div>
              </article>
            </div>
          </section>

          <div v-if="submitError" class="form-notice" role="alert">
            <AlertTriangle :size="18" />
            <span>
              <strong>Run not created</strong>
              <span class="notice-detail">{{ submitError }}</span>
            </span>
            <div v-if="collision || currentClaimConflict" class="notice-actions">
              <button v-if="collision" type="button" class="table-action" @click="applySuggestedLocation">
                Use {{ collision.suggested }}
              </button>
              <template v-if="currentClaimConflict">
                <BaseButton variant="secondary" @click="openBlockingSession">Open blocking session</BaseButton>
                <BaseButton variant="danger" @click="forceClaimDialog = true">Switch ownership</BaseButton>
              </template>
            </div>
          </div>
        </template>
      </div>

      <footer>
        <div class="run-footer__messages">
          <p v-if="loadState === 'ready' && timingSummary" class="run-footnote">{{ timingSummary }}</p>
          <div v-if="blockedReason" class="run-footer__warning" role="alert">
            <AlertTriangle :size="16" />
            <span>{{ blockedReason }}</span>
          </div>
        </div>
        <div class="run-footer__actions">
          <BaseButton variant="secondary" @click="emit('cancel')">Cancel</BaseButton>
          <BaseButton :disabled="submitDisabled" @click="submit()">{{ submitLabel }}</BaseButton>
        </div>
      </footer>
    </section>
  </div>

  <!-- Siblings rather than children: both render their own fixed backdrop, and
       nesting them inside this one would put them in its stacking context and
       add stray cells to its centering grid. -->
  <FolderPickerDialog
    v-if="folderPickerTarget"
    :model-value="folderPickerFolder"
    @select="chooseFolder"
    @close="folderPickerTarget = null"
  />
  <DeviceTemplateDriftDialog
    v-if="reconfigurationReview"
    :device="reconfigurationReview.device"
    :template-name="reconfigurationReview.template.name"
    :rows="reconfigurationReview.rows"
    :busy="reconfigurationBusy"
    :error="reconfigurationError"
    :allow-device-settings="false"
    @choose="chooseReconfiguration"
    @close="closeReconfigurationReview"
  />
  <GuardedDialog
    v-if="forceClaimDialog && currentClaimConflict"
    title="Switch device ownership?"
    description="The device is legitimately owned by another session. Continue only if this run should take control."
    confirm-label="Switch ownership and start"
    danger
    @close="forceClaimDialog = false"
    @confirm="confirmOwnershipSwitch"
  >
    <dl class="ownership-warning">
      <div><dt>Current owner</dt><dd>Session {{ currentClaimConflict.claimedSessionId }}</dd></div>
      <div><dt>Impact</dt><dd>The blocking session will lose its device claim and may no longer operate safely.</dd></div>
    </dl>
  </GuardedDialog>
</template>

<style scoped>
/* Wider than the 600px default: this dialog carries a device table and a sink
   table per stream, and the shared width would put both under a scrollbar. */
.start-run {
  width: min(1040px, 100%);
}
/* The content is the scrolling region, so it gets more of the viewport than the
   shared 60vh — a two-stream template otherwise scrolls in a letterbox. */
.start-run .dialog__content {
  display: grid;
  max-height: min(72vh, 900px);
  gap: var(--space-4);
  background: var(--surface-page);
}
.start-run > header {
  align-items: center;
}
.notice-actions {
  display: flex;
  flex-wrap: wrap;
  gap: var(--space-2);
  margin-left: auto;
}
.ownership-warning {
  display: grid;
  gap: var(--space-3);
  margin: 0;
}
.ownership-warning div {
  display: grid;
  gap: var(--space-1);
}
.ownership-warning dt {
  color: var(--text-muted);
  font-size: var(--fs-sm);
}
.ownership-warning dd {
  margin: 0;
}
.section-kicker {
  color: var(--primary);
  font-size: var(--fs-xs);
  font-weight: 800;
  letter-spacing: 0.09em;
  text-transform: uppercase;
}
.run-banner {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: var(--space-4);
  padding: var(--space-4);
  border: 1px solid var(--border-card);
  border-left: 4px solid var(--accent);
  border-radius: var(--radius-md);
  background: var(--white);
}
.run-banner h3 {
  margin-top: var(--space-1);
  color: var(--ink);
  font-size: var(--fs-lg);
}
.run-banner p,
.section-heading p {
  margin-top: var(--space-1);
  color: var(--muted);
  font-size: var(--fs-sm);
}
.run-section {
  padding: var(--space-4);
  border: 1px solid var(--border-card);
  border-radius: var(--radius-md);
  background: var(--white);
}
.section-heading {
  display: flex;
  align-items: flex-start;
  justify-content: space-between;
  gap: var(--space-4);
  margin-bottom: var(--space-4);
}
.section-heading h3 {
  margin-top: var(--space-1);
  color: var(--ink);
  font-size: var(--fs-md);
}
.section-heading code {
  overflow-wrap: anywhere;
}
.dataflow-heading {
  align-items: center;
  flex-wrap: wrap;
}
.metadata-grid {
  max-width: none;
  grid-template-columns: repeat(2, minmax(0, 1fr));
  margin-bottom: var(--space-4);
}
.metadata-grid .field > label {
  font-size: 0.72rem;
  font-weight: 700;
}
.pvfs-option,
.pvfs-option label {
  display: flex;
  align-items: center;
  gap: var(--space-2);
}
.pvfs-option label {
  cursor: pointer;
}
.pvfs-option {
  flex-wrap: wrap;
}
.pvfs-help-space {
  position: relative;
  flex: 1 1 17rem;
  min-width: 0;
}
.pvfs-help {
  width: fit-content;
}
.pvfs-option input {
  accent-color: var(--accent);
}
#pvfs-segment-help {
  position: absolute;
  z-index: 1;
  inset-block-start: 0;
  inset-inline-start: 34px;
  width: min(26rem, calc(100% - 34px));
  display: flex;
  align-items: flex-start;
  gap: var(--space-1);
  margin: 0;
  padding: var(--space-3);
  border: 1px solid var(--border-card);
  border-radius: var(--radius-md);
  background: var(--surface-card);
  box-shadow: var(--shadow-sm);
  font-size: var(--fs-sm);
}
#pvfs-segment-help p {
  margin: 0;
}
#pvfs-segment-help .icon-button {
  flex: none;
  width: 24px;
  height: 24px;
}
.flow-stack {
  display: grid;
  gap: var(--space-4);
}
.flow-card {
  padding: var(--space-4);
  border: 1px solid var(--border-card);
  border-radius: var(--radius-md);
  background: var(--sage-50);
}
.flow-card__heading {
  margin-bottom: var(--space-4);
}
.flow-card__kicker-row {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: var(--space-2);
}
.flow-card__kicker-row .section-kicker,
.flow-card h4 {
  margin: 0;
}
.flow-card__kicker-row .section-kicker {
  color: var(--ink-900);
  font-size: var(--fs-xs);
}
.flow-card h4:not(.section-kicker) {
  color: var(--ink);
  font-size: var(--fs-sm);
}
.flow-nickname {
  display: block;
  margin-top: var(--space-1);
  color: var(--ink);
  font-size: var(--fs-md);
}
.flow-card__heading p {
  margin-top: var(--space-1);
  color: var(--muted);
  font-size: var(--fs-sm);
}
.flow-card :deep(.device-scan .table-wrap),
.sink-table-wrap {
  border: 1px solid var(--sage-50);
  border-radius: var(--radius-md);
  background: var(--surface-card);
}
.flow-card :deep(.device-scan .data-table),
.sink-table {
  margin-top: 0;
}
.flow-card :deep(.device-scan th),
.sink-table th {
  background: var(--green-800);
  color: var(--sage-50);
}
.flow-card :deep(.device-scan td),
.sink-table td {
  border-top: 1px solid var(--sage-200);
}
.flow-card :deep(.device-scan tbody tr:nth-child(even)),
.sink-table tbody tr:nth-child(even) {
  background: var(--sage-50);
}
.sink-heading {
  margin-top: var(--space-4) !important;
}
.sink-table-wrap {
  margin-top: var(--space-2);
}
/* The sink table holds an absolute path, which under `table-layout: auto` sizes
   its column to the whole string and forces the table past the dialog. Fixed
   layout makes the declared widths authoritative, which is also what lets the
   ellipsis in .sink-folder-path engage. */
.sink-table {
  width: 100%;
  min-width: 0;
  table-layout: fixed;
}
.sink-table th,
.sink-table td {
  padding: var(--space-3) var(--space-2);
}
.sink-table th:nth-child(1),
.sink-table td:nth-child(1) {
  width: 14%;
}
.sink-table th:nth-child(2),
.sink-table td:nth-child(2) {
  width: 40%;
}
.sink-table th:nth-child(3),
.sink-table td:nth-child(3) {
  width: 46%;
}
/* Template-owned, so it reads as a label rather than a disabled control — a
   greyed <select> invites the click it would then refuse. */
.sink-locked {
  display: inline-block;
  padding: 0.15rem var(--space-2);
  color: var(--muted);
  border-radius: var(--radius-pill);
  background: var(--surface-sage);
  font-size: var(--fs-xs);
  font-weight: 700;
  text-transform: uppercase;
}
.sink-muted {
  color: var(--muted);
  font-size: var(--fs-sm);
}
.sink-control {
  width: 100%;
  min-width: 0;
  min-height: 36px;
  padding: var(--space-2) var(--space-3);
  color: var(--text-body);
  border: 1px solid var(--border-card);
  border-radius: var(--radius-md);
  background: var(--surface-sage);
  font-size: var(--fs-sm);
}
/* Name + extension read as one field: the input carries the editable stem and
   the suffix sits inside the same box, greyed, so the row shows the whole
   filename without letting anyone type an extension the template contradicts. */
.sink-name {
  display: flex;
  align-items: center;
  gap: var(--space-2);
  padding-right: var(--space-3);
  border: 1px solid var(--border-card);
  border-radius: var(--radius-md);
  background: var(--surface-sage);
}
.sink-name .sink-control {
  border: 0;
  background: none;
}
.sink-name:focus-within {
  border-color: var(--primary, var(--border-card));
}
.sink-extension {
  color: var(--muted);
  font-size: var(--fs-sm);
  white-space: nowrap;
}
.sink-folder-tile {
  display: flex;
  align-items: center;
  gap: var(--space-2);
  text-align: left;
  cursor: pointer;
}
/* A run cannot start without this, so an empty tile is a blocker rather than an
   invitation — amber says so before Start has to. */
.sink-folder-tile--empty {
  color: var(--warning);
  border-color: var(--warning);
}
.sink-folder-tile:hover,
.sink-folder-tile:focus-visible {
  border-color: var(--primary, var(--border-card));
  background: var(--sage-50);
}
.sink-folder-path {
  flex: 1 1 auto;
  overflow: hidden;
  min-width: 0;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.sink-folder-icon {
  flex: 0 0 auto;
  color: var(--muted);
}
.run-mode,
.duration-field {
  grid-template-columns: repeat(2, minmax(0, 1fr));
  gap: var(--space-3);
}
.run-mode {
  display: grid;
  margin: 0;
  padding: 0;
  border: 0;
}
.run-mode ~ .run-mode {
  margin-top: var(--space-4);
}
.run-mode legend {
  margin-bottom: var(--space-2);
  font-weight: 600;
}
.run-mode label {
  display: flex;
  align-items: flex-start;
  gap: var(--space-3);
  padding: var(--space-3);
  border: 1px solid var(--border-card);
  border-radius: var(--radius-md);
  cursor: pointer;
}
.run-mode label:has(input:checked) {
  border-color: var(--accent);
  background: var(--sage-50);
  box-shadow: inset 3px 0 0 var(--accent);
}
.run-mode input {
  margin-top: 0.18rem;
  accent-color: var(--accent);
}
.schedule-row,
.duration-field {
  display: grid;
  gap: var(--space-3);
  margin-top: var(--space-4);
}
.schedule-row {
  grid-template-columns: repeat(auto-fit, minmax(min(100%, 16rem), 1fr));
  align-items: start;
}
.duration-field {
  align-items: center;
}
.duration-field > span {
  grid-column: 1 / -1;
}
.notice-detail {
  display: block;
  margin-top: var(--space-1);
}
.run-result {
  display: flex;
  align-items: center;
  gap: var(--space-3);
  padding: var(--space-3) var(--space-4);
  color: var(--success);
  border: 1px solid var(--sage-300);
  border-radius: var(--radius-md);
  background: var(--sage-50);
  font-size: var(--fs-sm);
}
.start-run > footer {
  display: flex;
  align-items: center;
  gap: var(--space-4);
}
.run-footer__messages {
  display: grid;
  flex: 1 1 auto;
  min-width: 0;
  gap: var(--space-2);
}
.run-footer__warning {
  display: flex;
  align-items: flex-start;
  gap: var(--space-2);
  padding: var(--space-3);
  color: #9f5c08;
  border: 1px solid #e6c27a;
  border-radius: var(--radius-md);
  background: #fff9e8;
  font-size: var(--fs-xs);
}
.run-footer__warning svg {
  flex: 0 0 auto;
}
.run-footer__actions {
  display: flex;
  flex: 0 0 auto;
  gap: var(--space-3);
}
.run-footnote {
  color: var(--muted);
  font-size: var(--fs-xs);
}
@media (max-width: 760px) {
  .metadata-grid {
    grid-template-columns: 1fr;
  }
  .run-mode,
  .duration-field {
    grid-template-columns: 1fr;
  }
  .start-run > footer {
    align-items: stretch;
    flex-direction: column;
  }
  .run-footer__actions {
    justify-content: flex-end;
  }
}
</style>
