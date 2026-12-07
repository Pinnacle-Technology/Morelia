<script setup>
import { computed, onBeforeUnmount, onMounted, ref } from "vue";
import { AlertTriangle, Check, LoaderCircle } from "@lucide/vue";
import BaseButton from "./BaseButton.vue";
import { BUSY_STOP_PHASES } from "../stop-progress";

const props = defineProps({ progress: { type: Object, required: true } });
defineEmits(["done", "review", "check", "retry-recovery"]);
const dialog = ref(null);
const busy = computed(() => BUSY_STOP_PHASES.includes(props.progress.phase));
const title = computed(() => props.progress.phase === "ready" && props.progress.warnings.length
  ? "Completed with warnings"
  : ({ stopping: "Stopping experiment…", recovering: "Preparing recordings…", merging: "Combining recordings…", verifying: "Checking output…", ready: "Recordings ready", attention: "Your experiment needs attention" })[props.progress.phase]);
const steps = computed(() => props.progress.combineSelected || props.progress.phase === "merging"
  ? ["Stop", "Prepare", "Combine", "Check", "Ready"]
  : ["Stop", "Prepare", "Check", "Ready"]);
const stepIndex = computed(() => ({ stopping: 0, recovering: 1, merging: 2,
  verifying: steps.value.indexOf("Check"), ready: steps.value.length, attention: -1 })[props.progress.phase]);

function issueLines(issues) {
  const groups = new Map();
  for (const issue of issues) {
    const message = issue.message || issue.code || issue;
    if (!groups.has(message)) groups.set(message, new Set());
    const label = issue.device_label || issue.device_id;
    if (label) groups.get(message).add(label);
    else if (Object.hasOwn(issue, "device_id")) groups.get(message).add("unidentified");
  }
  return Array.from(groups, ([message, devices]) => {
    if (!devices.size) return message;
    const names = [...devices].sort((a, b) => a.localeCompare(b, undefined, { numeric: true }));
    return `${message} (${names.length === 1 ? "device" : "devices"} ${names.join(", ")})`;
  });
}

const blockerLines = computed(() => issueLines(props.progress.blockers));
const warningLines = computed(() => issueLines(props.progress.warnings));
onMounted(() => dialog.value.showModal());
onBeforeUnmount(() => dialog.value?.close());
</script>

<template>
  <dialog ref="dialog" class="stop-progress" aria-labelledby="stop-progress-title" aria-describedby="stop-progress-message" @cancel.prevent>
    <div class="stop-progress__symbol" :class="`stop-progress__symbol--${progress.phase}`" aria-hidden="true">
      <LoaderCircle v-if="busy" class="stop-progress__spinner" :size="36" />
      <Check v-else-if="progress.phase === 'ready'" :size="36" />
      <AlertTriangle v-else :size="36" />
    </div>
    <div role="status" aria-live="polite" aria-atomic="true">
      <h2 id="stop-progress-title">{{ title }}</h2>
      <p id="stop-progress-message">{{ progress.message }}</p>
      <template v-if="progress.inventoryFrozen">
        <p v-if="progress.componentsTotal !== null" class="stop-progress__count">{{ progress.componentsVerified }} of {{ progress.componentsTotal }} recording components finalized</p>
        <p v-if="progress.outputsTotal !== null" class="stop-progress__count">{{ progress.outputsReady }} of {{ progress.outputsTotal }} required outputs ready</p>
      </template>
      <p v-else-if="busy" class="stop-progress__count">Recording inventory is still being confirmed.</p>
      <p v-if="progress.validationScope === 'catalog'" class="stop-progress__hint">PVFS catalog attachment is checked. Samples are not individually audited.</p>
      <ul v-if="blockerLines.length" class="stop-progress__issues" aria-label="Completion blockers">
        <li v-for="line in blockerLines" :key="line">{{ line }}</li>
      </ul>
      <ul v-if="warningLines.length" class="stop-progress__issues" aria-label="Recording warnings">
        <li v-for="line in warningLines" :key="line">{{ line }}</li>
      </ul>
    </div>
    <ol v-if="progress.phase !== 'attention'" class="stop-progress__steps" aria-label="Shutdown progress">
      <li v-for="(step, index) in steps" :key="step" :class="{ 'is-complete': index < stepIndex, 'is-current': index === stepIndex }" :aria-current="index === stepIndex ? 'step' : undefined">
        <span aria-hidden="true"><Check v-if="index < stepIndex" :size="14" /><template v-else>{{ index + 1 }}</template></span>{{ step }}
      </li>
    </ol>
    <p v-if="busy" class="stop-progress__hint">Work continues on the server if you close this browser. Reopen the app to check progress.</p>
    <footer v-if="progress.phase === 'attention' || progress.reviewing">
      <BaseButton v-if="progress.reviewing && progress.startBlocked === false" @click="$emit('done')">Close</BaseButton>
      <template v-if="progress.phase === 'attention'">
        <BaseButton variant="secondary" @click="$emit('review')">View session</BaseButton>
        <BaseButton variant="secondary" @click="$emit('check')">Check again</BaseButton>
        <BaseButton v-if="progress.retryable" :disabled="progress.retryPending" @click="$emit('retry-recovery')">{{ progress.retryPending ? 'Requesting recovery…' : 'Retry recovery' }}</BaseButton>
      </template>
    </footer>
  </dialog>
</template>

<style scoped>
.stop-progress { width: min(480px, calc(100vw - 40px)); max-height: calc(100dvh - 40px); margin: auto; padding: 36px 28px 28px; border: 1px solid var(--border-default, #d4ded6); border-radius: 20px; color: var(--text-primary, #182c20); background: var(--surface-card, #fff); box-shadow: 0 24px 80px #10251c38; text-align: center; }
.stop-progress::backdrop { background: #11251dcc; backdrop-filter: blur(4px); }
.stop-progress__symbol { display: grid; place-items: center; width: 76px; height: 76px; margin: 0 auto 22px; border-radius: 50%; color: #276443; background: #eaf3ed; }
.stop-progress__symbol--attention { color: #855d14; background: #fff3d9; }
.stop-progress h2 { margin: 0 0 12px; font-size: 24px; }
.stop-progress p { margin: 0; line-height: 1.6; }
.stop-progress__count { margin-top: 12px !important; font-weight: 600; }
.stop-progress__steps { display: flex; justify-content: space-between; gap: 12px; margin: 28px 0 24px; padding: 0; list-style: none; }
.stop-progress__steps li { display: flex; flex: 1; flex-direction: column; align-items: center; gap: 9px; font-size: 12px; color: #68756c; }
.stop-progress__steps li > span { display: grid; place-items: center; width: 26px; height: 26px; border: 1px solid #cfd9d1; border-radius: 50%; }
.stop-progress__steps .is-current { color: #276443; font-weight: 700; }
.stop-progress__steps .is-current > span { border-color: #276443; }
.stop-progress__steps .is-complete > span { background: #276443; border-color: #276443; color: white; }
.stop-progress__hint { color: #68756c; font-size: 13px; }
.stop-progress footer { display: flex; flex-wrap: wrap; justify-content: center; gap: 12px; margin-top: 24px; }
.stop-progress__issues { text-align: left; padding-left: 20px; line-height: 1.6; }
.stop-progress__spinner { animation: stop-progress-spin 1.2s linear infinite; }
@keyframes stop-progress-spin { to { transform: rotate(360deg); } }
@media (prefers-reduced-motion: reduce) { .stop-progress__spinner { animation: none; } }
</style>
