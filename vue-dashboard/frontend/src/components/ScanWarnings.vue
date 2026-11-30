<script setup>
import { computed } from "vue";
import { connectionErrorMessage } from "../devices-api";

const props = defineProps({
  warnings: { type: Array, required: true },
  devices: { type: Array, required: true },
});

const claimedNames = computed(() => props.devices
  .filter(device => device.status === "claimed" || device.status === "starting")
  .map(device => device.nickname || device.name || device.hardwareId)
  .filter(Boolean));

const driverLabels = computed(() => [...new Set(props.devices.flatMap(device =>
  (device.endpoints ?? [])
    .filter(endpoint => endpoint.error_code === "busy_identity_unavailable" && endpoint.label)
    .map(endpoint => endpoint.label)
))]);

const nameGroups = computed(() => [
  { title: "Reported device labels", names: driverLabels.value },
  { title: "Devices claimed by runs", names: claimedNames.value },
].filter(group => group.names.length));
</script>

<template>
  <section v-if="warnings.length" class="scan-warnings" role="status" aria-label="Scan warnings">
    <strong>Scan warnings</strong>
    <ul>
      <li v-for="(warning, index) in warnings" :key="index">
        <strong v-if="warning.transport">{{ warning.transport.toUpperCase() }}: </strong>{{ connectionErrorMessage(warning) }}
        <template v-if="warning.code === 'busy_identity_unavailable'">
          <details v-for="group in nameGroups" :key="group.title">
            <summary>
              {{ group.title }} ({{ group.names.length }})
              <span> · {{ group.names.slice(0, 2).join(", ") }}{{ group.names.length > 2 ? ", …" : "" }}</span>
            </summary>
            <p>{{ group.names.join(", ") }}</p>
          </details>
        </template>
      </li>
    </ul>
  </section>
</template>

<style scoped>
.scan-warnings {
  margin: var(--space-3) var(--space-4);
  padding: var(--space-3);
  border: 1px solid var(--warning);
  border-radius: var(--radius);
  background: var(--surface-sage);
  color: var(--text-heading);
}
.scan-warnings ul { margin: var(--space-2) 0 0; padding-left: var(--space-4); }
summary { cursor: pointer; overflow: hidden; white-space: nowrap; text-overflow: ellipsis; }
details[open] summary span { display: none; }
details p { margin: 0; overflow-wrap: anywhere; }
</style>
