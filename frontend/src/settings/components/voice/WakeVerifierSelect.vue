<script setup lang="ts">
import { computed } from "vue";
import type { JsonRow } from "../../types";

const props = defineProps<{
  kind: "room" | "stt";
  device: JsonRow;
  defaults: JsonRow;
  value?: string;
  disabled?: boolean;
}>();
const emit = defineEmits<{ change: [mode: string] }>();
const label = computed(() => props.kind === "room" ? "On-device verification" : "STT verification");
const options = computed(() => props.kind === "room"
  ? [{ value: "on", label: "On" }, { value: "off", label: "Off" }]
  : [{ value: "off", label: "Off" }, { value: "observe", label: "Observe" }, { value: "enforce", label: "On" }]);
const defaultLabel = computed(() => options.value.find(option => option.value === props.defaults[props.kind])?.label || "Off");

function change(event: Event) {
  const input = event.target as HTMLSelectElement;
  const next = input.value;
  input.value = props.value ?? String(props.device[props.kind] || "inherit");
  emit("change", next);
}
</script>

<template>
  <label class="tvoice-verifier-mode">
    <span>{{ label }}</span>
    <select v-if="device[kind + '_supported']" :aria-label="device.satellite + ' ' + label.toLowerCase()" :value="value ?? device[kind]" :disabled="disabled" @change="change">
      <option value="inherit">Use default ({{ defaultLabel }})</option>
      <option v-for="option in options" :key="option.value" :value="option.value">{{ option.label }}</option>
    </select>
    <small v-else>{{ kind === "room" && device.room_update_needed ? "Update firmware" : "Unavailable" }}</small>
  </label>
</template>
