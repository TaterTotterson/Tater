<script setup lang="ts">
import { computed, ref } from "vue";
import type { JsonRow } from "../types";
import FocusedWorkspace from "./FocusedWorkspace.vue";
import SettingsListRow from "./PeopleSettingsRow.vue";

const props = withDefaults(defineProps<{
  task: JsonRow;
  coreKey?: string;
  busy?: boolean;
}>(), {
  coreKey: "",
  busy: false,
});

const emit = defineEmits<{
  run: [taskId: string, coreKey: string];
}>();
const open = ref(false);

function bool(value: unknown, fallback = false): boolean {
  if (typeof value === "boolean") return value;
  if (typeof value === "number") return value !== 0;
  if (typeof value === "string") {
    const token = value.trim().toLowerCase();
    if (["true", "1", "yes", "on", "enabled"].includes(token)) return true;
    if (["false", "0", "no", "off", "disabled"].includes(token)) return false;
  }
  return fallback;
}

const taskId = computed(() => String(props.task.id || "").trim());
const label = computed(() => String(props.task.label || taskId.value || "System task").trim());
const description = computed(() => String(props.task.description || "").trim());
const status = computed(() => String(props.task.status || "idle").trim().toLowerCase());
const running = computed(() => bool(props.task.running));
const enabled = computed(() => bool(props.task.enabled, true));
const manual = computed(() => props.coreKey ? bool(props.task.manual, true) : true);
const canRun = computed(() => props.coreKey ? bool(props.task.can_run) : enabled.value);
const disabled = computed(() => props.busy || running.value || !canRun.value || !manual.value);
const schedule = computed(() => String(props.task.schedule_label || "").trim() || intervalLabel(props.task.interval_seconds));
const statusLabel = computed(() => {
  if (props.busy) return "Starting";
  if (running.value) return "Running";
  if (status.value === "error") return "Needs attention";
  if (status.value === "stopped") return "Core stopped";
  if (status.value === "waiting") return "Waiting";
  return enabled.value ? "Ready" : "Disabled";
});
const statusTone = computed(() => statusLabel.value === "Ready" ? "good" : ["Starting", "Running", "Needs attention"].includes(statusLabel.value) ? "pending" : "");
const duration = computed(() => {
  const milliseconds = Math.max(0, Number(props.task.duration_ms || 0));
  if (!milliseconds) return "—";
  return milliseconds < 1000 ? `${milliseconds.toFixed(0)} ms` : `${(milliseconds / 1000).toFixed(1)} s`;
});
const nextRun = computed(() => {
  const custom = String(props.task.next_run_label || "").trim();
  if (custom) return custom;
  if (running.value) return "After this run";
  return enabled.value ? timeLabel(props.task.next_run_at, true) : "Off";
});
const summary = computed(() => [
  schedule.value,
  props.task.finished_at ? `Last run ${timeLabel(props.task.finished_at)}` : "Not run yet",
  props.task.next_run_label ? nextRun.value : `Next ${nextRun.value}`,
].join(" · "));

function timeLabel(value: unknown, future = false): string {
  const seconds = Number(value || 0);
  if (!Number.isFinite(seconds) || seconds <= 0) return future ? "Not scheduled" : "Not run yet";
  const deltaSeconds = Math.round(seconds - Date.now() / 1000);
  if (future && deltaSeconds > 0 && deltaSeconds < 90) return `in ${deltaSeconds}s`;
  try {
    return new Date(seconds * 1000).toLocaleString([], {
      month: "short",
      day: "numeric",
      hour: "numeric",
      minute: "2-digit",
      second: "2-digit",
    });
  } catch {
    return future ? "Scheduled" : "Completed";
  }
}

function intervalLabel(value: unknown): string {
  const seconds = Math.max(0, Number(value || 0));
  if (!seconds) return "Off";
  if (seconds < 60) return `Every ${Math.round(seconds)}s`;
  if (seconds < 3600) return `Every ${Math.round(seconds / 60)}m`;
  if (seconds < 86400) return `Every ${Math.round(seconds / 3600)}h`;
  return `Every ${Math.round(seconds / 86400)}d`;
}
</script>

<template>
  <SettingsListRow :title="label" :description="summary" icon="clock">
    <template #actions>
      <span class="tpa-status" :class="statusTone">{{ statusLabel }}</span>
      <button class="tv-button" type="button" :aria-label="'View ' + label" @click="open = true">View details</button>
    </template>
  </SettingsListRow>

  <FocusedWorkspace :open="open" :title="label" back-label="Background tasks" @close="open = false">
    <section class="tpa-box tpa-section tpa-detail">
      <header class="tpa-heading">
        <div><h2>Run details</h2><p v-if="description">{{ description }}</p></div>
        <span class="tpa-status" :class="statusTone">{{ statusLabel }}</span>
      </header>
      <dl class="tpa-facts">
        <div><dt>Schedule</dt><dd>{{ schedule }}</dd></div>
        <div><dt>Last activity</dt><dd>{{ timeLabel(task.finished_at) }}</dd></div>
        <div><dt>{{ task.next_run_label ? "Trigger" : "Next run" }}</dt><dd>{{ nextRun }}</dd></div>
        <div><dt>Last duration</dt><dd>{{ duration === "—" ? "Not recorded" : duration }}</dd></div>
        <div><dt>Completed runs</dt><dd>{{ Number(task.run_count || 0) }}</dd></div>
      </dl>
      <div v-if="task.last_error" class="tv-notice error">{{ task.last_error }}</div>
      <div class="tpa-actions">
        <button v-if="manual" class="tv-button primary" type="button" :disabled="disabled" @click="emit('run', taskId, coreKey)">
          {{ busy ? "Starting…" : running ? "Running…" : "Run now" }}
        </button>
        <p v-else class="tpa-muted">Automatic task</p>
      </div>
    </section>
  </FocusedWorkspace>
</template>
