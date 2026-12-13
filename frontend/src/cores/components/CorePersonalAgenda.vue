<script setup lang="ts">
import { computed, ref } from "vue";
import UiIcon from "../../shared/UiIcon.vue";
import { allFields } from "../presentation";
import type { JsonRow } from "../types";
import CoreManagerField from "./CoreManagerField.vue";

const props = defineProps<{ item: JsonRow; busy: boolean }>();
const emit = defineEmits<{ scan: []; overview: [group: string] }>();
const range = ref<"today" | "week">("today");
const table = ref(false);
const agenda = computed(() => props.item.agenda);
const fields = computed(() => allFields(props.item));
const selected = computed(() => fields.value.find(field => field.key === `calendar_${range.value}_table`));
const types: Record<string, { icon: string; label: string }> = {
  calendar: { icon: "calendar", label: "Calendar event" },
  "email event": { icon: "mail", label: "Found in email" },
  delivery: { icon: "package", label: "Delivery" },
  action: { icon: "check", label: "Action item" },
  subscription: { icon: "refresh", label: "Subscription" },
};

const fullDate = new Intl.DateTimeFormat(undefined, { dateStyle: "full", timeZone: "UTC" });
const shortDate = new Intl.DateTimeFormat(undefined, { month: "short", day: "numeric", timeZone: "UTC" });
const time = new Intl.DateTimeFormat(undefined, { timeStyle: "short", timeZone: "UTC" });
function readDate(iso: string): Date | null {
  const date = new Date(iso);
  return Number.isFinite(date.getTime()) ? date : null;
}
// The core's agenda bounds and wall clock are in the Tater host's local time.
function wallClock(iso: string): Date | null {
  return iso ? readDate(`${iso.slice(0, 19)}Z`) : null;
}
const scanLabel = computed(() => {
  const scanned = wallClock(agenda.value.last_scan);
  return scanned ? `Last checked ${shortDate.format(scanned)} at ${time.format(scanned)}` : "Waiting for the first scan";
});
const heading = computed(() => {
  const start = readDate(agenda.value.today);
  const end = readDate(agenda.value.through);
  if (!start) return selected.value?.label || "Agenda";
  if (range.value === "today" || !end) return fullDate.format(start);
  return shortDate.formatRange(start, end);
});
const days = computed(() => {
  const groups = new Map<string, JsonRow[]>();
  for (const row of selected.value?.rows || []) {
    const date = wallClock(row.time_iso);
    const label = range.value === "week" && date ? fullDate.format(date) : "";
    const rows = groups.get(label) || [];
    rows.push({
      ...row,
      timeLabel: row.all_day ? "All day" : date ? time.format(date) : row.when,
      icon: types[row.type]?.icon || "calendar",
      typeLabel: types[row.type]?.label || row.type,
      sourceLabel: row.calendar_name || row.account_label || (row.source === "calendar" ? "Connected calendar" : "Connected inbox"),
    });
    groups.set(label, rows);
  }
  return groups;
});
// The table stays available for the full details and the original datetime.
const tableField = computed(() => selected.value && { ...selected.value, presentation: "table", hide_label: true });
function details(row: JsonRow) {
  return [
    { label: "When", value: row.when },
    { label: "Person", value: row.person },
    { label: "Location", value: row.location },
    { label: "Status", value: row.status },
  ].filter(entry => entry.value);
}
</script>

<template>
  <div class="cw-personal-agenda" data-workspace-layout="agenda">
    <section class="cw-personal-card">
      <header class="cw-personal-card-heading">
        <h3>{{ heading }}</h3><small>{{ agenda.timezone_label }}</small>
      </header>
      <div class="cw-personal-agenda-controls">
        <div class="cw-list-filters" aria-label="Agenda range">
          <button type="button" :aria-pressed="range === 'today'" @click="range = 'today'">Today</button>
          <button type="button" :aria-pressed="range === 'week'" @click="range = 'week'">Next 7 days</button>
        </div>
        <button type="button" class="cw-text-button" @click="table = !table">{{ table ? "Agenda view" : "Table view" }}</button>
      </div>
      <CoreManagerField v-if="table && tableField" :field="tableField" :model-value="undefined" :all-values="{}" />
      <p v-else-if="!days.size" class="tv-empty compact">No agenda items in this view.</p>
      <template v-else>
        <section v-for="[day, rows] in days" :key="day" class="cw-personal-agenda-day">
          <h4 v-if="day">{{ day }}</h4>
          <details v-for="(row, index) in rows" :key="`${row.time_iso}:${row.title}:${index}`" class="cw-personal-event">
            <summary>
              <time :datetime="row.time_iso || undefined">{{ row.timeLabel }}</time>
              <span class="cw-row-symbol"><UiIcon :name="row.icon" /></span>
              <span><strong>{{ row.title }}</strong><small>{{ row.typeLabel }} · {{ row.sourceLabel }}</small></span>
              <UiIcon name="chevron" />
            </summary>
            <dl class="cw-preview-facts">
              <div v-for="entry in details(row)" :key="entry.label"><dt>{{ entry.label }}</dt><dd>{{ entry.value }}</dd></div>
            </dl>
          </details>
        </section>
      </template>
    </section>
    <aside class="cw-personal-inbox">
      <section class="cw-personal-card cw-personal-followups">
        <h3>From your inbox</h3>
        <button v-for="entry in agenda.followups" :key="entry.group" type="button" @click="emit('overview', entry.group)">
          <span class="cw-row-symbol"><UiIcon :name="entry.icon" /></span>
          <span><strong>{{ entry.label }}</strong><small>{{ entry.detail || `${entry.count} tracked` }}</small></span>
        </button>
      </section>
      <section class="cw-personal-card cw-personal-scan">
        <h3>Inbox &amp; calendar scan</h3>
        <small>{{ scanLabel }}</small>
        <button v-if="item.run_action" class="tv-button" type="button" :disabled="busy" @click="emit('scan')"><UiIcon name="refresh" />{{ busy ? "Scanning…" : item.run_label || "Scan now" }}</button>
      </section>
    </aside>
  </div>
</template>
