<script setup lang="ts">
import { computed } from "vue";
import UiIcon from "../../shared/UiIcon.vue";
import { tableRows } from "../presentation";
import type { JsonRow } from "../types";

const props = defineProps<{ field?: JsonRow; title?: string; provider?: string; showDetails?: boolean }>();
const primaryLabels = new Set(["Day", "Date", "Condition", "Conditions", "High", "Low"]);
const hasReading = (value: unknown) => value !== null && value !== undefined && !["", "-", "—"].includes(String(value));
const days = computed(() => tableRows(props.field || {}).map(row => {
  const details = Object.entries(row).filter(([label, value]) => !primaryLabels.has(label) && hasReading(value));
  const precipitation = details.find(([label]) => /^(precipitation chance|rain)$/i.test(label));
  return {
    day: row.Day || row.Date,
    date: row.Date,
    condition: row.Condition || row.Conditions,
    high: row.High,
    low: row.Low,
    precipitation,
    details: details.filter(entry => entry !== precipitation),
  };
}));
</script>

<template>
  <section class="cw-weather-forecast">
    <header v-if="title || provider" class="cw-weather-card-head">
      <h3 v-if="title">{{ title }}</h3>
      <span v-if="provider" class="cw-muted">{{ provider }}</span>
    </header>
    <p v-if="!days.length" class="cw-muted">Waiting for forecast data.</p>
    <article v-for="(day, index) in days" :key="day.date || index" class="cw-weather-day-row">
      <span class="cw-weather-day-name">
        <time v-if="day.date" :datetime="day.date">{{ day.day }}</time>
        <span v-else>{{ day.day }}</span>
      </span>
      <span class="cw-weather-day-condition"><UiIcon name="weather" />{{ day.condition }}</span>
      <span class="cw-weather-day-temperatures">
        <strong v-if="hasReading(day.high)" :aria-label="`High ${day.high}`">{{ day.high }}</strong>
        <span v-if="hasReading(day.low)" class="cw-muted" :aria-label="`Low ${day.low}`">{{ day.low }}</span>
      </span>
      <span v-if="day.precipitation" class="cw-muted cw-weather-day-precipitation">
        {{ day.precipitation[0] === "Rain" ? "Rain" : "Precip." }} {{ day.precipitation[1] }}
      </span>
      <details v-if="showDetails && day.details.length" class="cw-weather-day-details">
        <summary>More readings</summary>
        <dl>
          <div v-for="[label, value] in day.details" :key="label"><dt>{{ label }}</dt><dd>{{ value }}</dd></div>
        </dl>
      </details>
    </article>
  </section>
</template>
