<script setup lang="ts">
import { computed } from "vue";
import UiIcon from "../../shared/UiIcon.vue";
import CoreWeatherForecast from "./CoreWeatherForecast.vue";
import { metric, tableRows } from "../presentation";
import type { JsonRow } from "../types";

const props = defineProps<{ stats: JsonRow[]; screen: JsonRow; rooms?: JsonRow; forecast?: JsonRow }>();
const present = (value: unknown) => value !== null && value !== undefined && !["", "-", "—"].includes(String(value));
const read = (...labels: string[]) => metric(props.stats, labels);
const temperature = computed(() => read("Outdoor Temp", "Temperature"));
const status = computed(() => read("Status"));
const source = computed(() => read("Current readings"));
const observationAge = computed(() => read("Last Sample"));
const forecastProvider = computed(() => read("Forecast provider"));
const condition = computed(() => read("Condition") || (present(temperature.value) ? "Station readings" : "Waiting for readings"));
const readings = computed(() => props.stats.filter(row =>
  ["humidity", "wind", "rain today"].includes(String(row.label).toLowerCase()) && present(row.value)
));
const sources = computed(() => [
  { label: "Current readings", value: source.value },
  { label: "Forecast", value: forecastProvider.value },
  { label: "Linked sources", value: read("Sources") },
].filter(entry => present(entry.value)));
const rooms = computed(() => tableRows(props.rooms || {}));
</script>

<template>
  <div class="cw-weather-dashboard">
    <div class="cw-weather-lead">
      <div class="cw-weather-primary">
        <section class="cw-weather-card cw-weather-hero" aria-label="Current conditions">
          <header class="cw-weather-card-head">
            <h3>Current conditions</h3>
            <span v-if="status" class="cw-core-state" :class="{ running: status === 'Live', 'cw-weather-stale': status === 'Stale' }"><i />{{ status }}</span>
          </header>
          <div class="cw-weather-now">
            <UiIcon name="weather" />
            <strong>{{ present(temperature) ? temperature : "—" }}</strong>
            <span>{{ condition }}</span>
          </div>
          <p v-if="present(source) || observationAge" class="cw-weather-observed">
            <span v-if="present(source)">{{ source }}</span>
            <span v-if="observationAge">Observed {{ observationAge }}</span>
          </p>
        </section>
        <dl v-if="readings.length" class="cw-weather-metrics">
          <div v-for="reading in readings" :key="reading.label" class="cw-weather-card"><dt>{{ reading.label }}</dt><dd>{{ reading.value }}</dd></div>
        </dl>
      </div>
      <aside class="cw-weather-card cw-purpose-context">
        <h3>{{ screen.context_label || "Weather sources" }}</h3>
        <dl v-if="sources.length">
          <div v-for="entry in sources" :key="entry.label"><dt>{{ entry.label }}</dt><dd>{{ entry.value }}</dd></div>
        </dl>
        <p v-else class="cw-muted">Weather sources appear when readings are available.</p>
        <p v-if="screen.context_description" class="cw-muted">{{ screen.context_description }}</p>
      </aside>
    </div>
    <section v-if="rooms.length" class="cw-weather-card cw-weather-rooms">
      <div class="cw-weather-card-head"><h3>Room readings</h3></div>
      <div v-for="(room, index) in rooms" :key="index" class="cw-weather-room-row">
        <div><UiIcon name="home" /><span>{{ room.Room ?? room.Area }}</span></div>
        <dl>
          <div v-for="[label, value] in Object.entries(room).filter(([key, current]) => !['Room', 'Area'].includes(key) && present(current))" :key="label">
            <dt>{{ label }}</dt><dd>{{ value }}</dd>
          </div>
        </dl>
      </div>
    </section>
    <CoreWeatherForecast class="cw-weather-card" :field="forecast" title="Next few days" :provider="forecastProvider" />
  </div>
</template>
