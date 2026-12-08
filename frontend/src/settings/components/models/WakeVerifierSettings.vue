<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, reactive, ref } from "vue";
import { getJson, postJson } from "../../../shared/api";
import type { JsonRow } from "../../types";
import { useVoiceRuntimeUpdates } from "../voice/runtime";

const props = defineProps<{ runtimeEndpoint: string; actionEndpoint: string }>();
const emit = defineEmits<{ notify: [message: string, tone?: string] }>();
const form = ref<JsonRow | null>(null);
const busy = ref(false);
const error = ref("");
const advancedDirty = ref(false);
const values = reactive<JsonRow>({});
const sttDraft = ref<string | null>(null);
let refreshSequence = 0;

const sttOptions = [
  { value: "off", label: "Off" },
  { value: "observe", label: "Observe" },
  { value: "enforce", label: "On" },
];
const controls = computed(() => form.value?.controls || {});
const globalStt = computed({
  get: () => sttDraft.value ?? String(controls.value.stt || "off"),
  set: (mode) => { sttDraft.value = mode; },
});
const devices = computed<JsonRow[]>(() => controls.value.devices || []);
const roomVerifierRows = computed<JsonRow[]>(() => form.value?.room_verifier || []);
const roomVerifierCountLabels = computed(() => {
  const modes = new Set(roomVerifierRows.value.map((row) => row.mode).filter((mode) => mode !== "off"));
  if (modes.has("observe")) return modes.size === 1 ? ["Would accept", "Would reject"] : ["Passed", "Failed"];
  return ["Accepted", "Rejected"];
});
const fields = computed<Record<string, JsonRow>>(() => Object.fromEntries(
  (form.value?.sections || []).flatMap((section: JsonRow) =>
    (section.fields || []).map((field: JsonRow) => [field.key, field])
  )
));
const advancedFields = computed<JsonRow[]>(() =>
  ["VOICE_WAKE_VERIFIER_THRESHOLD", "wake_verifier_window_ms", "wake_verifier_timeout_ms"]
    .map((key) => fields.value[key]).filter(Boolean)
);
const verifierResults = computed<JsonRow>(() => fields.value.wake_verifier_results || {});

function applyForm(next: JsonRow) {
  form.value = next;
  if (!advancedDirty.value) {
    for (const field of advancedFields.value) values[field.key] = Number(field.value ?? field.default);
  }
}

async function refresh() {
  const sequence = ++refreshSequence;
  try {
    const result = await getJson<JsonRow>(props.runtimeEndpoint + "?panel=satellites");
    const body = result.payload || result;
    const next = (body.ui?.item_forms || []).find((item: JsonRow) => item.group === "wake_verifier");
    if (sequence === refreshSequence && next) applyForm(next);
  } catch (failure) {
    if (sequence === refreshSequence && !form.value) {
      error.value = failure instanceof Error ? failure.message : "Wake Verifier settings could not be loaded.";
    }
  }
}

async function run(action: string, payload: JsonRow = {}, savedAdvanced = false) {
  if (busy.value) return;
  busy.value = true;
  ++refreshSequence;
  error.value = "";
  try {
    const result = await postJson<JsonRow>(props.actionEndpoint, { action, payload });
    if (savedAdvanced) advancedDirty.value = false;
    if (result.wake_verifier) applyForm(result.wake_verifier);
    else await refresh();
    emit("notify", String(result.message || "Wake verifier settings saved."), "success");
  } catch (failure) {
    error.value = failure instanceof Error ? failure.message : "Wake Verifier settings could not be saved.";
  } finally {
    busy.value = false;
  }
}

function saveMode(kind: "room" | "stt", mode: string, selector = "") {
  if (kind === "stt" && !selector) sttDraft.value = null;
  return run("voice_wake_verifier_mode_save", { kind, mode, selector });
}

function changeDevice(event: Event, row: JsonRow, kind: "room" | "stt") {
  const select = event.target as HTMLSelectElement;
  const mode = select.value;
  select.value = String(row[kind]);
  void saveMode(kind, mode, String(row.selector));
}

function setAdvanced(key: string, value: number) {
  values[key] = value;
  advancedDirty.value = true;
}

function saveAdvanced() {
  return run(String(form.value?.save_action || "voice_wake_verifier_save"), {
    values: { ...values },
  }, true);
}

function resetStats() {
  if (!window.confirm(String(form.value?.reset_confirm || "Reset STT wake-verification statistics?"))) return;
  void run(String(form.value?.reset_action || "voice_wake_verifier_stats_reset"));
}

function sttLabel(mode: unknown) {
  return sttOptions.find((option) => option.value === mode)?.label || "Off";
}

onMounted(() => { void refresh(); });
onBeforeUnmount(() => { ++refreshSequence; });
useVoiceRuntimeUpdates(() => props.runtimeEndpoint, () => { if (!busy.value) void refresh(); }, 12000);
</script>

<template>
  <section class="tm-stack tm-wake-workspace">
    <div v-if="error" class="tv-notice error" role="alert">{{ error }}</div>
    <div v-if="!form && !error" class="tv-notice">Loading Wake Verifier settings…</div>
    <template v-if="form">
      <article class="tm-form-card tm-wake-verifier-card">
        <header><div><h3>Verification controls</h3><p>On-device verification uses the satellite’s wake bundle. STT verification checks the phrase with Tater’s speech recognition. Using both can add delay.</p></div></header>
        <div class="tm-wake-verifier-controls">
          <div>
            <strong>On-device verification</strong>
            <small>Default for compatible satellites · {{ controls.room === "off" ? "Off" : "On" }}</small>
            <div class="tm-inline-actions">
              <button class="tv-button" type="button" :disabled="busy" @click="saveMode('room', 'on')">Turn on for all</button>
              <button class="tv-button" type="button" :disabled="busy" @click="saveMode('room', 'off')">Turn off for all</button>
            </div>
          </div>
          <div>
            <label class="tm-field"><span class="tm-field-label">STT verification for all satellites</span>
              <select v-model="globalStt" :disabled="busy">
                <option v-for="option in sttOptions" :key="option.value" :value="option.value">{{ option.label }}</option>
              </select>
            </label>
            <div class="tm-inline-actions"><button class="tv-button" type="button" :disabled="busy" @click="saveMode('stt', globalStt)">Apply STT mode to all</button></div>
          </div>
        </div>
        <p class="tm-wake-model-note">Applying a mode to all clears individual overrides for that verifier.</p>
        <div v-if="devices.length" class="tm-table-wrap tm-wake-verifier-device-controls">
          <table aria-label="Wake verifier settings by satellite">
            <thead><tr><th>Satellite</th><th>On-device</th><th>STT</th></tr></thead>
            <tbody><tr v-for="row in devices" :key="String(row.selector)">
              <th scope="row">{{ row.satellite }} <small v-if="!row.connected">Offline</small></th>
              <td>
                <select v-if="row.room_supported" :value="row.room" :disabled="busy" :aria-label="row.satellite + ' on-device wake verification'" @change="changeDevice($event, row, 'room')">
                  <option value="inherit">Use default ({{ controls.room === "off" ? "Off" : "On" }})</option><option value="on">On</option><option value="off">Off</option>
                </select>
                <span v-else>{{ row.room_update_needed ? "Update firmware" : "Unavailable" }}</span>
              </td>
              <td>
                <select v-if="row.stt_supported" :value="row.stt" :disabled="busy" :aria-label="row.satellite + ' STT wake verification'" @change="changeDevice($event, row, 'stt')">
                  <option value="inherit">Use default ({{ sttLabel(controls.stt) }})</option>
                  <option v-for="option in sttOptions" :key="option.value" :value="option.value">{{ option.label }}</option>
                </select>
                <span v-else>Unavailable</span>
              </td>
            </tr></tbody>
          </table>
        </div>
        <p v-else class="tm-wake-model-note">Pair a satellite to set its verifier modes.</p>
      </article>

      <article class="tm-form-card tm-wake-verifier-card">
        <header>
          <div>
            <h3>On-device wake verification</h3>
            <p>Counts reset when a satellite restarts.</p>
          </div>
        </header>
        <div v-if="roomVerifierRows.length" class="tm-table-wrap">
          <table aria-label="On-device wake verification results">
            <thead><tr>
              <th>Satellite</th><th>Status</th><th>Checks</th><th>{{ roomVerifierCountLabels[0] }}</th><th>{{ roomVerifierCountLabels[1] }}</th>
              <th>Skipped / errors</th><th>Last decision</th><th>Score / cutoff</th><th>Time</th><th>Arena</th>
            </tr></thead>
            <tbody>
              <tr v-for="row in roomVerifierRows" :key="String(row.selector)">
                <td>{{ row.satellite }}</td><td>{{ row.status }}</td><td>{{ row.observed }}</td>
                <td>{{ row.would_accept }}</td><td>{{ row.would_reject }}</td>
                <td>{{ row.skipped }} / {{ row.failures }}</td><td>{{ row.last_result ?? "—" }}</td>
                <td>{{ typeof row.last_score === "number" ? row.last_score.toFixed(3) : "—" }} / {{ typeof row.threshold === "number" ? row.threshold.toFixed(3) : "—" }}</td>
                <td>{{ typeof row.last_ms === "number" ? `${row.last_ms} ms` : "—" }}</td>
                <td>{{ row.arena_bytes ? `${Math.round(Number(row.arena_bytes) / 1024)} KiB` : "—" }}</td>
              </tr>
            </tbody>
          </table>
        </div>
        <p v-else class="tm-wake-model-note">Waiting for a satellite to report on-device verification.</p>
      </article>

      <article class="tm-form-card tm-wake-verifier-card">
        <header><div><h3>STT wake verification</h3><p>Observe records the result. On blocks transcript mismatches.</p></div><span class="tm-speech-status-chip">{{ fields.wake_verifier_stt_engine?.value || "STT" }}</span></header>
        <details class="tm-wake-results">
          <summary><span><strong>STT tuning</strong><small>Match threshold, audio window, and wait time</small></span><b>⌄</b></summary>
          <div class="tm-wake-verifier-options">
            <section v-for="field in advancedFields" :key="field.key" class="tm-wake-verifier-threshold">
              <header><div><strong>{{ field.label }}</strong></div><output>{{ field.format === "percent" ? Math.round(Number(values[field.key]) * 100) + "%" : values[field.key] + " ms" }}</output></header>
              <input type="range" :min="field.min" :max="field.max" :step="field.step" :value="values[field.key]" :disabled="busy" :aria-label="field.label" @input="setAdvanced(field.key, ($event.target as HTMLInputElement).valueAsNumber)" />
              <footer><small>{{ field.description }}</small><button class="tv-button" type="button" :disabled="busy || values[field.key] === field.default" @click="setAdvanced(field.key, field.default)">Reset</button></footer>
            </section>
            <div class="tm-inline-actions"><button class="tv-button" type="button" :disabled="busy || !advancedDirty" @click="saveAdvanced">Save STT tuning</button></div>
          </div>
        </details>
        <div class="tm-wake-verifier-summary"><div><span>Current results</span><strong>{{ fields.wake_verifier_summary?.value || "No checks recorded yet" }}</strong></div></div>
        <details v-if="Array.isArray(verifierResults.rows)" class="tm-wake-results">
          <summary><span><strong>STT results by satellite</strong></span><b>⌄</b></summary>
          <div class="tm-table-wrap"><table aria-label="STT verification results"><thead><tr><th v-for="column in verifierResults.columns || []" :key="column.key">{{ column.label || column.key }}</th></tr></thead><tbody>
            <tr v-for="(row, index) in verifierResults.rows" :key="index"><td v-for="column in verifierResults.columns || []" :key="column.key">{{ row[column.key] ?? "—" }}</td></tr>
            <tr v-if="!verifierResults.rows.length"><td :colspan="Math.max(1, (verifierResults.columns || []).length)">No STT checks recorded yet.</td></tr>
          </tbody></table></div>
        </details>
        <div class="tm-inline-actions tm-secondary-row"><button class="tv-button danger" type="button" :disabled="busy" @click="resetStats">Reset STT statistics</button></div>
      </article>
    </template>
  </section>
</template>
