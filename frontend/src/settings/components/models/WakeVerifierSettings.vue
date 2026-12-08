<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, reactive, ref } from "vue";
import { getJson, postJson } from "../../../shared/api";
import type { JsonRow } from "../../types";
import { useVoiceRuntimeUpdates } from "../voice/runtime";

const props = defineProps<{ runtimeEndpoint: string; actionEndpoint: string; sttEngineOptions: JsonRow[] }>();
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
const devicesBySelector = computed(() => new Map(devices.value.map((device) => [device.selector, device])));
const roomVerifierRows = computed<JsonRow[]>(() => form.value?.room_verifier || []);
const roomCountLabels: Record<string, [string, string]> = {
  enforce: ["accepted", "rejected"],
  observe: ["would accept", "would reject"],
};
const fields = computed<Record<string, JsonRow>>(() => Object.fromEntries(
  (form.value?.sections || []).flatMap((section: JsonRow) =>
    (section.fields || []).map((field: JsonRow) => [field.key, field])
  )
));
const tuningFields = [
  { key: "VOICE_WAKE_VERIFIER_THRESHOLD", label: "Match threshold", help: "Minimum similarity to the wake phrase." },
  { key: "wake_verifier_window_ms", label: "Audio window", help: "Amount of pre-wake audio sent to STT." },
  { key: "wake_verifier_timeout_ms", label: "Wake-check wait", help: "Maximum wait. Listening continues if time runs out." },
];
const advancedFields = computed<JsonRow[]>(() => tuningFields.flatMap((field) => {
  const settings = fields.value[field.key];
  return settings ? [{ ...settings, ...field }] : [];
}));
const sttRows = computed<JsonRow[]>(() =>
  (fields.value.wake_verifier_results?.rows || []).map((row: JsonRow) => ({ ...row, displayStatus: sttStatus(row) }))
);
const sttTotals = computed(() => sttRows.value.reduce((totals, row) => ({
  checks: totals.checks + row.checks,
  matched: totals.matched + sttMatches(row),
  mismatches: totals.mismatches + row.rejected,
  unavailable: totals.unavailable + row.fail_open,
}), { checks: 0, matched: 0, mismatches: 0, unavailable: 0 }));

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

function sttStatus(row: JsonRow) {
  const device = devicesBySelector.value.get(row.selector);
  if (row.status !== "Ready" && !(row.status === "No verifier firmware" && device?.stt_supported)) {
    return row.status;
  }
  const mode = device?.stt === "inherit" || !device ? controls.value.stt : device.stt;
  return mode === "enforce" ? "Enforcing" : sttLabel(mode);
}

function sttMatches(row: JsonRow) {
  return Math.max(0, row.accepted - row.fail_open);
}

function sttDecision(result: string) {
  if (result === "Accepted") return "Matched";
  if (result === "Rejected") return "Mismatch";
  if (result === "Fail-open") return "STT unavailable";
  return result;
}

function sttEngineLabel(engine: string) {
  const id = engine.split(" (", 1)[0];
  const label = props.sttEngineOptions.find((option) => option.value === id)?.label;
  return label ? label + engine.slice(id.length) : engine;
}

function tuningValue(field: JsonRow) {
  const value = Number(values[field.key]);
  return field.format === "percent" ? Math.round(value * 100) + "%" : value.toLocaleString() + " ms";
}

function score(value: unknown) {
  return typeof value === "number" ? value.toFixed(3) : "—";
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

      <article v-if="advancedFields.length" class="tm-form-card tm-wake-verifier-card tm-verifier-tuning">
        <header class="tm-verifier-heading">
          <div><h3>STT tuning</h3><p>Applies to satellites using STT verification.</p></div>
          <button class="tv-button primary" type="button" :disabled="busy || !advancedDirty" @click="saveAdvanced">Save STT tuning</button>
        </header>
        <div class="tm-verifier-sliders">
          <section v-for="field in advancedFields" :key="field.key" class="tm-verifier-slider">
            <header>
              <label :for="'verifier-' + field.key">{{ field.label }}</label>
              <output :for="'verifier-' + field.key">{{ tuningValue(field) }}</output>
            </header>
            <input :id="'verifier-' + field.key" type="range" :min="field.min" :max="field.max" :step="field.step" :value="values[field.key]" :disabled="busy"
              :aria-describedby="'verifier-help-' + field.key" :aria-valuetext="tuningValue(field)" @input="setAdvanced(field.key, ($event.target as HTMLInputElement).valueAsNumber)" />
            <footer>
              <small :id="'verifier-help-' + field.key">{{ field.help }}</small>
              <button class="tv-button tm-verifier-quiet" type="button" :aria-label="'Reset ' + field.label.toLowerCase()" :disabled="busy || values[field.key] === field.default" @click="setAdvanced(field.key, field.default)">Reset</button>
            </footer>
          </section>
        </div>
      </article>

      <article class="tm-form-card tm-wake-verifier-card tm-verifier-results">
        <h3>Verification results</h3>
        <section class="tm-verifier-result-group" aria-labelledby="verifier-on-device">
          <h4 id="verifier-on-device">On-device</h4>
          <p>Counts reset when a satellite restarts.</p>
          <table v-if="roomVerifierRows.length" class="tm-verifier-table" aria-label="On-device wake verification results">
            <thead><tr><th scope="col">Satellite</th><th scope="col">Checks</th><th scope="col">Last check</th></tr></thead>
            <tbody>
              <tr v-for="row in roomVerifierRows" :key="String(row.selector)">
                <th scope="row">
                  <strong>{{ row.satellite }}</strong>
                  <small :class="{ 'is-active': ['Enforcing', 'Observe'].includes(row.status) }">{{ row.status }}</small>
                </th>
                <td>
                  <strong>{{ row.observed }} checks</strong>
                  <small>{{ row.would_accept }} {{ roomCountLabels[row.mode]?.[0] || "passed" }} · {{ row.would_reject }} {{ roomCountLabels[row.mode]?.[1] || "failed" }}</small>
                  <small>{{ row.skipped }} skipped · {{ row.failures }} errors</small>
                </td>
                <td>
                  <strong v-if="row.last_result || row.last_ms != null">{{ [row.last_result, row.last_ms != null ? row.last_ms + " ms" : ""].filter(Boolean).join(" · ") }}</strong>
                  <small v-else>No checks recorded</small>
                  <small v-if="row.last_score != null || row.threshold != null">Score {{ score(row.last_score) }} · Cutoff {{ score(row.threshold) }}</small>
                  <small v-if="row.arena_bytes">Memory arena {{ Math.round(row.arena_bytes / 1024) }} KiB</small>
                </td>
              </tr>
            </tbody>
          </table>
          <p v-else>Waiting for a satellite to report on-device verification.</p>
        </section>

        <section class="tm-verifier-result-group" aria-labelledby="verifier-stt">
          <div class="tm-verifier-heading">
            <div><h4 id="verifier-stt">STT</h4><p>Observe records the result without blocking the wake.</p></div>
            <small class="tm-verifier-engine">Configured engine <strong>{{ sttEngineLabel(fields.wake_verifier_stt_engine?.value || "Unavailable") }}</strong></small>
          </div>
          <table v-if="sttRows.length" class="tm-verifier-table" aria-label="STT wake verification results">
            <thead><tr><th scope="col">Satellite</th><th scope="col">Checks</th><th scope="col">Last check</th></tr></thead>
            <tbody>
              <tr v-for="(row, index) in sttRows" :key="row.selector || index">
                <th scope="row"><strong>{{ row.satellite }}</strong><small :class="{ 'is-active': ['Observe', 'Enforcing'].includes(row.displayStatus) }">{{ row.displayStatus }}</small></th>
                <td>
                  <strong>{{ row.checks }} checks</strong>
                  <small v-if="row.checks">{{ sttMatches(row) }} matched · {{ row.rejected }} mismatched</small>
                  <small v-if="row.fail_open">{{ row.fail_open }} continued without a result</small>
                </td>
                <td>
                  <template v-if="row.last_result && row.last_result !== '—'">
                    <strong>{{ sttDecision(row.last_result) }}{{ row.stt_ms !== "—" ? " · " + row.stt_ms : "" }}</strong>
                    <small v-if="row.transcript !== '—' || row.score !== '—'">{{ [row.transcript !== "—" ? "“" + row.transcript + "”" : "", row.score !== "—" ? row.score : ""].filter(Boolean).join(" · ") }}</small>
                    <small v-if="row.stt_engine && row.stt_engine !== '—'">{{ sttEngineLabel(row.stt_engine) }}</small>
                  </template>
                  <small v-else>No checks recorded</small>
                </td>
              </tr>
            </tbody>
          </table>
          <p v-else>No STT checks recorded yet.</p>
          <footer class="tm-verifier-heading tm-verifier-result-footer">
            <small>{{ sttTotals.checks }} total checks · {{ sttTotals.matched }} matched · {{ sttTotals.mismatches }} mismatched · {{ sttTotals.unavailable }} without a result</small>
            <button class="tv-button tm-verifier-quiet" type="button" :disabled="busy" @click="resetStats">Reset STT statistics</button>
          </footer>
        </section>
      </article>
    </template>
  </section>
</template>
