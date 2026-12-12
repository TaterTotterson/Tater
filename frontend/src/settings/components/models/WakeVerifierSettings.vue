<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, reactive, ref } from "vue";
import { getJson, postJson } from "../../../shared/api";
import type { JsonRow } from "../../types";
import FocusedWorkspace from "../FocusedWorkspace.vue";
import WakeVerifierSelect from "../voice/WakeVerifierSelect.vue";
import { useVoiceRuntimeUpdates } from "../voice/runtime";

const props = defineProps<{ runtimeEndpoint: string; actionEndpoint: string; sttEngineOptions: JsonRow[] }>();
const emit = defineEmits<{ notify: [message: string, tone?: string] }>();
const form = ref<JsonRow | null>(null);
const busy = ref(false);
const error = ref("");
const advancedDirty = ref(false);
const values = reactive<JsonRow>({});
const roomDraft = ref<string | null>(null);
const sttDraft = ref<string | null>(null);
const tuningOpen = ref(false);
const resultType = ref<"stt" | "room">("stt");
const selectedResult = ref<string | null>(null);
let refreshSequence = 0;

const sttOptions = [
  { value: "off", label: "Off" },
  { value: "observe", label: "Observe" },
  { value: "enforce", label: "On" },
];
const controls = computed(() => form.value?.controls || {});
const globalRoom = computed({
  get: () => roomDraft.value ?? String(controls.value.room || "on"),
  set: (mode) => { roomDraft.value = mode; },
});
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
const roomTotals = computed(() => roomVerifierRows.value.reduce((totals, row) => ({
  checks: totals.checks + Number(row.observed || 0),
  passed: totals.passed + Number(row.would_accept || 0),
  failed: totals.failed + Number(row.would_reject || 0),
  skipped: totals.skipped + Number(row.skipped || 0),
  errors: totals.errors + Number(row.failures || 0),
}), { checks: 0, passed: 0, failed: 0, skipped: 0, errors: 0 }));
const inspectedResult = computed(() => selectedResult.value === null ? undefined :
  (resultType.value === "stt" ? sttRows.value : roomVerifierRows.value).find(row => row.selector === selectedResult.value)
);
const tuningSummary = computed(() => advancedFields.value.map(field => {
  const value = displayNumber(field, Number(field.value ?? field.default));
  return `${value.toLocaleString()}${field.format === "percent" ? "%" : " ms"} ${field.label.toLowerCase()}`;
}).join(" · "));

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
    return true;
  } catch (failure) {
    error.value = failure instanceof Error ? failure.message : "Wake Verifier settings could not be saved.";
  } finally {
    busy.value = false;
  }
}

async function saveMode(kind: "room" | "stt", mode: string, selector = "") {
  if (await run("voice_wake_verifier_mode_save", { kind, mode, selector }) && !selector) {
    (kind === "stt" ? sttDraft : roomDraft).value = null;
  }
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
  const value = displayNumber(field, Number(values[field.key]));
  return value.toLocaleString() + (field.format === "percent" ? "%" : " ms");
}

function displayNumber(field: JsonRow, value: number) {
  return field.format === "percent" ? Number((value * 100).toFixed(4)) : value;
}

function setExact(field: JsonRow, event: Event) {
  const input = event.target as HTMLInputElement;
  if (!input.validity.valid || !Number.isFinite(input.valueAsNumber)) return;
  setAdvanced(field.key, field.format === "percent" ? input.valueAsNumber / 100 : input.valueAsNumber);
}

function resetInvalidExact(field: JsonRow, event: Event) {
  const input = event.target as HTMLInputElement;
  if (!input.validity.valid) input.value = String(displayNumber(field, Number(values[field.key])));
}

function score(value: unknown) {
  return typeof value === "number" ? value.toFixed(3) : "—";
}

onMounted(() => { void refresh(); });
onBeforeUnmount(() => { ++refreshSequence; });
useVoiceRuntimeUpdates(() => props.runtimeEndpoint, () => { if (!busy.value) void refresh(); }, 12000);
defineExpose({ hasUnsavedChanges: () => advancedDirty.value || globalRoom.value !== String(controls.value.room || "on") || globalStt.value !== String(controls.value.stt || "off") });
</script>

<template>
  <section class="tm-stack tm-wake-workspace">
    <div v-if="error" class="tv-notice error" role="alert">{{ error }}</div>
    <div v-if="!form && !error" class="tv-notice">Loading Wake Verifier settings…</div>
    <template v-if="form">
      <div class="tvoice-two-column">
        <article class="tm-form-card tm-wake-verifier-card">
          <header><div><h3>On-device verification</h3><p>Compatible satellites check the wake phrase using the verifier in the selected wake bundle.</p></div></header>
          <label class="tm-field"><span class="tm-field-label">On-device mode for all satellites</span>
            <select v-model="globalRoom" :disabled="busy"><option value="on">On</option><option value="off">Off</option></select>
          </label>
          <div class="tm-inline-actions"><button class="tv-button" type="button" :disabled="busy" @click="saveMode('room', globalRoom)">Apply on-device mode to all</button></div>
        </article>
        <article class="tm-form-card tm-wake-verifier-card">
          <header><div><h3>STT verification</h3><p>Tater checks the wake phrase using speech recognition. Using both verifiers can add delay.</p></div></header>
          <label class="tm-field"><span class="tm-field-label">STT mode for all satellites</span>
            <select v-model="globalStt" :disabled="busy"><option v-for="option in sttOptions" :key="option.value" :value="option.value">{{ option.label }}</option></select>
            <small v-if="globalStt === 'observe'">Records matches and mismatches while allowing the wake to continue.</small>
            <small v-else-if="globalStt === 'enforce'">Blocks wakes when STT detects a mismatch.</small>
          </label>
          <div class="tm-inline-actions"><button class="tv-button" type="button" :disabled="busy" @click="saveMode('stt', globalStt)">Apply STT mode to all</button></div>
        </article>
      </div>
      <p class="tm-wake-model-note">Applying a mode to all clears individual overrides for that verifier.</p>

      <section class="tm-stack">
        <header class="tvoice-bar"><h2>Verification by satellite</h2></header>
        <div v-if="devices.length" class="tvoice-list tvoice-verifier-devices">
          <div v-for="row in devices" :key="row.selector" class="tvoice-row tvoice-verifier-device">
            <div><strong>{{ row.satellite }}</strong><small v-if="!row.connected">Offline</small></div>
            <WakeVerifierSelect :device="row" :defaults="controls" kind="room" :disabled="busy" @change="saveMode('room', $event, row.selector)" />
            <WakeVerifierSelect :device="row" :defaults="controls" kind="stt" :disabled="busy" @change="saveMode('stt', $event, row.selector)" />
          </div>
        </div>
        <p v-else class="tv-notice">Pair a satellite to set its verifier modes.</p>
      </section>
      <section v-if="advancedFields.length" class="tm-form-card tvoice-bar">
        <div><h3>STT tuning</h3><p>{{ tuningSummary }}</p><small v-if="advancedDirty" class="tm-unsaved-label">Unsaved changes</small></div>
        <button class="tv-button" type="button" @click="tuningOpen = true">Adjust STT tuning</button>
      </section>

      <section class="tm-stack">
        <header class="tvoice-bar">
          <div><h2>Verification results</h2>
            <p v-if="resultType === 'stt'">Configured STT · {{ sttEngineLabel(fields.wake_verifier_stt_engine?.value || "Unavailable") }}</p>
            <p v-else>Counts reset when a satellite restarts.</p>
          </div>
          <nav class="tset-subsection-nav" aria-label="Verification results type">
            <button type="button" :aria-current="resultType === 'stt' ? 'page' : undefined" @click="resultType = 'stt'">STT results</button>
            <button type="button" :aria-current="resultType === 'room' ? 'page' : undefined" @click="resultType = 'room'">On-device results</button>
          </nav>
        </header>
        <div v-if="resultType === 'stt'" class="tm-metrics tvoice-result-totals">
          <article><span>Checks</span><strong>{{ sttTotals.checks }}</strong></article>
          <article><span>Matched</span><strong>{{ sttTotals.matched }}</strong></article>
          <article><span>Mismatched</span><strong>{{ sttTotals.mismatches }}</strong></article>
          <article><span>No result</span><strong>{{ sttTotals.unavailable }}</strong></article>
        </div>
        <div v-else class="tm-metrics tvoice-result-totals">
          <article><span>Checks</span><strong>{{ roomTotals.checks }}</strong></article>
          <article><span>Passed</span><strong>{{ roomTotals.passed }}</strong></article>
          <article><span>Failed</span><strong>{{ roomTotals.failed }}</strong></article>
          <article><span>Skipped</span><strong>{{ roomTotals.skipped }}</strong></article>
          <article><span>Errors</span><strong>{{ roomTotals.errors }}</strong></article>
        </div>
        <template v-if="resultType === 'stt'">
          <div v-if="sttRows.length" class="tvoice-list">
            <article v-for="row in sttRows" :key="row.selector" class="tvoice-row tvoice-result-row">
              <div><h3>{{ row.satellite }}</h3><small>{{ row.displayStatus }}</small></div>
              <div><strong>{{ row.checks }} checks</strong><small v-if="row.checks">{{ sttMatches(row) }} matched · {{ row.rejected }} mismatched · {{ row.fail_open }} without a result</small></div>
              <small>{{ row.last_result && row.last_result !== '—' ? sttDecision(row.last_result) + (row.stt_ms !== '—' ? ' · ' + row.stt_ms : '') : 'No checks recorded' }}</small>
              <button class="tv-button" type="button" :aria-label="'Inspect STT results for ' + row.satellite" @click="selectedResult = row.selector">Inspect</button>
            </article>
          </div>
          <p v-else class="tv-notice">No STT checks recorded yet.</p>
          <footer class="tvoice-bar">
            <small>Fail-open means listening continued without an STT decision.</small>
            <button class="tv-button" type="button" :disabled="busy" @click="resetStats">Reset STT statistics</button>
          </footer>
        </template>

        <template v-else>
          <div v-if="roomVerifierRows.length" class="tvoice-list">
            <article v-for="row in roomVerifierRows" :key="row.selector" class="tvoice-row tvoice-result-row">
              <div><h3>{{ row.satellite }}</h3><small>{{ row.status }}</small></div>
              <div><strong>{{ row.observed }} checks</strong><small>{{ row.would_accept }} {{ roomCountLabels[row.mode]?.[0] || "passed" }} · {{ row.would_reject }} {{ roomCountLabels[row.mode]?.[1] || "failed" }}</small></div>
              <small>{{ [row.last_result, row.last_ms != null ? row.last_ms + " ms" : ""].filter(Boolean).join(" · ") || "No checks recorded" }}</small>
              <button class="tv-button" type="button" :aria-label="'Inspect on-device results for ' + row.satellite" @click="selectedResult = row.selector">Inspect</button>
            </article>
          </div>
          <p v-else class="tv-notice">Waiting for a satellite to report on-device verification.</p>
        </template>
      </section>

      <FocusedWorkspace :open="tuningOpen" title="STT tuning" description="Applies to satellites using STT verification." back-label="Wake Verifier" @close="tuningOpen = false">
        <div v-if="error" class="tv-notice error" role="alert">{{ error }}</div>
        <article class="tm-form-card tm-verifier-tuning">
          <div class="tm-verifier-sliders">
            <section v-for="field in advancedFields" :key="field.key" class="tm-verifier-slider">
              <header><label :for="'verifier-' + field.key">{{ field.label }}</label><output :for="'verifier-' + field.key">{{ tuningValue(field) }}</output></header>
              <div class="tvoice-tuning-inputs">
                <input :id="'verifier-' + field.key" type="range" :min="field.min" :max="field.max" :step="field.format === 'percent' ? field.step : 1" :value="values[field.key]" :disabled="busy"
                  :aria-describedby="'verifier-help-' + field.key" :aria-valuetext="tuningValue(field)" @input="setAdvanced(field.key, ($event.target as HTMLInputElement).valueAsNumber)" />
                <label>
                  <input type="number" required :min="displayNumber(field, field.min)" :max="displayNumber(field, field.max)"
                    :step="field.format === 'percent' ? displayNumber(field, field.step) : 1" :value="displayNumber(field, values[field.key])"
                    :aria-label="field.label + (field.format === 'percent' ? ' (percent)' : ' (milliseconds)')"
                    :aria-describedby="'verifier-help-' + field.key" :disabled="busy" @input="setExact(field, $event)" @blur="resetInvalidExact(field, $event)" />
                  <span aria-hidden="true">{{ field.format === 'percent' ? '%' : 'ms' }}</span>
                </label>
              </div>
              <footer>
                <small :id="'verifier-help-' + field.key">{{ field.help }}</small>
                <button class="tv-button tm-verifier-quiet" type="button" :aria-label="'Reset ' + field.label.toLowerCase()" :disabled="busy || values[field.key] === field.default" @click="setAdvanced(field.key, field.default)">Reset</button>
              </footer>
            </section>
          </div>
        </article>
        <template #footer><span>{{ advancedDirty ? "Unsaved changes" : "STT tuning is up to date" }}</span><button class="tv-button primary" type="button" :disabled="busy || !advancedDirty" @click="saveAdvanced">Save STT tuning</button></template>
      </FocusedWorkspace>

      <FocusedWorkspace :open="selectedResult !== null" :title="inspectedResult?.satellite || 'Verification result'" :description="resultType === 'stt' ? 'STT verification results' : 'On-device verification results'" back-label="Verification results" @close="selectedResult = null">
        <section v-if="inspectedResult" class="tm-form-card">
          <h3>Latest check</h3>
          <dl v-if="resultType === 'stt'" class="tm-detail-list">
            <dt>Status</dt><dd>{{ inspectedResult.displayStatus }}</dd>
            <dt>Last result</dt><dd>{{ sttDecision(inspectedResult.last_result) || '—' }}</dd>
            <dt>Transcript</dt><dd>{{ inspectedResult.transcript }}</dd>
            <dt>Match</dt><dd>{{ inspectedResult.score }}</dd>
            <dt>Last STT engine</dt><dd>{{ sttEngineLabel(inspectedResult.stt_engine || '—') }}</dd>
            <dt>STT time</dt><dd>{{ inspectedResult.stt_ms }}</dd>
          </dl>
          <dl v-else class="tm-detail-list">
            <dt>Status</dt><dd>{{ inspectedResult.status }}</dd>
            <dt>Last result</dt><dd>{{ inspectedResult.last_result || '—' }}</dd>
            <dt>Check time</dt><dd>{{ inspectedResult.last_ms == null ? '—' : inspectedResult.last_ms + ' ms' }}</dd>
            <dt>Score</dt><dd>{{ score(inspectedResult.last_score) }}</dd>
            <dt>Cutoff</dt><dd>{{ score(inspectedResult.threshold) }}</dd>
            <dt>Skipped</dt><dd>{{ inspectedResult.skipped }}</dd>
            <dt>Errors</dt><dd>{{ inspectedResult.failures }}</dd>
            <template v-if="inspectedResult.arena_bytes"><dt>Memory arena</dt><dd>{{ Math.round(inspectedResult.arena_bytes / 1024) }} KiB</dd></template>
          </dl>
        </section>
        <div v-else class="tv-notice">This result is no longer available.</div>
      </FocusedWorkspace>
    </template>
  </section>
</template>
