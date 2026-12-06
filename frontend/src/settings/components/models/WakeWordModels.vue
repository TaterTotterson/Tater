<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, reactive, ref } from "vue";
import { getJson, postJson } from "../../../shared/api";
import type { JsonRow } from "../../types";
import { useVoiceRuntimeUpdates } from "../voice/runtime";

const props = defineProps<{
  runtimeEndpoint: string;
  actionEndpoint: string;
}>();

const emit = defineEmits<{
  notify: [message: string, tone?: string];
  dirty: [];
}>();

const loading = ref(false);
const busy = ref("");
const error = ref("");
const payload = ref<JsonRow>({});
const wakeForm = ref<JsonRow | null>(null);
const trainerSettingsForm = ref<JsonRow | null>(null);
const verifierForm = ref<JsonRow | null>(null);
const trainer = ref<JsonRow | null>(null);
const wakeValues = reactive<JsonRow>({});
const modelSource = ref("hey_tater");
const catalogModelUrl = ref("");
const customModelUrl = ref("");
const savedModelUrl = ref("");
type WakeModel = { name: string; oww: boolean; nww_architectures: string[]; boundary: boolean; verifier: boolean };
const builtInModel: WakeModel = { name: "Hey Tater", oww: true, nww_architectures: ["cnn", "gru"], boundary: true, verifier: true };
const modelPreview = ref<{ url: string; model?: WakeModel; error?: string } | null>(null);
let previewRequest: { url: string; promise?: Promise<WakeModel | null> } | null = null;
const trainerSettingsValues = reactive<JsonRow>({});
const verifierValues = reactive<JsonRow>({});
const pairing = ref<JsonRow | null>(null);
const localDirty = ref(false);
let refreshSequence = 0;
let pairingTimer: number | null = null;

const headerStats = computed<JsonRow[]>(() => Array.isArray(payload.value.header_stats) ? payload.value.header_stats : []);
const wakeFields = computed(() => fieldMap(wakeForm.value));
const trainerSettingsFields = computed(() => fieldMap(trainerSettingsForm.value));
const verifierFields = computed(() => fieldMap(verifierForm.value));
const wakeEngine = computed(() => String(wakeValues.wake_engine || "micro_wake_word"));
const detectorMode = computed(() => String(wakeValues.wake_detector_mode || "mww_oww"));
const mwwEnabled = computed(() => ["mww", "mww_oww", "mww_nww"].includes(detectorMode.value));
const openWakeWordEnabled = computed(() => ["oww", "mww_oww"].includes(detectorMode.value));
const nwwEnabled = computed(() => detectorMode.value === "nww" || detectorMode.value === "mww_nww");
const modelUrl = computed(() => (modelSource.value === "catalog" ? catalogModelUrl.value : modelSource.value === "custom_url" ? customModelUrl.value : "").trim());
const catalogModels = computed(() => {
  const options = new Map<string, JsonRow>();
  for (const field of [wakeFields.value.wake_word_catalog_url, wakeFields.value.oww_wake_word_catalog_url]) {
    for (const option of optionsFor(field)) {
      if (optionValue(option)) options.set(optionLabel(option), option);
    }
  }
  const selected = catalogModelUrl.value;
  if (selected && ![...options.values()].some((option) => optionValue(option) === selected)) {
    options.set("Current catalog model", { value: selected, label: "Current catalog model" });
  }
  return [...options.values()];
});
const checkedModel = computed(() => modelSource.value === "hey_tater" ? builtInModel : modelPreview.value?.url === modelUrl.value ? modelPreview.value.model : undefined);
const previewStatus = computed(() => modelPreview.value?.url === modelUrl.value ? modelPreview.value : null);
const detectorOptions = computed(() => optionsFor(wakeFields.value.wake_detector_mode).filter((option) => {
  if (!checkedModel.value) return false;
  const value = optionValue(option);
  return value === "mww" || (value.includes("oww") && checkedModel.value.oww) || (value.includes("nww") && checkedModel.value.nww_architectures.length > 0);
}));
const nwwArchitecture = computed(() => String(wakeValues.nww_architecture || "cnn"));
const owwBundleThreshold = computed(() => detectorMode.value === "mww_oww" ? wakeFields.value.oww_threshold_override?.confirmation_default : wakeFields.value.oww_threshold_override?.standalone_default);
const owwBundlePatience = computed(() => detectorMode.value === "mww_oww" ? wakeFields.value.oww_patience_override?.confirmation_default : wakeFields.value.oww_patience_override?.standalone_default);
const nwwBundleThreshold = computed(() => nwwArchitecture.value === "gru" ? wakeFields.value.nww_threshold_override?.gru_default : wakeFields.value.nww_threshold_override?.cnn_default);
const nwwBundlePatience = computed(() => nwwArchitecture.value === "gru" ? wakeFields.value.nww_patience_override?.gru_default : wakeFields.value.nww_patience_override?.cnn_default);
const verifierModeField = computed<JsonRow>(() => Object.values(verifierFields.value).find((field) => String(field.type || "") === "select") || {});
const verifierModeKey = computed(() => String(verifierModeField.value.key || "wake_verifier_mode"));
const verifierMode = computed(() => String(verifierValues[verifierModeKey.value] || "off"));
const verifierThresholdField = computed<JsonRow>(() => verifierFields.value.VOICE_WAKE_VERIFIER_THRESHOLD || {});
const verifierThresholdKey = computed(() => String(verifierThresholdField.value.key || "VOICE_WAKE_VERIFIER_THRESHOLD"));
const verifierThresholdDefault = computed(() => Number(verifierThresholdField.value.default ?? 0.85));
const verifierThreshold = computed(() => Number(verifierValues[verifierThresholdKey.value] ?? verifierThresholdDefault.value));
const verifierThresholdPercent = computed(() => Math.round(verifierThreshold.value * 100));
const roomVerifierRows = computed<JsonRow[]>(() => {
  const rows = verifierForm.value?.room_verifier;
  return Array.isArray(rows) ? rows : [];
});
const roomVerifierCountLabels = computed(() => {
  const modes = new Set(roomVerifierRows.value.map((row) => row.mode));
  if (modes.has("observe")) return modes.size === 1 ? ["Would accept", "Would reject"] : ["Passed", "Failed"];
  if (modes.has("enforce")) return ["Accepted", "Rejected"];
  return ["Passed", "Failed"];
});
const verifierTimingFields = computed<JsonRow[]>(() => ["wake_verifier_window_ms", "wake_verifier_timeout_ms"].map((key) => verifierFields.value[key]).filter(Boolean));
const verifierResults = computed<JsonRow>(() => Object.values(verifierFields.value).find((field) => String(field.type || "") === "table") || {});
const verifierSummary = computed(() => String(Object.values(verifierFields.value).find((field) => String(field.key || "").includes("summary"))?.value || "No checks recorded yet"));
const verifierStt = computed(() => String(Object.values(verifierFields.value).find((field) => String(field.key || "").includes("stt_engine"))?.value || stat("STT Backend") || "Unavailable"));
const connected = computed(() => stat("Connected") || "0");
const activeWakeLabel = computed(() => {
  if (wakeEngine.value !== "micro_wake_word") return optionLabel(optionsFor(wakeFields.value.wake_engine).find((option) => optionValue(option) === wakeEngine.value)) || "Wake disabled";
  return optionLabel(optionsFor(wakeFields.value.wake_detector_mode).find((option) => optionValue(option) === detectorMode.value)) || "MWW";
});
const pairingCode = computed(() => String(pairing.value?.display_code || pairing.value?.pairing_code || pairing.value?.code || "").trim());
const pairingState = computed(() => String(pairing.value?.state || pairing.value?.status || "waiting").trim().toLowerCase());
const pairingRemaining = computed(() => Math.max(0, Math.floor(Number(pairing.value?.expires_in_s || 0))));

const wakeEngineDetails: Record<string, { mark: string; short: string }> = {
  micro_wake_word: { mark: "MW", short: "Private, fast wake detection directly on each satellite." },
  button: { mark: "BTN", short: "Start listening only from the satellite's physical control." },
  server: { mark: "NET", short: "Stream audio to Tater and detect the wake phrase centrally." },
  off: { mark: "OFF", short: "Disable automatic wake detection on every satellite." },
};

const detectorModeLabels: Record<string, string> = {
  mww: "microWakeWord (MWW)",
  oww: "openWakeWord (OWW)",
  nww: "NanoWakeWord (NWW)",
  mww_oww: "MWW + OWW",
  mww_nww: "MWW + NWW",
};

const verifierDetails: Record<string, { label: string; mark: string; short: string }> = {
  off: { label: "Disabled", mark: "OFF", short: "Trust the on-device wake model without a second check." },
  observe: { label: "Observe", mark: "OBS", short: "Record STT decisions without blocking any wake." },
  enforce: { label: "Enabled", mark: "ON", short: "Reject clear transcript mismatches; fail open on errors." },
};

function allFields(form: JsonRow | null): JsonRow[] {
  return (form && Array.isArray(form.sections) ? form.sections : []).flatMap((section: JsonRow) => Array.isArray(section.fields) ? section.fields as JsonRow[] : []);
}

function fieldMap(form: JsonRow | null): Record<string, JsonRow> {
  return Object.fromEntries(allFields(form).map((field) => [String(field.key || ""), field]).filter(([key]) => key));
}

function optionsFor(field: JsonRow | undefined): JsonRow[] {
  return field && Array.isArray(field.options) ? field.options as JsonRow[] : [];
}

function optionValue(option: unknown): string {
  return option && typeof option === "object" ? String((option as JsonRow).value ?? (option as JsonRow).id ?? "") : String(option ?? "");
}

function optionLabel(option: unknown): string {
  return option && typeof option === "object" ? String((option as JsonRow).label ?? (option as JsonRow).name ?? optionValue(option)) : String(option ?? "");
}

function formatPairingTime(value: number): string {
  const total = Math.max(0, Math.floor(Number(value) || 0));
  return `${Math.floor(total / 60)}:${String(total % 60).padStart(2, "0")}`;
}

function stat(label: string): string {
  return String(headerStats.value.find((row) => String(row.label || "").toLowerCase() === label.toLowerCase())?.value ?? "");
}

function chooseWakeEngine(value: string) {
  update(wakeValues, "wake_engine", value);
  if (value === "micro_wake_word" && modelUrl.value) void checkModel();
}

function chooseModelSource(value: string) {
  modelSource.value = value;
  markDirty();
  if (value === "catalog" && !catalogModelUrl.value) catalogModelUrl.value = optionValue(catalogModels.value[0]);
  if (value === "hey_tater") alignDetectorMode(builtInModel);
  else if (modelUrl.value) void checkModel();
}

function chooseDetectorMode(value: string) {
  update(wakeValues, "wake_detector_mode", value);
  if (checkedModel.value) alignDetectorMode(checkedModel.value);
}

function alignDetectorMode(model: WakeModel) {
  if (!detectorOptions.value.some((option) => optionValue(option) === detectorMode.value)) {
    update(wakeValues, "wake_detector_mode", "mww");
  }
  const variants = model.nww_architectures;
  if (nwwEnabled.value && variants.length && !variants.includes(nwwArchitecture.value)) {
    update(wakeValues, "nww_architecture", variants[0]);
  }
}
function chooseVerifierMode(value: string) { update(verifierValues, verifierModeKey.value, value); }
function setVerifierThreshold(event: Event) { update(verifierValues, verifierThresholdKey.value, Number((event.target as HTMLInputElement).value)); }
function resetVerifierThreshold() { update(verifierValues, verifierThresholdKey.value, verifierThresholdDefault.value); }
function verifierTimingValue(field: JsonRow): number { return Number(verifierValues[String(field.key)] ?? field.default); }
function setVerifierTiming(field: JsonRow, event: Event) { update(verifierValues, String(field.key), Number((event.target as HTMLInputElement).value)); }
function resetVerifierTiming(field: JsonRow) { update(verifierValues, String(field.key), Number(field.default)); }

function hydrate(form: JsonRow | null, target: JsonRow) {
  Object.keys(target).forEach((key) => delete target[key]);
  const sections = form && Array.isArray(form.sections) ? form.sections : [];
  sections.forEach((section: JsonRow) => {
    (Array.isArray(section.fields) ? section.fields : []).forEach((field: JsonRow) => {
      const key = String(field.key || "").trim();
      const type = String(field.type || "").trim().toLowerCase();
      if (key && !["table", "readonly", "section", "led_preview"].includes(type) && !field.disabled && !field.read_only && !field.readonly) target[key] = field.value ?? field.default ?? "";
    });
  });
}

function applyPayload(result: JsonRow, preserveValues = false) {
  const body = result.payload && typeof result.payload === "object" ? result.payload as JsonRow : result;
  payload.value = body;
  const ui = body.ui && typeof body.ui === "object" ? body.ui as JsonRow : {};
  const forms = Array.isArray(ui.item_forms) ? ui.item_forms as JsonRow[] : [];
  wakeForm.value = forms.find((form) => String(form.group || "") === "wake_model_settings") || null;
  trainerSettingsForm.value = forms.find((form) => String(form.group || "") === "global_wake_trainer_settings") || null;
  verifierForm.value = forms.find((form) => String(form.group || "") === "wake_verifier") || null;
  trainer.value = forms.find((form) => String(form.group || "") === "wake_trainer_link") || null;
  if (!preserveValues) {
    hydrate(wakeForm.value, wakeValues);
    hydrate(trainerSettingsForm.value, trainerSettingsValues);
    hydrate(verifierForm.value, verifierValues);
    const prefix = detectorMode.value === "mww" ? "" : "oww_";
    modelSource.value = String(wakeValues[`${prefix}wake_word`] || "hey_tater");
    catalogModelUrl.value = modelSource.value === "catalog" ? String(wakeValues[`${prefix}wake_word_catalog_url`] || "") : "";
    customModelUrl.value = modelSource.value === "custom_url" ? String(wakeValues[`${prefix}wake_word_url`] || "") : "";
    savedModelUrl.value = modelUrl.value;
    if (wakeEngine.value === "micro_wake_word" && modelUrl.value && !previewStatus.value) void checkModel();
  }
}

async function refresh(silent = false) {
  const sequence = ++refreshSequence;
  if (!silent) loading.value = true;
  error.value = "";
  try {
    const result = await getJson<JsonRow>(`${props.runtimeEndpoint}?panel=satellites`);
    if (sequence === refreshSequence) applyPayload(result, localDirty.value);
  } catch (refreshError) {
    if (sequence === refreshSequence) {
      error.value = refreshError instanceof Error ? refreshError.message : "Wake Word settings could not be loaded.";
    }
  } finally {
    if (sequence === refreshSequence) loading.value = false;
  }
}

function update(target: JsonRow, key: string, value: unknown) {
  target[key] = value;
  markDirty();
}

function markDirty() {
  localDirty.value = true;
  error.value = "";
  emit("dirty");
}

async function action(actionName: string, body: JsonRow = {}): Promise<JsonRow> {
  return postJson<JsonRow>(props.actionEndpoint, { action: actionName, payload: body });
}

async function checkModel(force = false): Promise<WakeModel | null> {
  const url = modelUrl.value;
  if (!url) return null;
  if (!force && checkedModel.value) {
    alignDetectorMode(checkedModel.value);
    return checkedModel.value;
  }
  if (previewRequest?.url === url && previewRequest.promise) return previewRequest.promise;
  const request: NonNullable<typeof previewRequest> = { url };
  previewRequest = request;
  modelPreview.value = { url };
  request.promise = (async () => {
    try {
      const result = await action("voice_wake_model_preview", { url });
      const model = result.model as WakeModel;
      if (!model || !Array.isArray(model.nww_architectures)) throw new Error("The wake JSON could not be checked.");
      if (previewRequest === request && url === modelUrl.value) {
        modelPreview.value = { url, model };
        alignDetectorMode(model);
      }
      return model;
    } catch (previewError) {
      if (previewRequest === request && url === modelUrl.value) {
        modelPreview.value = { url, error: previewError instanceof Error ? previewError.message : "The wake JSON could not be checked." };
      }
      return null;
    } finally {
      if (previewRequest === request) {
        previewRequest = null;
        if (url !== modelUrl.value) modelPreview.value = null;
      }
    }
  })();
  return request.promise;
}

async function apply(): Promise<JsonRow> {
  if (busy.value) return { ok: false, error: "Wake Word settings are busy." };
  if (!wakeForm.value || !trainerSettingsForm.value || !verifierForm.value) return { ok: false, error: "Wake Word settings are still loading." };
  busy.value = "apply";
  refreshSequence += 1;
  error.value = "";
  try {
    const values = { ...wakeValues };
    if (wakeEngine.value === "micro_wake_word") {
      const url = modelUrl.value;
      if (modelSource.value !== "hey_tater") {
        if (!url) throw new Error("Choose a catalog model or enter a wake JSON URL.");
        if (!(await checkModel()) && url !== savedModelUrl.value) {
          throw new Error(previewStatus.value?.error || "The wake JSON could not be checked.");
        }
      }
      // Both detector paths use the same selection when switching modes.
      const source = url ? "custom_url" : "hey_tater";
      Object.assign(values, {
        wake_detector_mode: detectorMode.value,
        nww_architecture: nwwArchitecture.value,
        wake_word: source,
        wake_word_url: url,
        oww_wake_word: source,
        oww_wake_word_url: url,
      });
    }
    const wakeAction = String(wakeForm.value.save_action || "voice_global_satellite_settings_save");
    const trainerSettingsAction = String(trainerSettingsForm.value.save_action || "voice_global_satellite_settings_save");
    const verifierAction = String(verifierForm.value.save_action || "voice_wake_verifier_save");
    const first = await action(wakeAction, { id: wakeForm.value.id, profile: wakeForm.value.profile || "shared", defer_push: true, values });
    const second = await action(trainerSettingsAction, { id: trainerSettingsForm.value.id, values: { ...trainerSettingsValues } });
    const third = await action(verifierAction, { id: verifierForm.value.id, values: { ...verifierValues } });
    localDirty.value = false;
    await refresh(true);
    const message = String(third.message || second.message || first.message || "Wake Word settings applied to all connected satellites.");
    emit("notify", message, "success");
    return { ok: true, message };
  } catch (actionError) {
    error.value = actionError instanceof Error ? actionError.message : "Wake Word settings could not be applied.";
    emit("notify", error.value, "error");
    return { ok: false, error: error.value };
  } finally {
    busy.value = "";
  }
}

async function resetStats() {
  if (!window.confirm(String(verifierForm.value?.reset_confirm || "Reset wake-verification statistics?"))) return;
  busy.value = "reset";
  try {
    const result = await action(String(verifierForm.value?.reset_action || "voice_wake_verifier_stats_reset"));
    emit("notify", String(result.message || "Wake-verification statistics reset."), "success");
    await refresh(true);
  } catch (actionError) {
    error.value = actionError instanceof Error ? actionError.message : "Statistics could not be reset.";
  } finally {
    busy.value = "";
  }
}

async function startPairing() {
  if (!trainer.value) return;
  busy.value = "pair";
  error.value = "";
  stopPairingPoll();
  try {
    const result = await action(String(trainer.value.start_action || "voice_wake_trainer_link_pairing_start"));
    const pairingId = String(result.pairing_id || "").trim();
    const displayCode = String(result.display_code || result.pairing_code || result.code || "").trim();
    if (!pairingId || !displayCode) throw new Error("Tater did not create a pairing code.");
    pairing.value = { ...result, display_code: displayCode };
    schedulePairingPoll();
  } catch (actionError) {
    error.value = actionError instanceof Error ? actionError.message : "Trainer pairing could not start.";
  } finally {
    busy.value = "";
  }
}

async function checkPairing() {
  const pairingId = String(pairing.value?.pairing_id || "");
  if (!pairingId || !trainer.value) return;
  try {
    const result = await action(String(trainer.value.status_action || "voice_wake_trainer_link_pairing_status"), { values: { pairing_id: pairingId } });
    const previousPairing = pairing.value || {};
    pairing.value = {
      ...previousPairing,
      ...result,
      display_code: String(result.display_code || previousPairing.display_code || previousPairing.pairing_code || previousPairing.code || "").trim(),
    };
    if (result.wake_trainer_link && typeof result.wake_trainer_link === "object") trainer.value = result.wake_trainer_link as JsonRow;
    const state = String(result.state || result.status || "").trim().toLowerCase();
    if (Boolean(result.linked) || Boolean((result.wake_trainer_link as JsonRow | undefined)?.linked) || state === "linked") {
      stopPairingPoll();
      emit("notify", "Wake Word Trainer linked.", "success");
      await refresh(true);
    } else if (state === "expired" || Boolean(result.expired)) {
      stopPairingPoll();
    } else {
      schedulePairingPoll();
    }
  } catch (actionError) {
    stopPairingPoll();
    error.value = actionError instanceof Error ? actionError.message : "Trainer pairing status could not be checked.";
  }
}

function schedulePairingPoll() {
  stopPairingPoll();
  pairingTimer = window.setTimeout(checkPairing, 2000);
}

function stopPairingPoll() {
  if (pairingTimer !== null) window.clearTimeout(pairingTimer);
  pairingTimer = null;
}

async function unlinkTrainer() {
  if (!trainer.value || !window.confirm("Unlink this Wake Word Trainer?")) return;
  busy.value = "unlink";
  try {
    const result = await action(String(trainer.value.unlink_action || "voice_wake_trainer_link_unlink"));
    trainer.value = result.wake_trainer_link && typeof result.wake_trainer_link === "object" ? result.wake_trainer_link as JsonRow : trainer.value;
    pairing.value = null;
    emit("notify", "Wake Word Trainer unlinked.", "success");
  } catch (actionError) {
    error.value = actionError instanceof Error ? actionError.message : "Trainer could not be unlinked.";
  } finally {
    busy.value = "";
  }
}

onMounted(() => { void refresh(); });

useVoiceRuntimeUpdates(() => props.runtimeEndpoint, () => {
  if (!busy.value && !loading.value) void refresh(true);
}, 12000);

onBeforeUnmount(() => {
  refreshSequence += 1;
  stopPairingPoll();
});

defineExpose({ apply, refresh });
</script>

<template>
  <section class="tm-stack tm-wake-workspace">
    <div v-if="loading" class="tv-notice">Loading live Wake Word settings…</div>
    <div v-if="error" class="tv-notice error">{{ error }}</div>

    <article class="tm-form-card tm-model-area-hero tm-wake-hero">
      <div class="tm-model-area-hero-copy"><span class="tv-eyebrow">Wake pipeline</span><h3>One phrase. Every room.</h3><p>Manage the wake model and verification used by your satellites.</p></div>
      <div class="tm-model-area-status"><span><i class="ready" />{{ connected }} connected</span><span>{{ activeWakeLabel }}</span><span>{{ verifierDetails[verifierMode]?.label || "Disabled" }} STT verification</span></div>
    </article>

    <article v-if="verifierForm" class="tm-form-card tm-wake-verifier-card">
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

    <article v-if="wakeForm" class="tm-form-card tm-wake-engine-card">
      <header><div><h3>microWakeWord model</h3><p>Choose the wake phrase shared by your satellites.</p></div></header>
      <section v-if="wakeEngine === 'micro_wake_word'" class="tm-wake-picker">
        <label class="tm-field">
          <span class="tm-field-label">Model source</span>
          <select :value="modelSource" :disabled="Boolean(busy)" @change="chooseModelSource(($event.target as HTMLSelectElement).value)">
            <option value="hey_tater">Built-in Hey Tater</option>
            <option value="catalog" :disabled="!catalogModels.length">Wake Word Catalog</option>
            <option value="custom_url">Custom JSON URL</option>
          </select>
        </label>
        <label v-if="modelSource === 'catalog'" class="tm-field">
          <span class="tm-field-label">Catalog model</span>
          <select v-model="catalogModelUrl" :disabled="Boolean(busy)" @change="markDirty(); checkModel()">
            <option v-for="option in catalogModels" :key="optionValue(option)" :value="optionValue(option)">{{ optionLabel(option) }}</option>
          </select>
        </label>
        <div v-if="modelSource === 'custom_url'" class="tm-wake-picker-url">
          <label class="tm-field">
            <span class="tm-field-label">Wake model JSON URL</span>
            <input v-model="customModelUrl" type="url" placeholder="https://example.local/wake-word.wake-bundle.json" :disabled="Boolean(busy)" @input="markDirty" @keydown.enter.prevent="checkModel(true)" />
            <small>Use a Trainer wake bundle or an ESPHome microWakeWord JSON.</small>
          </label>
          <button class="tv-button" type="button" :disabled="Boolean(busy) || !modelUrl || Boolean(previewStatus && !previewStatus.error && !previewStatus.model)" @click="checkModel(true)">Check model</button>
        </div>
        <p v-if="previewStatus?.error" class="tv-notice error" role="status">{{ previewStatus.error }} <button v-if="modelSource === 'catalog'" class="tv-button" type="button" @click="checkModel()">Retry</button></p>
        <p v-else-if="previewStatus && !previewStatus.model" class="tm-wake-picker-help" role="status">Checking model…</p>
        <template v-if="checkedModel">
          <div class="tm-wake-picker-info" aria-label="Optional wake models">
            <strong>{{ checkedModel.name }}</strong>
            <div><span>Wake boundary model</span><b :class="{ included: checkedModel.boundary }">{{ checkedModel.boundary ? "Included" : "Not included" }}</b></div>
            <div><span>On-device verifier</span><b :class="{ included: checkedModel.verifier }">{{ checkedModel.verifier ? "Included" : "Not included" }}</b></div>
            <small>Optional models run on compatible satellites.</small>
          </div>
          <div class="tm-wake-picker-detectors">
            <label class="tm-field">
              <span class="tm-field-label">Wake detector</span>
              <select :value="detectorMode" :disabled="Boolean(busy)" @change="chooseDetectorMode(($event.target as HTMLSelectElement).value)">
                <option v-for="option in detectorOptions" :key="optionValue(option)" :value="optionValue(option)">{{ detectorModeLabels[optionValue(option)] || optionLabel(option) }}</option>
              </select>
              <small v-if="detectorOptions.length > 1">Satellites that only support microWakeWord use it automatically. Dual modes require both detectors to agree.</small>
            </label>
            <label v-if="nwwEnabled" class="tm-field">
              <span class="tm-field-label">NanoWakeWord architecture</span>
              <select :value="nwwArchitecture" :disabled="Boolean(busy)" @change="update(wakeValues, 'nww_architecture', ($event.target as HTMLSelectElement).value)">
                <option v-for="variant in checkedModel.nww_architectures" :key="variant" :value="variant">{{ variant.toUpperCase() }}</option>
              </select>
            </label>
          </div>
        </template>
      </section>
      <label class="tm-field tm-wake-picker-activation">
        <span class="tm-field-label">Wake engine</span>
        <select :value="wakeEngine" :disabled="Boolean(busy)" @change="chooseWakeEngine(($event.target as HTMLSelectElement).value)">
          <option v-for="option in optionsFor(wakeFields.wake_engine)" :key="optionValue(option)" :value="optionValue(option)">{{ optionLabel(option) }}</option>
        </select>
        <small v-if="wakeEngine !== 'micro_wake_word'">{{ wakeEngineDetails[wakeEngine]?.short }}</small>
      </label>
    </article>

    <article v-if="trainerSettingsForm" class="tm-form-card tm-wake-training-card">
      <header><div><h3>Send audio to trainer</h3><p>Satellites upload directly to the trainer URL. No link required.</p></div></header>
      <div class="tm-wake-feedback-grid">
        <label class="tm-wake-toggle-card"><span><strong>Good wakes</strong><small>Send confirmed wakes to improve recognition.</small></span><input v-model="trainerSettingsValues.capture_wake_audio" type="checkbox" :disabled="Boolean(busy)" @change="update(trainerSettingsValues, 'capture_wake_audio', trainerSettingsValues.capture_wake_audio)" /></label>
        <label class="tm-wake-toggle-card"><span><strong>Close misses</strong><small>Send near-wakes that can improve model tuning.</small></span><input v-model="trainerSettingsValues.capture_close_misses" type="checkbox" :disabled="Boolean(busy)" @change="update(trainerSettingsValues, 'capture_close_misses', trainerSettingsValues.capture_close_misses)" /></label>
      </div>
      <label class="tm-field tm-field-wide"><span class="tm-field-label">Trainer URL for audio</span><input v-model="trainerSettingsValues.trainer_app_url" type="url" :placeholder="String(trainerSettingsFields.trainer_app_url?.placeholder || 'http://trainer.local:8789')" :disabled="Boolean(busy)" @input="update(trainerSettingsValues, 'trainer_app_url', trainerSettingsValues.trainer_app_url)" /><small>The destination for the wake clips selected above.</small></label>
    </article>

    <article v-if="trainer" class="tm-form-card tm-wake-auto-training-card">
      <header><div><span class="tv-eyebrow">Optional · Auto-training</span><h3>Auto-training link</h3><p>Automatically apply newly trained wake models. Audio uploads do not need this link.</p></div><span class="tm-speech-status-chip">{{ trainer.status_label }}</span></header>
      <div v-if="trainer?.linked" class="tm-wake-trainer-linked"><div><i>✓</i><span><strong>{{ trainer.trainer_name }}</strong><small>Last model: {{ trainer.last_wake_word || "No model published yet" }} · {{ trainer.last_publish_at || "Waiting for first publish" }}</small></span></div><button class="tv-button danger" type="button" :disabled="Boolean(busy)" @click="unlinkTrainer">Unlink</button></div>
      <div v-else class="tm-wake-trainer-link"><div><i>↗</i><span><strong>Allow model updates from your trainer</strong><small>Use the trainer’s Auto tab and a short pairing code.</small></span></div><div class="tm-inline-actions"><button class="tv-button" type="button" :disabled="Boolean(busy)" @click="startPairing">{{ pairing ? "Restart pairing" : "Link for auto-training" }}</button><button v-if="pairing && pairingState === 'waiting'" class="tv-button" type="button" :disabled="Boolean(busy)" @click="checkPairing">Check link</button></div></div>
      <div v-if="pairing && !trainer?.linked" class="tm-pairing-box" :class="{ expired: pairingState === 'expired' }"><span>Pairing code</span><strong>{{ pairingState === "expired" ? "Expired" : pairingCode || "Creating…" }}</strong><small v-if="pairingState === 'waiting'">Expires in {{ formatPairingTime(pairingRemaining) }}</small><small v-else-if="pairingState === 'expired'">Restart pairing to create a new code.</small><a v-if="pairing.pairing_url || pairing.url" :href="String(pairing.pairing_url || pairing.url)" target="_blank" rel="noreferrer">Open trainer pairing</a></div>
    </article>

    <article v-if="wakeForm && wakeEngine === 'micro_wake_word'" class="tm-form-card tm-wake-tuning-card">
      <header><div><h3>Wake model overrides</h3><p>Each active engine starts with the values validated by its selected bundle. Enable an override only when you want to trade sensitivity, false wakes, or response time.</p></div><span class="tm-speech-status-chip">{{ activeWakeLabel }}</span></header>
      <div class="tm-wake-tuning-grid">
        <section v-if="mwwEnabled" class="tm-wake-tuning-model" :class="{ active: Boolean(wakeValues.mww_tuning_override_enabled) }">
          <header><i>MW</i><div><strong>microWakeWord</strong><small>Bundle: threshold {{ wakeFields.mww_threshold_override?.default }} · window {{ wakeFields.mww_sliding_window_override?.default }}</small></div></header>
          <label class="tm-wake-tuning-switch"><span><strong>Override bundle values</strong><small>Applies to the MWW half of built-in, catalog, and custom bundles.</small></span><input v-model="wakeValues.mww_tuning_override_enabled" type="checkbox" :disabled="Boolean(busy)" @change="update(wakeValues, 'mww_tuning_override_enabled', wakeValues.mww_tuning_override_enabled)" /></label>
          <div v-if="wakeValues.mww_tuning_override_enabled" class="tm-wake-tuning-inputs">
            <label><span>Threshold</span><input v-model.number="wakeValues.mww_threshold_override" type="number" :min="wakeFields.mww_threshold_override?.min ?? 0.01" :max="wakeFields.mww_threshold_override?.max ?? 0.99" :step="wakeFields.mww_threshold_override?.step ?? 0.01" :disabled="Boolean(busy)" @input="update(wakeValues, 'mww_threshold_override', wakeValues.mww_threshold_override)" /><small>Higher reduces false wakes.</small></label>
            <label><span>Sliding window</span><input v-model.number="wakeValues.mww_sliding_window_override" type="number" :min="wakeFields.mww_sliding_window_override?.min ?? 1" :max="wakeFields.mww_sliding_window_override?.max ?? 10" :step="1" :disabled="Boolean(busy)" @input="update(wakeValues, 'mww_sliding_window_override', wakeValues.mww_sliding_window_override)" /><small>Larger is more conservative.</small></label>
          </div>
        </section>

        <section v-if="openWakeWordEnabled" class="tm-wake-tuning-model" :class="{ active: Boolean(wakeValues.oww_tuning_override_enabled) }">
          <header><i>OW</i><div><strong>openWakeWord{{ detectorMode === 'mww_oww' ? ' confirmation' : '' }}</strong><small>Bundle: threshold {{ owwBundleThreshold }} · patience {{ owwBundlePatience }}</small></div></header>
          <label class="tm-wake-tuning-switch"><span><strong>Override bundle values</strong><small>Applies to the OWW model from any supported wake-bundle source.</small></span><input v-model="wakeValues.oww_tuning_override_enabled" type="checkbox" :disabled="Boolean(busy)" @change="update(wakeValues, 'oww_tuning_override_enabled', wakeValues.oww_tuning_override_enabled)" /></label>
          <div v-if="wakeValues.oww_tuning_override_enabled" class="tm-wake-tuning-inputs">
            <label><span>Threshold</span><input v-model.number="wakeValues.oww_threshold_override" type="number" :min="wakeFields.oww_threshold_override?.min ?? 0.01" :max="wakeFields.oww_threshold_override?.max ?? 1" :step="wakeFields.oww_threshold_override?.step ?? 0.01" :disabled="Boolean(busy)" @input="update(wakeValues, 'oww_threshold_override', wakeValues.oww_threshold_override)" /><small>Higher reduces false wakes.</small></label>
            <label><span>Patience</span><input v-model.number="wakeValues.oww_patience_override" type="number" :min="wakeFields.oww_patience_override?.min ?? 1" :max="wakeFields.oww_patience_override?.max ?? 20" :step="1" :disabled="Boolean(busy)" @input="update(wakeValues, 'oww_patience_override', wakeValues.oww_patience_override)" /><small>Consecutive 80 ms scores.</small></label>
          </div>
        </section>

        <section v-if="nwwEnabled" class="tm-wake-tuning-model" :class="{ active: Boolean(wakeValues.nww_tuning_override_enabled) }">
          <header><i>NW</i><div><strong>NanoWakeWord {{ nwwArchitecture.toUpperCase() }}</strong><small>Bundle: threshold {{ nwwBundleThreshold }} · patience {{ nwwBundlePatience }}</small></div></header>
          <label class="tm-wake-tuning-switch"><span><strong>Override bundle values</strong><small>Applies to the selected CNN or GRU model from any supported bundle source.</small></span><input v-model="wakeValues.nww_tuning_override_enabled" type="checkbox" :disabled="Boolean(busy)" @change="update(wakeValues, 'nww_tuning_override_enabled', wakeValues.nww_tuning_override_enabled)" /></label>
          <div v-if="wakeValues.nww_tuning_override_enabled" class="tm-wake-tuning-inputs">
            <label><span>Threshold</span><input v-model.number="wakeValues.nww_threshold_override" type="number" :min="wakeFields.nww_threshold_override?.min ?? 0.01" :max="wakeFields.nww_threshold_override?.max ?? 1" :step="wakeFields.nww_threshold_override?.step ?? 0.01" :disabled="Boolean(busy)" @input="update(wakeValues, 'nww_threshold_override', wakeValues.nww_threshold_override)" /><small>Higher reduces false wakes.</small></label>
            <label><span>Patience</span><input v-model.number="wakeValues.nww_patience_override" type="number" :min="wakeFields.nww_patience_override?.min ?? 1" :max="wakeFields.nww_patience_override?.max ?? 20" :step="1" :disabled="Boolean(busy)" @input="update(wakeValues, 'nww_patience_override', wakeValues.nww_patience_override)" /><small>Lower responds sooner but may false wake.</small></label>
          </div>
        </section>
      </div>
      <div class="tm-wake-model-note">Overrides follow the selected model source, so they work with the built-in word, Wake Bundle Catalog, and custom bundle URLs. Turning an override off immediately restores the bundle’s validated values.</div>
    </article>

    <article v-if="verifierForm" class="tm-form-card tm-wake-verifier-card">
      <header><div><h3>STT wake verification</h3><p>Use the selected Speech STT engine for a fast second opinion after an on-device wake.</p></div><span class="tm-speech-status-chip">{{ verifierStt }}</span></header>
      <div class="tm-choice-grid tm-wake-verifier-grid" role="group" aria-label="Wake verification mode">
        <button v-for="option in optionsFor(verifierModeField)" :key="optionValue(option)" type="button" :class="{ active: verifierMode === optionValue(option) }" :disabled="Boolean(busy)" @click="chooseVerifierMode(optionValue(option))"><i>{{ verifierDetails[optionValue(option)]?.mark }}</i><span><strong>{{ verifierDetails[optionValue(option)]?.label || optionLabel(option) }}</strong><small>{{ verifierDetails[optionValue(option)]?.short }}</small></span><b>✓</b></button>
      </div>
      <section class="tm-wake-verifier-threshold">
        <header><div><span>STT match threshold</span><strong>How closely must the transcript match?</strong></div><output>{{ verifierThresholdPercent }}%</output></header>
        <input type="range" :min="Number(verifierThresholdField.min ?? 0.5)" :max="Number(verifierThresholdField.max ?? 1)" :step="Number(verifierThresholdField.step ?? 0.01)" :value="verifierThreshold" :disabled="Boolean(busy)" aria-label="STT match threshold" @input="setVerifierThreshold" />
        <div class="tm-wake-verifier-scale"><span>50% · more tolerant</span><span>100% · exact match</span></div>
        <footer><small>{{ verifierThresholdField.description || "Higher is stricter; lower tolerates harmless STT substitutions. The on-device wake model remains the first check." }}</small><button class="tv-button" type="button" :disabled="Boolean(busy) || verifierThreshold === verifierThresholdDefault" @click="resetVerifierThreshold">Reset to {{ Math.round(verifierThresholdDefault * 100) }}%</button></footer>
      </section>
      <section v-for="field in verifierTimingFields" :key="String(field.key)" class="tm-wake-verifier-threshold tm-wake-verifier-timing">
        <header><div><span>{{ field.label }}</span><strong>{{ field.key === 'wake_verifier_window_ms' ? 'How much audio should STT check?' : 'How long should the satellite wait?' }}</strong></div><output>{{ verifierTimingValue(field) }} ms</output></header>
        <input type="range" :min="Number(field.min)" :max="Number(field.max)" :step="Number(field.step)" :value="verifierTimingValue(field)" :disabled="Boolean(busy)" :aria-label="String(field.label)" :aria-valuetext="`${verifierTimingValue(field)} ms`" @input="setVerifierTiming(field, $event)" />
        <div class="tm-wake-verifier-scale"><span>{{ field.min }} ms · {{ field.min_label }}</span><span>{{ field.max }} ms · {{ field.max_label }}</span></div>
        <footer><small>{{ field.description }}</small><button class="tv-button" type="button" :disabled="Boolean(busy) || verifierTimingValue(field) === Number(field.default)" @click="resetVerifierTiming(field)">Reset to {{ field.default }} ms</button></footer>
      </section>
      <div class="tm-wake-verifier-summary"><div><span>Current results</span><strong>{{ verifierSummary }}</strong></div><div><span>Configured STT</span><strong>{{ verifierStt }}</strong></div></div>

      <details v-if="Array.isArray(verifierResults.rows)" class="tm-wake-results" :open="Boolean(verifierResults.rows.length)"><summary><span><strong>Results by satellite</strong><small>{{ verifierResults.rows.length }} satellite{{ verifierResults.rows.length === 1 ? "" : "s" }} with verification data</small></span><b>⌄</b></summary><div class="tm-table-wrap"><table><thead><tr><th v-for="column in verifierResults.columns || []" :key="String(column.key)">{{ column.label || column.key }}</th></tr></thead><tbody><tr v-for="(row, rowIndex) in verifierResults.rows" :key="rowIndex"><td v-for="column in verifierResults.columns || []" :key="String(column.key)">{{ row[String(column.key)] ?? "—" }}</td></tr><tr v-if="!verifierResults.rows.length"><td :colspan="Math.max(1, (verifierResults.columns || []).length)">No verifier results yet. Observe mode is a good way to collect data safely.</td></tr></tbody></table></div></details>
      <div class="tm-inline-actions tm-secondary-row"><button class="tv-button danger" type="button" :disabled="Boolean(busy)" @click="resetStats">Reset Verification Stats</button></div>
    </article>
  </section>
</template>
