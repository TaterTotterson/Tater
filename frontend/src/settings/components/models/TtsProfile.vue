<script setup lang="ts">
import ModelSelect from "./ModelSelect.vue";
import UiIcon from "../../../shared/UiIcon.vue";
import { computed, ref, watch } from "vue";
import { postJson, responseJson } from "../../../shared/api";
import type { JsonRow } from "../../types";

const props = defineProps<{
  scope: "direct" | "announcement";
  draft: JsonRow;
  ui: JsonRow;
  endpoints: {
    modelsWyomingVoices: string;
    modelsOpenAiVoices: string;
    modelsOpenAiModels: string;
    modelsCloneAudio: string;
  };
}>();
const emit = defineEmits<{ dirty: []; notify: [message: string, tone?: string] }>();

const busy = ref("");
const error = ref("");
const library = ref<JsonRow[]>([]);
const libraryError = ref("");
const loadingLibrary = ref(false);
const playingSample = ref("");
let knownSampleID: string | undefined;
const libraryEndpoint = computed(() => props.endpoints.modelsCloneAudio.replace(/\/clone-audio\/?$/, "/voice-samples"));
const discoveredVoices = ref<JsonRow[]>([]);
const discoveredModels = ref<JsonRow[]>([]);

const backendMeta: Record<string, { mark: string; short: string; kind: string }> = {
  same_as_direct: { mark: "↔", short: "Use the complete Reply Voice profile.", kind: "Shared" },
  wyoming: { mark: "WY", short: "Connect to a Wyoming voice service.", kind: "Network" },
  openai_compatible: { mark: "API", short: "Use an OpenAI-style speech endpoint.", kind: "API" },
  pocket_tts: { mark: "PT", short: "Lightweight CPU voice cloning from your shared sample.", kind: "Local clone" },
  qwen3_tts: { mark: "Q3", short: "Local multilingual speech and voice cloning.", kind: "Local clone" },
  omnivoice: { mark: "OM", short: "Local natural speech and voice cloning.", kind: "Local clone" },
};

const announcement = computed(() => props.scope === "announcement");
const keyPrefix = computed(() => announcement.value ? "speech_announcement_" : "speech_");
const backendKey = computed(() => `${keyPrefix.value}tts_backend`);
const modelKey = computed(() => `${keyPrefix.value}tts_model`);
const voiceKey = computed(() => `${keyPrefix.value}tts_voice`);
const backend = computed(() => String(props.draft[backendKey.value] || (announcement.value ? "same_as_direct" : "wyoming")));
const inheritsDirect = computed(() => announcement.value && ["same_as_direct", "direct"].includes(backend.value));
const effectiveBackend = computed(() => inheritsDirect.value ? String(props.draft.speech_tts_backend || "wyoming") : backend.value);
const modelOptions = computed<JsonRow[]>(() => {
  if (discoveredModels.value.length) return discoveredModels.value;
  const byBackend = props.ui.tts_model_options_by_backend && typeof props.ui.tts_model_options_by_backend === "object" ? props.ui.tts_model_options_by_backend as JsonRow : {};
  return Array.isArray(byBackend[effectiveBackend.value]) ? byBackend[effectiveBackend.value] : [];
});
const languageOptions = computed<JsonRow[]>(() => {
  const byBackend = props.ui.tts_language_options_by_backend && typeof props.ui.tts_language_options_by_backend === "object" ? props.ui.tts_language_options_by_backend as JsonRow : {};
  return Array.isArray(byBackend[effectiveBackend.value]) ? byBackend[effectiveBackend.value] : [];
});
const voiceOptions = computed<JsonRow[]>(() => {
  if (discoveredVoices.value.length) return discoveredVoices.value;
  const byModel = props.ui.tts_voice_options_by_model && typeof props.ui.tts_voice_options_by_model === "object" ? props.ui.tts_voice_options_by_model as JsonRow : {};
  return Array.isArray(byModel[String(props.draft[modelKey.value] || "")]) ? byModel[String(props.draft[modelKey.value] || "")] : [];
});
const backendOptions = computed<JsonRow[]>(() => Array.isArray(props.ui.tts_backend_options) ? props.ui.tts_backend_options : []);
const activeBackendMeta = computed(() => detailsFor(backend.value));
const directBackendLabel = computed(() => detailsFor(String(props.draft.speech_tts_backend || "wyoming")).label);
const canDiscover = computed(() => !inheritsDirect.value && ["wyoming", "openai_compatible"].includes(effectiveBackend.value));
const needsVoice = computed(() => voiceOptions.value.length > 0 || ["wyoming", "openai_compatible"].includes(effectiveBackend.value));
const cloneCapable = computed(() => ["pocket_tts", "qwen3_tts", "omnivoice"].includes(effectiveBackend.value));
const managed = computed(() => ["qwen3_tts", "omnivoice"].includes(effectiveBackend.value));
const showModelVoicePanel = computed(() => ["wyoming", "openai_compatible", "qwen3_tts"].includes(effectiveBackend.value));
const managedToken = computed(() => effectiveBackend.value === "qwen3_tts" ? "qwen_tts" : "omnivoice_tts");
const managedBase = computed(() => `${keyPrefix.value}${managedToken.value}`);
const cloneInfoKey = computed(() => `${keyPrefix.value}tts_clone_audio`);
const cloneAudioUrlKey = computed(() => `${keyPrefix.value}tts_clone_audio_url`);
const cloneTextKey = computed(() => `${keyPrefix.value}tts_clone_text`);
const languageKey = computed(() => `${managedBase.value}_language`);
const instructKey = computed(() => `${managedBase.value}_instruct`);
const cloneInfo = computed<JsonRow>(() => props.draft[cloneInfoKey.value] && typeof props.draft[cloneInfoKey.value] === "object" ? props.draft[cloneInfoKey.value] as JsonRow : {});

function key(suffix: string) { return `${keyPrefix.value}${suffix}`; }
function changed() { discoveredModels.value = []; discoveredVoices.value = []; error.value = ""; emit("dirty"); }
function optionValue(option: JsonRow) { return String(option.value ?? option.id ?? option.model ?? option.name ?? ""); }
function optionLabel(option: JsonRow) { return String(option.label ?? option.name ?? option.value ?? option.id ?? ""); }
function hasOption(options: JsonRow[], value: unknown) { return options.some((option) => optionValue(option) === String(value ?? "")); }
function detailsFor(value: string) {
  const token = String(value || "");
  const option = backendOptions.value.find((row) => optionValue(row) === token);
  const fallback = backendMeta[token] || { mark: token.slice(0, 2).toUpperCase(), short: "Speech synthesis provider.", kind: "Voice" };
  return { ...fallback, label: optionLabel(option || {}) || token || "Voice provider" };
}
function selectBackend(value: string) {
  if (backend.value === value) return;
  props.draft[backendKey.value] = value;
  if (["pocket_tts", "qwen3_tts", "omnivoice"].includes(value)) props.draft[voiceKey.value] = "";
  const byBackend = props.ui.tts_model_options_by_backend && typeof props.ui.tts_model_options_by_backend === "object" ? props.ui.tts_model_options_by_backend as JsonRow : {};
  const options = Array.isArray(byBackend[value]) ? byBackend[value] as JsonRow[] : [];
  if (options.length) props.draft[modelKey.value] = optionValue(options[0]);
  changed();
}

function readableSize(value: unknown) {
  const bytes = Number(value || 0);
  if (!Number.isFinite(bytes) || bytes <= 0) return "";
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(1)} MB`;
}

async function discover() {
  busy.value = "discover";
  error.value = "";
  try {
    let result: JsonRow = {};
    if (effectiveBackend.value === "wyoming") {
      result = await postJson<JsonRow>(props.endpoints.modelsWyomingVoices, { host: props.draft[key("wyoming_tts_host")], port: props.draft[key("wyoming_tts_port")], current_voice: props.draft[voiceKey.value] });
    } else if (effectiveBackend.value === "openai_compatible") {
      const body = { base_url: props.draft[key("openai_tts_base_url")], api_key: props.draft[key("openai_tts_api_key")] };
      const [models, voices] = await Promise.all([postJson<JsonRow>(props.endpoints.modelsOpenAiModels, body), postJson<JsonRow>(props.endpoints.modelsOpenAiVoices, body)]);
      result = voices;
      discoveredModels.value = normalizeOptions(models.models || models.options || []);
    }
    discoveredVoices.value = normalizeOptions(result.voices || result.options || []);
    emit("notify", `Loaded ${discoveredVoices.value.length} voice option(s).`, "success");
  } catch (discoverError) {
    error.value = discoverError instanceof Error ? discoverError.message : "Voice options could not be loaded.";
  } finally {
    busy.value = "";
  }
}

function normalizeOptions(value: unknown): JsonRow[] {
  return (Array.isArray(value) ? value : []).map((item) => typeof item === "object" && item ? item as JsonRow : { value: String(item), label: String(item) });
}

function libraryUrl(path = "") {
  return `${libraryEndpoint.value}${path}?scope=${props.scope}`;
}

function applyLibrary(result: JsonRow, syncActive = false) {
  if (!Array.isArray(result.samples)) return;
  library.value = result.samples;
  const id = String(library.value.find(sample => sample.active)?.id || "");
  if (syncActive && (knownSampleID === undefined
    ? Boolean(result.sample_ready) !== Boolean(cloneInfo.value.configured) || String(result.sample_name || "") !== String(cloneInfo.value.name || "")
    : knownSampleID !== id)) applyClone(result, false);
  knownSampleID = id;
}

function sampleDate(sample: JsonRow) {
  const seconds = Number(sample.created_at);
  return seconds > 0 ? new Date(seconds * 1000).toLocaleString() : "";
}

async function loadLibrary() {
  loadingLibrary.value = true;
  libraryError.value = "";
  try {
    const result = await responseJson<JsonRow>(await fetch(libraryUrl(), { credentials: "same-origin", cache: "no-store" }));
    applyLibrary(result, true);
  } catch (cause) {
    libraryError.value = cause instanceof Error ? cause.message : "Saved recordings could not be loaded.";
  } finally { loadingLibrary.value = false; }
}

watch(inheritsDirect, (inherits) => {
  if (!inherits) void loadLibrary();
  else playingSample.value = "";
}, { immediate: true });

function applyClone(result: JsonRow, dirty = true) {
  props.draft[cloneInfoKey.value] = result.audio || {};
  props.draft[cloneTextKey.value] = result.clone_text || "";
  const sampleUrl = String(result.url || "");
  props.draft[cloneAudioUrlKey.value] = sampleUrl ? `${sampleUrl}${sampleUrl.includes("?") ? "&" : "?"}v=${Date.now()}` : "";
  playingSample.value = "";
  if (dirty) emit("dirty");
}

async function activateSample(sample: JsonRow) {
  if (!window.confirm(`Use ${sample.name || 'this sample'} as Tater’s ${announcement.value ? 'announcement' : 'reply'} voice?`)) return;
  busy.value = "activate";
  error.value = "";
  try {
    const result = await postJson<JsonRow>(libraryUrl(`/${encodeURIComponent(String(sample.id))}/activate`), {});
    applyClone(result);
    applyLibrary(result);
    emit("notify", "Active voice sample updated.", "success");
  } catch (cause) {
    error.value = cause instanceof Error ? cause.message : "The voice sample could not be selected.";
  } finally { busy.value = ""; }
}

async function uploadClone(event: Event) {
  const input = event.target as HTMLInputElement;
  const file = input.files?.[0];
  if (!file || !cloneCapable.value) return;
  busy.value = "upload";
  error.value = "";
  try {
    const endpoint = `${props.endpoints.modelsCloneAudio}?scope=${props.scope}`;
    const result = await responseJson<JsonRow>(await fetch(endpoint, { method: "POST", credentials: "same-origin", headers: { Accept: "application/json", "X-Filename": file.name, "Content-Type": file.type || "application/octet-stream" }, body: file }));
    applyClone(result);
    if (Array.isArray(result.samples)) applyLibrary(result);
    else await loadLibrary();
    emit("notify", "Recording saved to the library.", "success");
  } catch (uploadError) {
    error.value = uploadError instanceof Error ? uploadError.message : "Reference audio could not be uploaded.";
  } finally {
    busy.value = "";
    input.value = "";
  }
}

async function removeSample(sample: JsonRow) {
  if (busy.value || loadingLibrary.value) return;
  if (!window.confirm(`Permanently delete “${sample.name || "this recording"}” from Tater? If it’s in use, you’ll need to select another recording to keep using that voice.`)) return;
  const id = String(sample.id);
  busy.value = "delete";
  libraryError.value = "";
  if (playingSample.value === id) playingSample.value = "";
  try {
    const result = await responseJson<JsonRow>(await fetch(libraryUrl(`/${encodeURIComponent(id)}`), {
      method: "DELETE", credentials: "same-origin", headers: { Accept: "application/json" },
    }));
    applyLibrary(result, true);
    emit("notify", "Recording deleted from Tater.", "success");
  } catch (deleteError) {
    libraryError.value = deleteError instanceof Error ? deleteError.message : "The recording could not be deleted.";
  } finally { busy.value = ""; }
}
</script>

<template>
  <section class="tm-stack tm-tts-profile">
    <article class="tm-form-card tm-tts-engine-card">
      <header><div><span class="tv-eyebrow">Voice engine</span><h3>{{ announcement ? "Choose the announcement voice" : "Choose Tater's reply voice" }}</h3><p>{{ announcement ? "Reuse the Reply Voice profile or select a dedicated engine for announcements." : "Select one engine. Only its matching model and connection settings appear." }}</p></div><span class="tm-speech-status-chip">{{ activeBackendMeta.label }}</span></header>
      <div v-if="error" class="tv-notice error">{{ error }}</div>
      <details class="tm-engine-chooser"><summary><span><strong>{{ activeBackendMeta.label }}</strong><small>{{ activeBackendMeta.short }}</small></span><span>Change engine</span></summary>
      <div class="tm-speech-provider-grid tm-tts-provider-grid" role="group" :aria-label="`${announcement ? 'Announcement' : 'Reply'} voice engine`">
        <button v-for="option in backendOptions" :key="optionValue(option)" type="button" :class="{ active: backend === optionValue(option) }" :aria-pressed="backend === optionValue(option)" @click="selectBackend(optionValue(option))"><i>{{ detailsFor(optionValue(option)).mark }}</i><span><strong>{{ optionLabel(option) }}</strong><small>{{ detailsFor(optionValue(option)).short }}</small></span><b aria-hidden="true">✓</b></button>
      </div>
      </details>
    </article>

    <article v-if="inheritsDirect" class="tm-form-card tm-speech-inherit-card">
      <i>↔</i><div><span class="tv-eyebrow">Linked profile</span><h3>Announcements use the complete Reply Voice setup</h3><p>Model, voice, connection, cloning, and tuning changes from Reply Voice are applied automatically.</p></div><span>{{ directBackendLabel }}</span>
    </article>

    <article v-else class="tm-form-card tm-tts-config-card">
      <header><div><span class="tv-eyebrow">{{ activeBackendMeta.kind }} setup</span><h3>{{ activeBackendMeta.label }}</h3><p>{{ activeBackendMeta.short }}</p></div><span class="tm-speech-status-chip">{{ draft[voiceKey] || draft[modelKey] || "Choose voice" }}</span></header>

      <section v-if="['wyoming', 'openai_compatible'].includes(effectiveBackend)" class="tm-speech-connection-panel">
        <div class="tm-speech-section-heading compact"><div><h3>Connection</h3><p>Tell Tater where this voice service is running.</p></div><span>{{ activeBackendMeta.kind }}</span></div>
        <div class="tm-field-grid">
          <template v-if="effectiveBackend === 'wyoming'">
            <label class="tm-field tm-field-wide"><span class="tm-field-label">Wyoming host</span><input v-model="draft[key('wyoming_tts_host')]" type="text" placeholder="127.0.0.1" @input="emit('dirty')" /><small>Hostname or IP address of the Wyoming TTS service.</small></label>
            <label class="tm-field"><span class="tm-field-label">Wyoming port</span><input v-model="draft[key('wyoming_tts_port')]" type="number" min="1" max="65535" placeholder="10200" @input="emit('dirty')" /></label>
          </template>
          <template v-else-if="effectiveBackend === 'openai_compatible'">
            <label class="tm-field tm-field-wide"><span class="tm-field-label">Base URL</span><input v-model="draft[key('openai_tts_base_url')]" type="text" placeholder="http://127.0.0.1:8000" @input="emit('dirty')" /><small>The root URL for an OpenAI-compatible audio API.</small></label>
            <label class="tm-field tm-field-wide"><span class="tm-field-label">API key</span><input v-model="draft[key('openai_tts_api_key')]" type="password" autocomplete="off" placeholder="Optional" @input="emit('dirty')" /></label>
          </template>
        </div>
        <div v-if="canDiscover" class="tm-speech-discovery"><div><i>⌕</i><span><strong>Find available voices</strong><small>Ask the connected service for its current models and voices.</small></span></div><button class="tv-button" type="button" :disabled="Boolean(busy)" @click="discover">{{ busy === 'discover' ? "Discovering…" : "Discover models & voices" }}</button></div>
      </section>

      <section v-if="showModelVoicePanel" class="tm-speech-voice-panel">
        <div class="tm-speech-section-heading compact"><div><h3>Model and voice</h3><p>Choose what generates the audio and how Tater should sound.</p></div><span>{{ modelOptions.length || voiceOptions.length ? "Available choices" : "Manual entry" }}</span></div>
        <div class="tm-field-grid">
          <div v-if="modelOptions.length" class="tm-field"><span class="tm-field-label">Model</span><ModelSelect label="Model"><select aria-label="Model" v-model="draft[modelKey]" @change="changed"><option value="">Choose a model</option><option v-if="draft[modelKey] && !hasOption(modelOptions, draft[modelKey])" :value="draft[modelKey]">Current: {{ draft[modelKey] }}</option><option v-for="option in modelOptions" :key="optionValue(option)" :value="optionValue(option)">{{ optionLabel(option) }}</option></select></ModelSelect></div>
          <label v-else-if="effectiveBackend !== 'wyoming'" class="tm-field"><span class="tm-field-label">Model</span><input v-model="draft[modelKey]" type="text" placeholder="Model id or alias" @input="emit('dirty')" /></label>
          <div v-if="needsVoice && voiceOptions.length" class="tm-field"><span class="tm-field-label">Voice</span><ModelSelect label="Voice" action-label="Change voice"><select aria-label="Voice" v-model="draft[voiceKey]" @change="emit('dirty')"><option value="">Choose a voice</option><option v-if="draft[voiceKey] && !hasOption(voiceOptions, draft[voiceKey])" :value="draft[voiceKey]">Current: {{ draft[voiceKey] }}</option><option v-for="option in voiceOptions" :key="optionValue(option)" :value="optionValue(option)">{{ optionLabel(option) }}</option></select></ModelSelect></div>
          <label v-else-if="needsVoice" class="tm-field"><span class="tm-field-label">Voice</span><input v-model="draft[voiceKey]" type="text" placeholder="Voice id or name" @input="emit('dirty')" /></label>
        </div>
      </section>

    </article>

    <article v-if="!inheritsDirect" class="tm-form-card tm-speech-clone-card">
      <header>
        <div><span class="tv-eyebrow">Shared personal voice</span><h3>Voice samples</h3><p>{{ cloneCapable ? "Use a short, clean recording as Tater’s voice reference. New uploads keep your previous clips." : "Saved recordings stay on Tater. Choose a voice-cloning engine to use one." }}</p></div>
        <span v-if="cloneCapable" class="tm-speech-status-chip" :class="{ ready: cloneInfo.configured }">{{ cloneInfo.configured ? "Sample in use" : "No active sample" }}</span>
      </header>

      <section class="tm-voice-library" aria-label="Saved voice recordings">
        <div class="tm-voice-library-heading">
          <div><h4>Saved recordings</h4><p v-if="library.length">Previews play up to 30 seconds.</p></div>
          <div class="tm-voice-library-tools">
            <label v-if="cloneCapable" class="tv-button tm-voice-add tm-voice-replace" :class="{ 'is-disabled': Boolean(busy) || loadingLibrary }">
              <input type="file" aria-label="Add recording" accept="audio/*" :disabled="Boolean(busy) || loadingLibrary" @change="uploadClone" />
              <UiIcon name="plus" />{{ busy === 'upload' ? "Uploading…" : "Add recording" }}
            </label>
            <button class="tm-voice-icon-button" type="button" title="Refresh recordings" aria-label="Refresh recordings" :disabled="Boolean(busy) || loadingLibrary" @click="loadLibrary"><UiIcon name="refresh" /></button>
          </div>
        </div>
        <p v-if="libraryError" class="tv-notice error" role="alert">{{ libraryError }}</p>
        <p v-if="loadingLibrary && !library.length" role="status">Loading saved recordings…</p>
        <p v-else-if="!library.length && !libraryError" class="tm-voice-library-empty">No recordings saved yet.</p>
        <ul v-if="library.length" class="tm-voice-recordings" aria-label="Recordings">
          <li v-for="sample in library" :key="sample.id" class="tm-voice-recording" :class="{ 'is-active': sample.active && cloneCapable }">
            <div class="tm-voice-recording-row">
              <button class="tm-voice-icon-button tm-voice-preview" type="button" :disabled="Boolean(busy)" :title="playingSample === sample.id ? 'Stop preview' : 'Play sample'" :aria-label="`${playingSample === sample.id ? 'Stop preview of' : 'Play'} ${sample.name}`" @click="playingSample = playingSample === sample.id ? '' : String(sample.id); libraryError = ''">
                <svg viewBox="0 0 20 20" aria-hidden="true" fill="currentColor"><path v-if="playingSample === sample.id" d="M5 5h10v10H5z" /><path v-else d="M7 4v12l9-6z" /></svg>
              </button>
              <div class="tm-voice-recording-title">
                <strong :title="sample.name">{{ sample.name }}</strong>
                <small>{{ [sampleDate(sample), readableSize(sample.size)].filter(Boolean).join(' · ') }}</small>
              </div>
              <div class="tm-voice-library-tools">
                <span v-if="sample.active && cloneCapable" class="tm-voice-current">In use</span>
                <button v-else-if="cloneCapable" class="tm-voice-use" type="button" :disabled="Boolean(busy) || loadingLibrary" :aria-label="`Use ${sample.name}`" @click="activateSample(sample)">Use</button>
                <button class="tm-voice-icon-button tm-voice-delete" type="button" title="Delete recording" :aria-label="`Delete ${sample.name}`" :disabled="Boolean(busy) || loadingLibrary" @click="removeSample(sample)">
                  <svg viewBox="0 0 20 20" aria-hidden="true" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" stroke-linejoin="round"><path d="M4 5.5h12M8 5.5V3.75h4V5.5m2.75 0-.65 10.7H5.9l-.65-10.7M8.3 8v5.75M11.7 8v5.75" /></svg>
                </button>
              </div>
            </div>
            <audio v-if="playingSample === sample.id" controls autoplay :src="libraryUrl(`/${encodeURIComponent(String(sample.id))}/preview`)" :aria-label="`Preview ${sample.name}`" @error="libraryError = 'Tater could not play this recording.'" @ended="playingSample = ''" />
          </li>
        </ul>
      </section>

      <div v-if="cloneCapable" class="tm-field-grid tm-voice-clone-tuning">
        <label v-if="managed" class="tm-field tm-field-wide"><span class="tm-field-label">Reference transcript</span><textarea v-model="draft[cloneTextKey]" placeholder="Enter exactly what is spoken in the reference recording." @input="emit('dirty')" /><small>Tater fills this automatically when STT is available. Correct it here if needed.</small></label>
        <label v-if="managed" class="tm-field"><span class="tm-field-label">Language</span><select v-model="draft[languageKey]" @change="emit('dirty')"><option v-if="draft[languageKey] && !hasOption(languageOptions, draft[languageKey])" :value="draft[languageKey]">Current: {{ draft[languageKey] }}</option><option v-for="option in languageOptions" :key="optionValue(option)" :value="optionValue(option)">{{ optionLabel(option) }}</option></select><small>{{ effectiveBackend === "omnivoice" ? "Auto works across OmniVoice's full language catalog. Open the list and type a language name to jump to it." : "Auto detects the language from the reply. Choose one explicitly only when detection needs help." }}</small></label>
        <label v-if="managed" class="tm-field"><span class="tm-field-label">Voice instruction</span><input v-model="draft[instructKey]" type="text" placeholder="Optional style or delivery guidance" @input="emit('dirty')" /></label>
        <label v-if="effectiveBackend === 'pocket_tts'" class="tm-field"><span class="tm-field-label">Output gain</span><input v-model="draft[key('pocket_tts_output_gain')]" type="number" step="0.05" min="0.1" max="4" @input="emit('dirty')" /><small>Adjust Pocket TTS volume without changing satellite volume.</small></label>
      </div>
    </article>
  </section>
</template>

<style scoped>
.tm-voice-library { display: grid; gap: .65rem; margin-block: .75rem; }
.tm-voice-library-heading { display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap; gap: .45rem 1rem; }
.tm-voice-library-heading h4, .tm-voice-library-heading p, .tm-voice-library > p { margin: 0; }
.tm-voice-library-heading p, .tm-voice-library-empty { color: var(--tv-muted); font-size: 12px; }
.tm-voice-library-tools { display: flex; align-items: center; gap: .35rem; white-space: nowrap; }
.tm-voice-add { min-height: 34px; padding: 4px 9px; gap: 4px; font-size: 12px; }
.tm-voice-add.is-disabled { opacity: .55; cursor: default; }
.tm-voice-add:focus-within { outline: 2px solid var(--tv-accent); outline-offset: 2px; }
.tm-voice-recordings { list-style: none; margin: 0; padding: 0; border: 1px solid var(--tv-border); border-radius: 10px; overflow: hidden; }
.tm-voice-recording { padding: 5px 7px; background: var(--tv-surface); }
.tm-voice-recording + .tm-voice-recording { border-top: 1px solid var(--tv-border); }
.tm-voice-recording.is-active { background: color-mix(in srgb, var(--tv-accent) 7%, var(--tv-surface)); }
.tm-voice-recording-row { display: grid; grid-template-columns: auto minmax(0, 1fr) auto; align-items: center; gap: .5rem; min-height: 40px; }
.tm-voice-recording-title { display: grid; gap: 2px; }
.tm-voice-recording-title strong, .tm-voice-recording-title small { overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.tm-voice-recording-title strong { color: var(--tv-text); font-size: 13px; }
.tm-voice-recording-title small { color: var(--tv-muted); font-size: 11px; }
.tm-voice-icon-button, .tm-voice-use { display: inline-grid; place-items: center; min-width: 34px; min-height: 34px; background: transparent; color: var(--tv-muted); border: 1px solid transparent; border-radius: 7px; cursor: pointer; font-size: 12px; }
.tm-voice-icon-button :deep(svg) { width: 17px; height: 17px; }
.tm-voice-icon-button:disabled, .tm-voice-use:disabled { opacity: .55; cursor: default; }
.tm-voice-icon-button:focus-visible, .tm-voice-use:focus-visible { outline: 2px solid var(--tv-accent); outline-offset: -2px; }
.tm-voice-icon-button:not(:disabled):hover, .tm-voice-use:not(:disabled):hover { background: var(--tv-surface-strong); border-color: var(--tv-border); color: var(--tv-text); }
.tm-voice-preview, .tm-voice-use { color: var(--tv-accent); }
.tm-voice-use { padding-inline: 7px; }
.tm-voice-delete:not(:disabled):hover { color: var(--danger, #f76b71); }
.tm-voice-current { padding: 3px 6px; border: 1px solid color-mix(in srgb, var(--tm-speech-good) 30%, var(--tv-border)); border-radius: 5px; color: var(--tm-speech-good); font-size: 11px; }
.tm-voice-recording audio { display: block; width: 100%; height: 36px; margin-block: 3px 5px; }
</style>
