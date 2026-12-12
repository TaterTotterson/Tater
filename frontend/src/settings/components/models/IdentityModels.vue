<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, reactive, ref } from "vue";
import { getJson, postJson } from "../../../shared/api";
import UiIcon from "../../../shared/UiIcon.vue";
import FocusedWorkspace from "../FocusedWorkspace.vue";
import PeopleSettingsRow from "../PeopleSettingsRow.vue";
import type { JsonRow, PeopleSettingsPayload } from "../../types";

const props = defineProps<{
  kind: "speakerid" | "emotionid";
  runtimeEndpoint: string;
  actionEndpoint: string;
  peopleActionEndpoint?: string;
  people?: PeopleSettingsPayload;
}>();

const emit = defineEmits<{
  notify: [message: string, tone?: string];
  dirty: [];
  subtab: [tab: "people" | "settings"];
  peopleChanged: [people: PeopleSettingsPayload];
}>();

const data = ref<JsonRow>({});
const values = reactive<JsonRow>({});
const speakerDrafts = reactive<Record<string, JsonRow>>({});
const createDraft = reactive<JsonRow>({ speaker_name: "" });
const loading = ref(false);
const busy = ref("");
const error = ref("");
const localDirty = ref(false);
const editingSpeaker = ref(false);
const speakerTab = ref<"people" | "settings">("people");
const addingSpeaker = ref(false);
const createPersonId = ref("");
const selectedSpeakerId = ref("");
const linkedPersonDraft = ref("");
let timer: number | null = null;

const isSpeaker = computed(() => props.kind === "speakerid");
const sections = computed<JsonRow[]>(() => Array.isArray(data.value.settings_sections) ? data.value.settings_sections : []);
const metrics = computed<JsonRow[]>(() => Array.isArray(data.value.summary_metrics) ? data.value.summary_metrics : []);
const speakers = computed<JsonRow[]>(() => Array.isArray(data.value.speakers) ? data.value.speakers : []);
const selectedSpeaker = computed(() => speakers.value.find((speaker) => String(speaker.speaker_id) === selectedSpeakerId.value) || null);
const knownPeople = computed<JsonRow[]>(() => Array.isArray(props.people?.people) ? props.people.people : []);
const pending = computed<JsonRow | null>(() => {
  const candidate = data.value.pending;
  if (!candidate || typeof candidate !== "object") return null;
  return String((candidate as JsonRow).speaker_id || "").trim() ? candidate as JsonRow : null;
});
const availability = computed<JsonRow>(() => data.value.availability && typeof data.value.availability === "object" ? data.value.availability as JsonRow : {});
const lastResult = computed<JsonRow>(() => data.value.last_result && typeof data.value.last_result === "object" ? data.value.last_result as JsonRow : {});
const lastFocus = computed<JsonRow>(() => data.value.speaker_focus_last_turn as JsonRow || {});
const focusStatus = computed(() => {
  const turn = lastFocus.value;
  if (turn.reason === "speaker_focus_unclear") return "Focused audio unclear · ended listening";
  if (turn.ended && turn.extracted) return "Focused audio and ended listening";
  if (turn.extracted) return "Focused audio used";
  if (turn.ended) return "Ended listening";
  const labels: Record<string, string> = {
    confirmed: "Voice confirmed",
    voice_unconfirmed: "Voice unconfirmed · regular listening",
    ambiguous_voice: "Multiple voices matched · regular listening",
    selection_timeout: "Speaker selection timed out · regular listening",
    needs_enrollment: "Speaker Focus sample needed",
    choose_speaker: "Choose a focus voice",
    audio_format: "Regular listening for this audio format",
    hub_speaker_id: "Speaker ID runs on the Hub",
    model_missing: "Speaker Focus model unavailable",
    turn_too_long: "Regular listening for this long turn",
    diagnostic_timeout: "Speaker Focus timed out",
    extractor_error: "Speaker Focus unavailable",
    transcription_fallback: "Regular transcription used",
  };
  return labels[String(turn.reason || "")] || "Waiting for a voice turn";
});
const focusTarget = "VOICE_SPEAKER_FOCUS_TARGET";
const runtimeFields = computed<Record<string, JsonRow>>(() => Object.fromEntries(sections.value.flatMap((section) => Array.isArray(section.fields) ? section.fields as JsonRow[] : []).map((field) => [String(field.key || ""), field]).filter(([key]) => key)));
const enabledKey = computed(() => isSpeaker.value ? "VOICE_SPEAKER_ID_ENABLED" : "VOICE_EMOTION_ID_ENABLED");
const enabled = computed(() => Boolean(values[enabledKey.value]));
const bestMatch = computed(() => Boolean(values.VOICE_SPEAKER_ID_BEST_MATCH));
const promptHints = computed(() => Boolean(values.VOICE_EMOTION_ID_PROMPT_HINT_ENABLED));
const scorePercent = computed(() => Math.max(0, Math.min(100, Math.round(Number(lastResult.value.score || 0) * 100))));
const heroMetrics = computed(() => {
  const wanted = isSpeaker.value ? ["Enrolled Speakers", "Last Speaker", "Last Score", "Model"] : ["Prompt Hint", "Last Tone", "Last Score", "Model"];
  return wanted.map((label) => metrics.value.find((metric) => String(metric.label || "") === label)).filter(Boolean) as JsonRow[];
});

function field(key: string): JsonRow { return runtimeFields.value[key] || {}; }
function fieldDisabled(key: string): boolean { return Boolean(busy.value || field(key).disabled || field(key).read_only || field(key).readonly); }
function setSetting(key: string, value: unknown) { updateSetting(key, value); }
function targetValue(event: Event): string { return (event.target as HTMLInputElement).value; }
function targetChecked(event: Event): boolean { return (event.target as HTMLInputElement).checked; }

function selectSpeakerTab(tab: "people" | "settings") {
  speakerTab.value = tab;
  emit("subtab", tab);
}

function linkedPerson(speaker: JsonRow): JsonRow | undefined {
  return (props.people?.identities || []).find((identity: JsonRow) =>
    identity.platform === "voice_core" && String(identity.external_id) === String(speaker.speaker_id) && identity.person_id);
}

function openSpeaker(speaker: JsonRow) {
  selectedSpeakerId.value = String(speaker.speaker_id || "");
  linkedPersonDraft.value = String(linkedPerson(speaker)?.person_id || "");
}

function hasSpeakerDrafts() {
  return Boolean(addingSpeaker.value && (String(createDraft.speaker_name || "").trim() || createPersonId.value) ||
    selectedSpeaker.value && (editingSpeaker.value || linkedPersonDraft.value !== String(linkedPerson(selectedSpeaker.value)?.person_id || "")));
}

function closeSpeakerWorkspace(navigation = false) {
  if (!navigation && (busy.value || (hasSpeakerDrafts() && !window.confirm("Discard changes to this voice profile?")))) return;
  addingSpeaker.value = false;
  createDraft.speaker_name = "";
  createPersonId.value = "";
  selectedSpeakerId.value = "";
  linkedPersonDraft.value = "";
  if (editingSpeaker.value) {
    editingSpeaker.value = false;
    hydrateSpeakers(true);
  }
}

async function saveSpeakerLink(speaker: JsonRow) {
  if (busy.value || !props.peopleActionEndpoint) return;
  const personId = linkedPersonDraft.value;
  const previous = String(linkedPerson(speaker)?.person_id || "");
  if (personId === previous) return;
  busy.value = "speaker-person-link";
  error.value = "";
  try {
    const result = await postJson<JsonRow>(props.peopleActionEndpoint, {
      action: personId ? "people_alias_attach" : "people_alias_detach",
      payload: {
        person_id: personId || previous,
        platform: "voice_core",
        external_id: String(speaker.speaker_id),
        label: String(speaker.name || ""),
        kind: "speaker_id",
      },
    });
    if (result.people) emit("peopleChanged", result.people as PeopleSettingsPayload);
    emit("notify", String(result.message || "Person link saved."), "success");
  } catch (reason) {
    error.value = reason instanceof Error ? reason.message : "Could not save the person link.";
    emit("notify", error.value, "error");
  } finally {
    busy.value = "";
  }
}

function hydrateSettings(force = false) {
  if (localDirty.value && !force) return;
  Object.keys(values).forEach((key) => delete values[key]);
  sections.value.forEach((section) => {
    (Array.isArray(section.fields) ? section.fields : []).forEach((field: JsonRow) => {
      const key = String(field.key || "").trim();
      const type = String(field.type || "").trim().toLowerCase();
      if (key && !["table", "readonly", "section", "led_preview"].includes(type) && !field.disabled && !field.read_only && !field.readonly) values[key] = field.value ?? field.default ?? (type === "checkbox" ? false : "");
    });
  });
}

function hydrateSpeakers(force = false) {
  if (editingSpeaker.value && !force) return;
  const active = new Set<string>();
  speakers.value.forEach((speaker) => {
    const id = String(speaker.speaker_id || "");
    if (!id) return;
    active.add(id);
    if (!speakerDrafts[id]) speakerDrafts[id] = {};
    (Array.isArray(speaker.fields) ? speaker.fields : []).forEach((field: JsonRow) => {
      speakerDrafts[id][String(field.key || "")] = field.value ?? "";
    });
  });
  Object.keys(speakerDrafts).forEach((id) => { if (!active.has(id)) delete speakerDrafts[id]; });
}

function applyRuntime(result: JsonRow, force = false) {
  const body = result.payload && typeof result.payload === "object" ? result.payload as JsonRow : result;
  const next = isSpeaker.value ? body.speaker_id : body.emotion_id;
  data.value = next && typeof next === "object" ? next as JsonRow : body;
  hydrateSettings(force);
  if (isSpeaker.value) hydrateSpeakers(force);
}

async function refresh(silent = false) {
  if (!silent) loading.value = true;
  error.value = "";
  try {
    applyRuntime(await getJson<JsonRow>(`${props.runtimeEndpoint}?panel=${props.kind}`), !silent);
  } catch (refreshError) {
    error.value = refreshError instanceof Error ? refreshError.message : "Identity runtime could not be loaded.";
  } finally {
    loading.value = false;
  }
}

function updateSetting(key: string, value: unknown) {
  values[key] = value;
  localDirty.value = true;
  emit("dirty");
}

async function runAction(action: string, payload: JsonRow = {}, success = "Settings updated."): Promise<JsonRow> {
  if (busy.value) throw new Error("Another identity action is already running.");
  busy.value = action;
  error.value = "";
  try {
    const result = await postJson<JsonRow>(props.actionEndpoint, { action, payload });
    const next = isSpeaker.value ? result.speaker_id : result.emotion_id;
    if (next && typeof next === "object") {
      data.value = next as JsonRow;
      const settingsSaved = action.endsWith("_settings_save");
      const speakerSaved = ["speaker_id_speaker_save", "speaker_id_speaker_create", "speaker_id_speaker_delete"].includes(action);
      if (settingsSaved) localDirty.value = false;
      if (speakerSaved) editingSpeaker.value = false;
      hydrateSettings(settingsSaved);
      if (isSpeaker.value) hydrateSpeakers(speakerSaved);
    }
    const message = String(result.message || success);
    emit("notify", message, "success");
    return result;
  } catch (actionError) {
    error.value = actionError instanceof Error ? actionError.message : "Identity action failed.";
    emit("notify", error.value, "error");
    throw actionError;
  } finally {
    busy.value = "";
  }
}

async function apply(): Promise<JsonRow> {
  try {
    const action = isSpeaker.value ? "speaker_id_settings_save" : "emotion_id_settings_save";
    return await runAction(action, { values: { ...values } }, `${isSpeaker.value ? "Speaker" : "Emotion"} ID settings saved.`);
  } catch {
    return { ok: false, error: error.value };
  }
}

async function createSpeaker() {
  const personId = createPersonId.value;
  const name = String(createDraft.speaker_name || knownPeople.value.find((person) => String(person.id) === personId)?.display_name || "").trim();
  if (!name) {
    error.value = "Enter a speaker name first.";
    return;
  }
  try {
    await runAction("speaker_id_speaker_create", { values: { speaker_name: name } }, "Speaker created.");
    addingSpeaker.value = false;
    createDraft.speaker_name = "";
    createPersonId.value = "";
    const speaker = speakers.value.find((item) => String(item.name) === name);
    if (speaker) {
      openSpeaker(speaker);
      if (personId) {
        linkedPersonDraft.value = personId;
        await saveSpeakerLink(speaker);
      }
    }
  } catch { /* surfaced above */ }
}

async function saveSpeaker(speaker: JsonRow) {
  const id = String(speaker.speaker_id || "");
  try {
    await runAction("speaker_id_speaker_save", { speaker_id: id, values: { ...(speakerDrafts[id] || {}) } }, "Speaker saved.");
  } catch { /* surfaced above */ }
}

function markSpeakerEditing() {
  editingSpeaker.value = true;
}

async function captureSpeaker(speaker: JsonRow) {
  const id = String(speaker.speaker_id || "");
  try {
    await runAction("speaker_id_enrollment_arm", { speaker_id: id, values: { preferred_selector: speakerDrafts[id]?.preferred_selector || "" } }, "The next voice turn will be captured.");
  } catch { /* surfaced above */ }
}

async function deleteSpeaker(speaker: JsonRow) {
  const name = String(speaker.name || "this speaker");
  if (!window.confirm(`Delete ${name} and all saved voice samples?`)) return;
  try {
    await runAction("speaker_id_speaker_delete", { speaker_id: String(speaker.speaker_id || "") }, "Speaker deleted.");
    closeSpeakerWorkspace(true);
  } catch { /* surfaced above */ }
}

async function cancelCapture() {
  try {
    await runAction("speaker_id_pending_cancel", {}, "Pending speaker capture canceled.");
  } catch { /* surfaced above */ }
}

onMounted(() => {
  if (isSpeaker.value) emit("subtab", speakerTab.value);
  void refresh();
  timer = window.setInterval(() => { if (!busy.value && document.visibilityState === "visible") void refresh(true); }, isSpeaker.value ? 4000 : 12000);
});

onBeforeUnmount(() => { if (timer !== null) window.clearInterval(timer); });

defineExpose({ apply, refresh, hasSpeakerDrafts });
</script>

<template>
  <section class="tpa-section tm-identity-workspace" :class="isSpeaker ? 'tm-identity-speaker' : 'tm-identity-emotion'">
    <div v-if="loading" class="tv-notice">Loading live {{ isSpeaker ? "Speaker" : "Emotion" }} ID settings…</div>
    <div v-if="error" class="tv-notice error">{{ error }}</div>

    <header v-if="!isSpeaker" class="tpa-heading">
      <div><h2>Voice tone</h2><p>Classify the tone of spoken requests.</p></div>
      <span class="tpa-status" :class="enabled ? 'good' : ''">{{ enabled ? 'Enabled' : 'Off' }}</span>
    </header>

    <article v-if="availability.detail || availability.error" class="tm-status-card" :class="{ error: availability.error || availability.available === false }">
      <strong>{{ availability.available === false ? "Runtime needs attention" : "Runtime ready" }}</strong>
      <span>{{ availability.detail || availability.error }}</span>
    </article>

    <nav v-if="isSpeaker" class="workspace-management-tabs tm-identity-tabs" aria-label="Voice profile sections">
      <button type="button" :aria-current="speakerTab === 'people' ? 'page' : undefined" @click="selectSpeakerTab('people')">Profiles</button>
      <button type="button" :aria-current="speakerTab === 'settings' ? 'page' : undefined" @click="selectSpeakerTab('settings')">Recognition settings</button>
    </nav>

    <article v-if="!isSpeaker || speakerTab === 'settings'" class="tm-form-card tm-identity-runtime-card tpa-detail">
      <header><div><h3>{{ isSpeaker ? "Speaker matching" : "Emotion classification" }}</h3><p>{{ isSpeaker ? "Choose how strict voice matching should be." : "Choose when tone context is useful and how confident the model must be." }}</p></div><span class="tm-speech-status-chip">{{ enabled ? "Active" : "Off" }}</span></header>

      <label class="tm-identity-master-toggle"><span><i>{{ isSpeaker ? "ID" : "♪" }}</i><span><strong>Enable {{ isSpeaker ? "Speaker" : "Emotion" }} ID</strong><small>{{ field(enabledKey).description }}</small></span></span><input type="checkbox" :checked="enabled" :disabled="fieldDisabled(enabledKey)" @change="setSetting(enabledKey, targetChecked($event))" /></label>

      <template v-if="enabled && isSpeaker">
        <section class="tm-identity-section">
          <div class="tm-speech-section-heading compact"><div><h3>Matching strategy</h3><p>Threshold mode is safer; Best Match is more aggressive with known households.</p></div><span>{{ bestMatch ? "Best match" : "Threshold" }}</span></div>
          <label class="tm-wake-toggle-card tm-identity-option-card"><span><strong>Best Match Mode</strong><small>{{ field('VOICE_SPEAKER_ID_BEST_MATCH').description }}</small></span><input type="checkbox" :checked="bestMatch" :disabled="fieldDisabled('VOICE_SPEAKER_ID_BEST_MATCH')" @change="setSetting('VOICE_SPEAKER_ID_BEST_MATCH', targetChecked($event))" /></label>
          <div v-if="!bestMatch" class="tm-field-grid">
            <label class="tm-field"><span class="tm-field-label">Match threshold</span><input type="number" :value="values.VOICE_SPEAKER_ID_MATCH_THRESHOLD" min="0" max="1" step="0.01" :disabled="fieldDisabled('VOICE_SPEAKER_ID_MATCH_THRESHOLD')" @input="setSetting('VOICE_SPEAKER_ID_MATCH_THRESHOLD', targetValue($event))" /><small>{{ field('VOICE_SPEAKER_ID_MATCH_THRESHOLD').description }}</small></label>
            <label class="tm-field"><span class="tm-field-label">Runner-up margin</span><input type="number" :value="values.VOICE_SPEAKER_ID_MATCH_MARGIN" min="0" max="1" step="0.01" :disabled="fieldDisabled('VOICE_SPEAKER_ID_MATCH_MARGIN')" @input="setSetting('VOICE_SPEAKER_ID_MATCH_MARGIN', targetValue($event))" /><small>{{ field('VOICE_SPEAKER_ID_MATCH_MARGIN').description }}</small></label>
          </div>
          <div v-else class="tm-identity-warning"><i>!</i><span><strong>Voice ID picks the closest speaker</strong><small>An unknown voice can be assigned to an enrolled speaker. Speaker Focus still requires a match score of at least {{ data.speaker_focus_best_match_minimum ?? "0.55" }}.</small></span></div>
        </section>
        <section class="tm-identity-section">
          <div class="tm-speech-section-heading compact">
            <div><h3>Speaker focus</h3><p>Use a saved voiceprint to listen for an enrolled speaker when other voices are already talking.</p></div>
            <span>Experimental</span>
          </div>
          <div v-if="!data.speaker_focus_model_installed" class="tv-notice">The local speaker focus test model is required.</div>
          <template v-else>
            <div v-if="!Number(data.speaker_focus_ready_profiles || 0)" class="tv-notice">Capture a fresh voice sample in Profiles to set up Speaker Focus.</div>
            <div class="tm-wake-feedback-grid">
              <label v-for="key in ['VOICE_SPEAKER_FOCUS_ENDPOINTING', 'VOICE_SPEAKER_FOCUS_EXTRACTION']" :key="key" class="tm-wake-toggle-card tm-identity-option-card">
                <span><strong>{{ field(key).label }}</strong><small>{{ field(key).description }}</small></span>
                <input type="checkbox" :checked="Boolean(values[key] ?? field(key).value)" :disabled="fieldDisabled(key)" @change="setSetting(key, targetChecked($event))" />
              </label>
            </div>
            <label v-if="Number(data.speaker_focus_ready_profiles || 0) > 0" class="tm-field">
              <span class="tm-field-label">Focus voice</span>
              <select :value="values[focusTarget] || ''" :disabled="fieldDisabled(focusTarget)" @change="setSetting(focusTarget, targetValue($event))">
                <option v-for="option in field(focusTarget).options || []" :key="String(option.value)" :value="option.value">{{ option.label }}</option>
              </select>
            </label>
            <div class="tv-notice" role="status">
              <strong>Last turn</strong> · {{ focusStatus }}
              <span v-if="lastFocus.satellite"> · {{ lastFocus.satellite }}</span>
              <span v-if="lastFocus.speaker_name"> · {{ lastFocus.speaker_name }}</span>
              <span v-if="lastFocus.speaker_name && lastFocus.selection_source === 'wake'"> · Matched from wake phrase</span>
              <span v-if="lastFocus.speaker_name && lastFocus.selection_source === 'wake_command'"> · Matched from wake phrase and command</span>
              <span v-if="lastFocus.speaker_name && lastFocus.selection_source === 'command'"> · Matched from command</span>
              <span v-if="lastFocus.speaker_name && lastFocus.selection_source === 'continued_chat'"> · Focus voice from previous turn</span>
              <span v-if="typeof lastFocus.wake_score === 'number'"> · Wake match {{ lastFocus.wake_score.toFixed(2) }}</span>
              <span v-if="typeof lastFocus.score === 'number'"> · Voice match {{ lastFocus.score.toFixed(2) }}</span>
              <span v-if="lastFocus.updated_at"> · {{ lastFocus.updated_at }}</span>
              <span v-if="lastFocus.ended && lastFocus.reason === 'transcription_fallback'"> · Regular transcription used</span>
            </div>
          </template>
        </section>
        <section class="tm-identity-section"><div class="tm-speech-section-heading compact"><div><h3>Voice length</h3><p>Skip clips that are too short for a reliable embedding.</p></div><span>Seconds</span></div><div class="tm-field-grid"><label class="tm-field"><span class="tm-field-label">Minimum for matching</span><input type="number" :value="values.VOICE_SPEAKER_ID_MIN_SPEECH_S" min="0.4" max="15" step="0.05" :disabled="fieldDisabled('VOICE_SPEAKER_ID_MIN_SPEECH_S')" @input="setSetting('VOICE_SPEAKER_ID_MIN_SPEECH_S', targetValue($event))" /><small>{{ field('VOICE_SPEAKER_ID_MIN_SPEECH_S').description }}</small></label><label class="tm-field"><span class="tm-field-label">Minimum for enrollment</span><input type="number" :value="values.VOICE_SPEAKER_ID_ENROLL_MIN_SPEECH_S" min="1" max="20" step="0.05" :disabled="fieldDisabled('VOICE_SPEAKER_ID_ENROLL_MIN_SPEECH_S')" @input="setSetting('VOICE_SPEAKER_ID_ENROLL_MIN_SPEECH_S', targetValue($event))" /><small>{{ field('VOICE_SPEAKER_ID_ENROLL_MIN_SPEECH_S').description }}</small></label></div></section>
      </template>

      <template v-else-if="enabled">
        <section class="tm-identity-section">
          <div class="tm-speech-section-heading compact"><div><h3>Prompt behavior</h3><p>Classification can run quietly or provide tone context to Hydra.</p></div><span>{{ promptHints ? "Prompt hints on" : "Classify only" }}</span></div>
          <div class="tm-wake-feedback-grid"><label class="tm-wake-toggle-card"><span><strong>Use tone in replies</strong><small>{{ field('VOICE_EMOTION_ID_PROMPT_HINT_ENABLED').description }}</small></span><input type="checkbox" :checked="promptHints" :disabled="fieldDisabled('VOICE_EMOTION_ID_PROMPT_HINT_ENABLED')" @change="setSetting('VOICE_EMOTION_ID_PROMPT_HINT_ENABLED', targetChecked($event))" /></label><label v-if="promptHints" class="tm-wake-toggle-card"><span><strong>Use Neutral Context</strong><small>{{ field('VOICE_EMOTION_ID_INCLUDE_NEUTRAL').description }}</small></span><input type="checkbox" :checked="Boolean(values.VOICE_EMOTION_ID_INCLUDE_NEUTRAL)" :disabled="fieldDisabled('VOICE_EMOTION_ID_INCLUDE_NEUTRAL')" @change="setSetting('VOICE_EMOTION_ID_INCLUDE_NEUTRAL', targetChecked($event))" /></label></div>
          <div class="tm-field-grid"><label v-if="promptHints" class="tm-field"><span class="tm-field-label">Prompt confidence threshold</span><input type="number" :value="values.VOICE_EMOTION_ID_CONFIDENCE_THRESHOLD" min="0" max="1" step="0.01" :disabled="fieldDisabled('VOICE_EMOTION_ID_CONFIDENCE_THRESHOLD')" @input="setSetting('VOICE_EMOTION_ID_CONFIDENCE_THRESHOLD', targetValue($event))" /><small>{{ field('VOICE_EMOTION_ID_CONFIDENCE_THRESHOLD').description }}</small></label><label class="tm-field"><span class="tm-field-label">Minimum speech length</span><input type="number" :value="values.VOICE_EMOTION_ID_MIN_SPEECH_S" min="0.4" max="15" step="0.05" :disabled="fieldDisabled('VOICE_EMOTION_ID_MIN_SPEECH_S')" @input="setSetting('VOICE_EMOTION_ID_MIN_SPEECH_S', targetValue($event))" /><small>{{ field('VOICE_EMOTION_ID_MIN_SPEECH_S').description }}</small></label></div>
        </section>
      </template>

      <div v-else class="tm-media-route-summary"><i>OFF</i><span><strong>Runtime disabled</strong><small>Turn it on to reveal its matching and tuning controls.</small></span></div>
    </article>

    <template v-if="isSpeaker && speakerTab === 'people'">
      <article v-if="pending" class="tm-status-card live tm-identity-capture-live">
        <div><i class="tm-identity-pulse" /><span><strong>Listening for {{ pending.speaker_name || "speaker" }}</strong><small>Start a voice turn from {{ pending.selector_label || "a satellite" }} and speak a clear sentence in a quiet room.</small></span></div>
        <button class="tv-button" type="button" :disabled="Boolean(busy)" @click="cancelCapture">Cancel capture</button>
      </article>

      <header class="tpa-heading">
        <div><h2>Enrolled voices</h2><p>Capture samples or manage a person’s voice profile.</p></div>
        <button class="tv-button primary" type="button" :disabled="Boolean(busy || loading)" @click="addingSpeaker = true"><UiIcon name="plus" />Add speaker</button>
      </header>
      <div v-if="speakers.length" class="tpa-list">
        <PeopleSettingsRow v-for="speaker in speakers" :key="String(speaker.speaker_id)" :title="speaker.name || 'Speaker'" icon="mic"
          :description="`${speaker.sample_count || 0} voice sample${Number(speaker.sample_count || 0) === 1 ? '' : 's'} · ${linkedPerson(speaker)?.person_name || 'No linked person'}`">
          <template #actions>
            <span class="tpa-status" :class="Number(speaker.sample_count || 0) > 0 ? 'good' : 'pending'">{{ Number(speaker.sample_count || 0) > 0 ? 'Enrolled' : 'Needs a sample' }}</span>
            <button class="tv-button" type="button" :aria-label="`Manage voice profile for ${speaker.name || 'speaker'}`" @click="openSpeaker(speaker)">Manage profile</button>
          </template>
        </PeopleSettingsRow>
      </div>
      <p v-else class="tv-empty">No speakers enrolled yet. Add a profile, then capture a voice sample.</p>
    </template>

    <article v-if="!isSpeaker" class="tpa-box tpa-form tpa-detail tm-emotion-result-card">
      <header class="tpa-heading">
        <div><h2>Latest voice tone</h2><p>Other and unknown results add no tone hint.</p></div>
        <span class="tpa-status">{{ lastResult.updated_at || 'Waiting' }}</span>
      </header>
      <dl class="tpa-facts">
        <div><dt>Detected tone</dt><dd>{{ lastResult.emotion || 'No result yet' }}</dd></div>
        <div><dt>Confidence</dt><dd>{{ lastResult.emotion ? `${scorePercent}%` : '—' }}</dd></div>
        <div><dt>Model</dt><dd>Emotion2vec+</dd></div>
      </dl>
      <p class="tpa-muted">{{ lastResult.prompt_hint || 'No prompt hint was added for the latest turn.' }}</p>
    </article>

    <FocusedWorkspace :open="Boolean(addingSpeaker || selectedSpeaker)" :title="addingSpeaker ? 'Add a speaker' : String(selectedSpeaker?.name || 'Voice profile')"
      :description="addingSpeaker ? 'Create a voice profile, then capture a clear sentence from a satellite.' : 'Speaker ID'" back-label="Back to voice profiles" @close="closeSpeakerWorkspace">
      <div class="tpa-section tpa-detail">
        <div v-if="error" class="tv-notice error" role="alert">{{ error }}</div>
        <article v-if="pending" class="tm-status-card live tm-identity-capture-live">
          <div><i class="tm-identity-pulse" /><span><strong>Listening for {{ pending.speaker_name || 'speaker' }}</strong><small>Start a voice turn from {{ pending.selector_label || 'a satellite' }} and speak a clear sentence in a quiet room.</small></span></div>
          <button class="tv-button" type="button" :disabled="Boolean(busy)" @click="cancelCapture">Cancel capture</button>
        </article>
        <section v-if="addingSpeaker" class="tpa-box tpa-form">
          <h2>Voice profile</h2>
          <form class="tpa-form" @submit.prevent="createSpeaker">
            <label v-if="peopleActionEndpoint && knownPeople.length">Linked person (optional)
              <select v-model="createPersonId"><option value="">No linked person</option><option v-for="person in knownPeople" :key="person.id" :value="String(person.id)">{{ person.display_name }}</option></select>
            </label>
            <label>Speaker name<input v-model="createDraft.speaker_name" type="text" :required="!createPersonId" :placeholder="createPersonId ? 'Defaults to the person’s name' : 'Name'" /></label>
            <div class="tpa-actions tpa-detail-actions"><button class="tv-button primary" type="submit" :disabled="Boolean(busy)">Add speaker</button></div>
          </form>
        </section>

        <template v-else-if="selectedSpeaker && speakerDrafts[selectedSpeakerId]">
          <section class="tpa-box tpa-form">
            <h2>Voice profile</h2>
            <form class="tpa-form" @submit.prevent="saveSpeaker(selectedSpeaker)">
              <label>Speaker name<input v-model="speakerDrafts[selectedSpeakerId].speaker_name" type="text" @input="markSpeakerEditing" /></label>
              <label>Capture from satellite<select v-model="speakerDrafts[selectedSpeakerId].preferred_selector" @change="markSpeakerEditing">
                <option v-for="option in data.selector_options || []" :key="String(option.value)" :value="option.value">{{ option.label }}</option>
              </select><small class="tpa-muted">Used for the next voice sample. Leave on Any satellite to capture from whichever device hears the speaker.</small></label>
              <div class="tpa-actions tpa-detail-actions">
                <button class="tv-button" type="submit" :disabled="Boolean(busy)">Save profile</button>
                <button class="tv-button danger" type="button" :disabled="Boolean(busy)" @click="deleteSpeaker(selectedSpeaker)">Remove profile</button>
              </div>
            </form>
          </section>
          <section v-if="peopleActionEndpoint && knownPeople.length" class="tpa-box tpa-form">
            <h2>Linked person</h2>
            <form class="tpa-form" @submit.prevent="saveSpeakerLink(selectedSpeaker)">
              <label>Person<select v-model="linkedPersonDraft"><option value="">No linked person</option><option v-for="person in knownPeople" :key="person.id" :value="String(person.id)">{{ person.display_name }}</option></select></label>
              <div class="tpa-actions tpa-detail-actions"><button class="tv-button" type="submit" :disabled="Boolean(busy) || linkedPersonDraft === String(linkedPerson(selectedSpeaker)?.person_id || '')">Save person link</button></div>
            </form>
          </section>
          <section class="tpa-box tpa-form">
            <h2>Capture a voice sample</h2>
            <p class="tpa-muted">Speak one clear sentence near the selected satellite.</p>
            <dl class="tpa-facts">
              <div><dt>Saved samples</dt><dd>{{ selectedSpeaker.sample_count || 0 }}</dd></div>
              <div><dt>Updated</dt><dd>{{ selectedSpeaker.updated_at || '—' }}</dd></div>
            </dl>
            <p v-if="data.speaker_focus_model_installed" class="tpa-muted">{{ selectedSpeaker.focus_voiceprint_ready ? 'Speaker Focus voiceprint saved.' : 'Capture a fresh sample to use this voice with Speaker Focus.' }}</p>
            <div class="tpa-actions tpa-detail-actions"><button class="tv-button primary" type="button" :disabled="Boolean(busy)" @click="captureSpeaker(selectedSpeaker)">Capture voice sample</button></div>
          </section>
        </template>
      </div>
    </FocusedWorkspace>

    <details v-if="heroMetrics.length" class="tpa-box tpa-detail">
      <summary class="tpa-muted">Recognition details</summary>
      <dl class="tpa-facts"><div v-for="metric in heroMetrics" :key="String(metric.label)"><dt>{{ metric.label }}</dt><dd>{{ metric.value }}</dd></div></dl>
    </details>
  </section>
</template>
