<script setup lang="ts">
import { computed, reactive, ref, watch } from "vue";
import type { JsonRow } from "../../types";
import FocusedWorkspace from "../FocusedWorkspace.vue";
import ModelFields from "../models/ModelFields.vue";
import { filterFormSections, formSections, itemForms, sectionsToValues, voiceAction, wakeSoundKeys } from "./runtime";

const props = defineProps<{ payload: JsonRow; actionEndpoint: string }>();
const emit = defineEmits<{ refresh: []; notify: [message: string, tone?: string] }>();

const sharedValues = reactive<JsonRow>({});
const pipelineValues = reactive<JsonRow>({});
const dirty = ref(false);
const busy = ref("");
const error = ref("");
const notice = ref("");
const sectionIndex = ref<number | null>(null);

const sharedForm = computed(() => itemForms(props.payload, "global_satellite_settings")[0] || null);
const pipelineForm = computed(() => itemForms(props.payload, "settings")[0] || null);
const sharedSections = computed<JsonRow[]>(() => filterFormSections(sharedForm.value, field => field.key !== "ble_continuous_scan" && !wakeSoundKeys.includes(field.key))
  .map((section): JsonRow => ({ ...section, label: section.label === "Wake Sound & Conversation" ? "Conversation" : section.label })));
const pipelineSections = computed(() => formSections(pipelineForm.value));
const sections = computed(() => [
  ...sharedSections.value.map(section => ({ section, values: sharedValues })),
  ...pipelineSections.value.map(section => ({ section, values: pipelineValues })),
]);
const activeSection = computed(() => sectionIndex.value === null ? undefined : sections.value[sectionIndex.value]);

function replace(target: JsonRow, values: JsonRow) {
  Object.keys(target).forEach((key) => delete target[key]);
  Object.assign(target, values);
}

function hydrate(force = false) {
  if (dirty.value && !force) return;
  replace(sharedValues, sectionsToValues(sharedSections.value));
  replace(pipelineValues, sectionsToValues(formSections(pipelineForm.value)));
}

function update(target: JsonRow, key: string, value: unknown) {
  target[key] = value;
  dirty.value = true;
  error.value = "";
  notice.value = "";
}

async function save() {
  if (busy.value) return;
  busy.value = "save";
  error.value = "";
  notice.value = "";
  try {
    const messages: string[] = [];
    if (sharedForm.value && sharedSections.value.length) {
      const result = await voiceAction(props.actionEndpoint, String(sharedForm.value.save_action || "voice_global_satellite_settings_save"), { id: sharedForm.value.id, values: { ...sharedValues } });
      if (result.message) messages.push(String(result.message));
    }
    if (pipelineForm.value) {
      const result = await voiceAction(props.actionEndpoint, String(pipelineForm.value.save_action || "voice_settings_save"), { id: pipelineForm.value.id, values: { ...pipelineValues } });
      if (result.message) messages.push(String(result.message));
    }
    dirty.value = false;
    notice.value = messages.join(" ") || "Voice settings saved and applied.";
    emit("notify", notice.value, "success");
    emit("refresh");
  } catch (saveError) {
    error.value = saveError instanceof Error ? saveError.message : "Voice settings could not be saved.";
    emit("notify", error.value, "error");
  } finally { busy.value = ""; }
}

async function resetDefaults() {
  if (!pipelineForm.value || !window.confirm(String(pipelineForm.value.reset_confirm || "Restore native voice settings to defaults?"))) return;
  busy.value = "reset";
  error.value = "";
  try {
    const result = await voiceAction(props.actionEndpoint, String(pipelineForm.value.reset_action || "voice_settings_reset_defaults"));
    dirty.value = false;
    emit("notify", String(result.message || "Voice settings restored to defaults."), "success");
    emit("refresh");
  } catch (resetError) {
    error.value = resetError instanceof Error ? resetError.message : "Voice defaults could not be restored.";
    emit("notify", error.value, "error");
  } finally { busy.value = ""; }
}

watch(() => props.payload, () => hydrate(false), { deep: true, immediate: true });
defineExpose({ hasUnsavedChanges: () => dirty.value });
</script>

<template>
  <section class="tm-stack tvoice-platform">
    <div v-if="error" class="tv-notice error">{{ error }}</div>
    <div v-if="notice" class="tv-notice">{{ notice }}</div>

    <header class="tvoice-bar"><div><h2>Shared device settings</h2><p>Defaults for all satellites and settings for Tater’s voice pipeline.</p></div></header>
    <div v-if="sections.length" class="tvoice-list">
      <section v-for="({ section }, index) in sections" :key="index" class="tvoice-row tvoice-bar">
        <div><h3>{{ section.label || "Voice settings" }}</h3><p v-if="section.description">{{ section.description }}</p></div>
        <button class="tv-button" type="button" :aria-label="'Configure ' + section.label" @click="sectionIndex = index">Configure</button>
      </section>
    </div>
    <div v-else class="tv-notice">Satellite runtime settings are unavailable.</div>

    <footer v-if="sharedForm || pipelineForm" class="tset-save-bar tvoice-save-bar">
      <div><strong>{{ dirty ? "Unsaved satellite changes" : "Satellite settings are synchronized" }}</strong><span>Saves runtime tuning and immediately applies shared behavior to connected satellites.</span></div>
      <div class="tm-inline-actions">
        <button v-if="pipelineForm?.reset_action" class="tv-button danger" type="button" :disabled="Boolean(busy)" @click="resetDefaults">Restore defaults</button>
        <button class="tv-button primary" type="button" :disabled="Boolean(busy)" @click="save">{{ busy === "save" ? "Applying…" : "Save & Apply Satellite Settings" }}</button>
      </div>
    </footer>
    <FocusedWorkspace :open="Boolean(activeSection)" :title="String(activeSection?.section.label || 'Voice settings')" back-label="Shared device settings" @close="sectionIndex = null">
      <div v-if="error" class="tv-notice error" role="alert">{{ error }}</div>
      <ModelFields v-if="activeSection" :sections="[{ ...activeSection.section, label: '' }]" :values="activeSection.values" :disabled="Boolean(busy)" @change="(key, value) => activeSection && update(activeSection.values, key, value)" />
      <template #footer><span>{{ dirty ? "Unsaved changes" : "Satellite settings are synchronized" }}</span><button class="tv-button primary" type="button" :disabled="Boolean(busy) || !dirty" @click="save">{{ busy ? "Applying…" : "Save shared settings" }}</button></template>
    </FocusedWorkspace>
  </section>
</template>
