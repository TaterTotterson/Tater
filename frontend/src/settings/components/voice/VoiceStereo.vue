<script setup lang="ts">
import { computed, reactive, ref, watch } from "vue";
import type { JsonRow } from "../../types";
import FocusedWorkspace from "../FocusedWorkspace.vue";
import ModelFields from "../models/ModelFields.vue";
import { fieldsToValues, itemForms, voiceAction } from "./runtime";

const props = defineProps<{ payload: JsonRow; actionEndpoint: string }>();
const emit = defineEmits<{ refresh: []; notify: [message: string, tone?: string] }>();

const drafts = reactive<Record<string, JsonRow>>({});
const dirty = reactive<Record<string, boolean>>({});
const busy = ref("");
const error = ref("");
const openedPair = ref("");

const pairs = computed(() => itemForms(props.payload).filter((form) => ["stereo_pair", "stereo_pair_create"].includes(String(form.group || ""))));
const savedPairs = computed(() => pairs.value.filter((item) => String(item.group || "") === "stereo_pair"));
const readyPairs = computed(() => savedPairs.value.filter((item) => Boolean(item.connected)).length);
const createPair = computed(() => pairs.value.find(item => item.group === "stereo_pair_create"));
const activePair = computed(() => pairs.value.find(item => key(item) === openedPair.value));

function key(item: JsonRow) { return String(item.id || item.title || "pair"); }
function sections(item: JsonRow): JsonRow[] { return [{ label: item.group === "stereo_pair_create" ? "New pair" : "Pair configuration", fields: Array.isArray(item.fields) ? item.fields : [] }]; }

function hydrate() {
  const active = new Set<string>();
  pairs.value.forEach((item) => {
    const token = key(item);
    active.add(token);
    if (!dirty[token]) drafts[token] = fieldsToValues(Array.isArray(item.fields) ? item.fields : []);
  });
  Object.keys(drafts).forEach((token) => { if (!active.has(token)) { delete drafts[token]; delete dirty[token]; } });
}

function update(item: JsonRow, field: string, value: unknown) {
  const token = key(item);
  if (!drafts[token]) drafts[token] = {};
  drafts[token][field] = value;
  dirty[token] = true;
  error.value = "";
}

async function save(item: JsonRow) {
  const token = key(item);
  if (busy.value) return;
  busy.value = token;
  error.value = "";
  try {
    const selector = item.group === "stereo_pair_create" ? "" : String(item.id || "");
    const result = await voiceAction(props.actionEndpoint, String(item.save_action || "voice_stereo_pair_save"), { id: selector, selector, values: { ...(drafts[token] || {}) } });
    dirty[token] = false;
    if (!selector) openedPair.value = "";
    emit("notify", String(result.message || (selector ? "Stereo pair saved." : "Stereo pair created.")), "success");
    emit("refresh");
  } catch (saveError) {
    error.value = saveError instanceof Error ? saveError.message : "Stereo pair could not be saved.";
    emit("notify", error.value, "error");
  } finally { busy.value = ""; }
}

async function remove(item: JsonRow) {
  if (!item.remove_action || !window.confirm(String(item.remove_confirm || `Delete ${item.title || "this stereo pair"}?`))) return;
  const token = key(item);
  busy.value = token;
  try {
    const result = await voiceAction(props.actionEndpoint, String(item.remove_action), { id: item.id, selector: item.id });
    openedPair.value = "";
    emit("notify", String(result.message || "Stereo pair deleted."), "success");
    emit("refresh");
  } catch (removeError) {
    error.value = removeError instanceof Error ? removeError.message : "Stereo pair could not be deleted.";
    emit("notify", error.value, "error");
  } finally { busy.value = ""; }
}

watch(() => props.payload, hydrate, { deep: true, immediate: true });
defineExpose({ hasUnsavedChanges: () => Object.values(dirty).some(Boolean) });
</script>

<template>
  <section class="tm-stack tvoice-stereo">
    <div v-if="error" class="tv-notice error">{{ error }}</div>
    <header class="tvoice-bar"><div><h2>Stereo pairs</h2><p>{{ readyPairs }} of {{ savedPairs.length }} ready</p></div><button v-if="createPair" class="tv-button primary" type="button" @click="openedPair = key(createPair)">Add stereo pair</button></header>
    <div v-if="savedPairs.length" class="tvoice-list">
      <article v-for="item in savedPairs" :key="key(item)" class="tvoice-row tvoice-bar">
        <div><h3>{{ item.title || "Stereo pair" }}</h3><p>{{ item.detail || item.subtitle }}</p><small v-if="dirty[key(item)]" class="tm-unsaved-label">Unsaved changes</small></div>
        <div class="tm-inline-actions"><span class="tv-live-pill" :class="{ warning: !item.connected }"><i />{{ item.connected ? "Ready" : "Unavailable" }}</span><button class="tv-button" type="button" :aria-label="'Manage ' + item.title" @click="openedPair = key(item)">Manage</button></div>
      </article>
    </div>
    <div v-else class="tv-notice">{{ createPair ? "Add a pair to use two compatible satellites as left and right speakers." : "No stereo-pair configuration is available." }}</div>
    <FocusedWorkspace :open="Boolean(activePair)" :title="String(activePair?.title || 'Stereo pair')" :description="String(activePair?.detail || activePair?.subtitle || '')" back-label="Stereo pairs" @close="openedPair = ''">
      <div v-if="error" class="tv-notice error" role="alert">{{ error }}</div>
      <template v-if="activePair">
        <dl v-if="Array.isArray(activePair.summary_rows) && activePair.summary_rows.length" class="tm-detail-list tvoice-pair-summary"><template v-for="row in activePair.summary_rows" :key="String(row.label)"><dt>{{ row.label }}</dt><dd>{{ row.value || "—" }}</dd></template></dl>
        <ModelFields :sections="sections(activePair)" :values="drafts[key(activePair)] || {}" :disabled="Boolean(busy)" @change="(field, value) => activePair && update(activePair, field, value)" />
        <div class="tm-inline-actions tvoice-item-actions">
          <button class="tv-button primary" type="button" :disabled="Boolean(busy)" @click="save(activePair)">{{ busy === key(activePair) ? "Saving…" : activePair.save_label || "Save Pair" }}</button>
          <button v-if="activePair.remove_action" class="tv-button danger" type="button" :disabled="Boolean(busy)" @click="remove(activePair)">{{ activePair.remove_label || "Delete Pair" }}</button>
          <span v-if="dirty[key(activePair)]" class="tm-unsaved-label">Unsaved changes</span>
        </div>
      </template>
    </FocusedWorkspace>
  </section>
</template>
