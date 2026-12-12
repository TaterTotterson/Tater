<script setup lang="ts">
import { computed } from "vue";
import type { JsonRow } from "../../types";

const props = withDefaults(defineProps<{
  settings: JsonRow;
  status: JsonRow;
  busy?: boolean;
}>(), {
  busy: false,
});

const emit = defineEmits<{ dirty: []; openGallery: [] }>();

const enabled = computed(() => Boolean(props.settings.enabled));
const modelSwitch = computed<JsonRow>(() => props.status.model_switch && typeof props.status.model_switch === "object" ? props.status.model_switch as JsonRow : {});
const switchState = computed(() => String(modelSwitch.value.state || ""));
const rebuilding = computed(() => ["queued", "embedding", "rebuilding"].includes(switchState.value));
const progress = computed(() => Math.max(0, Math.min(100, Number(modelSwitch.value.progress || props.status.progress || 0))));
const stateLabel = computed(() => {
  const state = String(props.status.state || (enabled.value ? "idle" : "disabled"));
  if (rebuilding.value) return "Rebuilding face embeddings";
  if (state === "loading") return "Loading model";
  if (state === "error") return "Runtime error";
  return state === "disabled" ? "Disabled" : "Ready";
});
const accelerator = computed(() => String(props.status.accelerator || props.status.accelerator_target || "CPU"));
const knownFaces = computed(() => props.status.identity_count ?? props.status.face_count ?? "—");

function toggleEnabled(event: Event) {
  props.settings.enabled = (event.target as HTMLInputElement).checked;
  emit("dirty");
}
</script>

<template>
  <section class="tpa-section tm-face-workspace">
    <header class="tpa-heading">
      <div><h2>Face recognition</h2><p>Recognize saved people locally from Awareness camera captures.</p></div>
      <button class="tv-button" type="button" :disabled="busy" @click="emit('openGallery')">Open face gallery</button>
    </header>

    <article class="tpa-box tpa-form tpa-detail">
      <h2>Recognition settings</h2>
      <label class="tm-identity-master-toggle tm-face-master-toggle">
        <span><span><strong>Enable Face ID</strong><small>Recognize faces from Awareness camera bursts.</small></span></span>
        <input type="checkbox" :checked="enabled" :disabled="busy" @change="toggleEnabled" />
      </label>
    </article>
    <article class="tpa-box tpa-form tpa-detail">
      <h2>Model status</h2>
      <dl class="tpa-facts">
        <div><dt>Recognition</dt><dd>{{ stateLabel }}</dd></div>
        <div><dt>Model</dt><dd>YuNet + SFace</dd></div>
        <div><dt>Processing</dt><dd>{{ accelerator }}</dd></div>
        <div><dt>Saved profiles</dt><dd>{{ knownFaces }}</dd></div>
      </dl>
      <p class="tpa-muted">Face images and embeddings stay in Tater data.</p>
    </article>

    <article v-if="rebuilding" class="tm-form-card tm-face-rebuild-card">
      <header><div><span class="tv-eyebrow">Background task</span><h3>Rebuilding face embeddings</h3><p>Tater is updating saved face references to SFace. Recognition resumes automatically when this finishes.</p></div><strong>{{ Math.round(progress) }}%</strong></header>
      <div class="tm-face-progress"><i :style="{ width: `${progress}%` }" /></div>
    </article>

    <article v-if="['partial', 'error'].includes(switchState)" class="tm-status-card error"><div><strong>Some saved faces need attention</strong><span>{{ modelSwitch.message || modelSwitch.error }}</span></div></article>

    <article v-if="status.message || status.error" class="tm-status-card" :class="{ error: status.error }"><div><strong>{{ status.error ? "Face ID needs attention" : stateLabel }}</strong><span>{{ status.error || status.message }}</span></div></article>
  </section>
</template>
