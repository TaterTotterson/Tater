<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, onMounted, ref } from "vue";
import KeepLoaded from "./KeepLoaded.vue";
import ToolOverlapNotice from "../../../shared/ToolOverlapNotice.vue";
import { getJson, postJson } from "../../../shared/api";

type Mode = "generate" | "edit";
type Panel = Mode | "gallery";
type Model = {
  id: string; name: string; description: string; license_url: string; modes: Mode[];
  phase: string; downloaded_bytes: number; total_bytes: number; error: string;
  keep_loaded?: boolean; residency?: "on_demand" | "loading" | "loaded" | "error"; residency_error?: string;
  width?: number; height?: number; fps?: number; audio?: boolean;
};
type VideoJob = { id: string; model: string; phase: string; step: number; steps: number; error: string };
type Status = { conflicting_verbas?: Partial<Record<Mode, string[]>>; supported: boolean; backend: string; selected: Partial<Record<Mode, string>>; defaults: Partial<Record<Mode, string>>; models: Model[]; job?: VideoJob | null };
type GalleryItem = { id: string; title: string; filename: string; model: string; mode: Mode | "animate"; width: number; height: number; created_at: string; duration_seconds?: number; audio?: boolean };
type GalleryPage = { items: GalleryItem[]; more: boolean };

const props = defineProps<{ endpoint: string; video?: boolean }>();
const kind = props.video ? "video" : "image";
const panels: Array<{ id: Panel; label: string }> = [
  { id: "generate", label: "Generate" }, { id: "gallery", label: "Gallery" },
];
if (!props.video) panels.splice(1, 0, { id: "edit", label: "Edit" });
const panel = ref<Panel>("generate");
const status = ref<Status | null>(null);
const error = ref("");
const saving = ref(false);
const gallery = ref<GalleryPage | null>(null);
const galleryOffset = ref(0);
const galleryBusy = ref(false);
const galleryError = ref("");
const preview = ref<GalleryItem | null>(null);
const dialog = ref<HTMLDialogElement | null>(null);
const confirmDelete = ref(false);
const deleting = ref(false);
const mode = computed<Mode>(() => panel.value === "edit" ? "edit" : "generate");
const selected = computed(() => status.value?.selected[mode.value] || "");
const models = computed(() => status.value?.models.filter((model) => model.modes.includes(mode.value)) || []);
const job = computed(() => status.value?.job);
const rendering = computed(() => !!job.value && !["complete", "cancelled", "error"].includes(job.value.phase));
const jobLabels: Record<string, string> = {
  loading: "Loading model", rendering: "Rendering video", decoding: "Creating frames",
  exporting: "Exporting MP4", saving: "Saving video", cancelling: "Cancelling…",
  complete: "Video saved", cancelled: "Render cancelled", error: "Video generation failed",
};
const galleryEndpoint = computed(() => `${props.endpoint}/gallery`);
const dateFormat = new Intl.DateTimeFormat(undefined, { dateStyle: "medium" });
const pageSize = 20;
let revision = 0;
let timer: number | undefined;
let refreshing = false;

function formatSize(bytes: number) {
  return bytes >= 1e9 ? `${(bytes / 1e9).toFixed(1)} GB` : `${Math.round(bytes / 1e6)} MB`;
}

function active(model: Model) {
  return Object.values(status.value?.selected || {}).includes(model.id);
}

function phaseLabel(model: Model) {
  if (!active(model)) return model.phase === "ready" ? "Downloaded" : "Available";
  if (model.phase === "ready") {
    if (model.residency === "loaded") return "Loaded in memory";
    if (model.residency === "loading") return "Loading into memory…";
    return "Ready on demand";
  }
  return ({ queued: "Waiting to download", preparing: `Preparing ${kind} engine`, downloading: "Downloading", verifying: "Verifying download", error: "Needs attention" } as Record<string, string>)[model.phase] || "Preparing";
}

async function refreshStatus() {
  if (saving.value || refreshing) return;
  refreshing = true;
  const current = ++revision;
  try {
    const next = await getJson<Status>(props.endpoint);
    if (current !== revision) return;
    const finished = next.job?.phase === "complete" && (job.value?.id !== next.job.id || job.value?.phase !== "complete");
    status.value = next;
    if (finished && panel.value === "gallery" && !galleryOffset.value) void loadGallery(0);
  } catch (cause) {
    if (current === revision && !status.value) error.value = cause instanceof Error ? cause.message : "Settings are unavailable.";
  } finally {
    refreshing = false;
  }
}

async function updateStatus(url: string, payload = {}) {
  ++revision;
  saving.value = true;
  error.value = "";
  try {
    status.value = await postJson<Status>(url, payload);
  } catch (cause) {
    error.value = cause instanceof Error ? cause.message : "Could not update settings.";
  } finally {
    saving.value = false;
  }
}

function selectModel(modelId: string | null) {
  return updateStatus(props.endpoint, { mode: mode.value, model_id: modelId });
}

async function loadGallery(offset = galleryOffset.value) {
  if (galleryBusy.value || deleting.value) return;
  galleryBusy.value = true;
  galleryError.value = "";
  try {
    const page = await getJson<GalleryPage>(`${galleryEndpoint.value}?offset=${offset}&limit=${pageSize}`);
    gallery.value = page;
    galleryOffset.value = offset;
  } catch (cause) {
    galleryError.value = cause instanceof Error ? cause.message : "Could not load the gallery.";
  } finally {
    galleryBusy.value = false;
  }
}

function setPanel(next: Panel) {
  panel.value = next;
  if (next === "gallery") void loadGallery();
}

function mediaUrl(item: GalleryItem) {
  return `${galleryEndpoint.value}/${item.id}/${kind}`;
}

async function openPreview(item: GalleryItem) {
  preview.value = item;
  confirmDelete.value = false;
  await nextTick();
  if (!dialog.value?.open) dialog.value?.showModal();
}

async function removePreview() {
  if (!preview.value || deleting.value) return;
  const id = preview.value.id;
  deleting.value = true;
  galleryError.value = "";
  try {
    await postJson(`${galleryEndpoint.value}/${id}/delete`);
    dialog.value?.close();
    if (gallery.value) gallery.value.items = gallery.value.items.filter((item) => item.id !== id);
  } catch (cause) {
    galleryError.value = cause instanceof Error ? cause.message : `Could not delete the ${kind}.`;
    return;
  } finally {
    deleting.value = false;
  }
  const offset = gallery.value?.items.length ? galleryOffset.value : Math.max(0, galleryOffset.value - pageSize);
  await loadGallery(offset);
}

onMounted(() => {
  void refreshStatus();
  timer = window.setInterval(() => void refreshStatus(), 2000);
});
onBeforeUnmount(() => {
  ++revision;
  if (timer !== undefined) window.clearInterval(timer);
});
</script>

<template>
  <section class="tm-stack" :aria-label="video ? 'Video generation' : 'Images'">
    <nav :aria-label="video ? 'Video settings' : 'Image settings'" class="image-tabs">
      <button v-for="item in panels" :key="item.id" type="button" class="tv-button"
        :class="{ primary: panel === item.id }" :aria-current="panel === item.id ? 'page' : undefined" @click="setPanel(item.id)">{{ item.label }}</button>
    </nav>

    <div v-if="error" class="tv-notice error" role="alert">{{ error }}</div>
    <article v-if="job" class="tm-form-card video-job">
      <header class="image-mode-summary">
        <div role="status">
          <h3>{{ jobLabels[job.phase] }}</h3>
          <p>{{ job.model }}<template v-if="job.phase === 'rendering'"> · {{ job.step }} of {{ job.steps }} steps complete</template></p>
        </div>
        <button v-if="rendering && !['saving', 'cancelling'].includes(job.phase)" type="button" class="tv-button"
          :disabled="saving" @click="updateStatus(`${endpoint}/jobs/${job.id}/cancel`)">Cancel render</button>
        <button v-if="job.phase === 'complete' && panel !== 'gallery'" type="button" class="tv-button primary"
          @click="galleryOffset = 0; setPanel('gallery')">Open gallery</button>
      </header>
      <progress v-if="job.phase === 'rendering'" :value="job.step" :max="job.steps" aria-label="Video render progress" />
      <progress v-else-if="rendering" :aria-label="jobLabels[job.phase]" />
      <div v-if="job.error" class="tv-notice error" role="alert">{{ job.error }}</div>
    </article>

    <template v-if="panel !== 'gallery'">
      <div v-if="status && !status.supported" class="tv-notice">
        <template v-if="video && status.backend">FFmpeg is required to save your video as an MP4. Check the Tater installation.</template>
        <template v-else>The local {{ kind }} engine supports Apple silicon on macOS 26 or later and x86-64 Linux with glibc 2.38 or later.</template>
      </div>
      <article class="tm-form-card image-mode-summary">
        <header v-if="video">
          <h3>Create short videos</h3>
          <p>Choose a model, then ask Tater to create a scene or animate a photo.</p>
          <p>Clips last 2–5 seconds and appear in your gallery. Tater renders one image or video at a time.</p>
        </header>
        <header v-else>
          <h3>{{ mode === 'generate' ? 'Create images' : 'Edit images' }}</h3>
          <p>{{ mode === 'generate' ? 'Choose the model Tater uses to create images from a description.' : 'Choose the model Tater uses to change a photo or an image from chat.' }}</p>
        </header>
        <span v-if="status?.backend" class="image-engine">{{ status.backend }}</span>
      </article>
      <ToolOverlapNotice :verbas="status?.conflicting_verbas?.[mode]" :model-enabled="Boolean(selected)" />
      <p v-if="!status && !error" role="status">Loading models…</p>
      <div v-if="models.length" class="image-model-grid">
        <article v-for="model in models" :key="model.id" class="tm-form-card image-model-card" :class="{ selected: selected === model.id }">
          <header>
            <div class="image-card-heading">
              <h3>{{ model.name }}</h3>
              <span v-if="selected === model.id" class="image-label">Selected</span>
              <span v-else-if="status?.defaults[mode] === model.id" class="image-label">Suggested</span>
            </div>
            <p>{{ model.description }}</p>
            <div v-if="video" class="image-meta video-specs">
              <span class="image-label">{{ model.audio ? 'With sound' : 'Silent' }}</span>
              <span>{{ model.width }} × {{ model.height }} · {{ model.fps }} fps</span>
            </div>
          </header>
          <div class="image-meta">
            <span>{{ formatSize(model.total_bytes) }} of model files</span>
            <a :href="model.license_url" target="_blank" rel="noopener noreferrer">Model details</a>
          </div>
          <div class="image-state" role="status">
            <strong>{{ phaseLabel(model) }}</strong>
            <span v-if="active(model) && model.phase === 'downloading'">{{ Math.floor(100 * model.downloaded_bytes / model.total_bytes) }}% · {{ formatSize(model.downloaded_bytes) }} / {{ formatSize(model.total_bytes) }}</span>
          </div>
          <progress v-if="active(model) && model.phase === 'downloading'" :value="model.downloaded_bytes" :max="model.total_bytes" :aria-label="`${model.name} download progress`" />
          <progress v-else-if="active(model) && (['queued', 'preparing', 'verifying'].includes(model.phase) || model.residency === 'loading')" :aria-label="`Preparing ${model.name}`" />
          <div v-if="active(model) && model.error" class="tv-notice error">{{ model.error }}</div>
          <KeepLoaded v-if="selected === model.id" :checked="model.keep_loaded" :disabled="saving || rendering || !status?.supported"
            @change="updateStatus(endpoint, { mode, model_id: model.id, keep_loaded: $event })">
            <template v-if="model.modes.length > 1">Shared by Generate and Edit.</template>
          </KeepLoaded>
          <div v-if="selected === model.id && model.residency_error" role="status" class="tv-notice">{{ model.residency_error }}</div>
          <div class="tm-inline-actions image-model-actions">
            <button v-if="selected !== model.id" type="button" class="tv-button primary" :disabled="saving || rendering || !status?.supported" @click="selectModel(model.id)">{{ video && model.phase !== 'ready' ? 'Enable and download' : 'Use this model' }}</button>
            <button v-if="selected === model.id && model.phase === 'error'" type="button" class="tv-button primary" :disabled="saving" @click="selectModel(model.id)">Retry</button>
            <button v-if="selected === model.id" type="button" class="tv-button" :disabled="saving || rendering" @click="selectModel(null)">Disable</button>
          </div>
        </article>
      </div>
    </template>

    <article v-else class="tm-form-card">
      <header class="image-mode-summary">
        <div v-if="video"><h3>Video gallery</h3><p>Play, download, or delete clips created with Tater’s built-in models.</p></div>
        <div v-else><h3>Image gallery</h3><p>Preview, download, or delete images created with Tater’s built-in models.</p></div>
        <button type="button" class="tv-button" :disabled="galleryBusy" @click="loadGallery()">Refresh</button>
      </header>
      <div v-if="galleryError" class="tv-notice error" role="alert">{{ galleryError }}</div>
      <p v-if="!gallery && galleryBusy" role="status">Loading gallery…</p>
      <p v-if="gallery && !gallery.items.length">{{ galleryOffset ? 'No items on this page.' : video ? 'Your finished clips will appear here.' : 'Generated and edited images will appear here.' }}</p>
      <ul v-if="gallery?.items.length" class="image-gallery-grid">
        <li v-for="item in gallery.items" :key="item.id">
          <button type="button" class="image-gallery-tile" :aria-label="`Preview ${item.title}`" @click="openPreview(item)">
            <img :src="`${mediaUrl(item)}?thumbnail=1`" loading="lazy" alt="" />
            <span class="image-tile-title">{{ item.title }}</span>
            <small v-if="video">{{ item.duration_seconds }}s · {{ item.audio ? 'With sound' : 'Silent' }} · {{ item.model }}</small>
            <small v-else>{{ item.mode === 'edit' ? 'Edited' : 'Generated' }} · {{ item.model }}</small>
          </button>
        </li>
      </ul>
      <div v-if="galleryOffset || gallery?.more" class="tm-inline-actions">
        <button v-if="galleryOffset" type="button" class="tv-button" :disabled="galleryBusy" @click="loadGallery(galleryOffset - pageSize)">Previous</button>
        <button v-if="gallery?.more" type="button" class="tv-button" :disabled="galleryBusy" @click="loadGallery(galleryOffset + pageSize)">Next</button>
      </div>
    </article>

    <dialog v-if="preview" ref="dialog" class="image-preview" aria-labelledby="image-preview-title"
      @close="preview = null" @cancel="deleting && $event.preventDefault()">
      <header class="image-mode-summary">
        <div>
          <h3 id="image-preview-title">{{ preview.title }}</h3>
          <p>{{ preview.model }} · {{ preview.width }} × {{ preview.height }} · {{ dateFormat.format(new Date(preview.created_at)) }}</p>
        </div>
        <button type="button" class="tv-button" :disabled="deleting" autofocus @click="dialog?.close()">Close</button>
      </header>
      <video v-if="video" :src="mediaUrl(preview)" :poster="`${mediaUrl(preview)}?thumbnail=1`" :aria-label="preview.title" controls playsinline preload="metadata" />
      <img v-else :src="mediaUrl(preview)" :alt="preview.title" />
      <div v-if="galleryError" class="tv-notice error" role="alert">{{ galleryError }}</div>
      <div class="tm-inline-actions">
        <a class="tv-button primary" :href="`${mediaUrl(preview)}?download=1`" :download="preview.filename">Download</a>
        <button v-if="!confirmDelete" type="button" class="tv-button" @click="confirmDelete = true">Delete</button>
        <template v-else>
          <span>Delete this {{ kind }} from the gallery?</span>
          <button type="button" class="tv-button" :disabled="deleting" @click="removePreview">Confirm delete</button>
          <button type="button" class="tv-button" :disabled="deleting" @click="confirmDelete = false">Cancel</button>
        </template>
      </div>
    </dialog>
  </section>
</template>

<style scoped>
.image-tabs, .image-mode-summary, .image-card-heading, .image-meta, .image-state { display: flex; flex-wrap: wrap; align-items: center; gap: .6rem; }
.image-mode-summary, .image-card-heading, .image-meta, .image-state { justify-content: space-between; }
.image-mode-summary > :first-child { flex: 1 1 14rem; }
.image-engine, .image-label { padding: .3rem .55rem; border-radius: 999px; background: var(--tv-surface-strong); color: var(--tv-muted); font-size: .72rem; }
.image-model-grid, .image-gallery-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(min(100%, 13.5rem), 1fr)); gap: .75rem; }
.image-model-card.selected { border-color: var(--tv-accent); }
.tm-form-card.image-mode-summary > header, .tm-form-card.image-model-card > header {
  display: grid; align-content: start; justify-content: stretch; gap: .35rem; margin-bottom: 0;
}
.image-model-card > header > .image-card-heading, .image-model-card > header > .video-specs { display: flex; align-items: center; gap: .55rem; }
.image-model-card .image-meta a { color: var(--tv-accent); text-underline-offset: .2em; }
.image-model-card .image-meta:not(.video-specs) { padding-top: .75rem; border-top: 1px solid var(--tv-border); }
.image-model-card { grid-template-rows: 1fr auto; align-content: start; }
.image-model-actions { margin-top: auto; }
.image-state, .image-meta { font-size: .78rem; }
.image-state span, .image-meta span, .image-gallery-tile small, .image-preview p { color: var(--tv-muted); }
.image-model-card progress, .video-job progress { width: 100%; accent-color: var(--tv-accent); }
.video-specs { justify-content: flex-start; margin-top: .3rem; }
.image-gallery-grid { grid-template-columns: repeat(auto-fill, minmax(min(100%, 11rem), 1fr)); list-style: none; margin: 0; padding: 0; }
.image-gallery-tile { display: grid; gap: .35rem; width: 100%; text-align: left; color: var(--tv-text); background: var(--tv-surface-strong); border: 1px solid var(--tv-border); border-radius: 12px; padding: .45rem; cursor: pointer; }
.image-gallery-tile:hover, .image-gallery-tile:focus-visible { border-color: var(--tv-accent); }
.image-gallery-tile img { width: 100%; aspect-ratio: 4 / 3; object-fit: contain; background: var(--tv-surface); border-radius: 8px; }
.image-tile-title { font-weight: 650; overflow-wrap: anywhere; }
.image-preview { width: min(46rem, calc(100vw - 2rem)); max-height: calc(100dvh - 2rem); padding: 1rem; border: 1px solid var(--tv-border); border-radius: 14px; color: var(--tv-text); background: var(--tv-surface-strong); }
.image-preview[open] { display: grid; gap: .8rem; }
.image-preview::backdrop { background: rgb(0 0 0 / .68); }
.image-preview h3, .image-preview p { margin: 0; overflow-wrap: anywhere; }
.image-preview img, .image-preview video { width: 100%; max-height: 62dvh; object-fit: contain; }
</style>
