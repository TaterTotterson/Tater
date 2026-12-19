<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref } from "vue";
import KeepLoaded from "./KeepLoaded.vue";
import ToolOverlapNotice from "../../../shared/ToolOverlapNotice.vue";
import { getJson, postJson } from "../../../shared/api";

type Status = {
  enabled: boolean;
  keep_loaded?: boolean;
  conflicting_verbas?: { generate?: string[] };
  phase: string;
  error: string;
  license_url: string;
  supported: boolean;
  download_progress?: { percent: number; transferred: string; rate: string } | null;
};
type Track = {
  id: string;
  title: string;
  filename: string;
  duration_seconds: number;
  created_at: string;
};
type TrackPage = { tracks: Track[]; more: boolean };

const props = defineProps<{ endpoint: string }>();
const status = ref<Status | null>(null);
const saving = ref(false);
const error = ref("");
const page = ref<TrackPage | null>(null);
const offset = ref(0);
const pageSize = 20;
const libraryBusy = ref(false);
const libraryError = ref("");
const playing = ref("");
const pendingDelete = ref("");
const deleting = ref(false);
const tracksEndpoint = computed(() => `${props.endpoint}/tracks`);
const dateFormat = new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "short" });
let timer: number | undefined;
let libraryTimer: number | undefined;
let revision = 0;
const phaseLabels: Record<string, string> = {
  idle: "Off",
  preparing: "Preparing runtime",
  installing: "Installing dependencies",
  downloading: "Downloading models",
  warming: "Loading models",
  downloaded: "Ready on demand",
  ready: "Loaded in memory",
  error: "Needs attention",
};
const phase = computed(() => {
  if (status.value?.enabled && status.value.phase === "idle") return "Waiting to load";
  return phaseLabels[status.value?.phase || "idle"] || "Checking";
});
const setupRunning = computed(() => status.value?.enabled && ["idle", "preparing", "installing", "downloading", "warming"].includes(status.value.phase));
const download = computed(() => status.value?.phase === "downloading" ? status.value.download_progress : null);

async function refresh() {
  if (saving.value) return;
  const current = ++revision;
  try {
    const next = await getJson<Status>(props.endpoint);
    if (current === revision) status.value = next;
  } catch (cause) {
    if (current === revision && !status.value) error.value = cause instanceof Error ? cause.message : "Music generation status is unavailable.";
  }
}

async function setEnabled(enabled: boolean, keep_loaded?: boolean) {
  ++revision;
  error.value = "";
  saving.value = true;
  try {
    status.value = await postJson<Status>(props.endpoint, { enabled, keep_loaded });
  } catch (cause) {
    error.value = cause instanceof Error ? cause.message : "Music generation settings could not be saved.";
  } finally {
    saving.value = false;
  }
}

async function loadTracks(nextOffset = offset.value) {
  if (libraryBusy.value || deleting.value) return;
  libraryBusy.value = true;
  libraryError.value = "";
  try {
    const next = await getJson<TrackPage>(`${tracksEndpoint.value}?offset=${nextOffset}&limit=${pageSize}`);
    if (nextOffset !== offset.value) {
      playing.value = "";
      pendingDelete.value = "";
    }
    page.value = next;
    offset.value = nextOffset;
  } catch (cause) {
    libraryError.value = cause instanceof Error ? cause.message : "Could not load generated songs.";
  } finally {
    libraryBusy.value = false;
  }
}

async function removeTrack(track: Track) {
  if (!page.value || libraryBusy.value || deleting.value) return;
  deleting.value = true;
  libraryError.value = "";
  let nextOffset = offset.value;
  try {
    await postJson(`${tracksEndpoint.value}/${track.id}/delete`);
    if (playing.value === track.id) playing.value = "";
    pendingDelete.value = "";
    page.value.tracks = page.value.tracks.filter((song) => song.id !== track.id);
    if (!page.value.tracks.length && !page.value.more) nextOffset = Math.max(0, nextOffset - pageSize);
  } catch (cause) {
    libraryError.value = cause instanceof Error ? cause.message : "Could not delete the song.";
    return;
  } finally {
    deleting.value = false;
  }
  await loadTracks(nextOffset);
}

function formatDuration(seconds: number) {
  const total = Math.round(seconds);
  return `${Math.floor(total / 60)}:${String(total % 60).padStart(2, "0")}`;
}

onMounted(() => {
  void refresh();
  void loadTracks();
  timer = window.setInterval(() => void refresh(), 3000);
  libraryTimer = window.setInterval(() => {
    if (!offset.value && !pendingDelete.value) void loadTracks();
  }, 15000);
});
onBeforeUnmount(() => {
  ++revision;
  if (timer !== undefined) window.clearInterval(timer);
  if (libraryTimer !== undefined) window.clearInterval(libraryTimer);
});
</script>

<template>
  <section class="tm-stack" aria-label="Music generation">
    <div v-if="error || status?.error" class="tv-notice error" role="alert">{{ error || status?.error }}</div>
    <article class="tm-form-card">
      <header>
        <h3>ACE Music V1 Flash</h3>
        <p>Enable ACE Music to create songs in chat or from a satellite. Tater downloads the models when you enable it.</p>
      </header>
      <ToolOverlapNotice :verbas="status?.conflicting_verbas?.generate" :model-enabled="status?.enabled" />
      <p><strong>Status</strong> <span role="status">{{ status ? phase : "Checking" }}</span></p>
      <div v-if="setupRunning" class="tm-progress-row music-setup-progress">
        <div v-if="download" class="tm-inline-actions">
          <strong>{{ download.percent.toFixed(1) }}%</strong>
          <span>{{ download.transferred }}<template v-if="download.rate"> · {{ download.rate }}</template></span>
        </div>
        <progress v-if="download" :value="download.percent" max="100" aria-label="ACE Music model download" />
        <progress v-else :aria-label="phase" />
        <small>Music generation will be available when setup finishes.</small>
      </div>
      <KeepLoaded v-if="status?.enabled" :checked="status.keep_loaded" :disabled="saving || !status.supported"
        @change="setEnabled(true, $event)">When off, Tater releases the model after 15 minutes without a request.</KeepLoaded>
      <p>Allow about 13 GB for model files, plus the runtime. Available on Apple silicon and x86-64 Linux with a compatible GPU.</p>
      <p><a href="https://acemusic.ai" target="_blank" rel="noopener noreferrer">ACE Music</a> ·
        <a v-if="status" :href="status.license_url" target="_blank" rel="noopener noreferrer">Model license</a></p>
      <div class="tm-inline-actions">
        <button v-if="status && !status.enabled" type="button" class="tv-button primary"
          :disabled="saving || !status.supported" @click="setEnabled(true)">
          Enable ACE Music
        </button>
        <button v-if="status?.enabled && status.phase === 'error'" type="button"
          class="tv-button primary" :disabled="saving" @click="setEnabled(true)">Retry</button>
        <button v-if="status?.enabled" type="button" class="tv-button"
          :disabled="saving" @click="setEnabled(false)">Disable ACE Music</button>
      </div>
    </article>
    <article class="tm-form-card">
      <header>
        <h3>Generated songs</h3>
        <p>Listen to and manage tracks created on this server with <a href="https://acemusic.ai" target="_blank" rel="noopener noreferrer">ACE Music</a>.</p>
      </header>
      <div v-if="libraryError" class="tv-notice error" role="alert">{{ libraryError }}</div>
      <p v-if="!page && libraryBusy" role="status">Loading songs…</p>
      <p v-if="page && !page.tracks.length">No songs saved{{ offset ? " on this page" : " yet" }}.</p>
      <ul v-if="page?.tracks.length" class="music-library">
        <li v-for="track in page.tracks" :key="track.id" class="music-track">
          <div class="music-track-row">
            <div>
              <strong>{{ track.title }}</strong>
              <small>{{ dateFormat.format(new Date(track.created_at)) }}<template v-if="track.duration_seconds"> · {{ formatDuration(track.duration_seconds) }}</template></small>
            </div>
            <div class="tm-inline-actions">
              <button type="button" class="tv-button" @click="playing = playing === track.id ? '' : track.id">
                {{ playing === track.id ? "Close player" : "Play" }}
              </button>
              <a class="tv-button" :href="`${tracksEndpoint}/${track.id}/audio?download=1`" :download="track.filename">Download</a>
              <button type="button" class="tv-button" :disabled="deleting" @click="pendingDelete = track.id">Delete</button>
            </div>
          </div>
          <audio v-if="playing === track.id" controls autoplay :aria-label="track.title" :src="`${tracksEndpoint}/${track.id}/audio`" />
          <div v-if="pendingDelete === track.id" class="tm-inline-actions">
            <span>Delete this song from the library?</span>
            <button type="button" class="tv-button" :disabled="libraryBusy || deleting" @click="removeTrack(track)">Confirm delete</button>
            <button type="button" class="tv-button" :disabled="deleting" @click="pendingDelete = ''">Cancel</button>
          </div>
        </li>
      </ul>
      <div class="tm-inline-actions">
        <button v-if="offset" type="button" class="tv-button" :disabled="libraryBusy || deleting" @click="loadTracks(offset - pageSize)">Previous</button>
        <button v-if="page?.more" type="button" class="tv-button" :disabled="libraryBusy || deleting" @click="loadTracks(offset + pageSize)">Next</button>
        <button type="button" class="tv-button" :disabled="libraryBusy || deleting" @click="loadTracks()">Refresh</button>
      </div>
    </article>
  </section>
</template>

<style scoped>
.music-setup-progress { grid-template-columns: minmax(0, 1fr); }
.music-library { margin: 0; padding: 0; list-style: none; }
.music-track { display: grid; gap: 0.65rem; padding: 0.8rem 0; border-top: 1px solid var(--tv-border); }
.music-track-row { display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap; gap: 0.5rem 1rem; }
.music-track-row strong { overflow-wrap: anywhere; }
.music-track-row small { display: block; opacity: 0.75; }
.music-track audio { width: min(100%, 27rem); }
</style>
