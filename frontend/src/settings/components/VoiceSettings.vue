<script setup lang="ts">
import { computed, onBeforeUnmount, onMounted, ref, watch } from "vue";
import { getJson } from "../../shared/api";
import type { JsonRow } from "../types";
import VoiceFirmware from "./voice/VoiceFirmware.vue";
import VoiceAirPlay from "./voice/VoiceAirPlay.vue";
import VoicePlatform from "./voice/VoicePlatform.vue";
import VoiceBluetooth from "./voice/VoiceBluetooth.vue";
import VoiceSatellites from "./voice/VoiceSatellites.vue";
import VoiceStats from "./voice/VoiceStats.vue";
import VoiceStereo from "./voice/VoiceStereo.vue";
import { useVoiceRuntimeUpdates } from "./voice/runtime";

const props = defineProps<{
  runtimeEndpoint: string;
  actionEndpoint: string;
  bluetoothEndpoint: string;
  initialTab?: string;
  onTabChange?: (tab: string) => void;
  embedded?: boolean;
}>();

const emit = defineEmits<{ notify: [message: string, tone?: string] }>();

const tabs = [
  { id: "satellites", label: "Satellites", description: "Pair devices, manage rooms, volume, playback, and live satellite settings." },
  { id: "firmware", label: "Firmware", description: "Install official firmware over OTA or USB and follow progress live." },
  { id: "stereo", label: "Stereo Pairs", description: "Create synchronized left and right playback destinations." },
  { id: "airplay", label: "AirPlay Input", description: "Send audio from Apple devices into Tater satellites and speaker groups." },
  { id: "bluetooth", label: "Bluetooth", description: "Discover and pair devices through a satellite. Bluetooth sleeps when it is not needed." },
  { id: "stats", label: "Stats", description: "Live voice quality, latency, fallbacks, and per-satellite outcomes." },
  { id: "platform", label: "Settings", description: "Shared satellite behavior and native voice-pipeline settings." },
] as const;
const tabIds = new Set(tabs.map((tab) => tab.id));
const normalize = (value: unknown) => {
  const token = String(value || "").trim().toLowerCase();
  return tabIds.has(token as typeof tabs[number]["id"]) ? token : "satellites";
};

const activeTab = ref(normalize(props.initialTab));
const payload = ref<JsonRow>({});
const loading = ref(false);
const refreshing = ref(false);
const error = ref("");
const satellitePanel = ref<{ hasUnsavedChanges: () => boolean } | null>(null);
const platformPanel = ref<{ hasUnsavedChanges: () => boolean } | null>(null);
const stereoPanel = ref<{ hasUnsavedChanges: () => boolean } | null>(null);
const airPlayPanel = ref<{ hasUnsavedChanges: () => boolean } | null>(null);
let requestSequence = 0;

const activeSpec = computed(() => tabs.find((tab) => tab.id === activeTab.value) || tabs[0]);
const headerStats = computed<JsonRow[]>(() => Array.isArray(payload.value.header_stats) ? payload.value.header_stats : []);
const requestPanel = computed(() => ["platform", "bluetooth"].includes(activeTab.value) ? "satellites" : activeTab.value);

async function refresh(silent = false) {
  const sequence = ++requestSequence;
  if (silent) refreshing.value = true;
  else loading.value = true;
  if (!silent) error.value = "";
  try {
    const result = await getJson<JsonRow>(`${props.runtimeEndpoint}?panel=${encodeURIComponent(requestPanel.value)}`);
    if (sequence !== requestSequence) return;
    payload.value = result.payload && typeof result.payload === "object" ? result.payload as JsonRow : result;
  } catch (refreshError) {
    if (sequence !== requestSequence) return;
    error.value = refreshError instanceof Error ? refreshError.message : "Voice runtime could not be loaded.";
  } finally {
    if (sequence === requestSequence) {
      loading.value = false;
      refreshing.value = false;
    }
  }
}

function select(tab: string) {
  activeTab.value = normalize(tab);
  error.value = "";
  payload.value = {};
  props.onTabChange?.(activeTab.value);
  void refresh();
}

function notify(message: string, tone = "success") {
  emit("notify", message, tone);
}

defineExpose({ select, hasUnsavedChanges: () => [satellitePanel, platformPanel, stereoPanel, airPlayPanel].some(panel => panel.value?.hasUnsavedChanges()) });

watch(() => props.initialTab, (next) => {
  const normalized = normalize(next);
  if (normalized !== activeTab.value) select(normalized);
});

onMounted(() => {
  props.onTabChange?.(activeTab.value);
  void refresh();
});

useVoiceRuntimeUpdates(() => props.runtimeEndpoint, () => {
  if (!loading.value && !refreshing.value) void refresh(true);
}, 10000);

onBeforeUnmount(() => { requestSequence += 1; });
</script>

<template>
  <section class="tset-resource tvoice-resource">
    <section v-if="!embedded" class="tv-panel tvoice-hero">
      <div class="tvoice-hero-copy">
        <span class="tv-eyebrow">Tater satellite control center</span>
        <h2>Your voice hardware, in one friendly workspace</h2>
        <p>Pair satellites, keep firmware current, build stereo rooms, and tune Tater’s live voice pipeline without leaving Settings.</p>
      </div>
      <div class="tvoice-hero-signal" :class="{ warning: error }"><span class="tvoice-signal-orbit"><i /><i /><i /></span><div><strong>{{ refreshing ? "Refreshing devices" : `${activeSpec.label} ready` }}</strong><small>{{ error ? "Runtime needs attention" : "Live satellite state" }}</small></div></div>
    </section>

    <nav v-if="!embedded" class="tv-tabs tvoice-tabs" aria-label="Satellite settings sections">
      <button v-for="tab in tabs" :key="tab.id" type="button" :class="{ active: activeTab === tab.id }" @click="select(tab.id)">{{ tab.label }}</button>
    </nav>

    <div v-if="!embedded" class="tset-context"><span>{{ activeSpec.label }}</span><p>{{ activeSpec.description }}</p></div>
    <div v-if="error" class="tv-notice error" aria-live="polite">{{ error }}</div>
    <div v-if="loading" class="tv-notice">Loading {{ activeSpec.label }}…</div>

    <VoiceSatellites v-if="activeTab === 'satellites' && !loading" ref="satellitePanel" :payload="payload" :action-endpoint="actionEndpoint" @refresh="refresh(true)" @notify="notify" />
    <VoiceBluetooth v-else-if="activeTab === 'bluetooth' && !loading" :endpoint="bluetoothEndpoint" :payload="payload" :action-endpoint="actionEndpoint" @refresh="refresh(true)" @notify="notify" />
    <VoiceFirmware v-else-if="activeTab === 'firmware' && !loading" :payload="payload" :action-endpoint="actionEndpoint" @refresh="refresh(true)" @notify="notify" />
    <VoiceStereo v-else-if="activeTab === 'stereo' && !loading" ref="stereoPanel" :payload="payload" :action-endpoint="actionEndpoint" @refresh="refresh(true)" @notify="notify" />
    <VoiceAirPlay v-else-if="activeTab === 'airplay' && !loading" ref="airPlayPanel" :payload="payload" :action-endpoint="actionEndpoint" @refresh="refresh(true)" @notify="notify" />
    <VoiceStats v-else-if="activeTab === 'stats' && !loading" :payload="payload" :action-endpoint="actionEndpoint" @refresh="refresh(true)" @notify="notify" />
    <VoicePlatform v-else-if="activeTab === 'platform' && !loading" ref="platformPanel" :payload="payload" :action-endpoint="actionEndpoint" @refresh="refresh(true)" @notify="notify" />
    <details v-if="headerStats.length && activeTab !== 'stats'" class="tset-runtime-details">
      <summary>Satellite runtime details</summary>
      <div class="tm-metrics tvoice-metrics"><article v-for="metric in headerStats" :key="String(metric.label)"><span>{{ metric.label }}</span><strong>{{ metric.value }}</strong></article></div>
    </details>
  </section>
</template>
