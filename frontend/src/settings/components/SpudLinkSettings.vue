<script setup lang="ts">
import {
  computed,
  nextTick,
  onBeforeUnmount,
  onMounted,
  reactive,
  ref,
  watch,
} from "vue";
import { getJson, postJson } from "../../shared/api";
import UiIcon from "../../shared/UiIcon.vue";
import type { JsonRow, SpudLinkSettings } from "../types";
import FocusedWorkspace from "./FocusedWorkspace.vue";

const props = defineProps<{
  settings: SpudLinkSettings;
  endpoint: string;
  statusEndpoint: string;
  pairingCodeEndpoint: string;
  connectEndpoint: string;
  revokeEndpoint: string;
  llmApiUrl: string;
  modelsApiUrl: string;
  pairApiUrl: string;
  initialTab?: string;
}>();

const emit = defineEmits<{
  changed: [settings: SpudLinkSettings];
  tabChange: [tab: string];
  notify: [message: string, tone?: string];
}>();

const routeGroups = [
  {
    label: "Chat & voice",
    specs: [
      { id: "llm", label: "LLM", note: "Hydra planning, tools, chat, and final answers" },
      {
        id: "vad",
        label: "Speech-End Detection (VAD)",
        note: "The Hub detects when speech ends; this Tater keeps a local fallback",
      },
      { id: "stt", label: "Speech to Text", note: "Transcribes spoken audio" },
      { id: "tts", label: "Text to Speech", note: "Generates speech audio" },
    ],
  },
  {
    label: "Media",
    specs: [
      { id: "vision", label: "Vision", note: "Image descriptions and camera snapshots" },
      { id: "audio", label: "Audio Understanding", note: "Music and general audio analysis" },
      { id: "video", label: "Video Understanding", note: "Camera clips and attached video analysis" },
    ],
  },
  {
    label: "Recognition",
    specs: [
      { id: "speaker_id", label: "Speaker ID", note: "Voice embeddings; profiles stay here" },
      { id: "emotion_id", label: "Emotion ID", note: "Voice tone analysis" },
      { id: "face_id", label: "Face ID", note: "Face embeddings; People and the face library stay here" },
    ],
  },
];
const routeSpecs = routeGroups.flatMap(group => group.specs);
const pairingKinds = {
  little_spud: { label: "Tater App", title: "Pair the Tater App", icon: "chat", description: "Pair an iPhone, iPad, or Android device by QR code.", setup: "Pair by QR" },
  spudlet: { label: "Spudlet", title: "Link a Spudlet", icon: "server", description: "Give another full Tater a single-use pairing code.", setup: "Create code" },
  tater_open_webui: { label: "Tater Open WebUI", title: "Link Tater Open WebUI", icon: "terminal", description: "Connect the coding workspace for chat, Hydra tools, speech recognition, and voice.", setup: "Create code" },
};
type PairingRole = keyof typeof pairingKinds;
type Workspace =
  | { page: "pair" | "routing" | "disconnect" }
  | { page: "pair-role" | "invitation"; role: PairingRole }
  | { page: "device" | "revoke"; id: string };
const tabs = { pair: "Pair devices", spudlet: "Use a Spud Hub", settings: "Settings" };
const normalizeTab = (value: unknown): keyof typeof tabs => {
  const tab = String(value || "").trim();
  return Object.hasOwn(tabs, tab) ? tab as keyof typeof tabs : "pair";
};
const activeTab = ref(normalizeTab(props.initialTab));
const workspace = ref<Workspace | null>(null);
const workspaceBody = ref<HTMLElement | null>(null);
const saving = ref(false);
const connecting = ref(false);
const changingHub = ref(false);
const refreshing = ref(false);
const dirty = ref(false);
const error = ref("");
const notice = ref("");
const pairingCode = ref("");
const revokingNode = ref("");
const updatingAccess = ref("");
const creatingInvitation = ref(false);

const draft = reactive({
  mode: "disabled",
  node_name: "Tater",
  home_url: "",
  public_url: "",
  pairing_enabled: false,
  allow_spudlets: true,
  allow_tater_open_webui: true,
  allow_little_spuds: true,
  little_spud_tools_enabled: true,
  telemetry_enabled: true,
  request_previews_enabled: false,
  model_routing_enabled: false,
  hub_url: "",
  routes: {} as Record<string, string>,
});

const pairing = reactive({
  phase: "idle" as "idle" | "loading" | "waiting" | "success" | "expired" | "error",
  message: "",
  code: "",
  qr: "",
  expiresAt: 0,
  startedAt: 0,
});

let statusTimer = 0;
let pairingTimer = 0;
let invitationRun = 0;
let statusRequest: Promise<void> | null = null;
let statusRevision = 0;
let disposed = false;

const nodes = computed(() =>
  Array.isArray(props.settings.linked_nodes) ? props.settings.linked_nodes : [],
);
const selectedNode = computed(() => {
  const current = workspace.value;
  return current && "id" in current ? nodes.value.find(node => nodeKey(node) === current.id) : undefined;
});
const selectedKind = computed(() => {
  const current = workspace.value;
  return current && "role" in current ? pairingKinds[current.role] : undefined;
});
const pairedHub = computed<JsonRow>(() =>
  props.settings.paired_hub && typeof props.settings.paired_hub === "object"
    ? props.settings.paired_hub
    : {},
);
const hubConnected = computed(() => Boolean(pairedHub.value.connected));
const hubName = computed(() => String(pairedHub.value.hub_name || "Spud Hub"));
const connectionBusy = computed(() => saving.value || connecting.value || creatingInvitation.value || Boolean(revokingNode.value || updatingAccess.value));
const workspaceTitle = computed(() => {
  switch (workspace.value?.page) {
    case "pair": return "Pair a device";
    case "pair-role":
    case "invitation": return selectedKind.value?.title || "Pair a device";
    case "device": return selectedNode.value ? nodeName(selectedNode.value) : "Linked device";
    case "revoke": return "Revoke connection";
    case "routing": return "Model routing";
    case "disconnect": return "Disconnect from Spud Hub";
    default: return "";
  }
});
const workspaceDescription = computed(() => {
  switch (workspace.value?.page) {
    case "pair-role": return selectedKind.value?.description || "";
    case "device": return selectedNode.value ? roleLabel(selectedNode.value.role) + " · Linked" : "";
    case "revoke": return selectedNode.value ? nodeName(selectedNode.value) : "";
    case "routing": return hubConnected.value
      ? `Connected to ${hubName.value}. Wake word detection stays on this Tater.`
      : "Hub routes take effect when this Tater connects to a Spud Hub. Wake word detection stays here.";
    case "disconnect": return hubName.value;
    default: return "";
  }
});
const workspaceBackLabel = computed(() => {
  switch (workspace.value?.page) {
    case "pair-role": return "Pair a device";
    case "invitation": return "Pairing setup";
    case "revoke": return "Device settings";
    default: return tabs[activeTab.value];
  }
});
const modeLabel = computed(() =>
  props.settings.mode === "hub"
    ? "Spud Hub"
    : props.settings.mode === "spudlet"
      ? "Spudlet"
      : "Disabled",
);
const modeDescription = computed(() => {
  if (draft.mode === "hub")
    return "This Tater shares its configured services with the Tater App, Spudlets, and Tater Open WebUI.";
  if (draft.mode === "spudlet")
    return "This Tater uses an upstream Spud Hub while keeping its own app and local data.";
  return "Spud Link is off. Linked clients cannot pair or make remote requests until it is enabled.";
});

function routeValue(kind: string) {
  if (kind === "llm" || draft.model_routing_enabled) return "hub";
  const value = String(draft.routes[kind] || "auto").toLowerCase();
  return ["auto", "hub", "local"].includes(value) ? value : "auto";
}

function routeUsesHub(kind: string) {
  if (draft.mode !== "spudlet" || !hubConnected.value) return false;
  const route = routeValue(kind);
  return (
    route !== "local" &&
    (kind === "llm" || route === "hub" || draft.model_routing_enabled)
  );
}

function syncFromSettings(settings: SpudLinkSettings) {
  const routing =
    settings.model_routing && typeof settings.model_routing === "object"
      ? settings.model_routing
      : {};
  const routes =
    settings.model_routes && typeof settings.model_routes === "object"
      ? settings.model_routes
      : routing.routes && typeof routing.routes === "object"
        ? routing.routes
        : {};
  Object.assign(draft, {
    mode: ["hub", "spudlet"].includes(String(settings.mode || ""))
      ? String(settings.mode)
      : "disabled",
    node_name: String(settings.node_name || "Tater"),
    home_url: String(settings.home_url || window.location.origin || ""),
    public_url: String(settings.public_url || ""),
    pairing_enabled: Boolean(settings.pairing_enabled),
    allow_spudlets: settings.allow_spudlets !== false,
    allow_tater_open_webui: settings.allow_tater_open_webui !== false,
    allow_little_spuds: settings.allow_little_spuds !== false,
    little_spud_tools_enabled: settings.little_spud_tools_enabled !== false,
    telemetry_enabled: settings.telemetry_enabled !== false,
    request_previews_enabled: Boolean(settings.request_previews_enabled),
    model_routing_enabled: Boolean(
      settings.model_routing_enabled ?? routing.enabled,
    ),
    hub_url: String(settings.hub_url || ""),
  });
  draft.routes = Object.fromEntries(
    routeSpecs.map((spec) => [
      spec.id,
      spec.id === "llm" ? "hub" : String(routes[spec.id] || "auto"),
    ]),
  );
  dirty.value = false;
}

function markDirty() {
  dirty.value = true;
  error.value = "";
  notice.value = "";
}

function selectTab(tab: string) {
  activeTab.value = normalizeTab(tab);
  emit("tabChange", activeTab.value);
}

function openWorkspace(next: Workspace) {
  const wasOpen = Boolean(workspace.value);
  workspace.value = next;
  error.value = "";
  notice.value = "";
  if (wasOpen) void nextTick(() => workspaceBody.value?.focus());
}

function closeWorkspace(navigation = false) {
  const current = workspace.value;
  if (current?.page === "invitation") closePairing();
  if (!navigation && current) {
    switch (current.page) {
      case "pair-role": openWorkspace({ page: "pair" }); return;
      case "invitation": openWorkspace({ page: "pair-role", role: current.role }); return;
      case "revoke": openWorkspace({ page: "device", id: current.id }); return;
    }
  }
  workspace.value = null;
}

function settingsPayload(overrides: Record<string, unknown> = {}) {
  return {
    spud_link_mode: draft.mode,
    spud_link_node_name: draft.node_name.trim(),
    spud_link_home_url: draft.home_url.trim().replace(/\/+$/, ""),
    spud_link_public_url: draft.public_url.trim().replace(/\/+$/, ""),
    spud_link_pairing_enabled: draft.pairing_enabled,
    spud_link_allow_spudlets: draft.allow_spudlets,
    spud_link_allow_tater_open_webui: draft.allow_tater_open_webui,
    spud_link_allow_little_spuds: draft.allow_little_spuds,
    spud_link_little_spud_tools_enabled: draft.little_spud_tools_enabled,
    spud_link_telemetry_enabled: draft.telemetry_enabled,
    spud_link_request_previews_enabled: draft.request_previews_enabled,
    spud_link_model_routing_enabled: draft.model_routing_enabled,
    ...Object.fromEntries(
      routeSpecs.map((spec) => [
        `spud_link_model_route_${spec.id}`,
        routeValue(spec.id),
      ]),
    ),
    spud_link_hub_url: draft.hub_url.trim().replace(/\/+$/, ""),
    ...overrides,
  };
}

async function persistSettings(overrides: Record<string, unknown> = {}) {
  const next = await postJson<SpudLinkSettings>(
    props.endpoint,
    settingsPayload(overrides),
  );
  statusRevision += 1;
  emit("changed", next);
  syncFromSettings(next);
  return next;
}

async function save() {
  if (connectionBusy.value) return;
  saving.value = true;
  error.value = "";
  notice.value = "";
  try {
    await persistSettings();
    notice.value = "Spud Link settings saved and synchronized.";
    emit("notify", notice.value, "success");
  } catch (saveError) {
    error.value =
      saveError instanceof Error
        ? saveError.message
        : "Spud Link settings could not be saved.";
    emit("notify", error.value, "error");
  } finally {
    saving.value = false;
  }
}

function refreshStatus(silent = false): Promise<void> {
  if (statusRequest) return statusRequest;
  if (disposed) return Promise.resolve();
  const revision = statusRevision;
  refreshing.value = true;
  statusRequest = (async () => {
    try {
      const result = await getJson<JsonRow>(props.statusEndpoint);
      if (disposed || revision !== statusRevision) return;
      const next = result.spud_link && typeof result.spud_link === "object"
        ? (result.spud_link as SpudLinkSettings) : null;
      if (next) {
        emit("changed", next);
        if (!dirty.value) syncFromSettings(next);
      }
      if (!silent) notice.value = "Spud Link status refreshed.";
    } catch (refreshError) {
      if (!silent && !disposed && revision === statusRevision) {
        error.value = refreshError instanceof Error ? refreshError.message : "Spud Link status could not be refreshed.";
        emit("notify", error.value, "error");
      }
    } finally {
      statusRequest = null;
      refreshing.value = false;
    }
  })();
  return statusRequest;
}

async function refreshAfterDeviceChange() {
  statusRevision += 1;
  await statusRequest;
  await refreshStatus(true);
}

function scheduleStatusPoll() {
  window.clearTimeout(statusTimer);
  if (disposed) return;
  statusTimer = window.setTimeout(async () => {
    await refreshStatus(true);
    scheduleStatusPoll();
  }, 5000);
}

function validUrl(value: string, label: string, required = false) {
  const normalized = value.trim().replace(/\/+$/, "");
  if (!normalized) {
    if (required)
      throw new Error(`Enter the ${label} before creating the QR code.`);
    return "";
  }
  let parsed: URL;
  try {
    parsed = new URL(normalized);
  } catch {
    throw new Error(`${label} must be a complete http:// or https:// address.`);
  }
  if (!["http:", "https:"].includes(parsed.protocol) || !parsed.hostname)
    throw new Error(`${label} must be a complete http:// or https:// address.`);
  return normalized;
}

function closePairing() {
  invitationRun += 1;
  window.clearTimeout(pairingTimer);
  pairingTimer = 0;
  pairing.phase = "idle";
  pairing.qr = "";
  pairing.code = "";
}

function invitationIsCurrent(run: number) {
  return !disposed && invitationRun === run && workspace.value?.page === "invitation";
}

async function pollPairing(role: PairingRole, run: number) {
  if (!invitationIsCurrent(run) || pairing.phase !== "waiting") return;
  try {
    const result = await getJson<JsonRow>(props.statusEndpoint);
    if (!invitationIsCurrent(run)) return;
    const next =
      result.spud_link && typeof result.spud_link === "object"
        ? (result.spud_link as SpudLinkSettings)
        : {};
    emit("changed", next);
    if (!dirty.value) syncFromSettings(next);
    const linked = Array.isArray(next.linked_nodes)
      ? next.linked_nodes.find((node) => {
          if (String(node.role || "").toLowerCase() !== role)
            return false;
          return (
            Math.max(
              Number(node.created_at || 0),
              Number(node.last_seen_at || 0),
            ) >=
            pairing.startedAt - 1
          );
        })
      : null;
    if (linked && !next.pairing_code_active) {
      pairing.phase = "success";
      pairing.message = `${linked.name || pairingKinds[role].label} is connected and ready.`;
      emit("notify", `${pairingKinds[role].label} connected.`, "success");
      return;
    }
  } catch {
    // A brief status failure should not cancel a still-valid invitation.
  }
  if (!invitationIsCurrent(run)) return;
  if (pairing.expiresAt && Date.now() >= pairing.expiresAt * 1000) {
    pairing.phase = "expired";
    pairing.message = "Create a new invitation to continue pairing.";
    return;
  }
  pairingTimer = window.setTimeout(() => pollPairing(role, run), 1100);
}

async function startPairing(role: PairingRole) {
  if (connectionBusy.value) return;
  error.value = "";
  let homeUrl = "";
  let publicUrl = "";
  try {
    if (role === "little_spud") {
      homeUrl = validUrl(draft.home_url, "Home / LAN URL", true);
      publicUrl = validUrl(draft.public_url, "Away / Tater Tunnel URL");
    }
  } catch (urlError) {
    error.value =
      urlError instanceof Error
        ? urlError.message
        : "Enter valid connection addresses.";
    emit("notify", error.value, "error");
    return;
  }

  const run = ++invitationRun;
  creatingInvitation.value = true;
  openWorkspace({ page: "invitation", role });
  pairing.phase = "loading";
  pairing.message =
    role === "little_spud"
      ? "Creating a private pairing QR code for the Tater App…"
      : role === "tater_open_webui"
        ? "Creating a secure code for Tater Open WebUI…"
        : "Creating a short code for the other Tater…";
  pairing.code = "";
  pairing.qr = "";
  pairing.expiresAt = 0;
  pairing.startedAt = Date.now() / 1000;
  try {
    const readyMode = draft.mode === "disabled" ? "hub" : draft.mode;
    await persistSettings({
      spud_link_mode: readyMode,
      spud_link_pairing_enabled: true,
      ...(role === "spudlet" ? { spud_link_allow_spudlets: true } : {}),
      ...(role === "little_spud" ? { spud_link_allow_little_spuds: true } : {}),
      ...(role === "tater_open_webui"
        ? { spud_link_allow_tater_open_webui: true }
        : {}),
      ...(role === "little_spud"
        ? { spud_link_home_url: homeUrl, spud_link_public_url: publicUrl }
        : {}),
    });
    if (!invitationIsCurrent(run)) return;
    const result = await postJson<JsonRow>(props.pairingCodeEndpoint, {
      role,
      ...(role === "little_spud"
        ? { home_url: homeUrl, public_url: publicUrl }
        : {}),
    });
    if (!invitationIsCurrent(run)) return;
    pairing.code = String(result.manual_code || result.pairing_code || "");
    pairing.qr = String(result.pairing_qr_svg || "");
    pairing.expiresAt = Number(result.expires_at || 0);
    if (role === "little_spud" && !pairing.qr)
      throw new Error("QR generation is unavailable on this Tater install.");
    pairing.phase = "waiting";
    pairing.message =
      role === "little_spud"
        ? "Open the Tater App on your phone or tablet and scan this QR code."
        : role === "tater_open_webui"
          ? "Paste this code into Tater Open WebUI settings."
          : "Paste this code into the other Tater.";
    void pollPairing(role, run);
  } catch (pairError) {
    if (!invitationIsCurrent(run)) return;
    pairing.phase = "error";
    pairing.message =
      pairError instanceof Error
        ? pairError.message
        : "The pairing invitation could not be created.";
    emit("notify", `Pairing failed: ${pairing.message}`, "error");
  } finally {
    creatingInvitation.value = false;
  }
}

async function copyPairingCode() {
  if (!pairing.code) return;
  try {
    await navigator.clipboard.writeText(pairing.code);
    notice.value = `${selectedKind.value?.label || "Spud Link"} pairing code copied.`;
  } catch (copyError) {
    error.value =
      copyError instanceof Error
        ? copyError.message
        : "The pairing code could not be copied.";
  }
}

async function connect() {
  if (connectionBusy.value) return;
  const hubUrl = draft.hub_url.trim();
  const code = pairingCode.value.trim();
  if (!hubUrl || !code) {
    error.value = "Spud Hub URL and pairing code are required.";
    emit("notify", error.value, "error");
    return;
  }
  connecting.value = true;
  error.value = "";
  notice.value = "";
  try {
    await postJson<JsonRow>(props.connectEndpoint, {
      hub_url: hubUrl,
      pairing_code: code,
      role: "spudlet",
      node_name: draft.node_name.trim(),
      public_url: draft.public_url.trim(),
    });
    pairingCode.value = "";
    const next = await getJson<SpudLinkSettings>(props.endpoint);
    statusRevision += 1;
    emit("changed", next);
    syncFromSettings(next);
    changingHub.value = false;
    notice.value = "Connected to the Spud Hub. Model routes are live now.";
    emit("notify", notice.value, "success");
  } catch (connectError) {
    error.value =
      connectError instanceof Error
        ? connectError.message
        : "The Spud Hub connection failed.";
    emit("notify", `Connect failed: ${error.value}`, "error");
  } finally {
    connecting.value = false;
  }
}

async function disconnect() {
  if (connectionBusy.value || !hubConnected.value) return;
  saving.value = true;
  error.value = "";
  try {
    await persistSettings({
      clear_spud_link_node_token: true,
      spud_link_mode: "disabled",
    });
    if (workspace.value?.page === "disconnect") closeWorkspace();
    notice.value = "This Tater is disconnected from its Spud Hub.";
    emit("notify", notice.value, "success");
  } catch (disconnectError) {
    error.value =
      disconnectError instanceof Error
        ? disconnectError.message
        : "The Hub connection could not be removed.";
    emit("notify", error.value, "error");
  } finally {
    saving.value = false;
  }
}

async function revoke(node: JsonRow) {
  const nodeId = String(node.id || "").trim();
  const name = String(node.name || nodeId || "this linked Spud");
  if (!nodeId || connectionBusy.value) return;
  revokingNode.value = nodeId;
  error.value = "";
  try {
    await postJson<JsonRow>(props.revokeEndpoint, { node_id: nodeId });
    await refreshAfterDeviceChange();
    if (workspace.value?.page === "revoke" && workspace.value.id === nodeKey(node)) closeWorkspace(true);
    notice.value = `${name} revoked.`;
    emit("notify", notice.value, "success");
  } catch (revokeError) {
    error.value =
      revokeError instanceof Error
        ? revokeError.message
        : "The linked Spud could not be revoked.";
    emit("notify", `Revoke failed: ${error.value}`, "error");
  } finally {
    revokingNode.value = "";
  }
}

async function toggleSettingsAccess(node: JsonRow, event: Event) {
  const checkbox = event.target as HTMLInputElement;
  const nodeId = String(node.id || "").trim();
  const enabled = checkbox.checked;
  checkbox.checked = Boolean(node.settings_access);
  const name = String(node.name || "this phone");
  if (!nodeId || connectionBusy.value || (enabled && !window.confirm(
    `Allow ${name} to manage Tater? This phone can change shared models, voice samples, and satellite settings.`,
  ))) return;
  updatingAccess.value = nodeId;
  error.value = "";
  try {
    await postJson<JsonRow>(`${props.endpoint.replace(/\/$/, "")}/device-access`, { node_id: nodeId, enabled });
    await refreshAfterDeviceChange();
    emit("notify", enabled ? "Manage Settings enabled." : "Manage Settings revoked.", "success");
  } catch (err) {
    error.value = err instanceof Error ? err.message : "Could not change this phone’s access.";
    emit("notify", error.value, "error");
  } finally {
    updatingAccess.value = "";
  }
}

function nodeKey(node: JsonRow) {
  return String(node.id || node.name || "");
}

function nodeName(node: JsonRow) {
  return String(node.name || node.id || "Linked device");
}

function roleKind(role: unknown) {
  const key = String(role || "");
  return Object.hasOwn(pairingKinds, key) ? pairingKinds[key as PairingRole] : undefined;
}

function roleLabel(role: unknown) {
  return roleKind(role)?.label || "Linked device";
}

function formatTime(value: unknown) {
  const timestamp = Number(value || 0);
  return timestamp > 0 ? new Date(timestamp * 1000).toLocaleString() : "Never";
}

const relativeTime = new Intl.RelativeTimeFormat(undefined, { style: "short" });
function formatLastSeen(value: unknown) {
  const timestamp = Number(value || 0);
  if (!Number.isFinite(timestamp) || timestamp <= 0) return "Never seen";
  const minutes = Math.max(0, Math.floor((Date.now() / 1000 - timestamp) / 60));
  if (minutes === 0) return "Last seen just now";
  if (minutes < 60) return `Last seen ${relativeTime.format(-minutes, "minute")}`;
  if (minutes < 1440) return `Last seen ${relativeTime.format(-Math.floor(minutes / 60), "hour")}`;
  return `Last seen ${formatTime(timestamp)}`;
}

watch(
  () => props.settings,
  (settings) => {
    if (!dirty.value) syncFromSettings(settings || {});
  },
  { immediate: true },
);

onMounted(async () => {
  await refreshStatus(true);
  scheduleStatusPoll();
});

onBeforeUnmount(() => {
  disposed = true;
  window.clearTimeout(statusTimer);
  closePairing();
});
defineExpose({ hasUnsavedChanges: () => dirty.value });
</script>

<template>
  <section class="tm-stack tconn-resource">
    <nav class="tset-section-nav" aria-label="Spud Link sections">
      <button v-for="(label, tab) in tabs" :key="tab" type="button" :aria-current="activeTab === tab ? 'page' : undefined" @click="selectTab(tab)">{{ label }}</button>
    </nav>

    <div v-if="error || notice" class="tv-notice" :class="{ error: Boolean(error) }" :role="error ? 'alert' : 'status'">{{ error || notice }}</div>

    <template v-if="activeTab === 'pair'">
      <header class="tm-workspace-actions tm-workspace-intro">
        <div><h2>Linked devices</h2><p>{{ settings.node_name || "Tater" }} · {{ modeLabel }}</p></div>
        <div class="tm-inline-actions">
          <button class="tv-button" type="button" :disabled="refreshing" @click="refreshStatus()"><UiIcon name="refresh" />{{ refreshing ? "Refreshing…" : "Refresh" }}</button>
          <button class="tv-button primary" type="button" :disabled="connectionBusy" @click="openWorkspace({ page: 'pair' })"><UiIcon name="plus" />Pair device</button>
        </div>
      </header>

      <div v-if="nodes.length" class="tm-workspace-list" aria-label="Linked devices">
        <article v-for="node in nodes" :key="nodeKey(node)" class="tm-workspace-row">
          <div class="tconn-row-identity">
            <span class="tconn-mark"><UiIcon :name="roleKind(node.role)?.icon || 'plug'" /></span>
            <div>
              <strong>{{ nodeName(node) }}</strong>
              <small :title="formatTime(node.last_seen_at)">{{ roleLabel(node.role) }} · {{ formatLastSeen(node.last_seen_at) }}</small>
            </div>
          </div>
          <div class="tm-inline-actions">
            <span class="tv-live-pill"><i />Linked</span>
            <button class="tv-button" type="button" :aria-label="'Manage ' + nodeName(node)" @click="openWorkspace({ page: 'device', id: nodeKey(node) })">Manage</button>
          </div>
        </article>
      </div>
      <div v-else class="tv-notice">Pair a device to see it here.</div>
    </template>

    <template v-else-if="activeTab === 'spudlet'">
      <section class="tm-form-card tconn-card">
        <header class="tm-workspace-actions">
          <div>
            <h3>{{ hubConnected ? 'Connected to ' + hubName : 'Connect to a Spud Hub' }}</h3>
            <p v-if="hubConnected">{{ pairedHub.hub_url || draft.hub_url }}<template v-if="pairedHub.connected_at"> · Paired {{ formatTime(pairedHub.connected_at) }}</template></p>
            <p v-else>Use another Tater for chat, voice, and model processing.</p>
          </div>
          <span class="tv-live-pill" :class="{ offline: !hubConnected }"><i />{{ hubConnected ? "Connected" : "Not connected" }}</span>
        </header>

        <div v-if="hubConnected" class="tm-inline-actions">
          <button class="tv-button" type="button" :disabled="connectionBusy" :aria-expanded="changingHub" @click="changingHub = !changingHub">{{ changingHub ? "Hide connection form" : "Change Hub" }}</button>
          <button class="tv-button danger" type="button" :disabled="connectionBusy" @click="openWorkspace({ page: 'disconnect' })">Disconnect</button>
        </div>

        <form v-if="!hubConnected || changingHub" class="tm-stack" @submit.prevent="connect">
          <fieldset class="tconn-fields" :disabled="connectionBusy">
            <label class="tm-field">
              <span class="tm-field-label">Spud Hub URL</span>
              <input v-model="draft.hub_url" type="text" inputmode="url" placeholder="http://spud-hub.local:8501" required @input="markDirty" />
              <small>Use the Hub’s LAN or Tater Tunnel address.</small>
            </label>
            <label class="tm-field">
              <span class="tm-field-label">Spudlet pairing code</span>
              <input v-model="pairingCode" type="text" autocomplete="off" placeholder="SPUD-XXXXXX-XXXXXX" required />
              <small>Create a Spudlet code on the Hub under Pair devices.</small>
            </label>
          </fieldset>
          <div class="tm-inline-actions"><button class="tv-button primary" type="submit" :disabled="connectionBusy">{{ connecting ? "Connecting…" : "Connect to Spud Hub" }}</button></div>
        </form>
      </section>

      <div class="tm-workspace-list">
        <div class="tm-workspace-row">
          <div class="tconn-row-identity">
            <span class="tconn-mark"><UiIcon name="workflow" /></span>
            <div><strong>Model routing</strong><small>Choose which workloads run on the Hub. Wake word detection stays on this Tater.</small></div>
          </div>
          <button class="tv-button" type="button" aria-label="Configure model routing" @click="openWorkspace({ page: 'routing' })">Configure</button>
        </div>
      </div>
    </template>

    <template v-else-if="activeTab === 'settings'">
      <section class="tm-form-card tconn-card">
        <h3>This Tater</h3>
        <fieldset class="tconn-fields" :disabled="connectionBusy">
          <label class="tm-field">
            <span class="tm-field-label">Spud Link mode</span>
            <select v-model="draft.mode" @change="markDirty">
              <option value="disabled">Disabled</option>
              <option value="hub">Spud Hub</option>
              <option value="spudlet">Spudlet</option>
            </select>
            <small>{{ modeDescription }}</small>
          </label>
          <label class="tm-field">
            <span class="tm-field-label">Display name</span>
            <input v-model="draft.node_name" type="text" @input="markDirty" />
            <small>Shown to linked devices and the upstream Hub.</small>
          </label>
        </fieldset>
      </section>

      <section class="tm-form-card tconn-card">
        <h3>Pairing &amp; access</h3>
        <fieldset class="tconn-setting-list" :disabled="connectionBusy">
          <label class="tv-toggle tconn-switch">
            <span><strong>Allow new pairing invites</strong><small>Creating an invitation also turns this on.</small></span>
            <input v-model="draft.pairing_enabled" class="tv-checkbox" type="checkbox" @change="markDirty" />
          </label>
          <label class="tv-toggle tconn-switch">
            <span><strong>Allow the Tater App</strong><small>iOS and Android devices may pair.</small></span>
            <input v-model="draft.allow_little_spuds" class="tv-checkbox" type="checkbox" @change="markDirty" />
          </label>
          <label class="tv-toggle tconn-switch">
            <span><strong>Allow Spudlets</strong><small>Other full Taters can connect.</small></span>
            <input v-model="draft.allow_spudlets" class="tv-checkbox" type="checkbox" @change="markDirty" />
          </label>
          <label class="tv-toggle tconn-switch">
            <span><strong>Allow Tater Open WebUI</strong><small>Link the coding workspace for chat, Hydra tools, and voice.</small></span>
            <input v-model="draft.allow_tater_open_webui" class="tv-checkbox" type="checkbox" @change="markDirty" />
          </label>
          <label class="tv-toggle tconn-switch">
            <span><strong>Tater App tool use</strong><small>Allow paired companions to use Hydra tools.</small></span>
            <input v-model="draft.little_spud_tools_enabled" class="tv-checkbox" type="checkbox" @change="markDirty" />
          </label>
        </fieldset>
      </section>

      <section class="tm-form-card tconn-card">
        <h3>Activity &amp; privacy</h3>
        <fieldset class="tconn-setting-list" :disabled="connectionBusy">
          <label class="tv-toggle tconn-switch">
            <span><strong>Telemetry</strong><small>Keep linked-device health and activity metadata.</small></span>
            <input v-model="draft.telemetry_enabled" class="tv-checkbox" type="checkbox" @change="markDirty" />
          </label>
          <label class="tv-toggle tconn-switch">
            <span><strong>Request previews</strong><small>Include a preview of requests in activity records.</small></span>
            <input v-model="draft.request_previews_enabled" class="tv-checkbox" type="checkbox" @change="markDirty" />
          </label>
        </fieldset>
      </section>

      <details class="tset-runtime-details tconn-endpoints">
        <summary>Technical endpoints</summary>
        <dl class="tm-workspace-facts">
          <div><dt>LLM route</dt><dd><code>{{ llmApiUrl }}</code></dd></div>
          <div><dt>Model gateway</dt><dd><code>{{ modelsApiUrl }}</code></dd></div>
          <div><dt>Pair</dt><dd><code>{{ pairApiUrl }}</code></dd></div>
        </dl>
      </details>
    </template>

    <footer v-if="activeTab === 'settings' || dirty" class="tset-save-bar">
      <div><strong>{{ dirty ? "Unsaved Spud Link changes" : "Spud Link is synchronized" }}</strong></div>
      <button class="tv-button primary" type="button" :disabled="connectionBusy || !dirty" @click="save">{{ saving ? "Saving…" : "Save Spud Link settings" }}</button>
    </footer>

    <FocusedWorkspace :open="Boolean(workspace)" :title="workspaceTitle" :description="workspaceDescription" :back-label="workspaceBackLabel" @close="closeWorkspace">
      <div ref="workspaceBody" class="tm-stack tconn-detail" tabindex="-1" role="region" :aria-label="workspaceTitle">
        <div v-if="error || notice" class="tv-notice" :class="{ error: Boolean(error) }" :role="error ? 'alert' : 'status'">{{ error || notice }}</div>

        <div v-if="workspace?.page === 'pair'" class="tm-workspace-list">
          <article v-for="(kind, role) in pairingKinds" :key="role" class="tm-workspace-row">
            <div class="tconn-row-identity">
              <span class="tconn-mark"><UiIcon :name="kind.icon" /></span>
              <div><strong>{{ kind.label }}</strong><small>{{ kind.description }}</small></div>
            </div>
            <button class="tv-button" type="button" :aria-label="'Pair ' + kind.label" @click="openWorkspace({ page: 'pair-role', role })">{{ kind.setup }}</button>
          </article>
        </div>

        <template v-else-if="workspace?.page === 'pair-role'">
          <form v-if="workspace.role === 'little_spud'" class="tm-form-card tconn-card" @submit.prevent="startPairing('little_spud')">
            <fieldset class="tconn-fields" :disabled="connectionBusy">
              <label class="tm-field">
                <span class="tm-field-label">Home / LAN URL</span>
                <input v-model="draft.home_url" type="url" placeholder="http://tater.local:8501" required @input="markDirty" />
                <small>The app uses this address on your home network.</small>
              </label>
              <label class="tm-field">
                <span class="tm-field-label">Away / Tater Tunnel URL</span>
                <input v-model="draft.public_url" type="url" placeholder="https://your-tater-tunnel.example" @input="markDirty" />
                <small>Optional address for use away from home.</small>
              </label>
            </fieldset>
            <div class="tm-inline-actions"><button class="tv-button primary" type="submit" :disabled="connectionBusy">Show Tater App QR</button></div>
          </form>
          <section v-else-if="workspace.role === 'spudlet'" class="tm-form-card tconn-card">
            <p>On the other Tater, open Connections → Use a Spud Hub. Enter this Tater’s address and the single-use pairing code.</p>
            <div class="tm-inline-actions"><button class="tv-button primary" type="button" :disabled="connectionBusy" @click="startPairing('spudlet')">Create Spudlet code</button></div>
          </section>
          <section v-else class="tm-form-card tconn-card">
            <p>Open Tater settings in Tater Open WebUI. Enter this Tater’s address and the single-use pairing code.</p>
            <div class="tm-inline-actions"><button class="tv-button primary" type="button" :disabled="connectionBusy" @click="startPairing('tater_open_webui')">Create Tater Open WebUI code</button></div>
          </section>
        </template>

        <section v-else-if="workspace?.page === 'invitation'" class="tm-form-card tconn-card tconn-invitation" aria-live="polite">
          <template v-if="pairing.phase === 'loading'">
            <h3>Creating a secure invitation…</h3>
            <p>{{ pairing.message }}</p>
          </template>
          <template v-else-if="pairing.phase === 'success'">
            <h3>Connected</h3>
            <p>{{ pairing.message }}</p>
            <button class="tv-button primary" type="button" @click="closeWorkspace(true)">View linked devices</button>
          </template>
          <template v-else-if="pairing.phase === 'error' || pairing.phase === 'expired'">
            <h3>{{ pairing.phase === "expired" ? "Invitation expired" : "Pairing failed" }}</h3>
            <p>{{ pairing.message }}</p>
            <button class="tv-button" type="button" :disabled="connectionBusy" @click="startPairing(workspace.role)">Create a new invitation</button>
          </template>
          <template v-else-if="pairing.phase === 'waiting'">
            <img v-if="workspace.role === 'little_spud'" class="tconn-qr" :src="pairing.qr" alt="Tater App pairing QR code" />
            <template v-else>
              <div class="tm-inline-actions tconn-code">
                <code>{{ pairing.code }}</code><button class="tv-button" type="button" @click="copyPairingCode">Copy code</button>
              </div>
              <p>Connection address <code>{{ draft.home_url }}</code></p>
            </template>
            <p>{{ pairing.message }}</p>
            <small>Waiting for connection<template v-if="pairing.expiresAt"> · Expires {{ new Date(pairing.expiresAt * 1000).toLocaleTimeString([], { hour: "numeric", minute: "2-digit" }) }}</template></small>
          </template>
        </section>

        <template v-else-if="workspace?.page === 'device' && selectedNode">
          <section class="tm-form-card tconn-card">
            <h3>Connection details</h3>
            <dl class="tm-workspace-facts">
              <div><dt>Type</dt><dd>{{ roleLabel(selectedNode.role) }}</dd></div>
              <div><dt>Last seen</dt><dd>{{ formatTime(selectedNode.last_seen_at) }}</dd></div>
              <div v-if="selectedNode.last_remote_addr"><dt>Address</dt><dd>{{ selectedNode.last_remote_addr }}</dd></div>
              <div v-if="selectedNode.version"><dt>Version</dt><dd>{{ selectedNode.version }}</dd></div>
              <div v-if="selectedNode.remote_mode"><dt>Mode</dt><dd>{{ selectedNode.remote_mode }}</dd></div>
            </dl>
          </section>
          <section v-if="selectedNode.role === 'little_spud'" class="tm-form-card tconn-card">
            <h3>Access</h3>
            <label class="tv-toggle tconn-switch">
              <span><strong>Allow Manage Settings</strong><small>Let this Tater App manage settings on this server.</small></span>
              <input type="checkbox" class="tv-checkbox" :checked="Boolean(selectedNode.settings_access)" :disabled="connectionBusy || !selectedNode.id" @change="toggleSettingsAccess(selectedNode, $event)" />
            </label>
          </section>
          <section class="tm-form-card tconn-card">
            <div class="tm-workspace-actions">
              <div><h3>Remove access</h3><p>This client will need to pair again.</p></div>
              <button class="tv-button danger" type="button" :disabled="connectionBusy || !selectedNode.id" @click="openWorkspace({ page: 'revoke', id: nodeKey(selectedNode) })">Revoke connection</button>
            </div>
          </section>
        </template>

        <section v-else-if="workspace?.page === 'revoke' && selectedNode" class="tm-form-card tconn-card">
          <p>{{ nodeName(selectedNode) }} will need to pair again.</p>
          <div class="tm-inline-actions">
            <button class="tv-button" type="button" @click="closeWorkspace()">Cancel</button>
            <button class="tv-button danger" type="button" :disabled="connectionBusy" @click="revoke(selectedNode)">{{ revokingNode ? "Revoking…" : "Revoke access" }}</button>
          </div>
        </section>

        <section v-else-if="workspace?.page === 'disconnect'" class="tm-form-card tconn-card">
          <p>This Tater will need a new pairing code to reconnect.</p>
          <div class="tm-inline-actions">
            <button class="tv-button" type="button" @click="closeWorkspace()">Cancel</button>
            <button class="tv-button danger" type="button" :disabled="connectionBusy || !hubConnected" @click="disconnect">{{ saving ? "Disconnecting…" : "Disconnect Hub" }}</button>
          </div>
        </section>

        <template v-else-if="workspace?.page === 'routing'">
          <section class="tm-form-card tconn-card">
            <label class="tv-toggle tconn-switch">
              <span><strong>Use Hub for all models</strong><small>Sets all routing choices to Spud Hub when saved.</small></span>
              <input v-model="draft.model_routing_enabled" class="tv-checkbox" type="checkbox" :disabled="connectionBusy" @change="markDirty" />
            </label>
          </section>

          <section v-for="group in routeGroups" :key="group.label" class="tm-form-card tconn-card">
            <h3>{{ group.label }}</h3>
            <div class="tconn-setting-list">
              <div v-for="spec in group.specs" :key="spec.id" class="tconn-route">
                <div><strong>{{ spec.label }}</strong><small>{{ spec.note }}</small></div>
                <div>
                  <span v-if="spec.id === 'llm'" class="tconn-route-target">Spud Hub</span>
                  <select v-else :value="routeValue(spec.id)" :aria-label="spec.label" :disabled="draft.model_routing_enabled || connectionBusy" @change="draft.routes[spec.id] = ($event.target as HTMLSelectElement).value; markDirty()">
                    <option value="auto">Auto</option>
                    <option value="hub">Spud Hub</option>
                    <option value="local">This Tater</option>
                  </select>
                  <small>{{ routeUsesHub(spec.id) ? "Loaded on Spud Hub" : spec.id === "llm" ? "When a Hub is connected" : "Runs on this Tater" }}</small>
                </div>
              </div>
            </div>
          </section>

          <footer class="tset-workspace-footer">
            <span>{{ dirty ? "Unsaved Spud Link changes" : "Spud Link is synchronized" }}</span>
            <button class="tv-button primary" type="button" :disabled="connectionBusy || !dirty" @click="save">{{ saving ? "Saving…" : "Save model routing" }}</button>
          </footer>
        </template>

        <p v-else class="tv-notice">This device is no longer linked.</p>
      </div>
    </FocusedWorkspace>
  </section>
</template>

<style scoped>
.tconn-resource, .tconn-detail { min-width: 0; }
.tm-workspace-row > .tconn-row-identity { display: flex; align-items: center; gap: 10px; }
.tconn-row-identity > div { display: grid; min-width: 0; gap: 3px; }
.tconn-mark {
  display: grid;
  place-items: center;
  flex: 0 0 35px;
  width: 35px;
  height: 35px;
  border-radius: 8px;
  background: var(--tv-accent-soft);
  color: var(--accent-soft);
}
.tm-inline-actions :deep(.workspace-icon) { vertical-align: middle; margin-inline-end: 4px; }
.tconn-card { align-content: start; }
.tconn-card > header { margin: 0; align-items: center; }
.tconn-card > header p { margin-top: 4px; overflow-wrap: anywhere; }
.tconn-fields, .tconn-setting-list { min-width: 0; padding: 0; margin: 0; border: 0; }
.tconn-fields { display: grid; gap: 12px; grid-template-columns: repeat(2, minmax(0, 1fr)); }
.tconn-switch { justify-content: space-between; align-items: center; border: 0; border-radius: 0; background: transparent; padding: 9px 0; }
.tconn-switch input { flex: 0 0 auto; }
.tconn-switch + .tconn-switch, .tconn-route + .tconn-route { border-top: 1px solid var(--line); }
.tconn-switch:first-child { padding-top: 0; }
.tconn-switch:last-child { padding-bottom: 0; }
.tconn-endpoints dl { margin-top: 10px; }
.tconn-endpoints code { overflow-wrap: anywhere; }
.tconn-route { display: grid; grid-template-columns: minmax(0, 1fr) minmax(130px, 175px); align-items: center; gap: 8px 15px; padding: 9px 0; }
.tconn-route > div { display: grid; min-width: 0; gap: 3px; }
.tconn-route small, .tconn-invitation small { color: var(--tv-muted); }
.tconn-route-target { justify-self: start; border-radius: 999px; background: var(--panel-2); padding: 4px 9px; font-size: 12px; }
.tconn-invitation { justify-items: center; text-align: center; }
.tconn-qr { width: min(218px, 100%); height: auto; padding: 10px; background: #fff; border: 1px solid var(--line); border-radius: 10px; }
.tconn-code { justify-content: center; }
.tconn-code code { padding: 6px 10px; border: 1px solid var(--line); border-radius: 8px; background: var(--panel-2); user-select: all; }
.tconn-code code, .tconn-invitation p { overflow-wrap: anywhere; }
@media (max-width: 570px) {
  .tconn-fields, .tconn-route { grid-template-columns: minmax(0, 1fr); }
}
</style>
