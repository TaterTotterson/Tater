<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, ref, watch } from "vue";
import { getJson, postJson } from "../shared/api";
import { useShopRefresh } from "../shared/shopUpdates";
import CatalogToolbar from "../shared/CatalogToolbar.vue";
import UiIcon from "../shared/UiIcon.vue";
import { catalogMatches } from "../shared/catalogSearch";
import IntegrationIdentity from "./IntegrationIdentity.vue";
import type { IntegrationSettingsPayload, IntegrationsMountOptions, JsonRow } from "./types";

const props = defineProps<{
  state: { settings: IntegrationSettingsPayload };
  options: IntegrationsMountOptions;
}>();

type InstalledRow = { id: string; shop: JsonRow | null; integration: JsonRow | null };

const tabs = [
  { id: "manager", label: "Connections", icon: "plug" },
  { id: "devices", label: "Devices", icon: "server" },
  { id: "rooms", label: "Rooms", icon: "folder" },
  { id: "runtime", label: "Activity", icon: "activity" },
];
const shopTabs = [{ id: "installed", label: "Installed" }, { id: "store", label: "Shop" }, { id: "manage", label: "Manage" }, { id: "repos", label: "Repositories" }];
const searchQuery = ref("");
const validTabs = ["manager", "devices", "rooms", "runtime"];
const activeTab = ref(validTabs.includes(props.options.initialTab || "") ? String(props.options.initialTab) : "manager");
const shopTab = ref("installed");
const busy = ref("");
const status = ref("");
const error = ref("");
const activeCategory = ref("");
const deviceRoomFilter = ref("");
const deviceIntegrationFilter = ref("");
const settingsRow = ref<InstalledRow | null>(null);
const settingsIntegration = computed(() => settingsRow.value?.integration || null);
const settingsSection = ref("settings");
const backButton = ref<HTMLButtonElement | null>(null);
const workspace = ref<HTMLElement | null>(null);
let settingsTrigger: HTMLElement | null = null;
const fieldValues = ref<Record<string, any>>({});
const purgeIds = ref<Record<string, boolean>>({});
const repoName = ref("");
const repoUrl = ref("");
const draftRepos = ref<JsonRow[]>([]);
const registry = ref<JsonRow>(props.state.settings.integration_device_registry || {});
const runtime = ref<JsonRow>(props.state.settings.integration_runtime || {});
const runtimeStates = ref<JsonRow>({});
const runtimeEvents = ref<JsonRow>({});
const newRoomName = ref("");
const addingRoom = ref(false);
const activeRoom = ref("");
const roomBeforeDeviceMove = ref<JsonRow | null>(null);
const roomNameDraft = ref("");
const roomPlayerDraft = ref("");
const deviceEditor = ref<{ device: JsonRow; name: string; room: string } | null>(null);
const showingSettings = computed(() => Boolean(settingsRow.value || deviceEditor.value));
let activityTimer = 0;
let registryRefreshRunning = false;
let registryWarmupRunning = false;
let disposed = false;

const settings = computed(() => props.state.settings || {});
const integrations = computed(() => (Array.isArray(settings.value.integrations) ? settings.value.integrations : []));
const shop = computed(() => settings.value.integration_shop || {});
const updateWarning = useShopRefresh("integrations", props.options.endpoints.shop, shop, busy, () => activeTab.value === "manager" ? shopTab.value : "");
const installed = computed(() => (Array.isArray(shop.value.installed) ? shop.value.installed : []));
const available = computed(() => (Array.isArray(shop.value.catalog) ? shop.value.catalog.filter((row: JsonRow) => !row.installed) : []));
const updates = computed(() => installed.value.filter((row: JsonRow) => row.update_available));
const integrationById = computed(() => new Map(integrations.value.map((row: JsonRow) => [canonicalId(row.id), row])));
const installedRuntimeRows = computed(() => {
  const seen = new Set<string>();
  const rows: InstalledRow[] = installed.value.map((shopRow: JsonRow) => {
    const id = text(shopRow.id || shopRow.module_key || shopRow.key);
    seen.add(canonicalId(id));
    return { id, shop: shopRow, integration: integrationById.value.get(canonicalId(id)) || null };
  });
  integrations.value.forEach((integration: JsonRow) => {
    const id = text(integration.id);
    if (id && !seen.has(canonicalId(id))) rows.push({ id, shop: null, integration });
  });
  return rows;
});
const connections = computed(() => installedRuntimeRows.value.map((row) => ({ ...row, health: connectionHealth(row) }))
  .sort((a, b) => Number(b.health.kind === "attention") - Number(a.health.kind === "attention") || integrationName(a).localeCompare(integrationName(b))));
const filteredInstalledRows = computed(() => connections.value.filter((row) => catalogMatches(searchQuery.value, row.id, integrationName(row), integrationDescription(row), row.health.label, row.integration?.capabilities || [])));
const filteredAvailable = computed(() => available.value.filter((row: JsonRow) => catalogMatches(searchQuery.value, row.id, row.name, row.description, row.source_label)));
const filteredManaged = computed(() => installed.value.filter((row: JsonRow) => catalogMatches(searchQuery.value, row.id, row.name, row.description, row.source_label)));
const categories = computed(() => (Array.isArray(registry.value.categories) ? registry.value.categories.filter((row: JsonRow) => Number(row.device_count || 0) > 0) : []));
const deviceQuery = ref("");
const allDevices = computed<JsonRow[]>(() => {
  if (Array.isArray(registry.value.devices)) return registry.value.devices;
  const devices: JsonRow[] = rooms.value.flatMap((room: JsonRow) => room.devices || []);
  if (devices.length) return devices;
  const fromCategories: JsonRow[] = categories.value.flatMap((category: JsonRow) =>
    category.devices || (category.rooms || []).flatMap((room: JsonRow) => room.devices || []));
  return [...new Map(fromCategories.map((device) => [deviceKey(device), device])).values()];
});
const deviceProviders = computed(() => [...new Map(allDevices.value.map((device) =>
  [canonicalId(deviceIntegration(device)), text(device.integration_name || deviceIntegration(device))] as const))]
  .filter(([id]) => id).sort((a, b) => a[1].localeCompare(b[1])));
const deviceCounts = computed(() => {
  const counts = new Map<string, number>();
  for (const device of allDevices.value) {
    const id = canonicalId(deviceIntegration(device));
    counts.set(id, (counts.get(id) || 0) + 1);
  }
  return counts;
});
const matchingDevices = computed(() => {
  const category = categories.value.find((row: JsonRow) => text(row.id) === activeCategory.value);
  const categoryDevices: JsonRow[] = category?.devices || (category?.rooms || []).flatMap((room: JsonRow) => room.devices || []);
  const categoryKeys = new Set(categoryDevices.map(deviceKey));
  return allDevices.value.filter((device) =>
    (!activeCategory.value || device.category_ids?.includes(activeCategory.value) || categoryKeys.has(deviceKey(device))) &&
    (!deviceRoomFilter.value || deviceRoomFilter.value === deviceRoom(device)) &&
    (!deviceIntegrationFilter.value || deviceIntegrationFilter.value === canonicalId(deviceIntegration(device))) &&
    catalogMatches(deviceQuery.value, displayName(device), device.integration_name, device.integration_id, device.type,
      device.ref, device.id, device.room, device.area, deviceFeatures(device)));
});
const settingsSteps = computed<JsonRow[]>(() => {
  const integration = settingsIntegration.value;
  if (!integration) return [];
  const fields = Array.isArray(integration.fields) ? integration.fields : [];
  const actions = Array.isArray(integration.actions) ? integration.actions : [];
  const definitions = Array.isArray(integration.settings_steps) ? integration.settings_steps : [];
  if (!definitions.length) return [{ id: "settings", fields, actions }];

  const fieldByKey = new Map(fields.map((field: JsonRow) => [text(field.key), field]));
  const actionById = new Map(actions.map((action: JsonRow) => [text(action.id), action]));
  const usedFields = new Set<string>();
  const usedActions = new Set<string>();
  const steps: JsonRow[] = definitions.map((definition: JsonRow, index: number) => {
    const stepFields = (Array.isArray(definition.fields) ? definition.fields : []).map((key: unknown) => {
      const id = text(key);
      usedFields.add(id);
      return fieldByKey.get(id);
    }).filter((field: JsonRow | undefined): field is JsonRow => Boolean(field));
    const stepActions = (Array.isArray(definition.actions) ? definition.actions : []).map((key: unknown) => {
      const id = text(key);
      usedActions.add(id);
      return actionById.get(id);
    }).filter((action: JsonRow | undefined): action is JsonRow => Boolean(action));
    return { ...definition, id: text(definition.id) || `step-${index + 1}`, fields: stepFields, actions: stepActions };
  });
  const extraFields = fields.filter((field: JsonRow) => !usedFields.has(text(field.key)));
  const extraActions = actions.filter((action: JsonRow) => !usedActions.has(text(action.id)));
  if (extraFields.length || extraActions.length) steps.push({ id: "other", title: "Other settings", fields: extraFields, actions: extraActions });
  return steps.filter((step: JsonRow) => step.fields.length || step.actions.length);
});
const rooms = computed(() => {
  const rows = Array.isArray(registry.value.rooms) ? registry.value.rooms.slice() : [];
  const extra = Array.isArray(registry.value.room_overrides?.rooms) ? registry.value.room_overrides.rooms : [];
  const seen = new Set(rows.map((row: JsonRow) => text(row.id)));
  extra.forEach((row: JsonRow) => { if (!seen.has(text(row.id))) rows.push({ ...row, devices: [], categories: [], source: "tater" }); });
  return rows.sort((a: JsonRow, b: JsonRow) => Number(roomId(a) === "unassigned") - Number(roomId(b) === "unassigned") || text(a.name).localeCompare(text(b.name)));
});
const roomChoices = computed(() => {
  const sourceRoom = roomBeforeDeviceMove.value;
  if (!sourceRoom || rooms.value.some((room: JsonRow) => roomId(room) === roomId(sourceRoom))) return rooms.value;
  return [...rooms.value, sourceRoom];
});
const selectedRoom = computed<JsonRow | null>(() => roomChoices.value.find((room: JsonRow) => roomId(room) === activeRoom.value) || null);
const liveEditedDevice = computed(() => {
  const device = deviceEditor.value?.device;
  if (!device) return null;
  return allDevices.value.find((row) => deviceKey(row) === deviceKey(device)) || device;
});
const connectedCount = computed(() => connections.value.filter((row) => row.health.kind === "connected").length);
const attentionCount = computed(() => connections.value.filter((row) => row.health.kind === "attention").length);
const enabledCount = computed(() => connections.value.filter((row) => row.health.kind === "enabled").length);
const backLabel = computed(() => activeTab.value === "rooms" ? `Back to ${selectedRoom.value?.name || "rooms"}`
  : activeTab.value === "devices" ? "Back to devices" : activeTab.value === "runtime" ? "Back to activity" : "Back to connections");
const mediaPlayers = computed(() => (Array.isArray(registry.value.room_media_player_options) ? registry.value.room_media_player_options : []));
const recentEvents = computed(() => {
  const rows = Array.isArray(runtimeEvents.value.events) ? runtimeEvents.value.events : [];
  return rows.filter((row: JsonRow) => {
    const kind = text(row.kind || row.type).toLowerCase();
    return !["snapshot", "poll", "heartbeat", "runtime_status"].some((token) => kind.includes(token));
  }).sort((a: JsonRow, b: JsonRow) => Number(b.ts || 0) - Number(a.ts || 0)).slice(0, 40);
});

function text(value: unknown): string { return String(value ?? "").trim(); }
function canonicalId(value: unknown): string { const id = text(value); return id === "ecobee_homekit" ? "homekit" : id; }
function encode(value: unknown): string { return encodeURIComponent(text(value)); }
function optionValue(option: unknown): string {
  if (option && typeof option === "object") {
    const row = option as JsonRow;
    return text(row.value ?? row.id ?? row.key ?? row.label);
  }
  return text(option);
}
function optionLabel(option: unknown): string {
  if (option && typeof option === "object") {
    const row = option as JsonRow;
    return text(row.label ?? row.name ?? row.title ?? optionValue(row));
  }
  return text(option);
}
function notify(message: string, tone = "success") {
  error.value = tone === "error" ? message : "";
  status.value = tone === "error" ? "" : message;
  props.options.onToast?.(message, tone);
}
function displayName(row: JsonRow): string { return text(row.name || row.friendly_name || row.label || row.title || row.id || row.ref || "Device"); }
function roomId(row: JsonRow): string { return text(row.id || "unassigned") || "unassigned"; }
function deviceId(row: JsonRow): string { return text(row.id || row.ref); }
function deviceIntegration(row: JsonRow): string { return text(row.integration_id); }
function deviceKey(row: JsonRow): string { return `${canonicalId(deviceIntegration(row))}:${deviceId(row)}`; }
function deviceRoom(row: JsonRow): string {
  return text(row.room_id) || roomId(rooms.value.find((room: JsonRow) => text(room.name) === text(row.room || row.area)) || {});
}
function deviceFeatures(row: JsonRow): string[] {
  const values = row.features?.length ? row.features : row.actions || row.capabilities;
  return Array.isArray(values) ? values.map((value) => text(value).replaceAll("_", " ")).filter(Boolean) : [];
}
function deviceDescription(row: JsonRow): string {
  return [row.integration_name || deviceIntegration(row), text(row.type).replaceAll("_", " ")].filter(Boolean).join(" · ");
}
function integrationName(row: InstalledRow): string { return text(row.integration?.name || row.shop?.name || row.id); }
function integrationDescription(row: InstalledRow): string { return text(row.integration?.description || row.shop?.description); }
function integrationIcon(id: unknown): string {
  switch (canonicalId(id)) {
    case "unifi_protect": return "eye";
    case "unifi_network": return "shield";
    case "hue": return "sun";
    case "sonos":
    case "google_cast": return "music";
    case "homeassistant":
    case "homekit": return "dashboard";
    case "shelly": return "activity";
    default: return "plug";
  }
}
function connectionHealth(row: InstalledRow) {
  if (row.shop?.enabled === false) return { kind: "disabled", label: "Disabled", detail: "" };
  const id = canonicalId(row.id);
  const provider = id === "homekit" ? "ecobee_homekit" : id;
  const prefixes = [provider, id];
  const connected = prefixes.some((prefix) => ["connected", "ws_connected", "poll_connected", "eventstream_connected"]
    .some((key) => runtime.value[`${prefix}_${key}`] === true));
  if (connected) return { kind: "connected", label: "Connected", detail: "" };
  const detail = prefixes.map((prefix) => text(runtime.value[`${prefix}_last_error`])).find(Boolean);
  if (detail) return { kind: "attention", label: "Needs attention", detail };
  return { kind: "enabled", label: "Enabled", detail: "" };
}
function hasIntegrationSettings(row: InstalledRow): boolean {
  return Boolean(row.integration?.fields?.length || row.integration?.actions?.length);
}
function integrationSettingsLabel(row: InstalledRow): string {
  if (!hasIntegrationSettings(row)) return "Details";
  if (connectionHealth(row).kind === "attention" && row.integration?.actions?.some((action: JsonRow) => text(action.id) === "reconnect")) return "Reconnect";
  return "Settings";
}
function fieldValue(integration: JsonRow, field: JsonRow): unknown {
  const raw = integration.values && Object.prototype.hasOwnProperty.call(integration.values, field.key) ? integration.values[field.key] : field.default ?? "";
  if (text(field.type).toLowerCase() === "checkbox") {
    if (typeof raw === "string") return ["1", "true", "yes", "on"].includes(raw.trim().toLowerCase());
    return Boolean(raw);
  }
  return raw;
}
function collectedFieldValues(integration: JsonRow): JsonRow {
  const values: JsonRow = {};
  (Array.isArray(integration.fields) ? integration.fields : []).forEach((field: JsonRow) => {
    const key = text(field.key);
    if (!key || field.readonly || field.read_only) return;
    const value = fieldValues.value[key];
    values[key] = text(field.type).toLowerCase() === "number" ? Number(value ?? field.default ?? 0) : value;
  });
  return values;
}
function actionDisabled(action: JsonRow): boolean {
  if (Boolean(busy.value)) return true;
  const required = Array.isArray(action.requires) ? action.requires : [];
  return required.some((key: unknown) => !text(fieldValues.value[text(key)]));
}
function eventPayload(row: JsonRow): JsonRow { return row.payload && typeof row.payload === "object" ? row.payload : {}; }
function eventTitle(row: JsonRow): string {
  const body = eventPayload(row);
  return text(body.name || body.friendly_name || body.device_name || body.entity_name || body.entity_id || body.ref || row.provider || "Device change");
}
function eventState(row: JsonRow): string {
  const body = eventPayload(row);
  const value = body.state ?? body.value ?? body.status ?? body.current_state ?? row.kind ?? "changed";
  return text(value).replaceAll("_", " ");
}
function relativeTime(value: unknown): string {
  const seconds = Math.max(0, Date.now() / 1000 - Number(value || 0));
  if (seconds < 60) return "now";
  if (seconds < 3600) return `${Math.floor(seconds / 60)}m ago`;
  if (seconds < 86400) return `${Math.floor(seconds / 3600)}h ago`;
  return `${Math.floor(seconds / 86400)}d ago`;
}

async function refreshSettings(quiet = false) {
  if (!quiet) busy.value = "Refreshing integrations…";
  error.value = "";
  try {
    props.state.settings = await getJson<IntegrationSettingsPayload>(props.options.endpoints.settings);
    registry.value = props.state.settings.integration_device_registry || registry.value;
    runtime.value = props.state.settings.integration_runtime || runtime.value;
    draftRepos.value = Array.isArray(props.state.settings.integration_shop?.repos?.additional)
      ? props.state.settings.integration_shop.repos.additional.map((row: JsonRow) => ({ ...row })) : [];
  } catch (requestError) {
    error.value = requestError instanceof Error ? requestError.message : "Integration refresh failed.";
    if (!quiet) notify(error.value, "error");
  } finally { if (!quiet) busy.value = ""; }
}

async function shopAction(action: string, id = "") {
  if (action === "remove" && !window.confirm(`Remove ${id}?${purgeIds.value[id] ? " Its saved data will also be deleted." : ""}`)) return;
  busy.value = `${action.replaceAll("-", " ")} ${id || "integrations"}…`;
  error.value = "";
  try {
    const payload: JsonRow = id ? { id } : {};
    if (action === "remove") payload.purge_redis = Boolean(purgeIds.value[id]);
    const result = await postJson<JsonRow>(`${props.options.endpoints.shop}/${action}`, payload);
    notify(text(result.message) || "Integration action completed.");
    await refreshSettings(true);
    if (settingsRow.value && id && canonicalId(settingsRow.value.id) === canonicalId(id)) {
      settingsRow.value = installedRuntimeRows.value.find((row) => canonicalId(row.id) === canonicalId(id)) || settingsRow.value;
    }
  } catch (requestError) {
    error.value = requestError instanceof Error ? requestError.message : "Integration action failed.";
    notify(error.value, "error");
  } finally { busy.value = ""; }
}

function focusSettings(event: Event) {
  settingsTrigger = event.currentTarget as HTMLElement;
  status.value = "";
  error.value = "";
  void nextTick(() => backButton.value?.focus());
}

function openSettings(row: InstalledRow, event: Event) {
  settingsRow.value = row;
  settingsSection.value = hasIntegrationSettings(row) ? "settings" : "details";
  const integration = row.integration;
  fieldValues.value = integration && Array.isArray(integration.fields)
    ? Object.fromEntries(integration.fields.map((field: JsonRow) => [text(field.key), fieldValue(integration, field)])) : {};
  focusSettings(event);
}

function openDeviceSettings(device: JsonRow, event: Event) {
  deviceEditor.value = { device, name: displayName(device), room: deviceRoom(device) };
  settingsSection.value = "settings";
  focusSettings(event);
}

function closeSettings(restoreFocus = true) {
  settingsRow.value = null;
  deviceEditor.value = null;
  fieldValues.value = {};
  const trigger = settingsTrigger;
  settingsTrigger = null;
  status.value = "";
  error.value = "";
  if (restoreFocus) void nextTick(() => {
    const fallback = workspace.value?.querySelector<HTMLElement>('.ti-room-picker [aria-pressed="true"]')
      || workspace.value?.querySelector<HTMLElement>('.ti-navigation [aria-current="page"]');
    (trigger?.isConnected ? trigger : fallback)?.focus();
  });
}

function showIntegrationDevices(row: InstalledRow) {
  activeCategory.value = "";
  deviceRoomFilter.value = "";
  deviceIntegrationFilter.value = canonicalId(row.id);
  deviceQuery.value = "";
  selectTab("devices");
  void nextTick(() => workspace.value?.querySelector<HTMLInputElement>('input[aria-label="Search devices"]')?.focus());
}

async function saveIntegrationSettings() {
  const integration = settingsIntegration.value;
  if (!integration || busy.value) return;
  busy.value = `Saving ${displayName(integration)}…`;
  try {
    await postJson<JsonRow>(`${props.options.endpoints.integrationSettings}/${encode(integration.id)}/settings`, { settings: collectedFieldValues(integration) });
    await refreshSettings(true);
    const updated = installedRuntimeRows.value.find((row) => canonicalId(row.id) === canonicalId(integration.id));
    if (updated?.integration && settingsIntegration.value === integration) {
      settingsRow.value = updated;
      const savedIntegration = updated.integration;
      fieldValues.value = Object.fromEntries((savedIntegration.fields || []).map((field: JsonRow) => [text(field.key), fieldValue(savedIntegration, field)]));
    }
    if (!error.value) notify(`${displayName(integration)} settings saved.`);
  } catch (requestError) { notify(requestError instanceof Error ? requestError.message : "Settings save failed.", "error"); }
  finally { busy.value = ""; }
}

async function runIntegrationAction(action: JsonRow) {
  const integration = settingsIntegration.value;
  if (!integration || busy.value) return;
  busy.value = text(action.status || `Running ${action.label || action.id}…`);
  try {
    const result = await postJson<JsonRow>(`${props.options.endpoints.integrationActions}/${encode(integration.id)}/actions/${encode(action.id)}`, { payload: collectedFieldValues(integration) });
    const returnedValues = result.values && typeof result.values === "object" ? result.values : result;
    const fieldKeys = new Set((integration.fields || []).map((field: JsonRow) => text(field.key)));
    fieldValues.value = { ...fieldValues.value, ...Object.fromEntries(Object.entries(returnedValues).filter(([key]) => fieldKeys.has(key))) };
    notify(text(result.message) || `${action.label || action.id} complete.`, result.ok === false ? "error" : "success");
  } catch (requestError) { notify(requestError instanceof Error ? requestError.message : "Integration action failed.", "error"); }
  finally { busy.value = ""; }
}

async function saveRepos() {
  busy.value = "Saving integration repositories…";
  try {
    await postJson<JsonRow>(`${props.options.endpoints.shop}/repos`, { repos: draftRepos.value });
    notify("Integration repositories saved.");
    await refreshSettings(true);
  } catch (requestError) { notify(requestError instanceof Error ? requestError.message : "Repository save failed.", "error"); }
  finally { busy.value = ""; }
}

function addRepo() {
  const url = repoUrl.value.trim();
  if (!url) { notify("Repo URL is required.", "error"); return; }
  if (draftRepos.value.some((row) => text(row.url).toLowerCase() === url.toLowerCase())) { notify("That repo is already added.", "error"); return; }
  draftRepos.value.push({ name: repoName.value.trim(), url });
  repoName.value = ""; repoUrl.value = ""; status.value = "Repo added. Save repositories to apply it.";
}

async function loadRegistry(forRooms = false) {
  try {
    const endpoint = forRooms ? props.options.endpoints.rooms : props.options.endpoints.deviceRegistry;
    const result = await getJson<JsonRow>(endpoint);
    registry.value = result.registry || result;
    if (text(registry.value.cache?.source) === "building") void waitForRegistryWarmup();
  } catch (requestError) { notify(requestError instanceof Error ? requestError.message : "Device load failed.", "error"); }
}

async function waitForRegistryWarmup() {
  if (registryWarmupRunning) return;
  registryWarmupRunning = true;
  try {
    for (let attempt = 0; attempt < 120 && !disposed; attempt += 1) {
      await new Promise((resolve) => window.setTimeout(resolve, 500));
      const forRooms = activeTab.value === "rooms";
      const endpoint = forRooms ? props.options.endpoints.rooms : props.options.endpoints.deviceRegistry;
      const result = await getJson<JsonRow>(endpoint);
      const nextRegistry = result.registry || result;
      if (text(nextRegistry.cache?.source) === "building") continue;
      registry.value = nextRegistry;
      return;
    }
  } catch {
    // The normal five-minute fallback or manual Refresh can retry a failed warmup.
  } finally { registryWarmupRunning = false; }
}

async function refreshRegistry(forRooms = false) {
  if (registryRefreshRunning) return;
  registryRefreshRunning = true;
  busy.value = forRooms ? "Refreshing rooms in background…" : "Refreshing devices in background…";
  try {
    const queued = await postJson<JsonRow>(`${props.options.endpoints.systemTasks}/integration_device_registry/run`);
    const startingRunCount = Number(queued.task?.run_count || 0);
    for (let attempt = 0; attempt < 120 && !disposed; attempt += 1) {
      await new Promise((resolve) => window.setTimeout(resolve, 500));
      const snapshot = await getJson<JsonRow>(props.options.endpoints.systemTasks);
      const task = (Array.isArray(snapshot.tasks) ? snapshot.tasks : []).find((row: JsonRow) => text(row.id) === "integration_device_registry");
      if (!task || task.running || Number(task.run_count || 0) <= startingRunCount) continue;
      if (text(task.last_error)) throw new Error(text(task.last_error));
      await loadRegistry(activeTab.value === "rooms");
      notify("Integration devices refreshed.");
      return;
    }
    if (!disposed) throw new Error("The integration device refresh is still running. You can follow it in System Tasks.");
  } catch (requestError) { notify(requestError instanceof Error ? requestError.message : "Device refresh failed.", "error"); }
  finally { registryRefreshRunning = false; busy.value = ""; }
}

async function applyRoomAction(action: string, payload: JsonRow) {
  const result = await postJson<JsonRow>(props.options.endpoints.rooms, { action, payload });
  registry.value = result.registry || result;
  return result;
}

async function saveOrganization(update: () => Promise<void>, message: string) {
  if (busy.value) return;
  busy.value = "Saving organization changes…";
  try {
    await update();
    notify(message);
  } catch (requestError) { notify(requestError instanceof Error ? requestError.message : "Organization update failed.", "error"); }
  finally { busy.value = ""; }
}

async function createRoom() {
  const name = text(newRoomName.value);
  if (!name) return;
  await saveOrganization(async () => {
    const result = await applyRoomAction("create_room", { name });
    activeRoom.value = text(result.room_id) || activeRoom.value;
    newRoomName.value = "";
    addingRoom.value = false;
  }, "Room added.");
}

async function saveRoom() {
  const room = selectedRoom.value;
  const name = text(roomNameDraft.value);
  const target = roomPlayerDraft.value;
  if (!room || !name) return;
  await saveOrganization(async () => {
    let id = roomId(room);
    if (name !== text(room.name)) {
      const result = await applyRoomAction("rename_room", { room_id: id, name });
      id = text(result.room_id) || id;
      activeRoom.value = id;
      await nextTick();
    }
    if (target !== text(room.preferred_media_player)) {
      roomPlayerDraft.value = target;
      if (target) await applyRoomAction("set_room_preferred_media_player", { room_id: id, room_name: name, target });
      else await applyRoomAction("clear_room_preferred_media_player", { room_id: id });
    }
  }, "Room settings saved.");
}

async function removeRoom() {
  const room = selectedRoom.value;
  if (!room || roomId(room) === "unassigned" || busy.value) return;
  const id = roomId(room);
  const moveNotice = room.devices?.length ? "\n\nDevices in this room will move to Unassigned." : "";
  if (!window.confirm(`Remove “${displayName(room)}”?${moveNotice}`)) return;

  await saveOrganization(async () => {
    await applyRoomAction("remove_room", { room_id: id });
    roomBeforeDeviceMove.value = null;
    if (moveNotice && rooms.value.some((row: JsonRow) => roomId(row) === "unassigned")) activeRoom.value = "unassigned";
  }, "Room removed.");
}

async function saveDevice(reset?: "name" | "both") {
  const editor = deviceEditor.value;
  const device = liveEditedDevice.value;
  if (!editor || !device) return;
  const name = text(editor.name);
  const room = editor.room;
  if (!reset && !name) return;
  const identity = { integration_id: deviceIntegration(device), device_id: deviceId(device) };
  await saveOrganization(async () => {
    if (reset) {
      if (device.device_name_source === "tater_override") await applyRoomAction("clear_device_name", identity);
      if (reset === "both" && device.room_source === "device_override") await applyRoomAction("clear_device_room", identity);
    } else {
      if (name !== displayName(device)) await applyRoomAction("rename_device", { ...identity, name });
      if (room !== deviceRoom(device)) {
        if (!room || room === "unassigned") await applyRoomAction("clear_device_room", identity);
        else await applyRoomAction("assign_device_room", { ...identity, room_id: room, room_name: text(rooms.value.find((row: JsonRow) => roomId(row) === room)?.name) });
      }
    }
    const saved = liveEditedDevice.value || device;
    editor.name = displayName(saved);
    if (reset !== "name") editor.room = deviceRoom(saved);
  }, reset === "name" ? "Integration name restored." : reset ? "Integration name and room restored." : "Device settings saved.");
}

async function refreshActivity(quiet = false) {
  if (!quiet) busy.value = "Refreshing activity…";
  try {
    const [runtimeResult, statesResult, eventsResult] = await Promise.all([
      getJson<JsonRow>(props.options.endpoints.runtime), getJson<JsonRow>(props.options.endpoints.runtimeStates), getJson<JsonRow>(`${props.options.endpoints.runtimeEvents}?limit=1000`),
    ]);
    runtime.value = runtimeResult.runtime || runtimeResult; runtimeStates.value = statesResult; runtimeEvents.value = eventsResult;
  } catch (requestError) { if (!quiet) notify(requestError instanceof Error ? requestError.message : "Activity refresh failed.", "error"); }
  finally { if (!quiet) busy.value = ""; }
}

function selectTab(tab: string, childTab = "") {
  if (showingSettings.value) closeSettings(false);
  activeTab.value = tab; props.options.onTabChange?.(tab);
  if (tab === "manager" && shopTabs.some(row => row.id === childTab)) selectShopTab(childTab);
}

function selectShopTab(tab: string) {
  if (shopTab.value !== tab) searchQuery.value = "";
  shopTab.value = tab;
}

defineExpose({ select: selectTab });

watch(() => props.state.settings, () => {
  registry.value = props.state.settings.integration_device_registry || registry.value;
  runtime.value = props.state.settings.integration_runtime || runtime.value;
});
watch(categories, (rows) => { if (!rows.some((row: JsonRow) => text(row.id) === activeCategory.value)) activeCategory.value = ""; });
watch(rooms, (rows, previous) => {
  const hasRoom = rows.some((row: JsonRow) => roomId(row) === activeRoom.value);
  if (hasRoom) {
    roomBeforeDeviceMove.value = null;
  } else if (!roomBeforeDeviceMove.value) {
    const prior = previous?.find((row: JsonRow) => roomId(row) === activeRoom.value);
    if (deviceEditor.value && activeTab.value === "rooms" && prior) roomBeforeDeviceMove.value = { ...prior, devices: [] };
    else activeRoom.value = rows.length ? roomId(rows[0]) : "";
  }
  if (deviceRoomFilter.value && !rows.some((row: JsonRow) => roomId(row) === deviceRoomFilter.value)) deviceRoomFilter.value = "";
}, { immediate: true });
watch(activeRoom, () => { roomBeforeDeviceMove.value = null; });
watch([activeRoom, () => selectedRoom.value?.name], () => { roomNameDraft.value = text(selectedRoom.value?.name); }, { immediate: true });
watch([activeRoom, () => selectedRoom.value?.preferred_media_player], () => { roomPlayerDraft.value = text(selectedRoom.value?.preferred_media_player); }, { immediate: true });
watch(activeTab, (tab) => {
  window.clearInterval(activityTimer);
  if (tab === "devices") void loadRegistry(false);
  if (tab === "rooms") void loadRegistry(true);
  if (tab === "runtime") {
    void refreshActivity();
    activityTimer = window.setInterval(() => void refreshActivity(true), 10000);
  }
}, { immediate: true });
onBeforeUnmount(() => { disposed = true; window.clearInterval(activityTimer); });

draftRepos.value = Array.isArray(shop.value.repos?.additional) ? shop.value.repos.additional.map((row: JsonRow) => ({ ...row })) : [];
</script>

<template>
  <div class="tater-vue-surface ti-integrations">
    <div v-show="!showingSettings" ref="workspace" class="ti-workspace">
      <p class="ti-breadcrumb">Tater <UiIcon name="chevron" /> Integrations</p>
      <header class="tv-page-heading ti-page-heading">
        <div>
          <h1>Integrations</h1>
          <p>Connect your services and organize the devices they bring into Tater.</p>
        </div>
        <button class="tv-button primary ti-icon-button" type="button" @click="selectTab('manager'); selectShopTab('store')">
          <UiIcon name="plus" /> Add integration
        </button>
      </header>

      <nav class="tv-tabs ti-navigation" aria-label="Integration sections">
        <button v-for="tab in tabs" :key="tab.id" type="button" :class="{ active: activeTab === tab.id }"
          :aria-current="activeTab === tab.id ? 'page' : undefined" @click="selectTab(tab.id)">
          <UiIcon :name="tab.icon" /> {{ tab.label }}
        </button>
      </nav>
      <div v-if="busy || status || error" class="tv-notice" :class="{ error: Boolean(error) }" :role="error ? 'alert' : 'status'">
        {{ busy || error || status }}
      </div>

      <section v-if="activeTab === 'manager'" class="ti-section">
        <nav class="tv-mini-tabs ti-subnav" aria-label="Connections sections">
          <button v-for="tab in shopTabs" :key="tab.id" type="button" :class="{ active: shopTab === tab.id }"
            :aria-current="shopTab === tab.id ? 'page' : undefined" @click="selectShopTab(tab.id)">
            {{ tab.label }}<span v-if="tab.id === 'manage' && updates.length">{{ updates.length }}</span>
          </button>
        </nav>
        <div v-if="shop.errors?.length" class="tv-notice error" role="alert">{{ shop.errors.join(' • ') }}</div>
        <div v-if="updateWarning" class="tv-notice" role="status">{{ updateWarning }}</div>

        <template v-if="shopTab === 'installed'">
          <header class="ti-toolbar">
            <div>
              <h2>Installed integrations</h2>
              <p>
                {{ connectedCount }} connected<span v-if="attentionCount" class="ti-warning"> · {{ attentionCount }} need{{ attentionCount === 1 ? 's' : '' }} attention</span><span v-if="enabledCount"> · {{ enabledCount }} enabled</span>
              </p>
            </div>
            <div class="ti-toolbar-actions">
              <CatalogToolbar v-model="searchQuery" label="Search integrations" :count="filteredInstalledRows.length"><span /></CatalogToolbar>
              <button class="tv-button ti-icon-button" type="button" :disabled="Boolean(busy)" @click="refreshSettings()"><UiIcon name="refresh" /> Refresh</button>
            </div>
          </header>
          <div v-if="filteredInstalledRows.length" class="ti-list">
            <div class="ti-connection-head" aria-hidden="true"><span>Integration</span><span>Status</span><span>Devices</span><span></span></div>
            <article v-for="row in filteredInstalledRows" :key="row.id" class="ti-connection-row">
              <IntegrationIdentity :icon="integrationIcon(row.id)" :name="integrationName(row)" :description="integrationDescription(row)" />
              <span class="ti-connection-state" :data-state="row.health.kind">{{ row.health.label }}</span>
              <span class="ti-device-count" :aria-label="`${deviceCounts.get(canonicalId(row.id)) || 0} devices`">{{ deviceCounts.get(canonicalId(row.id)) || 0 }}</span>
              <button class="tv-button" type="button" :aria-label="`${integrationSettingsLabel(row)} for ${integrationName(row)}`" @click="openSettings(row, $event)">
                {{ integrationSettingsLabel(row) }}
              </button>
            </article>
          </div>
          <p v-else class="tv-empty">{{ searchQuery ? 'No matching integrations.' : 'No integrations installed. Add one from the Shop.' }}</p>
        </template>

        <template v-else-if="shopTab === 'store'">
          <header class="ti-toolbar">
            <div><h2>Tater Shop</h2><p>Find integrations to add new devices and services.</p></div>
            <CatalogToolbar v-model="searchQuery" label="Search the Shop" :count="filteredAvailable.length" />
          </header>
          <div v-if="filteredAvailable.length" class="ti-shop-grid">
            <article v-for="row in filteredAvailable" :key="row.id" class="ti-shop-card">
              <IntegrationIdentity :icon="integrationIcon(row.id)" :name="displayName(row)" :description="text(row.description)" />
              <details class="workspace-item-details">
                <summary>Package details</summary><code>{{ row.id }}</code>
              </details>
              <footer>
                <small>{{ row.source_label || 'Tater Shop' }}<span v-if="row.version"> · v{{ row.version }}</span></small>
                <button class="tv-button ti-icon-button" type="button" :disabled="Boolean(busy)" @click="shopAction('install', row.id)">
                  <UiIcon name="download" /> Install
                </button>
              </footer>
            </article>
          </div>
          <p v-else class="tv-empty">{{ searchQuery ? 'No matching integrations.' : 'No additional integrations are available.' }}</p>
        </template>

        <template v-else-if="shopTab === 'manage'">
          <header class="ti-toolbar">
            <div>
              <h2>Manage integrations</h2>
              <p>{{ updates.length ? `${updates.length} update${updates.length === 1 ? '' : 's'} available` : 'All integrations are up to date.' }}</p>
            </div>
            <div class="ti-toolbar-actions">
              <CatalogToolbar v-model="searchQuery" label="Search installed integrations" :count="filteredManaged.length"><span /></CatalogToolbar>
              <button v-if="updates.length" class="tv-button primary ti-icon-button" type="button" :disabled="Boolean(busy)" @click="shopAction('update-all')"><UiIcon name="arrow-up" /> Update all</button>
            </div>
          </header>
          <div v-if="filteredManaged.length" class="ti-list">
            <article v-for="row in filteredManaged" :key="row.id" class="ti-list-row">
              <IntegrationIdentity :icon="integrationIcon(row.id)" :name="displayName(row)"
                :description="`v${row.installed_ver || '0.0.0'} · ${row.update_available ? `v${row.store_ver || '—'} available` : 'Up to date'}`" />
              <div class="ti-row-actions">
                <button v-if="row.update_available" class="tv-button" type="button" :disabled="Boolean(busy)" @click="shopAction('update', row.id)">Update</button>
                <template v-if="!row.required">
                  <button class="tv-button" type="button" :disabled="Boolean(busy)" @click="shopAction(row.enabled ? 'disable' : 'enable', row.id)">{{ row.enabled ? 'Disable' : 'Enable' }}</button>
                  <label class="ti-purge"><input v-model="purgeIds[row.id]" type="checkbox" /> Delete data</label>
                  <button class="tv-button danger" type="button" :disabled="Boolean(busy)" @click="shopAction('remove', row.id)">Remove</button>
                </template>
                <span v-else class="tv-state">Required</span>
              </div>
            </article>
          </div>
          <p v-else class="tv-empty">No matching integrations.</p>
        </template>

        <template v-else>
          <header class="ti-toolbar"><div><h2>Repositories</h2><p>Choose which catalogs appear in the Shop. Add repositories you trust.</p></div></header>
          <div class="ti-list">
            <article class="ti-list-row">
              <IntegrationIdentity icon="folder" :name="text(shop.repos?.default?.name) || 'Tater Shop'" :description="text(shop.repos?.default?.url)" />
              <span class="ti-secondary">Built-in</span>
            </article>
            <article v-for="(repo, index) in draftRepos" :key="`${repo.url}-${index}`" class="ti-list-row">
              <IntegrationIdentity icon="git" :name="text(repo.name) || 'Custom repository'" :description="text(repo.url)" />
              <button class="tv-button danger" type="button" :disabled="Boolean(busy)" @click="draftRepos.splice(index, 1)">Remove</button>
            </article>
          </div>
          <form class="ti-box ti-form" @submit.prevent="addRepo">
            <div class="tv-form-grid">
              <label>Name (optional)<input v-model="repoName" type="text" placeholder="Community integrations" /></label>
              <label>Repository manifest URL<input v-model="repoUrl" type="url" placeholder="https://example.com/integrations.json" /></label>
            </div>
            <div class="ti-form-actions">
              <button class="tv-button" type="submit" :disabled="Boolean(busy)">Add repository</button>
              <button class="tv-button primary" type="button" :disabled="Boolean(busy)" @click="saveRepos">Save repositories</button>
            </div>
          </form>
        </template>
      </section>

      <section v-else-if="activeTab === 'devices'" class="ti-section">
        <header class="ti-toolbar">
          <div><h2>Devices · {{ allDevices.length }}</h2></div>
          <button class="tv-button ti-icon-button" type="button" :disabled="Boolean(busy)" @click="refreshRegistry(false)"><UiIcon name="refresh" /> Refresh</button>
        </header>
        <div class="ti-device-filters">
          <CatalogToolbar v-model="deviceQuery" label="Search devices" :count="matchingDevices.length"><span /></CatalogToolbar>
          <select v-model="activeCategory" aria-label="Device category">
            <option value="">All categories</option>
            <option v-for="category in categories" :key="category.id" :value="text(category.id)">{{ category.name || category.id }}</option>
          </select>
          <select v-model="deviceRoomFilter" aria-label="Device room">
            <option value="">All rooms</option>
            <option v-for="room in rooms" :key="roomId(room)" :value="roomId(room)">{{ room.name || 'Unassigned' }}</option>
          </select>
          <select v-model="deviceIntegrationFilter" aria-label="Device integration">
            <option value="">All integrations</option>
            <option v-for="[id, name] in deviceProviders" :key="id" :value="id">{{ name }}</option>
          </select>
        </div>
        <div v-if="registry.errors?.length" class="tv-notice error" role="alert">{{ registry.errors.join(' • ') }}</div>
        <div v-if="matchingDevices.length" class="ti-list">
          <article v-for="device in matchingDevices" :key="deviceKey(device)" class="ti-list-row">
            <IntegrationIdentity :icon="integrationIcon(deviceIntegration(device))" :name="displayName(device)"
              :description="[text(device.room || device.area) || 'Unassigned', text(device.integration_name || deviceIntegration(device))].filter(Boolean).join(' · ')" />
            <div class="ti-row-actions">
              <span v-if="device.state != null || device.status" class="ti-secondary">{{ device.state ?? device.status }}</span>
              <button class="tv-button" type="button" :aria-label="`Settings for ${displayName(device)}`" @click="openDeviceSettings(device, $event)">Settings</button>
            </div>
          </article>
        </div>
        <p v-else class="tv-empty">{{ allDevices.length ? 'No matching devices.' : 'No devices are available from enabled integrations yet.' }}</p>
      </section>

      <section v-else-if="activeTab === 'rooms'" class="ti-section">
        <header class="ti-toolbar">
          <div><h2>Rooms</h2><p>Assign devices and choose where replies play.</p></div>
          <div class="ti-toolbar-actions">
            <button class="tv-button ti-icon-button" type="button" :disabled="Boolean(busy)" @click="refreshRegistry(true)"><UiIcon name="refresh" /> Refresh</button>
            <button class="tv-button ti-icon-button" type="button" :aria-expanded="addingRoom" @click="addingRoom = !addingRoom"><UiIcon name="plus" /> Add room</button>
          </div>
        </header>
        <form v-if="addingRoom" class="ti-box ti-form ti-new-room" @submit.prevent="createRoom">
          <label class="ti-field">Room name<input v-model="newRoomName" required placeholder="e.g. Workshop" /></label>
          <button class="tv-button primary" type="submit" :disabled="Boolean(busy)">Create room</button>
        </form>
        <div v-if="selectedRoom" class="ti-room-grid">
          <nav class="ti-list ti-room-picker" aria-label="Rooms">
            <button v-for="room in roomChoices" :key="roomId(room)" type="button" :aria-pressed="roomId(room) === activeRoom"
              :disabled="Boolean(busy)" @click="activeRoom = roomId(room)">
              <UiIcon name="folder" /><span>{{ room.name || 'Unassigned' }}</span><small>{{ room.devices?.length || 0 }}</small>
            </button>
          </nav>
          <div class="ti-section">
            <section class="ti-box ti-form">
              <h2>{{ selectedRoom.name || 'Unassigned' }}</h2>
              <form v-if="roomId(selectedRoom) !== 'unassigned'" class="ti-form" @submit.prevent="saveRoom">
                <div class="tv-form-grid">
                  <label>Room name<input v-model="roomNameDraft" required :disabled="Boolean(busy)" /></label>
                  <label>
                    Preferred playback
                    <select v-model="roomPlayerDraft" :disabled="Boolean(busy)">
                      <option value="">Use the default device</option>
                      <option v-if="roomPlayerDraft && !mediaPlayers.some((row: JsonRow) => text(row.value) === roomPlayerDraft)" :value="roomPlayerDraft">{{ roomPlayerDraft }} (saved)</option>
                      <option v-for="player in mediaPlayers" :key="player.value" :value="player.value">{{ player.label || player.value }}</option>
                    </select>
                  </label>
                </div>
                <div class="ti-form-actions ti-room-actions">
                  <button class="tv-button" type="submit" :disabled="Boolean(busy)">Save room</button>
                  <button class="tv-button danger" type="button" :disabled="Boolean(busy)" @click="removeRoom">Remove room</button>
                </div>
              </form>
              <p v-else class="ti-secondary">Assign these devices to a room.</p>
            </section>
            <div v-if="selectedRoom.devices?.length" class="ti-list ti-room-devices">
              <article v-for="device in selectedRoom.devices" :key="deviceKey(device)" class="ti-list-row">
                <IntegrationIdentity :icon="integrationIcon(deviceIntegration(device))" :name="displayName(device)"
                  :description="text(device.integration_name || deviceIntegration(device))" />
                <button class="tv-button" type="button" :aria-label="`Edit ${displayName(device)}`" @click="openDeviceSettings(device, $event)">Edit</button>
              </article>
            </div>
            <p v-else class="tv-empty">No devices in this room.</p>
          </div>
        </div>
        <p v-else class="tv-empty">No rooms yet.</p>
      </section>

      <section v-else class="ti-section">
        <header class="ti-toolbar">
          <div><h2>Connection health</h2></div>
          <button class="tv-button ti-icon-button" type="button" :disabled="Boolean(busy)" @click="refreshActivity()"><UiIcon name="refresh" /> Refresh</button>
        </header>
        <div v-if="connections.length" class="ti-list">
          <article v-for="row in connections" :key="row.id" class="ti-list-row">
            <IntegrationIdentity :icon="integrationIcon(row.id)" :name="integrationName(row)" :description="row.health.detail || integrationDescription(row)" />
            <div class="ti-row-actions">
              <span class="ti-connection-state" :data-state="row.health.kind">{{ row.health.label }}</span>
              <button v-if="row.health.kind === 'attention' && hasIntegrationSettings(row)" class="tv-button" type="button" @click="openSettings(row, $event)">{{ integrationSettingsLabel(row) }}</button>
            </div>
          </article>
        </div>
        <p v-else class="tv-empty">No connections to report.</p>
        <header class="ti-toolbar ti-activity-heading">
          <div><h2>Recent events</h2>
            <p v-if="runtime.last_event_seq || runtimeStates.count || runtime.state_count">{{ runtime.last_event_seq || 0 }} events · {{ runtimeStates.count ?? runtime.state_count ?? 0 }} tracked states</p>
          </div>
        </header>
        <div v-if="recentEvents.length" class="ti-list">
          <article v-for="event in recentEvents" :key="event.seq" class="ti-list-row">
            <IntegrationIdentity :icon="integrationIcon(event.provider)" :name="eventTitle(event)"
              :description="[text(integrationById.get(canonicalId(event.provider))?.name || event.provider).replaceAll('_', ' '), eventPayload(event).room || eventPayload(event).area || eventPayload(event).entity_id || eventPayload(event).ref].filter(Boolean).join(' · ')" />
            <div class="ti-row-actions">
              <span class="tv-state">{{ eventState(event) }}</span><time class="ti-secondary">{{ relativeTime(event.ts) }}</time>
            </div>
          </article>
        </div>
        <p v-else class="tv-empty">No recent device changes in the current activity window.</p>
      </section>
    </div>

    <section v-if="showingSettings" class="ti-settings-page" aria-label="Settings">
      <button ref="backButton" class="tv-button ti-back ti-icon-button" type="button" :disabled="Boolean(busy)" @click="closeSettings()">
        <UiIcon name="back" /> {{ backLabel }}
      </button>
      <header class="tv-page-heading ti-detail-heading">
        <div v-if="settingsRow" class="ti-detail-title">
          <span class="ti-icon" :data-icon="integrationIcon(settingsRow.id)"><UiIcon :name="integrationIcon(settingsRow.id)" /></span>
          <div><h1>{{ integrationName(settingsRow) }}</h1><p v-if="integrationDescription(settingsRow)">{{ integrationDescription(settingsRow) }}</p></div>
        </div>
        <div v-else-if="liveEditedDevice" class="ti-detail-title">
          <span class="ti-icon" :data-icon="integrationIcon(deviceIntegration(liveEditedDevice))"><UiIcon :name="integrationIcon(deviceIntegration(liveEditedDevice))" /></span>
          <div><h1>{{ displayName(liveEditedDevice) }}</h1><p>{{ deviceDescription(liveEditedDevice) }}</p></div>
        </div>
        <span v-if="settingsRow" class="ti-connection-state" :data-state="connectionHealth(settingsRow).kind">{{ connectionHealth(settingsRow).label }}</span>
      </header>
      <nav v-if="deviceEditor || (settingsRow && hasIntegrationSettings(settingsRow))" class="tv-tabs ti-navigation" aria-label="Settings sections">
        <button type="button" :class="{ active: settingsSection === 'settings' }" :aria-current="settingsSection === 'settings' ? 'page' : undefined" @click="settingsSection = 'settings'">
          <UiIcon name="sliders" /> {{ deviceEditor ? 'Settings' : 'Connection' }}
        </button>
        <button type="button" :class="{ active: settingsSection === 'details' }" :aria-current="settingsSection === 'details' ? 'page' : undefined" @click="settingsSection = 'details'">
          <UiIcon name="file" /> Details
        </button>
      </nav>
      <div v-if="busy || status || error" class="tv-notice" :class="{ error: Boolean(error) }" :role="error ? 'alert' : 'status'">{{ busy || error || status }}</div>

      <div class="ti-settings-content">
        <template v-if="settingsRow">
          <form v-if="settingsSection === 'settings' && settingsIntegration" class="ti-form ti-detail-form" @submit.prevent="saveIntegrationSettings">
            <h2>Connection settings</h2>
            <div v-if="connectionHealth(settingsRow).detail" class="tv-notice ti-warning">{{ connectionHealth(settingsRow).detail }}</div>
            <div class="ti-settings-steps">
              <section v-for="step in settingsSteps" :key="step.id" class="ti-settings-step">
                <header v-if="step.eyebrow || step.title || step.description">
                  <span v-if="step.eyebrow" class="tv-eyebrow">{{ step.eyebrow }}</span>
                  <h3 v-if="step.title">{{ step.title }}</h3>
                  <p v-if="step.description">{{ step.description }}</p>
                </header>
                <div v-if="step.fields?.length" class="tv-form-grid">
                  <label v-for="field in step.fields" :key="field.key" :class="{ full: field.full_width || field.type === 'textarea', readonly: field.readonly || field.read_only }">
                    <span>{{ field.label || field.key }}</span>
                    <input v-if="field.type === 'checkbox'" v-model="fieldValues[field.key]" class="tv-checkbox" type="checkbox" :disabled="Boolean(busy || field.readonly || field.read_only)" />
                    <textarea v-else-if="field.type === 'textarea'" v-model="fieldValues[field.key]" :rows="field.rows || 3" :placeholder="field.placeholder" :readonly="Boolean(field.readonly || field.read_only)" :disabled="Boolean(busy)" />
                    <select v-else-if="field.type === 'select'" v-model="fieldValues[field.key]" :disabled="Boolean(busy || field.readonly || field.read_only)">
                      <option v-for="option in field.options || []" :key="optionValue(option)" :value="optionValue(option)">{{ optionLabel(option) }}</option>
                    </select>
                    <input v-else v-model="fieldValues[field.key]" :type="['password','number','email','url'].includes(field.type) ? field.type : 'text'"
                      :min="field.min" :max="field.max" :step="field.step" :placeholder="field.placeholder" :readonly="Boolean(field.readonly || field.read_only)" :autocomplete="field.autocomplete" :disabled="Boolean(busy)" />
                    <small v-if="field.description">{{ field.description }}</small>
                  </label>
                </div>
                <div v-if="step.actions?.length" class="ti-form-actions ti-step-actions">
                  <span v-if="step.actions.length > 1" class="ti-secondary">Actions</span>
                  <button v-for="action in step.actions" :key="action.id" class="tv-button" type="button" :class="{ primary: action.primary }"
                    :disabled="actionDisabled(action)" @click="runIntegrationAction(action)">{{ action.label || action.id }}</button>
                </div>
              </section>
            </div>
            <footer v-if="settingsIntegration?.fields?.length && settingsIntegration?.settings_save !== false" class="ti-form-actions">
              <button class="tv-button primary" type="submit" :disabled="Boolean(busy)">Save settings</button>
            </footer>
          </form>
          <section v-else class="ti-box ti-form">
            <h2>Integration details</h2>
            <dl class="ti-facts">
              <div v-if="settingsRow.shop?.installed_ver"><dt>Installed version</dt><dd>v{{ settingsRow.shop.installed_ver }}</dd></div>
              <div v-if="settingsRow.shop?.store_ver"><dt>Store version</dt><dd>v{{ settingsRow.shop.store_ver }}</dd></div>
              <div v-if="settingsRow.shop?.source_label"><dt>Source</dt><dd>{{ settingsRow.shop.source_label }}</dd></div>
              <div><dt>Integration ID</dt><dd><code>{{ settingsRow.id }}</code></dd></div>
              <div><dt>Devices</dt><dd>{{ deviceCounts.get(canonicalId(settingsRow.id)) || 0 }}</dd></div>
              <div v-if="settingsIntegration?.capabilities?.length"><dt>Capabilities</dt><dd class="ti-tags"><span v-for="capability in settingsIntegration.capabilities" :key="capability">{{ capability }}</span></dd></div>
            </dl>
            <div class="ti-form-actions">
              <button v-if="settingsRow.shop && !settingsRow.shop.required" class="tv-button" type="button" :disabled="Boolean(busy)"
                @click="shopAction(settingsRow.shop.enabled ? 'disable' : 'enable', settingsRow.id)">{{ settingsRow.shop.enabled ? 'Disable integration' : 'Enable integration' }}</button>
              <button v-if="deviceCounts.get(canonicalId(settingsRow.id))" class="tv-button ti-icon-button" type="button" @click="showIntegrationDevices(settingsRow)"><UiIcon name="server" /> View devices</button>
            </div>
          </section>
        </template>

        <template v-else-if="deviceEditor && liveEditedDevice">
          <form v-if="settingsSection === 'settings'" class="ti-box ti-form ti-detail-form" @submit.prevent="saveDevice()">
            <h2>Device settings</h2>
            <div class="tv-form-grid">
              <label>Display name<input v-model="deviceEditor.name" required :disabled="Boolean(busy)" /></label>
              <label>
                Room
                <select v-model="deviceEditor.room" :disabled="Boolean(busy)">
                  <option value="unassigned">{{ deviceRoom(liveEditedDevice) !== 'unassigned' && liveEditedDevice.reported_room_id && liveEditedDevice.reported_room_id !== 'unassigned' ? 'Use integration room' : 'Unassigned' }}</option>
                  <option v-for="room in rooms.filter((room: JsonRow) => roomId(room) !== 'unassigned')" :key="roomId(room)" :value="roomId(room)">{{ room.name }}</option>
                </select>
              </label>
            </div>
            <div class="ti-form-actions">
              <button v-if="liveEditedDevice.device_name_source === 'tater_override'"
                class="tv-button" type="button" :disabled="Boolean(busy)" @click="saveDevice('name')">Use integration name</button>
              <button v-if="liveEditedDevice.room_source === 'device_override'"
                class="tv-button" type="button" :disabled="Boolean(busy)" @click="saveDevice('both')">Reset name and room</button>
              <button class="tv-button primary" type="submit" :disabled="Boolean(busy)">Save device</button>
            </div>
          </form>
          <section v-else class="ti-box ti-form">
            <h2>Device details</h2>
            <dl class="ti-facts">
              <div><dt>Integration</dt><dd>{{ liveEditedDevice.integration_name || deviceIntegration(liveEditedDevice) }}</dd></div>
              <div v-if="liveEditedDevice.type"><dt>Device type</dt><dd>{{ text(liveEditedDevice.type).replaceAll('_', ' ') }}</dd></div>
              <div><dt>Room</dt><dd>{{ liveEditedDevice.room || liveEditedDevice.area || 'Unassigned' }}</dd></div>
              <div><dt>Current state</dt><dd>{{ liveEditedDevice.state ?? liveEditedDevice.status ?? 'Unknown' }}</dd></div>
              <div v-if="liveEditedDevice.ref || liveEditedDevice.id"><dt>Device ID</dt><dd><code>{{ liveEditedDevice.ref || liveEditedDevice.id }}</code></dd></div>
              <div v-if="deviceFeatures(liveEditedDevice).length"><dt>Capabilities</dt><dd class="ti-tags"><span v-for="feature in deviceFeatures(liveEditedDevice)" :key="feature">{{ feature }}</span></dd></div>
            </dl>
          </section>
        </template>
      </div>
    </section>
  </div>
</template>
