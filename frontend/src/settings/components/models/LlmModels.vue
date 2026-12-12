<script setup lang="ts">
import { modelPresentation } from "./modelPresentation";
import ModelSelect from "./ModelSelect.vue";
import { computed, onBeforeUnmount, onMounted, reactive, ref, watch } from "vue";
import { getJson, postJson } from "../../../shared/api";
import type { JsonRow } from "../../types";

const props = defineProps<{
  draft: JsonRow;
  localModels: JsonRow;
  remoteModelsEndpoint: string;
  contextEstimateEndpoint: string;
  decisionBenchmarkEndpoint: string;
  decisionResultsEndpoint: string;
}>();

const emit = defineEmits<{ dirty: [] }>();
const area = ref("base");
const baseIndex = ref<number | null>(null);
const configuring = ref(false);
const editingRole = ref("");
const areas = [
  { id: "base", label: "Base" },
  { id: "decision", label: "Decision Router" },
  { id: "tater-open-webui", label: "Tater Open WebUI" },
  { id: "spudex", label: "Terminal" },
  { id: "beast", label: "Beast roles" },
];
const detailOpen = computed(() => baseIndex.value !== null || configuring.value || Boolean(editingRole.value));

function selectArea(id: string) {
  area.value = id;
  closeDetails();
}
function closeDetails() {
  baseIndex.value = null;
  configuring.value = false;
  editingRole.value = "";
}
function modelLabel(value: unknown, fallback = "Choose a model") {
  const id = String(value || "").trim();
  const installedRow = installed.value.find(row => row.model === id);
  return id ? modelPresentation(String(installedRow?.label || installedRow?.filename || id), id).name : fallback;
}

const runtimeProvider = ref("");
const remoteModels = reactive<Record<string, string[]>>({});
const remoteBusy = ref("");
const remoteError = ref("");
const contextEstimate = ref<JsonRow>({});
const contextLoading = ref(false);
const contextError = ref("");
const decisionBenchmarkBusy = ref(false);
const decisionBenchmarkError = ref("");
const decisionBenchmark = ref<JsonRow>({});
const decisionResultsBusy = ref(false);
const decisionResultsError = ref("");
const decisionResults = ref<JsonRow>({});
let decisionResultsTimer: number | null = null;
let decisionResultsPending = false;

const providerOptions = [
  { value: "openai_compatible", label: "OpenAI-Compatible", short: "Connect to an API", mark: "API", local: false },
  { value: "llama_cpp", label: "llama.cpp", short: "Run a local GGUF", mark: "GG", local: true },
  { value: "llama_cpp_remote", label: "Remote llama.cpp", short: "Connect to a server", mark: "↗", local: false },
  { value: "spud_link", label: "Paired Spud Hub", short: "Route through your hub", mark: "SP", local: false },
] as const;
const taterOpenWebuiProviderOptions = providerOptions.filter((option) => option.value !== "spud_link");
const roles = [
  { id: "astraeus", label: "Astraeus", description: "Planning and orchestration." },
  { id: "hermes", label: "Hermes", description: "Final response composition." },
  { id: "thanatos", label: "Thanatos", description: "Critique, safety, and verification." },
];
const contextConfigs: Record<string, { key: string; min: number; fallback: number }> = {
  llama_cpp: { key: "hydra_llama_cpp_context_tokens", min: 256, fallback: 4096 },
};
const speculativeMethods: Record<string, { label: string; tokens: number; help: string; requiresDraft: boolean }> = {
  "draft-mtp": { label: "Multi-Token Prediction (MTP)", tokens: 3, help: "Uses prediction heads from a sidecar GGUF, or embedded heads when the main model includes them.", requiresDraft: false },
  "draft-dflash": { label: "DFlash", tokens: 15, help: "Uses llama.cpp's DFlash decoder and requires a matching DFlash draft GGUF.", requiresDraft: true },
  "draft-dspark": { label: "DSpark", tokens: 7, help: "Uses llama.cpp's DSpark decoder and requires a matching DSpark draft GGUF.", requiresDraft: true },
};

const installed = computed<JsonRow[]>(() => Array.isArray(props.localModels?.models) ? props.localModels.models : []);
const decisionModels = computed<JsonRow[]>(() => rawModelsFor("llama_cpp").filter((model) => model.supports_decisions === true));
const decisionConfidence = computed(() => Math.max(0.50, Math.min(0.99, Number(props.draft.hydra_decision_router_confidence ?? 0.90))));
const decisionConfidencePercent = computed(() => Math.round(decisionConfidence.value * 100));
const decisionBenchmarkRows = computed<JsonRow[]>(() => Array.isArray(decisionBenchmark.value.rows) ? decisionBenchmark.value.rows as JsonRow[] : []);
const decisionBenchmarkMisses = computed<JsonRow[]>(() => decisionBenchmarkRows.value.filter((row) => !row.correct));
const decisionResultRows = computed<JsonRow[]>(() => Array.isArray(decisionResults.value.rows) ? decisionResults.value.rows as JsonRow[] : []);
const servers = computed<JsonRow[]>(() => {
  if (!Array.isArray(props.draft.hydra_base_servers) || !props.draft.hydra_base_servers.length) {
    props.draft.hydra_base_servers = [{
      provider: props.draft.hydra_llm_provider || "openai_compatible",
      host: props.draft.hydra_llm_host || "",
      port: props.draft.hydra_llm_port || "",
      model: props.draft.hydra_llm_model || "",
      api_key: props.draft.hydra_llm_api_key || "",
      llama_cpp_slot: props.draft.hydra_llama_cpp_base_slot || "",
    }];
  }
  return props.draft.hydra_base_servers as JsonRow[];
});
const selectedRuntimeProviders = computed(() => {
  const selected = new Set<string>();
  servers.value.forEach((row) => { if (local(row.provider)) selected.add(provider(row)); });
  if (local(props.draft.tater_open_webui_llm_provider)) selected.add(String(props.draft.tater_open_webui_llm_provider));
  if (local(props.draft.spudex_llm_provider)) selected.add(String(props.draft.spudex_llm_provider));
  if (props.draft.hydra_beast_mode_enabled) roles.forEach((role) => {
    const value = String(props.draft[roleKey(role.id, "provider")] || "");
    if (local(value)) selected.add(value);
  });
  return providerOptions.filter((option) => option.local && selected.has(option.value));
});
const activeContextConfig = computed(() => contextConfigs[runtimeProvider.value] || contextConfigs.llama_cpp);
const selectedRuntimeModel = computed(() => {
  const route = servers.value.find((row) => provider(row) === runtimeProvider.value && String(row.model || "").trim());
  if (route) return String(route.model || "").trim();
  if (String(props.draft.tater_open_webui_llm_provider || "") === runtimeProvider.value) return String(props.draft.tater_open_webui_llm_model || "").trim();
  if (String(props.draft.spudex_llm_provider || "") === runtimeProvider.value) return String(props.draft.spudex_llm_model || "").trim();
  for (const role of roles) {
    if (String(props.draft[roleKey(role.id, "provider")] || "") === runtimeProvider.value) return String(props.draft[roleKey(role.id, "model")] || "").trim();
  }
  return "";
});
const selectedRuntimeModelRow = computed<JsonRow | null>(() => modelsFor(runtimeProvider.value).find((model) => String(model.model || "") === selectedRuntimeModel.value) || null);
const activeContextMax = computed(() => Math.max(activeContextConfig.value.min, Number(selectedRuntimeModelRow.value?.max_context_tokens || 262144)));
const activeContextTokens = computed(() => {
  const raw = Number(props.draft[activeContextConfig.value.key] || activeContextConfig.value.fallback);
  return Math.max(activeContextConfig.value.min, Math.min(activeContextMax.value, Number.isFinite(raw) ? Math.round(raw) : activeContextConfig.value.fallback));
});
const estimatedContextPerSlot = computed(() => Math.max(1, Math.floor(activeContextTokens.value / (llamaSlotMode.value === "per_head" ? 5 : 1))));
const contextPoolHelp = computed(() => {
  if (llamaSlotMode.value !== "per_head") {
    return `The full ${contextTokenLabel(activeContextTokens.value)}-token pool belongs to the single shared slot.`;
  }
  return `${contextTokenLabel(activeContextTokens.value)} tokens is the total unified KV pool. With all five slots equally active, that is about ${contextTokenLabel(estimatedContextPerSlot.value)} tokens each; active roles can use more while other slots are idle.`;
});
const contextWindow = computed<JsonRow>(() => contextEstimate.value.chat_context_window && typeof contextEstimate.value.chat_context_window === "object" ? contextEstimate.value.chat_context_window as JsonRow : {});
const contextMinimum = computed(() => Math.max(0, Number(contextWindow.value.minimum_context_window || 0)));
const contextRecommended = computed(() => Math.max(0, Number(contextWindow.value.recommended_context_window || 0)));
const contextPrompt = computed(() => Math.max(0, Number(contextWindow.value.prompt_tokens || 0)));
const contextReply = computed(() => Math.max(0, Number(contextWindow.value.completion_budget_tokens || 0)));
const contextReserve = computed(() => {
  const breakdown = contextWindow.value.breakdown && typeof contextWindow.value.breakdown === "object" ? contextWindow.value.breakdown as JsonRow : {};
  return Math.max(0, Number(contextWindow.value.capability_context_reserve_tokens ?? breakdown.capability_reserve_tokens ?? 0))
    + Math.max(0, Number(contextWindow.value.burst_context_reserve_tokens ?? breakdown.burst_reserve_tokens ?? 0));
});
const contextNeeded = computed(() => contextRecommended.value || contextPrompt.value + contextReply.value + contextReserve.value);
const contextTone = computed(() => {
  if (contextError.value || contextWindow.value.error) return "warn";
  if (!contextRecommended.value) return "idle";
  if (activeContextTokens.value < Math.max(1, contextMinimum.value)) return "danger";
  if (activeContextTokens.value < contextRecommended.value) return "warn";
  return "good";
});
const contextStatus = computed(() => contextLoading.value ? "Reading stats" : contextTone.value === "danger" ? "Too low" : contextTone.value === "warn" ? "Tight" : contextTone.value === "good" ? "Ready" : "Waiting");
const contextFitPercent = computed(() => activeContextTokens.value > 0 && contextNeeded.value > 0 ? Math.max(4, Math.min(100, (contextNeeded.value / activeContextTokens.value) * 100)) : 0);
const contextSelectedPercent = computed(() => activeContextMax.value > 0 ? Math.max(2, Math.min(100, (activeContextTokens.value / activeContextMax.value) * 100)) : 0);
const activeSpeculative = computed(() => speculativeMethods[String(props.draft.hydra_llama_cpp_speculative_method || "draft-mtp")] || speculativeMethods["draft-mtp"]);
const selectedLlamaBaseRow = computed<JsonRow | null>(() => {
  if (runtimeProvider.value !== "llama_cpp" || !selectedRuntimeModel.value) return null;
  return rawModelsFor("llama_cpp").find((model) => String(model.model || "") === selectedRuntimeModel.value) || { model: selectedRuntimeModel.value };
});
const compatibleDraftModels = computed(() => {
  const base = selectedLlamaBaseRow.value;
  return base ? rawModelsFor("llama_cpp").filter((model) => draftMatchesBase(model, base)) : [];
});
const draftCounts = computed(() => Object.entries(speculativeMethods).map(([method, info]) => ({
  label: info.label,
  count: compatibleDraftModels.value.filter(model => speculativeMethodForModel(model) === method).length,
})).filter(({count}) => count > 0));
const llamaDraftModels = computed(() => {
  const method = normalizedSpeculativeMethod(props.draft.hydra_llama_cpp_speculative_method || "draft-mtp");
  return method ? compatibleDraftModels.value.filter((model) => speculativeMethodForModel(model) === method) : [];
});
const selectedDraftCompatible = computed(() => {
  const selected = String(props.draft.hydra_llama_cpp_mtp_draft_model || "");
  return !selected || llamaDraftModels.value.some((model) => String(model.model || "") === selected);
});
const selectedLlamaBaseLabel = computed(() => {
  const row = selectedLlamaBaseRow.value;
  return row ? String(row.filename || row.model || "the selected base model").split("::").pop() || "the selected base model" : "";
});
const configuredLlamaProviders = computed(() => {
  const selected = servers.value.map((row) => provider(row));
  selected.push(String(props.draft.tater_open_webui_llm_provider || ""));
  selected.push(String(props.draft.spudex_llm_provider || ""));
  if (props.draft.hydra_beast_mode_enabled) {
    roles.forEach((role) => selected.push(roleEffectiveProvider(role.id)));
  }
  return selected.filter((value) => llama(value));
});
const usesLlamaCpp = computed(() => configuredLlamaProviders.value.length > 0);
const llamaSlotMode = computed(() => Number(props.draft.hydra_llama_cpp_slot_count || 1) >= 4 ? "per_head" : "single");

watch(() => selectedRuntimeProviders.value.map((option) => option.value).join("|"), () => {
  if (!selectedRuntimeProviders.value.some((option) => option.value === runtimeProvider.value)) runtimeProvider.value = selectedRuntimeProviders.value[0]?.value || "";
}, { immediate: true });

function changed() { emit("dirty"); }
function clearDecisionBenchmark() {
  decisionBenchmark.value = {};
  decisionBenchmarkError.value = "";
}
function decisionModelChanged() {
  clearDecisionBenchmark();
  changed();
}
function setDecisionConfidence(event: Event) {
  const value = Number((event.target as HTMLInputElement).value || 0.90);
  props.draft.hydra_decision_router_confidence = Math.max(0.50, Math.min(0.99, Number.isFinite(value) ? value : 0.90));
  clearDecisionBenchmark();
  changed();
}
function provider(row: JsonRow): string { return String(row.provider || "openai_compatible"); }
function providerOption(value: unknown) { return providerOptions.find((option) => option.value === String(value || "")) || providerOptions[0]; }
function local(providerValue: unknown): boolean { return String(providerValue || "") === "llama_cpp"; }
function remote(providerValue: unknown): boolean { return String(providerValue || "") === "llama_cpp_remote"; }
function apiProvider(providerValue: unknown): boolean { return ["openai_compatible", "llama_cpp_remote"].includes(String(providerValue || "")); }
function llama(providerValue: unknown): boolean { return ["llama_cpp", "llama_cpp_remote"].includes(String(providerValue || "")); }
function roleKey(role: string, suffix: string) { return `hydra_llm_${role}_${suffix}`; }
function roleUsesBase(role: string): boolean { return String(props.draft[roleKey(role, "provider")] || "base") === "base"; }
function roleEffectiveProvider(role: string): string { return roleUsesBase(role) ? provider(servers.value[0] || {}) : String(props.draft[roleKey(role, "provider")] || ""); }
function roleProviderLabel(role: string): string { return roleUsesBase(role) ? "Base model" : providerOption(props.draft[roleKey(role, "provider")]).label; }
function setLlamaSlotMode(mode: string) {
  props.draft.hydra_llama_cpp_slot_count = mode === "per_head" ? "5" : "1";
  changed();
}
function setRoleMode(role: string, mode: string) {
  if (mode === "base") {
    props.draft[roleKey(role, "provider")] = "base";
  } else if (roleUsesBase(role)) {
    const primary = servers.value[0] || {};
    const primaryProvider = provider(primary);
    props.draft[roleKey(role, "provider")] = primaryProvider;
    props.draft[roleKey(role, "host")] = apiProvider(primaryProvider) ? String(primary.host || "") : "";
    props.draft[roleKey(role, "port")] = apiProvider(primaryProvider) ? String(primary.port || "") : "";
    props.draft[roleKey(role, "model")] = String(primary.model || "");
    props.draft[roleKey(role, "api_key")] = apiProvider(primaryProvider) ? String(primary.api_key || "") : "";
  }
  changed();
}
function rawModelsFor(providerValue: unknown): JsonRow[] {
  return installed.value.filter((model) => String(model.provider || "") === String(providerValue || ""));
}
function normalizedSpeculativeMethod(value: unknown): string {
  const token = String(value || "").trim().toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "");
  if (["mtp", "draft-mtp", "multi-token-prediction", "multitoken-prediction"].includes(token)) return "draft-mtp";
  if (["dflash", "d-flash", "draft-dflash", "draft-d-flash"].includes(token)) return "draft-dflash";
  if (["dspark", "d-spark", "draft-dspark", "draft-d-spark"].includes(token)) return "draft-dspark";
  return "";
}
function modelIdentity(model: JsonRow): string {
  const modelValue = String(model.model || model.model_id || "");
  return String(model.filename || modelValue.split("::").pop() || model.model_path || "");
}
function speculativeMethodForModel(model: JsonRow): string {
  const explicit = normalizedSpeculativeMethod(model.speculative_method || model.speculative_draft_method || model.draft_method);
  if (explicit) return explicit;
  const identity = modelIdentity(model).toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "");
  if (/(^|-)d-?flash(-|$)/.test(identity)) return "draft-dflash";
  if (/(^|-)d-?spark(-|$)/.test(identity)) return "draft-dspark";
  if (/(^|-)(mtp|multi-token-prediction)(-|$)/.test(identity)) return "draft-mtp";
  return "";
}
function isSpeculativeDraft(model: JsonRow): boolean {
  if (model.is_speculative_draft === true || speculativeMethodForModel(model)) return true;
  const identity = modelIdentity(model).toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "");
  return /(^|-)(draft|sidecar|speculator|speculative)(-|$)/.test(identity);
}
function isDecisionModel(model: JsonRow): boolean {
  return model.supports_decisions === true || model.decision_only === true;
}
function draftMatchesBase(candidate: JsonRow, base: JsonRow): boolean {
  return !isDecisionModel(candidate) && !isDecisionModel(base) && !isSpeculativeDraft(base)
    && Boolean(candidate.draft_family) && candidate.draft_family === base.draft_family;
}
function modelsFor(providerValue: unknown): JsonRow[] {
  const rows = rawModelsFor(providerValue);
  return String(providerValue || "") === "llama_cpp" ? rows.filter((model) => !isSpeculativeDraft(model) && !isDecisionModel(model)) : rows;
}
function modelInstalled(providerValue: unknown, modelValue: unknown): boolean {
  return rawModelsFor(providerValue).some((model) => String(model.model || "") === String(modelValue || ""));
}
function clearIncompatibleDraft() {
  const selected = String(props.draft.hydra_llama_cpp_mtp_draft_model || "");
  if (selected && !llamaDraftModels.value.some((model) => String(model.model || "") === selected)) {
    props.draft.hydra_llama_cpp_mtp_draft_model = "";
  }
}
function routeModelChanged(row: JsonRow) {
  if (provider(row) === "llama_cpp") clearIncompatibleDraft();
  changed();
}
function setProvider(row: JsonRow, value: string) {
  row.provider = value;
  if (local(value)) runtimeProvider.value = value;
  changed();
}
function setDraftProvider(key: string, value: string) {
  props.draft[key] = value;
  if (local(value)) runtimeProvider.value = value;
  changed();
}
function addServer() {
  (props.draft.hydra_base_servers as JsonRow[]).push({ provider: "openai_compatible", host: "", port: "", model: "", api_key: "", llama_cpp_slot: "" });
  baseIndex.value = servers.value.length - 1;
  changed();
}
function removeServer(index: number) {
  if (servers.value.length <= 1) return;
  (props.draft.hydra_base_servers as JsonRow[]).splice(index, 1);
  closeDetails();
  clearIncompatibleDraft();
  changed();
}
function setSpudexMode(mode: string) {
  props.draft.spudex_llm_provider = mode === "base" ? "" : String(props.draft.spudex_llm_provider || "openai_compatible");
  changed();
}
function setTaterOpenWebuiMode(mode: string) {
  if (mode === "base") {
    props.draft.tater_open_webui_llm_provider = "";
  } else if (!props.draft.tater_open_webui_llm_provider) {
    const primary = servers.value[0] || {};
    const primaryProvider = provider(primary) === "spud_link" ? "openai_compatible" : provider(primary);
    props.draft.tater_open_webui_llm_provider = primaryProvider;
    props.draft.tater_open_webui_llm_host = primaryProvider === "openai_compatible" || primaryProvider === "llama_cpp_remote" ? String(primary.host || "") : "";
    props.draft.tater_open_webui_llm_port = primaryProvider === "openai_compatible" || primaryProvider === "llama_cpp_remote" ? String(primary.port || "") : "";
    props.draft.tater_open_webui_llm_model = primaryProvider === "openai_compatible" || primaryProvider === "llama_cpp_remote" || local(primaryProvider) ? String(primary.model || "") : "";
    props.draft.tater_open_webui_llm_api_key = primaryProvider === "openai_compatible" || primaryProvider === "llama_cpp_remote" ? String(primary.api_key || "") : "";
    props.draft.tater_open_webui_llm_llama_cpp_slot = "";
  }
  changed();
}
function setContextTokens(event: Event) {
  const input = event.target as HTMLInputElement;
  const raw = Number(input.value || activeContextConfig.value.fallback);
  props.draft[activeContextConfig.value.key] = String(Math.max(activeContextConfig.value.min, Math.min(activeContextMax.value, Number.isFinite(raw) ? Math.round(raw) : activeContextConfig.value.fallback)));
  changed();
}
function setSpeculativeMethod(event: Event) {
  const method = String((event.target as HTMLSelectElement).value || "draft-mtp");
  props.draft.hydra_llama_cpp_speculative_method = method;
  props.draft.hydra_llama_cpp_mtp_draft_tokens = String(speculativeMethods[method]?.tokens || 3);
  clearIncompatibleDraft();
  changed();
}
function contextTokenLabel(value: unknown): string {
  const amount = Math.max(0, Number(value) || 0);
  if (!amount) return "unknown";
  if (amount >= 1024 && amount % 1024 === 0) return `${Math.round(amount / 1024)}k`;
  return Math.round(amount).toLocaleString();
}
function contextRecommendation(): string {
  if (contextError.value || contextWindow.value.error) return String(contextError.value || contextWindow.value.error);
  if (!contextRecommended.value) return "Tater is preparing a live estimate from the current prompt, tools, cores, and chat history.";
  if (activeContextTokens.value < contextMinimum.value) return `Set at least ${contextTokenLabel(contextMinimum.value)}. ${contextTokenLabel(contextRecommended.value)} gives Tater safer working room.`;
  if (activeContextTokens.value < contextRecommended.value) return `The current window is tight. Raise it toward ${contextTokenLabel(contextRecommended.value)} when memory allows.`;
  return `The selected ${contextTokenLabel(activeContextTokens.value)} window has room for the current prompt stack.`;
}

async function refreshContextEstimate() {
  if (!props.contextEstimateEndpoint || contextLoading.value) return;
  contextLoading.value = true;
  contextError.value = "";
  try { contextEstimate.value = await getJson<JsonRow>(props.contextEstimateEndpoint); }
  catch (error) { contextError.value = error instanceof Error ? error.message : "Context estimate could not be loaded."; }
  finally { contextLoading.value = false; }
}
async function discover(key: string, row: JsonRow) {
  remoteBusy.value = key;
  remoteError.value = "";
  try {
    const result = await postJson<JsonRow>(props.remoteModelsEndpoint, { host: row.host || "", port: row.port || "", api_key: row.api_key || "" });
    remoteModels[key] = (Array.isArray(result.models) ? result.models : [])
      .map((item: unknown) => typeof item === "object" && item ? String((item as JsonRow).id || (item as JsonRow).model || (item as JsonRow).name || "") : String(item || ""))
      .filter(Boolean);
  } catch (error) { remoteError.value = error instanceof Error ? error.message : "Remote llama.cpp models could not be loaded."; }
  finally { remoteBusy.value = ""; }
}
async function runDecisionBenchmark() {
  const model = String(props.draft.hydra_decision_router_model || "").trim();
  if (!model || !props.decisionBenchmarkEndpoint || decisionBenchmarkBusy.value) return;
  decisionBenchmarkBusy.value = true;
  decisionBenchmarkError.value = "";
  decisionBenchmark.value = {};
  try {
    decisionBenchmark.value = await postJson<JsonRow>(props.decisionBenchmarkEndpoint, {
      model,
      threshold: decisionConfidence.value,
    });
  } catch (error) {
    decisionBenchmarkError.value = error instanceof Error ? error.message : "The Decision Router benchmark could not finish.";
  } finally {
    decisionBenchmarkBusy.value = false;
  }
}

function decisionPercent(value: unknown): string {
  const amount = Math.max(0, Math.min(1, Number(value) || 0));
  return `${Math.round(amount * 100)}%`;
}
function decisionChoiceLabel(value: unknown): string {
  const choice = String(value || "").trim().toLowerCase();
  if (choice === "needs_tool") return "Needs tool";
  if (choice === "chat") return "Chat";
  return "No choice";
}
function decisionResultTime(row: JsonRow): string {
  const timestamp = Number(row.timestamp || 0);
  if (!timestamp) return String(row.time || "");
  return new Date(timestamp * 1000).toLocaleTimeString([], { hour: "numeric", minute: "2-digit", second: "2-digit" });
}
async function refreshDecisionResults(silent = false) {
  if (!props.decisionResultsEndpoint || decisionResultsPending) return;
  decisionResultsPending = true;
  if (!silent) decisionResultsBusy.value = true;
  decisionResultsError.value = "";
  try {
    decisionResults.value = await getJson<JsonRow>(`${props.decisionResultsEndpoint}?limit=12`);
  } catch (error) {
    decisionResultsError.value = error instanceof Error ? error.message : "Recent Decision Router results could not be loaded.";
  } finally {
    decisionResultsPending = false;
    if (!silent) decisionResultsBusy.value = false;
  }
}

watch(area, (value) => {
  if (value === "decision" && String(props.draft.hydra_decision_router_mode || "off") !== "off") void refreshDecisionResults();
});
watch(() => props.draft.hydra_decision_router_mode, (value) => {
  if (area.value === "decision" && String(value || "off") !== "off") void refreshDecisionResults();
});

onMounted(() => {
  void refreshContextEstimate();
  decisionResultsTimer = window.setInterval(() => {
    if (area.value === "decision" && String(props.draft.hydra_decision_router_mode || "off") !== "off") void refreshDecisionResults(true);
  }, 5000);
});
onBeforeUnmount(() => {
  if (decisionResultsTimer !== null) window.clearInterval(decisionResultsTimer);
});
</script>

<template>
  <section class="tm-stack tm-llm-workspace">
    <nav v-if="!detailOpen" class="tv-tabs tm-inner-tabs tm-llm-tabs" aria-label="Chat model settings">
      <button v-for="tab in areas" :key="tab.id" type="button" :class="{ active: area === tab.id }" :aria-pressed="area === tab.id" @click="selectArea(tab.id)">{{ tab.label }}</button>
    </nav>
    <button v-else class="tv-button tm-detail-back" type="button" @click="closeDetails">← Back to {{ areas.find(tab => tab.id === area)?.label }}</button>
    <div v-if="remoteError" class="tv-notice error">{{ remoteError }}</div>

    <template v-if="area === 'base'">
      <template v-if="baseIndex === null">
        <header class="tm-workspace-intro">
          <h2>{{ servers.length > 1 ? "Base model pool" : "Base model" }}</h2>
          <p>{{ servers.length > 1 ? "Tater rotates requests among these models." : "Used wherever model settings are set to Use Base." }}</p>
        </header>
        <div class="tm-workspace-list">
          <div v-for="(row, index) in servers" :key="index" class="tm-workspace-row">
            <div><strong>{{ provider(row) === "spud_link" ? "Paired Spud Hub" : modelLabel(row.model) }}</strong><small>{{ providerOption(provider(row)).label }}</small></div>
            <button type="button" class="tv-button" :class="{ primary: servers.length === 1 }" @click="baseIndex = index">Manage</button>
          </div>
        </div>
        <div class="tm-workspace-actions">
          <button class="tv-button tm-add-row tm-llm-add-route" type="button" @click="addServer">＋ Add round-robin route</button>
          <small v-if="servers.length === 1">Add a route to share requests across models.</small>
        </div>
      </template>
      <template v-else>
      <template v-for="(row, index) in servers" :key="index">
      <article v-if="baseIndex === index" class="tm-form-card tm-llm-route-card" :class="{ 'tm-base-local-editor': local(provider(row)) }">
        <header>
          <div><h2>{{ servers.length > 1 ? "Manage Base route" : "Manage Base model" }}</h2><p>Chat models / Base</p></div>
          <button v-if="index > 0" class="tv-button danger" type="button" @click="removeServer(index)">Remove route</button>
        </header>

        <section class="tm-llm-provider-section">
          <label class="tm-field"><span class="tm-field-label">Provider</span>
            <select :value="provider(row)" @change="setProvider(row, ($event.target as HTMLSelectElement).value)">
              <option v-for="option in providerOptions" :key="option.value" :value="option.value">{{ option.label }}</option>
            </select>
          </label>
        </section>

        <section class="tm-llm-connection-card">
          <div v-if="provider(row) === 'spud_link'" class="tm-llm-route-note"><i>SP</i><div><strong>No model address needed</strong><span>The paired Spud Hub chooses and runs the model for this request.</span></div></div>
          <div v-else class="tm-field-grid tm-llm-route-fields">
            <label v-if="apiProvider(provider(row))" class="tm-field tm-field-wide"><span class="tm-field-label">Host or base URL</span><input v-model="row.host" type="text" placeholder="http://127.0.0.1" @input="changed" /><small>Enter the server address; add the port separately below if needed.</small></label>
            <label v-if="apiProvider(provider(row))" class="tm-field"><span class="tm-field-label">Port</span><input v-model="row.port" type="number" min="1" max="65535" placeholder="1234" @input="changed" /></label>
            <label v-if="apiProvider(provider(row))" class="tm-field"><span class="tm-field-label">API key</span><input v-model="row.api_key" type="password" autocomplete="off" placeholder="Optional" @input="changed" /></label>
            <div v-if="local(provider(row))" class="tm-field tm-field-wide"><span class="tm-field-label">Downloaded model</span><ModelSelect label="Downloaded model"><select aria-label="Downloaded model" v-model="row.model" @change="routeModelChanged(row)"><option value="">Select a downloaded model</option><option v-if="row.model && !modelInstalled(provider(row), row.model)" :value="row.model">Current: {{ row.model }} (not installed)</option><option v-for="model in modelsFor(provider(row))" :key="String(model.model)" :value="model.model">{{ model.label || model.model }}</option></select></ModelSelect><small v-if="!modelsFor(provider(row)).length">No matching model is downloaded. Add one from the Models tab first.</small><small v-else>{{ modelsFor(provider(row)).length }} downloaded {{ providerOption(provider(row)).label }} model{{ modelsFor(provider(row)).length === 1 ? "" : "s" }} available.</small></div>
            <label v-else class="tm-field tm-field-wide"><span class="tm-field-label">Model id or alias</span><input v-model="row.model" type="text" placeholder="Model id or server alias" @input="changed" /></label>
            <div v-if="remote(provider(row))" class="tm-inline-field tm-llm-discover"><button class="tv-button" type="button" :disabled="remoteBusy === `base-${index}`" @click="discover(`base-${index}`, row)">{{ remoteBusy === `base-${index}` ? "Looking…" : "Discover server models" }}</button><ModelSelect label="Model"><select aria-label="Model" v-if="remoteModels[`base-${index}`]?.length" v-model="row.model" @change="changed"><option v-for="model in remoteModels[`base-${index}`]" :key="model" :value="model">{{ model }}</option></select></ModelSelect></div>
          </div>
        </section>

      </article>
      </template>

          <section v-if="usesLlamaCpp" class="tm-form-card tm-llm-speculative" :class="{ enabled: draft.hydra_llama_cpp_mtp_enabled }">
            <header><div><h3>Speculative decoding</h3><p v-if="selectedLlamaBaseRow">Compatibility for {{ selectedLlamaBaseLabel }}.</p></div><label class="tm-llm-feature-toggle"><input v-model="draft.hydra_llama_cpp_mtp_enabled" type="checkbox" aria-label="Enable speculative decoding" @change="changed" /><span><i /></span><b>{{ draft.hydra_llama_cpp_mtp_enabled ? "Enabled" : "Disabled" }}</b></label></header>
            <p v-if="draftCounts.length" class="tm-draft-availability">Installed for this model: {{ draftCounts.map(({ label, count }) => label + " (" + count + ")").join(", ") }}</p>
            <div class="tm-llm-speculative-settings">
              <label class="tm-field"><span class="tm-field-label">Draft method</span><select v-model="draft.hydra_llama_cpp_speculative_method" @change="setSpeculativeMethod"><option value="draft-mtp">Multi-Token Prediction (MTP)</option><option value="draft-dflash">DFlash</option><option value="draft-dspark">DSpark</option></select><small>{{ activeSpeculative.help }}</small></label>
              <div class="tm-field tm-llm-draft-model"><span class="tm-field-label">Draft model (GGUF)</span><select aria-label="Draft model (GGUF)" v-model="draft.hydra_llama_cpp_mtp_draft_model" :disabled="activeSpeculative.requiresDraft && !llamaDraftModels.length" @change="changed"><option value="">{{ activeSpeculative.requiresDraft ? (llamaDraftModels.length ? "Choose a compatible draft model" : "No compatible drafts available") : "Embedded heads (if supported)" }}</option><option v-for="model in llamaDraftModels" :key="String(model.model)" :value="model.model">{{ model.filename || model.model }}</option></select><small v-if="!selectedLlamaBaseRow">Choose a llama.cpp base model above first.</small><small v-else-if="llamaDraftModels.length" class="tm-llm-draft-match good">{{ llamaDraftModels.length }} compatible {{ activeSpeculative.label }} {{ llamaDraftModels.length === 1 ? "model" : "models" }} for {{ selectedLlamaBaseLabel }}.</small><small v-else class="tm-llm-draft-match warn">No compatible {{ activeSpeculative.label }} sidecar is installed for {{ selectedLlamaBaseLabel }}.</small><small v-if="!selectedDraftCompatible" class="tm-llm-draft-match warn">The previous draft did not match this method or base model and will not be used.</small></div>
              <label v-if="draft.hydra_llama_cpp_mtp_enabled" class="tm-field tm-llm-draft-tokens"><span class="tm-field-label">Maximum draft tokens</span><div><input v-model="draft.hydra_llama_cpp_mtp_draft_tokens" type="range" min="1" max="16" step="1" @input="changed" /><input v-model="draft.hydra_llama_cpp_mtp_draft_tokens" type="number" min="1" max="16" step="1" @input="changed" /></div><small>{{ activeSpeculative.label }} recommends {{ activeSpeculative.tokens }}.</small></label>
            </div>
          </section>

      <section v-if="usesLlamaCpp" class="tm-form-card tm-llm-runtime-card">
        <header><div><h3>Advanced model settings</h3><p>Shared context and performance for local llama.cpp models.</p></div><div v-if="selectedRuntimeProviders.length > 1" class="tm-llm-runtime-picker"><button v-for="option in selectedRuntimeProviders" :key="option.value" type="button" :class="{ active: runtimeProvider === option.value }" @click="runtimeProvider = option.value"><i>{{ option.mark }}</i>{{ option.label }}</button></div></header>

        <section class="tm-llm-context-card" :class="selectedRuntimeProviders.length ? contextTone : ''">
          <section class="tm-llm-context-slot-settings">
            <header><div><span class="tv-eyebrow">Shared context layout</span><h4>Context slot mode</h4><p>Choose one shared conversation slot or stable logical slots for Base, every Hydra head, and Vision.</p></div><span class="tm-llm-section-chip">{{ llamaSlotMode === "per_head" ? "5 slots" : "1 slot" }}</span></header>
            <div class="tm-llm-mode-picker tm-llm-slot-mode-picker">
              <button type="button" :class="{ active: llamaSlotMode === 'single' }" @click="setLlamaSlotMode('single')"><i>1</i><span><strong>Single shared slot</strong><small>One logical slot · lowest memory</small></span></button>
              <button type="button" :class="{ active: llamaSlotMode === 'per_head' }" @click="setLlamaSlotMode('per_head')"><i>5</i><span><strong>Dedicated role slots</strong><small>Base + three Hydra heads + Vision</small></span></button>
            </div>
          </section>
          <template v-if="selectedRuntimeProviders.length">
            <header><div><span class="tv-eyebrow">Context estimator</span><h4>How much working memory does this model need?</h4><p>{{ selectedRuntimeModel ? `Estimate for ${selectedRuntimeModel}` : "Choose a model above to include its detected context limit." }}</p></div><button class="tv-button" type="button" :disabled="contextLoading" @click="refreshContextEstimate">{{ contextLoading ? "Refreshing…" : "Refresh estimate" }}</button></header>
            <div class="tm-llm-context-layout">
              <div class="tm-llm-context-control"><div><strong>Context length</strong><b>{{ contextTokenLabel(activeContextTokens) }} shared tokens</b></div><input type="range" :min="activeContextConfig.min" :max="activeContextMax" step="256" :value="activeContextTokens" @input="setContextTokens" /><label><span>Exact shared token limit</span><input type="number" :min="activeContextConfig.min" :max="activeContextMax" step="256" :value="activeContextTokens" @input="setContextTokens" /></label><aside class="tm-llm-context-pool-note"><i>{{ llamaSlotMode === "per_head" ? "5×" : "1×" }}</i><span><strong>{{ llamaSlotMode === "per_head" ? `About ${contextTokenLabel(estimatedContextPerSlot)} each at equal load` : "Full pool for slot 0" }}</strong><small>{{ contextPoolHelp }}</small></span></aside><small>{{ selectedRuntimeModelRow?.max_context_tokens ? `Model maximum ${contextTokenLabel(activeContextMax)} from ${selectedRuntimeModelRow.context_source === 'gguf' ? 'GGUF metadata' : 'model config'}.` : `Model maximum is unknown; Tater uses a safe ${contextTokenLabel(activeContextMax)} slider cap.` }}</small></div>
              <div class="tm-llm-context-fit"><div><span><i />Context fit</span><strong>{{ contextStatus }}</strong></div><div class="tm-llm-context-meter" aria-hidden="true"><span :style="{ width: `${contextFitPercent}%` }" /><i :style="{ left: `${contextSelectedPercent}%` }" /></div><h4>{{ contextRecommended ? `Recommended: ${contextTokenLabel(contextRecommended)} tokens` : "Building a recommendation" }}</h4><p>{{ contextRecommendation() }}</p><div class="tm-llm-context-facts"><span>Prompt <b>{{ contextTokenLabel(contextPrompt) }}</b></span><span>Reply <b>{{ contextTokenLabel(contextReply) }}</b></span><span>Minimum <b>{{ contextTokenLabel(contextMinimum) }}</b></span><span>Reserve <b>{{ contextTokenLabel(contextReserve) }}</b></span></div></div>
            </div>
          </template>
        </section>

        <template v-if="runtimeProvider === 'llama_cpp'">
          <section class="tm-llm-settings-section"><header><div><h4>Performance</h4><p>Start with the defaults, then tune only when you need more throughput or concurrent slots.</p></div><span class="tm-llm-section-chip">GGUF</span></header><div class="tm-field-grid">
            <label class="tm-field"><span class="tm-field-label">Evaluation batch</span><input v-model="draft.hydra_llama_cpp_n_batch" type="number" min="32" max="8192" step="32" @input="changed" /><small>Higher can speed prompt processing when memory allows.</small></label>
            <label class="tm-field"><span class="tm-field-label">Micro-batch</span><input v-model="draft.hydra_llama_cpp_n_ubatch" type="number" min="0" max="8192" step="32" placeholder="Auto" @input="changed" /><small>0 lets llama.cpp choose, usually matching the evaluation batch.</small></label>
          </div><div class="tm-llm-switch-grid">
            <label class="tm-llm-switch"><input v-model="draft.hydra_llama_cpp_flash_attn" type="checkbox" @change="changed" /><span><strong>Flash attention</strong><small>Faster attention when supported by the model and backend.</small></span><b>{{ draft.hydra_llama_cpp_flash_attn ? "On" : "Off" }}</b></label>
            <label class="tm-llm-switch"><input v-model="draft.hydra_llama_cpp_offload_kqv" type="checkbox" @change="changed" /><span><strong>GPU KV offload</strong><small>Keep attention and KV-cache work on the GPU when supported.</small></span><b>{{ draft.hydra_llama_cpp_offload_kqv ? "On" : "Off" }}</b></label>
          </div></section>

        </template>

      </section>
        <section class="tm-form-card tm-llm-thinking-card">
          <header><div><h3>Model thinking</h3></div></header>
          <label class="tm-llm-switch tm-llm-thinking-switch">
            <input v-model="draft.hydra_llm_thinking_enabled" type="checkbox" @change="changed" />
            <span><strong>Enable model thinking</strong><small>Allow thinking-capable models to generate hidden reasoning before answering or calling tools. This shared setting applies to every Base route, Terminal, Tater Open WebUI, and Hydra role.</small></span>
            <b>{{ draft.hydra_llm_thinking_enabled ? "On" : "Off" }}</b>
          </label>
          <aside class="tm-llm-thinking-advice"><i>!</i><span><strong>Not recommended for Tater</strong><small>Tater already separates planning, response, and verification across its Hydra roles. Model thinking usually duplicates that work, increases response time, and consumes more context. Enable it only when a specific model requires thinking mode.</small></span></aside>
        </section>
      </template>
    </template>

    <template v-else-if="area === 'tater-open-webui'">
      <div v-if="!configuring" class="tm-workspace-list">
        <div class="tm-workspace-row">
          <div><strong>Tater Open WebUI model</strong><small>Model for tater/base requests from Tater Open WebUI clients paired through Spud Link.</small><small>{{ draft.tater_open_webui_llm_provider ? modelLabel(draft.tater_open_webui_llm_model, providerOption(String(draft.tater_open_webui_llm_provider)).label) : "Use Base model" }}</small></div>
          <button class="tv-button" type="button" @click="configuring = true">Configure</button>
        </div>
      </div>
      <template v-else>
      <article class="tm-form-card tm-llm-special-card"><header><div><span class="tv-eyebrow">Tater Open WebUI model</span><h3>Choose the model for coding chat</h3><p>Keep using Tater's Base model pool, or give linked Tater Open WebUI clients a dedicated coding model. This route applies only to <code>tater/base</code>; Hydra calls keep their existing model routing.</p></div></header><div class="tm-llm-mode-picker"><button type="button" :class="{ active: !draft.tater_open_webui_llm_provider }" @click="setTaterOpenWebuiMode('base')"><i>1</i><span><strong>Use Base model</strong><small>Same behavior as today</small></span></button><button type="button" :class="{ active: Boolean(draft.tater_open_webui_llm_provider) }" @click="setTaterOpenWebuiMode('dedicated')"><i>2</i><span><strong>Dedicated coding model</strong><small>Only for Tater Open WebUI Base calls</small></span></button></div></article>
      <article v-if="draft.tater_open_webui_llm_provider" class="tm-form-card tm-llm-special-card"><header><div><h3>Dedicated Tater Open WebUI route</h3><p>Only linked Tater Open WebUI <code>tater/base</code> requests use this route.</p></div></header><div class="tm-llm-provider-picker compact" role="group" aria-label="Tater Open WebUI provider"><button v-for="option in taterOpenWebuiProviderOptions" :key="option.value" type="button" :class="{ active: draft.tater_open_webui_llm_provider === option.value }" @click="setDraftProvider('tater_open_webui_llm_provider', option.value)"><i>{{ option.mark }}</i><span><strong>{{ option.label }}</strong><small>{{ option.short }}</small></span><b aria-hidden="true">✓</b></button></div><div class="tm-field-grid">
        <label v-if="apiProvider(draft.tater_open_webui_llm_provider)" class="tm-field tm-field-wide"><span class="tm-field-label">Host or base URL</span><input v-model="draft.tater_open_webui_llm_host" type="text" placeholder="http://127.0.0.1" @input="changed" /></label>
        <label v-if="apiProvider(draft.tater_open_webui_llm_provider)" class="tm-field"><span class="tm-field-label">Port</span><input v-model="draft.tater_open_webui_llm_port" type="number" min="1" max="65535" placeholder="1234" @input="changed" /></label>
        <label v-if="apiProvider(draft.tater_open_webui_llm_provider)" class="tm-field"><span class="tm-field-label">API key</span><input v-model="draft.tater_open_webui_llm_api_key" type="password" autocomplete="off" placeholder="Optional" @input="changed" /></label>
        <div v-if="local(draft.tater_open_webui_llm_provider)" class="tm-field tm-field-wide"><span class="tm-field-label">Local model</span><ModelSelect label="Local model"><select aria-label="Local model" v-model="draft.tater_open_webui_llm_model" @change="changed"><option value="">Select a local model</option><option v-if="draft.tater_open_webui_llm_model && !modelInstalled(draft.tater_open_webui_llm_provider, draft.tater_open_webui_llm_model)" :value="draft.tater_open_webui_llm_model">Current: {{ draft.tater_open_webui_llm_model }}</option><option v-for="model in modelsFor(draft.tater_open_webui_llm_provider)" :key="String(model.model)" :value="model.model">{{ model.label || model.model }}</option></select></ModelSelect></div>
        <label v-else class="tm-field tm-field-wide"><span class="tm-field-label">Model id or alias</span><input v-model="draft.tater_open_webui_llm_model" type="text" placeholder="Coding model id or server alias" @input="changed" /></label>
      </div></article>
      </template>
    </template>

    <template v-else-if="area === 'spudex'">
      <div v-if="!configuring" class="tm-workspace-list">
        <div class="tm-workspace-row">
          <div><strong>Terminal model</strong><small>Choose the model for Terminal tasks.</small><small>{{ draft.spudex_llm_provider ? modelLabel(draft.spudex_llm_model, providerOption(String(draft.spudex_llm_provider)).label) : "Use Base model" }}</small></div>
          <button class="tv-button" type="button" @click="configuring = true">Configure</button>
        </div>
      </div>
      <template v-else>
      <article class="tm-form-card tm-llm-special-card"><header><div><span class="tv-eyebrow">Terminal model</span><h3>Choose how Terminal thinks</h3><p>Share Tater's Base route for a simple setup, or give terminal and coding work a dedicated model.</p></div></header><div class="tm-llm-mode-picker"><button type="button" :class="{ active: !draft.spudex_llm_provider }" @click="setSpudexMode('base')"><i>1</i><span><strong>Use Base model</strong><small>Recommended for most setups</small></span></button><button type="button" :class="{ active: Boolean(draft.spudex_llm_provider) }" @click="setSpudexMode('dedicated')"><i>2</i><span><strong>Dedicated model</strong><small>Separate model just for Terminal</small></span></button></div></article>
      <article v-if="draft.spudex_llm_provider" class="tm-form-card tm-llm-special-card"><header><div><h3>Dedicated Terminal route</h3><p>Only settings for the selected provider are shown.</p></div></header><div class="tm-llm-provider-picker compact" role="group" aria-label="Terminal provider"><button v-for="option in providerOptions" :key="option.value" type="button" :class="{ active: draft.spudex_llm_provider === option.value }" @click="setDraftProvider('spudex_llm_provider', option.value)"><i>{{ option.mark }}</i><span><strong>{{ option.label }}</strong><small>{{ option.short }}</small></span><b aria-hidden="true">✓</b></button></div><div class="tm-field-grid">
        <label v-if="apiProvider(draft.spudex_llm_provider)" class="tm-field tm-field-wide"><span class="tm-field-label">Host or base URL</span><input v-model="draft.spudex_llm_host" type="text" placeholder="http://127.0.0.1:1234" @input="changed" /></label>
        <div v-if="local(draft.spudex_llm_provider)" class="tm-field tm-field-wide"><span class="tm-field-label">Local model</span><ModelSelect label="Local model"><select aria-label="Local model" v-model="draft.spudex_llm_model" @change="changed"><option value="">Select a local model</option><option v-if="draft.spudex_llm_model && !modelInstalled(draft.spudex_llm_provider, draft.spudex_llm_model)" :value="draft.spudex_llm_model">Current: {{ draft.spudex_llm_model }}</option><option v-for="model in modelsFor(draft.spudex_llm_provider)" :key="String(model.model)" :value="model.model">{{ model.label || model.model }}</option></select></ModelSelect></div>
        <label v-else-if="draft.spudex_llm_provider !== 'spud_link'" class="tm-field tm-field-wide"><span class="tm-field-label">Model id or alias</span><input v-model="draft.spudex_llm_model" type="text" @input="changed" /></label>
      </div></article>
      </template>
    </template>

    <template v-else-if="area === 'decision'">
      <div v-if="!configuring" class="tm-workspace-list">
        <div class="tm-workspace-row">
          <div><strong>Decision Router</strong><small>{{ String(draft.hydra_decision_router_mode || "off") === "off" ? "Off" : modelLabel(draft.hydra_decision_router_model) }}</small></div>
          <button class="tv-button" type="button" @click="configuring = true">Configure</button>
        </div>
      </div>
      <template v-else>
      <article class="tm-form-card tm-llm-special-card">
        <header><div><span class="tv-eyebrow">Optional fast routing check</span><h3>Decision Router</h3><p>A small native decision model scores whether the current request matches one of Tater's available tools. It never chooses or runs the tool, and uncertain results use the normal route.</p></div><span class="tm-llm-section-chip">llama.cpp · System One</span></header>
        <div class="tm-llm-mode-picker tm-llm-mode-picker-three" role="group" aria-label="Decision Router mode">
          <button type="button" :class="{ active: String(draft.hydra_decision_router_mode || 'off') === 'off' }" @click="draft.hydra_decision_router_mode = 'off'; changed()"><i>0</i><span><strong>Off</strong><small>Use the normal Hydra path</small></span></button>
          <button type="button" :class="{ active: draft.hydra_decision_router_mode === 'observe' }" @click="draft.hydra_decision_router_mode = 'observe'; changed()"><i>◎</i><span><strong>Observe</strong><small>Measure decisions without changing routing</small></span></button>
          <button type="button" :class="{ active: draft.hydra_decision_router_mode === 'active' }" @click="draft.hydra_decision_router_mode = 'active'; changed()"><i>✓</i><span><strong>Active</strong><small>Route only high-score decisions</small></span></button>
        </div>
      </article>
      <article v-if="String(draft.hydra_decision_router_mode || 'off') !== 'off'" class="tm-form-card tm-llm-special-card">
        <header><div><span class="tv-eyebrow">Decision model</span><h3>Choose a downloaded router</h3><p>Decision models use their own small context and one slot. They do not consume a Base or Hydra role slot.</p></div><span class="tm-llm-section-chip">Route at {{ decisionConfidencePercent }}%+</span></header>
        <div class="tm-field-grid">
          <div class="tm-field tm-field-wide"><span class="tm-field-label">Downloaded decision model</span><ModelSelect label="Downloaded decision model"><select aria-label="Downloaded decision model" v-model="draft.hydra_decision_router_model" @change="decisionModelChanged"><option value="">Select a decision model</option><option v-if="draft.hydra_decision_router_model && !modelInstalled('llama_cpp', draft.hydra_decision_router_model)" :value="draft.hydra_decision_router_model">Current: {{ draft.hydra_decision_router_model }} (not installed)</option><option v-for="model in decisionModels" :key="String(model.model)" :value="model.model">{{ model.label || model.filename || model.model }}</option></select></ModelSelect><small v-if="!decisionModels.length">No native decision model is downloaded. In Models, choose Decision routing and download a verified System One GGUF.</small><small v-else>{{ decisionModels.length }} native System One model{{ decisionModels.length === 1 ? "" : "s" }} available.</small></div>
        </div>
        <section class="tm-decision-threshold">
          <div><span class="tv-eyebrow">Route score threshold</span><strong>{{ decisionConfidencePercent }}%</strong><p>Only route scores at or above this value can take the fast route. Model confidence is reported separately below.</p></div>
          <label><span>50%</span><input :value="decisionConfidence" type="range" min="0.50" max="0.99" step="0.01" aria-label="Decision Router route score threshold" @input="setDecisionConfidence" /><span>99%</span></label>
        </section>
        <aside class="tm-llm-thinking-advice"><i>i</i><span><strong>{{ draft.hydra_decision_router_mode === 'observe' ? "Observe is risk-free" : "Active keeps the normal-route safety net" }}</strong><small>{{ draft.hydra_decision_router_mode === 'observe' ? "Every turn still follows the normal route while the score and timing are recorded in the Hydra ledger." : "High-confidence chat or unsupported requests go directly to the response model. High-confidence tool matches go to tool planning, and uncertain or failed decisions use the normal route." }}</small></span></aside>
      </article>
      </template>
      <article v-if="String(draft.hydra_decision_router_mode || 'off') !== 'off'" class="tm-form-card tm-decision-benchmark-card">
        <header><div><span class="tv-eyebrow">Model check</span><h3>Test this router before it routes</h3><p>Run everyday chat, single-tool, multi-tool, follow-up, and unsupported-action prompts against a fixed 31-tool catalog. No tools are executed and no conversations are changed.</p></div><button class="tv-button primary" type="button" :disabled="decisionBenchmarkBusy || !String(draft.hydra_decision_router_model || '').trim()" @click="runDecisionBenchmark">{{ decisionBenchmarkBusy ? "Testing prompts…" : "Run router test" }}</button></header>
        <div v-if="decisionBenchmarkBusy" class="tm-decision-benchmark-running"><span class="tm-decision-spinner" aria-hidden="true" /><div><strong>Scoring the standard benchmark</strong><small>The first run may also load the model. Larger routers can take a little while.</small></div></div>
        <div v-if="decisionBenchmarkError" class="tv-notice error" aria-live="polite">{{ decisionBenchmarkError }}</div>
        <template v-if="decisionBenchmark.total">
          <section class="tm-decision-verdict" :class="String(decisionBenchmark.verdict || '')"><div><span>{{ decisionBenchmark.verdict === 'great' ? '✓' : decisionBenchmark.verdict === 'unsafe' ? '!' : '◎' }}</span><div><strong>{{ decisionBenchmark.verdict === 'great' ? 'Great fit' : decisionBenchmark.verdict === 'promising' ? 'Promising' : decisionBenchmark.verdict === 'unsafe' ? 'Unsafe at this threshold' : 'Needs tuning' }}</strong><small>{{ decisionBenchmark.verdict_text }}</small></div></div><b>{{ decisionBenchmark.correct }}/{{ decisionBenchmark.total }}</b></section>
          <div class="tm-decision-metrics">
            <article><span>Raw accuracy</span><strong>{{ decisionBenchmark.accuracy_percent }}%</strong><small>All {{ decisionBenchmark.total }} choices</small></article>
            <article><span>Normal chat</span><strong>{{ decisionBenchmark.chat_correct }}/{{ decisionBenchmark.chat_total }}</strong><small>Everyday conversation choices</small></article>
            <article><span>Tool requests</span><strong>{{ decisionBenchmark.tool_correct }}/{{ decisionBenchmark.tool_total }}</strong><small>Available-tool choices</small></article>
            <article><span>Multi-tool requests</span><strong>{{ decisionBenchmark.multi_tool_correct }}/{{ decisionBenchmark.multi_tool_total }}</strong><small>Requests spanning multiple tools</small></article>
            <article><span>Fast-route coverage</span><strong>{{ decisionBenchmark.coverage_percent }}%</strong><small>{{ decisionBenchmark.routed }} above {{ Math.round(Number(decisionBenchmark.threshold) * 100) }}%</small></article>
            <article><span>Routed precision</span><strong>{{ decisionBenchmark.routed ? `${decisionBenchmark.precision_percent}%` : '—' }}</strong><small>{{ decisionBenchmark.routed_wrong }} confident mistakes</small></article>
            <article><span>Model confidence</span><strong>{{ decisionBenchmark.average_confidence_percent }}%</strong><small>Average confidence across tests</small></article>
            <article><span>Average decision</span><strong>{{ Math.round(Number(decisionBenchmark.average_latency_ms) || 0) }} ms</strong><small>P95 {{ decisionBenchmark.p95_latency_ms }} ms</small></article>
          </div>
          <details class="tm-decision-results" :open="Boolean(decisionBenchmarkMisses.length)"><summary><span>{{ decisionBenchmarkMisses.length ? `${decisionBenchmarkMisses.length} missed prompt${decisionBenchmarkMisses.length === 1 ? '' : 's'}` : 'All prompts classified correctly' }}</span><small>See every score, confidence, and route</small></summary><div><article v-for="(row, index) in decisionBenchmarkRows" :key="index" :class="{ miss: !row.correct, unsafe: row.unsafe }"><i>{{ row.correct ? '✓' : '×' }}</i><div><strong>{{ row.message }}</strong><small>{{ row.category === 'chat' ? 'Normal chat' : row.category === 'multi_tool' ? 'Multi-tool request' : 'Tool request' }} · expected {{ row.expected === 'needs_tool' ? 'Needs tool' : 'Chat' }} · chose {{ row.actual === 'needs_tool' ? 'Needs tool' : 'Chat' }} · route score {{ decisionPercent(row.probability) }} · confidence {{ decisionPercent(row.confidence) }} · {{ row.elapsed_ms }} ms</small></div><b>{{ row.would_route ? 'Would route' : 'Fallback' }}</b></article></div></details>
        </template>
      </article>
      <article v-if="String(draft.hydra_decision_router_mode || 'off') !== 'off'" class="tm-form-card tm-decision-live-card">
        <header><div><span class="tv-eyebrow">Recent live decisions</span><h3>See what the router is choosing</h3><p>Review the latest real requests from every Hydra platform. Observe mode shows what would have happened while still sending every request through normal Hydra.</p></div><button class="tv-button" type="button" :disabled="decisionResultsBusy" @click="refreshDecisionResults()">{{ decisionResultsBusy ? "Refreshing…" : "Refresh" }}</button></header>
        <div v-if="decisionResultsError" class="tv-notice error" aria-live="polite">{{ decisionResultsError }}</div>
        <div v-if="decisionResultsBusy && !decisionResultRows.length" class="tm-decision-benchmark-running"><span class="tm-decision-spinner" aria-hidden="true" /><div><strong>Loading recent decisions</strong><small>Reading the Decision Router results recorded in the Hydra ledger.</small></div></div>
        <div v-else-if="!decisionResultRows.length" class="tm-decision-live-empty"><strong>No decisions recorded yet</strong><small>Send a request through Tater with Observe or Active enabled. Results refresh automatically while this tab is open.</small></div>
        <div v-else class="tm-decision-live-results">
          <article v-for="(row, index) in decisionResultRows" :key="`${row.timestamp || index}-${index}`" :class="{ routed: row.above_threshold, fallback: !row.above_threshold }">
            <header><span :class="String(row.choice || '')">{{ decisionChoiceLabel(row.choice) }}</span><strong>{{ row.message || row.error || "Decision Router result" }}</strong><time>{{ decisionResultTime(row) }}</time></header>
            <div class="tm-decision-live-metrics">
              <span><small>Route score</small><b>{{ decisionPercent(row.probability) }}</b></span>
              <span><small>Model confidence</small><b>{{ decisionPercent(row.confidence) }}</b></span>
              <span><small>Recorded threshold</small><b>{{ decisionPercent(row.threshold) }}</b></span>
              <span><small>Decision time</small><b>{{ row.elapsed_ms }} ms</b></span>
            </div>
            <footer><span>{{ row.platform || "unknown" }} · {{ row.mode === "observe" ? "Observe" : "Active" }} · {{ row.outcome || "recorded" }}</span><b>{{ row.route_effect }}</b></footer>
          </article>
        </div>
      </article>
    </template>

    <template v-else>
      <article class="tm-form-card tm-llm-beast-hero"><header><div><span class="tv-eyebrow">Advanced routing</span><h3>Beast Mode</h3><p>Give planning, critique, and final responses their own models. Keep this disabled unless you intentionally run a multi-model setup.</p></div><label class="tm-llm-feature-toggle"><input v-model="draft.hydra_beast_mode_enabled" type="checkbox" @change="changed" /><span><i /></span><b>{{ draft.hydra_beast_mode_enabled ? "Enabled" : "Disabled" }}</b></label></header></article>
      <div v-if="!editingRole" class="tm-workspace-list">
        <div v-for="role in roles" :key="role.id" class="tm-workspace-row">
          <div><strong>{{ role.label }}</strong><small>{{ role.description }} · {{ roleUsesBase(role.id) ? "Use Base model" : modelLabel(draft[roleKey(role.id, "model")], roleProviderLabel(role.id)) }}</small></div>
          <button class="tv-button" type="button" :disabled="!draft.hydra_beast_mode_enabled" @click="editingRole = role.id">Configure</button>
        </div>
      </div>
      <article v-for="role in roles.filter(item => item.id === editingRole)" :key="role.id" class="tm-form-card tm-llm-role-card" :class="{ muted: !draft.hydra_beast_mode_enabled }"><header><div><span class="tv-eyebrow">Beast role</span><h3>{{ role.label }}</h3><p>{{ role.description }}</p></div><span class="tm-llm-section-chip">{{ roleProviderLabel(role.id) }}</span></header><div class="tm-llm-mode-picker"><button type="button" :disabled="!draft.hydra_beast_mode_enabled" :class="{ active: roleUsesBase(role.id) }" @click="setRoleMode(role.id, 'base')"><i>1</i><span><strong>Use Base model</strong><small>{{ llama(roleEffectiveProvider(role.id)) && llamaSlotMode === "per_head" ? "Share the model with a stable role slot" : "Share the Base model and context slot" }}</small></span></button><button type="button" :disabled="!draft.hydra_beast_mode_enabled" :class="{ active: !roleUsesBase(role.id) }" @click="setRoleMode(role.id, 'dedicated')"><i>2</i><span><strong>Dedicated model</strong><small>Choose a separate model for this role</small></span></button></div><div v-if="!roleUsesBase(role.id)" class="tm-llm-provider-picker compact" role="group" :aria-label="`${role.label} provider`"><button v-for="option in providerOptions" :key="option.value" type="button" :disabled="!draft.hydra_beast_mode_enabled" :class="{ active: draft[roleKey(role.id, 'provider')] === option.value }" @click="setDraftProvider(roleKey(role.id, 'provider'), option.value)"><i>{{ option.mark }}</i><span><strong>{{ option.label }}</strong><small>{{ option.short }}</small></span><b aria-hidden="true">✓</b></button></div><div class="tm-field-grid">
        <label v-if="apiProvider(draft[roleKey(role.id, 'provider')])" class="tm-field tm-field-wide"><span class="tm-field-label">Host or base URL</span><input v-model="draft[roleKey(role.id, 'host')]" type="text" @input="changed" /></label>
        <label v-if="apiProvider(draft[roleKey(role.id, 'provider')])" class="tm-field"><span class="tm-field-label">Port</span><input v-model="draft[roleKey(role.id, 'port')]" type="number" min="1" max="65535" @input="changed" /></label>
        <label v-if="apiProvider(draft[roleKey(role.id, 'provider')])" class="tm-field"><span class="tm-field-label">API key</span><input v-model="draft[roleKey(role.id, 'api_key')]" type="password" @input="changed" /></label>
        <div v-if="local(draft[roleKey(role.id, 'provider')])" class="tm-field tm-field-wide"><span class="tm-field-label">Local model</span><ModelSelect label="Local model"><select aria-label="Local model" v-model="draft[roleKey(role.id, 'model')]" @change="changed"><option value="">Select a local model</option><option v-if="draft[roleKey(role.id, 'model')] && !modelInstalled(draft[roleKey(role.id, 'provider')], draft[roleKey(role.id, 'model')])" :value="draft[roleKey(role.id, 'model')]">Current: {{ draft[roleKey(role.id, 'model')] }}</option><option v-for="model in modelsFor(draft[roleKey(role.id, 'provider')])" :key="String(model.model)" :value="model.model">{{ model.label || model.model }}</option></select></ModelSelect></div>
        <label v-else-if="!roleUsesBase(role.id) && draft[roleKey(role.id, 'provider')] !== 'spud_link'" class="tm-field tm-field-wide"><span class="tm-field-label">Model id or alias</span><input v-model="draft[roleKey(role.id, 'model')]" type="text" @input="changed" /></label>
      </div></article>
    </template>
  </section>
</template>
