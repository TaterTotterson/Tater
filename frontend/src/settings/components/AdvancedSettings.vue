<script setup lang="ts">
import { computed, onMounted, reactive, ref, watch } from "vue";
import { getJson, postJson } from "../../shared/api";
import FocusedWorkspace from "./FocusedWorkspace.vue";
import SettingsListRow from "./PeopleSettingsRow.vue";
import type { AdvancedSettings, JsonRow } from "../types";

const props = defineProps<{
  settings: AdvancedSettings;
  section?: string;
  endpoint: string;
  clearChatEndpoint: string;
  chatApiUrl: string;
  modelsApiUrl: string;
}>();

const emit = defineEmits<{
  saved: [settings: AdvancedSettings];
  notify: [message: string, tone?: string];
}>();

const draft = reactive({
  tater_api_enabled: false,
  tater_api_mode: "direct",
  tater_api_hydra_tools_enabled: false,
  satellite_command_api_enabled: false,
});
const apiKey = ref("");
const apiKeyVisible = ref(false);
const developerKey = ref("");
const developerKeyVisible = ref(false);
const selectedAdmins = ref<string[]>([]);
const saving = ref(false);
const clearingChat = ref(false);
const dirty = ref(false);
const error = ref("");
const notice = ref("");
const editor = ref<"api" | "satellite" | "clear">();

const adminOptions = computed(() => {
  const installed = props.settings.admin_plugin_options || [];
  const values = new Set(installed.map((value) => value.trim().toLowerCase()).filter(Boolean));
  return [...values].sort((left, right) => left.localeCompare(right));
});

const apiKeyStatus = computed(() => {
  if (apiKey.value) return "A replacement key is ready. Save to activate it.";
  return props.settings.tater_api_key_set
    ? "A key is saved. Tater will never show it back here."
    : "No key is saved yet.";
});

function syncFromSettings(settings: AdvancedSettings) {
  Object.assign(draft, {
    tater_api_enabled: Boolean(settings.tater_api_enabled),
    tater_api_mode: String(settings.tater_api_mode || "direct"),
    tater_api_hydra_tools_enabled: Boolean(settings.tater_api_hydra_tools_enabled),
    satellite_command_api_enabled: Boolean(settings.satellite_command_api_enabled),
  });
  selectedAdmins.value = Array.isArray(settings.admin_only_plugins)
    ? settings.admin_only_plugins.map((value) => String(value || "").trim()).filter(Boolean)
    : [];
  apiKey.value = "";
  apiKeyVisible.value = false;
  developerKey.value = "";
  developerKeyVisible.value = false;
  dirty.value = false;
}

function markDirty() {
  dirty.value = true;
  error.value = "";
  notice.value = "";
}

function generateKey() {
  const bytes = new Uint8Array(32);
  if (window.crypto?.getRandomValues) window.crypto.getRandomValues(bytes);
  else bytes.forEach((_, index) => { bytes[index] = Math.floor(Math.random() * 256); });
  apiKey.value = `tater-${Array.from(bytes).map((value) => value.toString(16).padStart(2, "0")).join("")}`;
  apiKeyVisible.value = true;
  markDirty();
}

function useAdminDefaults() {
  const visible = new Set(adminOptions.value);
  const defaults = new Set(props.settings.admin_only_plugins_defaults || []);
  selectedAdmins.value = [
    ...selectedAdmins.value.filter((plugin) => !visible.has(plugin)),
    ...adminOptions.value.filter((plugin) => defaults.has(plugin)),
  ];
  markDirty();
}

function openEditor(next: NonNullable<typeof editor.value>) {
  error.value = "";
  notice.value = "";
  editor.value = next;
}

function closeEditor(navigation = false) {
  if (saving.value || clearingChat.value) return;
  if (dirty.value && !navigation && !window.confirm("Discard your unsaved changes?")) return;
  syncFromSettings(props.settings);
  error.value = "";
  editor.value = undefined;
}

function toolLabel(id: string) {
  if (id === "ace_music") return "ACE Music";
  const name = id.replace(/[_-]+/g, " ");
  return name.charAt(0).toUpperCase() + name.slice(1);
}

function generateDeveloperKey() {
  if (!window.crypto?.getRandomValues) {
    error.value = "Secure key generation is unavailable in this browser.";
    return;
  }
  const bytes = window.crypto.getRandomValues(new Uint8Array(32));
  developerKey.value = `tater-dev-${Array.from(bytes, (value) => value.toString(16).padStart(2, "0")).join("")}`;
  developerKeyVisible.value = true;
  markDirty();
}

async function save(scope: "api" | "satellite" | "tools") {
  saving.value = true;
  error.value = "";
  notice.value = "";
  const payload: Record<string, unknown> = {};
  if (scope === "api") {
    payload.tater_api_enabled = draft.tater_api_enabled;
    payload.tater_api_mode = draft.tater_api_mode;
    payload.tater_api_hydra_tools_enabled = draft.tater_api_hydra_tools_enabled;
    if (apiKey.value.trim()) payload.tater_api_key = apiKey.value.trim();
  } else if (scope === "satellite") {
    payload.satellite_command_api_enabled = draft.satellite_command_api_enabled;
    if (developerKey.value.trim()) payload.satellite_command_api_key = developerKey.value.trim();
  } else {
    payload.admin_only_plugins = [...selectedAdmins.value];
  }
  try {
    const next = await postJson<AdvancedSettings>(props.endpoint, payload);
    emit("saved", next);
    syncFromSettings(next);
    notice.value = scope === "api" ? "Application access saved." : scope === "satellite" ? "Developer access saved." : "Tool permissions saved.";
    emit("notify", notice.value, "success");
  } catch (saveError) {
    error.value = saveError instanceof Error ? saveError.message : "Advanced settings could not be saved.";
    emit("notify", error.value, "error");
  } finally {
    saving.value = false;
  }
}

async function clearChat() {
  clearingChat.value = true;
  error.value = "";
  try {
    await postJson<JsonRow>(props.clearChatEndpoint);
    editor.value = undefined;
    notice.value = "Chat history and uploaded attachments cleared.";
    emit("notify", notice.value, "success");
  } catch (clearError) {
    error.value = clearError instanceof Error ? clearError.message : "Chat history could not be cleared.";
    emit("notify", error.value, "error");
  } finally {
    clearingChat.value = false;
  }
}

// Available media tools can change while the Settings workspace is open.
onMounted(async () => {
  if (props.section !== "tool-permissions" || !props.endpoint) return;
  try {
    const current = await getJson<AdvancedSettings>(props.endpoint);
    if (!dirty.value && !saving.value) emit("saved", current);
  } catch {
    error.value = "Couldn’t refresh tool permissions. Reopen this section to try again.";
  }
});

watch(
  () => props.settings,
  (settings) => {
    if (!dirty.value) syncFromSettings(settings || {});
  },
  { immediate: true },
);
defineExpose({ hasUnsavedChanges: () => dirty.value });
</script>

<template>
  <section class="tpa-section tsys-settings">
    <div v-if="!editor && (notice || error)" class="tv-notice" :class="{ error: Boolean(error) }" aria-live="polite">
      {{ error || notice }}
    </div>

    <template v-if="section === 'tool-permissions'">
      <header class="tpa-heading">
        <div>
          <h2>Administrator-only tools</h2>
          <p>Limit selected Verbas and built-in media tools to linked People marked as administrators.</p>
        </div>
        <button class="tv-button" type="button" :disabled="saving || !adminOptions.length" @click="useAdminDefaults">Reset to defaults</button>
      </header>
      <fieldset class="tpa-box tsys-tool-list" :disabled="saving">
        <legend class="visually-hidden">Administrator-only tools</legend>
        <label v-for="plugin in adminOptions" :key="plugin" class="tsys-tool">
          <span><strong>{{ toolLabel(plugin) }}</strong><small>{{ plugin }}</small></span>
          <input v-model="selectedAdmins" :value="plugin" class="tv-checkbox" type="checkbox" @change="markDirty" />
        </label>
        <p v-if="!adminOptions.length" class="tpa-muted">No Verbas are installed or media models enabled.</p>
        <p class="tpa-muted">Other kernel tools require administrator access.</p>
      </fieldset>
      <footer class="tpa-actions tsys-save">
        <button class="tv-button primary" type="button" :disabled="saving || !dirty" @click="save('tools')">
          {{ saving ? "Saving…" : "Save tool permissions" }}
        </button>
      </footer>
    </template>

    <template v-else-if="section === 'chat-data'">
      <header class="tpa-heading"><h2>WebUI chat history</h2></header>
      <section class="tpa-list">
        <SettingsListRow title="Clear chat history" description="Permanently delete stored WebUI messages and uploaded chat attachments." icon="chat">
          <template #actions><button class="tv-button danger" type="button" @click="openEditor('clear')">Clear chat history</button></template>
        </SettingsListRow>
      </section>
    </template>

    <template v-else>
      <header class="tpa-heading"><h2>Application access</h2></header>
      <section class="tpa-list">
        <SettingsListRow title="Local application API" description="OpenAI-compatible access to Tater’s Base model and Hydra." icon="code">
          <template #actions>
            <span class="tpa-status" :class="{ good: settings.tater_api_enabled }">{{ settings.tater_api_enabled ? "Enabled" : "Off" }}</span>
            <button class="tv-button" type="button" aria-label="Configure local application API" @click="openEditor('api')">Configure</button>
          </template>
        </SettingsListRow>
        <SettingsListRow title="Satellite command API" description="Key-protected developer access to paired satellites." icon="radio">
          <template #actions>
            <span class="tpa-status" :class="{ good: settings.satellite_command_api_enabled }">{{ settings.satellite_command_api_enabled ? "Enabled" : "Off" }}</span>
            <button class="tv-button" type="button" aria-label="Configure satellite command API" @click="openEditor('satellite')">Configure</button>
          </template>
        </SettingsListRow>
      </section>
    </template>

    <FocusedWorkspace :open="Boolean(editor)" :title="editor === 'api' ? 'Local application API' : editor === 'satellite' ? 'Satellite command API' : 'Clear chat history'"
      :back-label="editor === 'clear' ? 'Chat data' : 'Application access'"
      :description="editor === 'api' ? 'Configure access for OpenAI-compatible clients.' : editor === 'satellite' ? 'Allow development tools to send raw commands to paired satellites.' : undefined"
      @close="closeEditor">
      <div class="tpa-section tpa-detail tsys-settings">
        <div v-if="notice || error" class="tv-notice" :class="{ error: Boolean(error) }" aria-live="polite">{{ error || notice }}</div>

        <template v-if="editor === 'api'">
          <fieldset class="tpa-box tpa-form tsys-fields" :disabled="saving">
            <label class="tsys-toggle">
              <span><strong>Enable local application API</strong><small>Allows OpenAI-compatible clients to call Tater.</small></span>
              <input v-model="draft.tater_api_enabled" class="tv-checkbox" type="checkbox" @change="markDirty" />
            </label>
            <label>Default mode
              <select v-model="draft.tater_api_mode" @change="markDirty">
                <option value="direct">Direct Base LLM</option>
                <option value="hydra">Hydra</option>
              </select>
            </label>
            <label class="tsys-toggle">
              <span><strong>Hydra tool use</strong><small>Applies to requests that use the Hydra route.</small></span>
              <input v-model="draft.tater_api_hydra_tools_enabled" class="tv-checkbox" type="checkbox" @change="markDirty" />
            </label>
            <label>API key
              <input v-model="apiKey" :type="apiKeyVisible ? 'text' : 'password'" autocomplete="new-password"
                :placeholder="settings.tater_api_key_set ? 'Enter a replacement key' : 'Generate or enter a key'" @input="markDirty" />
              <small class="tpa-muted">{{ apiKeyStatus }}</small>
            </label>
            <div class="tpa-actions"><button class="tv-button" type="button" @click="generateKey">Generate key</button></div>
          </fieldset>
          <details class="tpa-box tsys-disclosure">
            <summary>Routes &amp; endpoints</summary>
            <div class="tpa-section">
              <p class="tpa-muted">The request’s model chooses the route. Other model IDs use Default mode. Send the saved key as <code>Authorization: Bearer …</code>.</p>
              <dl class="tpa-facts">
                <div><dt>Direct Base model</dt><dd><code>tater/base</code></dd></div>
                <div><dt>Hydra</dt><dd><code>tater/hydra</code></dd></div>
                <div><dt>Chat</dt><dd><code>{{ chatApiUrl }}</code></dd></div>
                <div><dt>Models</dt><dd><code>{{ modelsApiUrl }}</code></dd></div>
              </dl>
            </div>
          </details>
          <footer class="tpa-actions tsys-save">
            <button class="tv-button primary" type="button" :disabled="saving || !dirty" @click="save('api')">{{ saving ? "Saving…" : "Save application access" }}</button>
          </footer>
        </template>

        <template v-else-if="editor === 'satellite'">
          <fieldset class="tpa-box tpa-form tsys-fields" :disabled="saving">
            <label class="tsys-toggle">
              <span><strong>Enable satellite command API</strong><small>Configure from an administrator account. Enable only while needed for development.</small></span>
              <input v-model="draft.satellite_command_api_enabled" class="tv-checkbox" type="checkbox" @change="markDirty" />
            </label>
            <label>Developer key
              <input v-model="developerKey" :type="developerKeyVisible ? 'text' : 'password'" autocomplete="new-password"
                :placeholder="settings.satellite_command_api_key_set ? 'Enter a replacement key' : 'Generate or enter a key'" @input="markDirty" />
              <small class="tpa-muted">{{ developerKey ? "Copy this key before saving. Tater only shows it here before it is saved." : settings.satellite_command_api_key_set ? "A developer key is saved." : "No developer key is saved." }}</small>
            </label>
            <div class="tpa-actions"><button class="tv-button" type="button" @click="generateDeveloperKey">Generate key</button></div>
            <p class="tpa-muted">Send the separate developer key in the <code>X-Tater-Token</code> header.</p>
          </fieldset>
          <footer class="tpa-actions tsys-save">
            <button class="tv-button primary" type="button" :disabled="saving || !dirty" @click="save('satellite')">{{ saving ? "Saving…" : "Save developer access" }}</button>
          </footer>
        </template>

        <section v-else-if="editor === 'clear'" class="tpa-box tpa-section tsys-danger">
          <p>This permanently deletes stored WebUI messages and uploaded chat attachments.</p>
          <div class="tpa-actions">
            <button class="tv-button" type="button" :disabled="clearingChat" @click="closeEditor()">Cancel</button>
            <button class="tv-button danger" type="button" :disabled="clearingChat" @click="clearChat">{{ clearingChat ? "Clearing…" : "Clear chat history" }}</button>
          </div>
        </section>
      </div>
    </FocusedWorkspace>
  </section>
</template>
