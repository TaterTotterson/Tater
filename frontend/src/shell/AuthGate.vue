<script setup lang="ts">
import { computed, onBeforeUnmount, ref, watch } from "vue";
import PopupTransition from "../shared/PopupTransition.vue";
import { appEndpoint, getJson, postJson, responseJson } from "../shared/api";
import { usePasskey } from "../accounts/passkeys";
import type { AppShellAuthRequest, AppShellAuthState } from "./types";

const props = defineProps<{ state: AppShellAuthState; authenticate: (request: AppShellAuthRequest) => Promise<AppShellAuthState> }>();
const emit = defineEmits<{ authenticated: [state: AppShellAuthState] }>();
const username = ref("");
const email = ref("");
const password = ref("");
const confirmPassword = ref("");
const displayName = ref("");
const personId = ref("");
const setupCode = ref("");
const recoveryCode = ref("");
const people = ref<Array<{ id: string; display_name: string }>>([]);
const busy = ref(false);
const error = ref("");
const notice = ref("");
const screen = ref<"login" | "forgot" | "recover" | "invite" | "verify" | "browser">("login");
const token = ref("");
const browserTicket = ref("");
const browserComplete = ref(false);
const browserUrl = ref("");
let pollGeneration = 0;
const codes = ref<string[]>([]);
const pending = ref<AppShellAuthState | null>(null);
const setupMode = computed(() => props.state.mode === "setup" && screen.value === "login");
const migrationMode = computed(() => props.state.mode === "migration_login" && screen.value === "login");
const locked = computed(() => Boolean(props.state.required || screen.value !== "login" || codes.value.length));
const title = computed(() => codes.value.length ? "Save your recovery codes" : setupMode.value ? "Set up the first administrator" : migrationMode.value ? "Upgrade your Tater login" : ({ login: "Sign in to Tater", forgot: "Recover your account", recover: "Choose a new password", invite: "Activate your Tater account", verify: "Verify your email", browser: "Sign in to Tater desktop" })[screen.value]);

// Tokens stay in the fragment, so they are not sent in HTTP URLs or Referer.
const url = new URL(window.location.href);
const action = url.searchParams.get("tater_action");
const incoming = new URLSearchParams(url.hash.replace(/^#/, "")).get("token");
const incomingTicket = new URLSearchParams(url.hash.replace(/^#/, "")).get("ticket");
if (action === "browser" && incomingTicket) {
  browserTicket.value = incomingTicket;
  screen.value = "browser";
  url.hash = "";
  url.searchParams.delete("tater_action");
  window.history.replaceState(window.history.state, "", url);
}
if (incoming && ["reset", "invite", "verify"].includes(action || "")) {
  token.value = incoming;
  screen.value = action === "reset" ? "recover" : action === "invite" ? "invite" : "verify";
  url.hash = "";
  url.searchParams.delete("tater_action");
  window.history.replaceState(window.history.state, "", url);
}

async function loadPeople() {
  try {
    const result = await responseJson<{ people: typeof people.value }>(await fetch(appEndpoint("/api/auth/bootstrap"), {
      credentials: "same-origin", headers: setupCode.value ? { "X-Tater-Setup-Code": setupCode.value } : {},
    }));
    people.value = result.people;
  } catch (reason) {
    if (!props.state.setupCodeRequired) error.value = reason instanceof Error ? reason.message : "Could not load People.";
  }
}
watch(setupMode, value => { if (value) void loadPeople(); }, { immediate: true });
watch(locked, value => document.body.classList.toggle("webui-auth-locked", value), { immediate: true });
onBeforeUnmount(() => { pollGeneration++; document.body.classList.remove("webui-auth-locked"); });

function accept(next: AppShellAuthState) {
  if (next.recoveryCodes?.length) {
    codes.value = [...next.recoveryCodes];
    pending.value = next;
    password.value = confirmPassword.value = "";
  } else if (next.authenticated) {
    emit("authenticated", next);
  } else if (next.mode !== "setup") {
    error.value = next.message || "Sign-in failed.";
  }
}
async function submit() {
  error.value = notice.value = "";
  const wasMigration = migrationMode.value;
  busy.value = true;
  try {
    if (screen.value === "forgot") {
      const result = await postJson<any>(appEndpoint("/api/auth/forgot-password"), { username: username.value });
      notice.value = result.message;
      return;
    }
    if (screen.value === "verify") {
      const result = await postJson<any>(appEndpoint("/api/auth/verify-email"), { token: token.value });
      token.value = "";
      notice.value = result.message;
      screen.value = "login";
      return;
    }
    if (screen.value === "recover") {
      const result = await postJson<any>(appEndpoint("/api/auth/recover"), { token: token.value, username: username.value,
        code: recoveryCode.value, password: password.value, confirm_password: confirmPassword.value });
      token.value = recoveryCode.value = password.value = confirmPassword.value = "";
      screen.value = "login";
      notice.value = result.message;
      if (props.state.authenticated) window.location.reload();
      return;
    }
    if (!password.value) throw new Error("Password is required.");
    const next = await props.authenticate({
      username: username.value, email: email.value, password: password.value, confirmPassword: confirmPassword.value,
      setup: setupMode.value, personId: personId.value, displayName: displayName.value, setupCode: setupCode.value,
      ...(screen.value === "invite" ? { action: "invite", token: token.value } : {}),
    });
    if (wasMigration && next.mode === "setup") password.value = "";
    accept(next);
  } catch (reason) {
    error.value = reason instanceof Error ? reason.message : "Could not complete this request.";
  } finally { busy.value = false; }
}
async function signInWithPasskey() {
  error.value = "";
  busy.value = true;
  try {
    if (screen.value !== "browser" && ["localhost", "127.0.0.1", "[::1]"].includes(window.location.hostname) && props.state.publicUrl && new URL(props.state.publicUrl).origin !== window.location.origin) {
      const flow = await postJson<any>(appEndpoint("/api/auth/browser/start"));
      browserUrl.value = flow.browser_url;
      notice.value = "Open the browser sign-in link below. This Tater window will sign in when you finish.";
      void pollBrowser(flow.ticket, flow.proof);
      return;
    }
    const challenge = await postJson<any>(appEndpoint("/api/auth/passkeys/options"));
    const credential = await usePasskey(challenge.options);
    if (screen.value === "browser") {
      const result = await postJson<any>(appEndpoint("/api/auth/browser/complete"), { flow_ticket: browserTicket.value, ticket: challenge.ticket, credential });
      browserComplete.value = true;
      notice.value = result.message;
      return;
    }
    accept(await props.authenticate({ action: "passkey", ticket: challenge.ticket, credential, password: "" }));
  } catch (reason) { error.value = reason instanceof Error ? reason.message : "Passkey sign-in failed."; }
  finally { busy.value = false; }
}
async function pollBrowser(ticket: string, proof: string) {
  const generation = ++pollGeneration;
  const expires = Date.now() + 600000;
  try {
    while (generation === pollGeneration && Date.now() < expires) {
      await new Promise(resolve => window.setTimeout(resolve, 1000));
      if (generation !== pollGeneration) return;
      const result = await postJson<any>(appEndpoint("/api/auth/browser/poll"), { ticket, proof });
      if (result.authenticated) { pollGeneration++; window.location.reload(); return; }
    }
    if (generation === pollGeneration) error.value = "Browser sign-in expired. Please try again.";
  } catch (reason) { if (generation === pollGeneration) error.value = reason instanceof Error ? reason.message : "Browser sign-in failed."; }
}
function finish() {
  if (!pending.value) return;
  const next = { ...pending.value, recoveryCodes: [] };
  codes.value = [];
  pending.value = null;
  screen.value = "login";
  emit("authenticated", next);
}
async function copyCodes() {
  try { await navigator.clipboard.writeText(codes.value.join("\n")); notice.value = "Recovery codes copied. Store them somewhere safe."; }
  catch { notice.value = "Select and copy the codes below, then store them somewhere safe."; }
}
</script>

<template>
  <PopupTransition :open="locked" id="webui-auth-modal" aria-hidden="false" backdrop-class="webui-auth-overlay active">
    <div class="card webui-auth-card" role="dialog" aria-modal="true" :aria-label="title">
      <h3 class="card-title">{{ title }}</h3>
      <template v-if="codes.length">
        <p>Each code can recover your account once. Store these privately; Tater cannot show them again.</p>
        <textarea class="recovery-code-list" :value="codes.join('\n')" readonly aria-label="Recovery codes" />
        <button class="inline-btn" type="button" @click="copyCodes">Copy recovery codes</button>
        <button class="action-btn" type="button" @click="finish">I saved my codes — continue</button>
      </template>
      <template v-else-if="screen === 'browser'">
        <p>Approve this sign-in with your passkey to open your account in the Tater desktop window that started it.</p>
        <button v-if="!browserComplete" class="action-btn" type="button" :disabled="busy" @click="signInWithPasskey">{{ busy ? 'Checking passkey…' : 'Approve with a passkey' }}</button>
        <p v-if="browserComplete">You can close this browser tab and return to Tater.</p>
      </template>
      <form v-else class="form-grid webui-auth-form" @submit.prevent="submit">
        <p v-if="migrationMode" class="small">Enter your current WebUI password. Next, create your administrator account and link it to a Person.</p>
        <template v-if="setupMode">
          <p class="small">This account will be the first administrator. Existing People do not automatically receive login accounts.</p>
          <label v-if="state.setupCodeRequired">One-time host setup code<input v-model="setupCode" autocomplete="off" :disabled="busy" /><button class="inline-btn" type="button" @click="loadPeople">Load People</button></label>
          <label>Link to a Person<select v-model="personId" :disabled="busy"><option value="">Create a new Person</option><option v-for="person in people" :key="person.id" :value="person.id">{{ person.display_name }}</option></select></label>
          <label v-if="!personId">Your name<input v-model="displayName" autocomplete="name" maxlength="160" required :disabled="busy" /></label>
          <label>Recovery email (optional)<input v-model="email" type="email" autocomplete="email" maxlength="254" :disabled="busy" /><small>Email recovery needs verification and configured outgoing mail.</small></label>
        </template>
        <label v-if="!migrationMode && !['invite', 'verify'].includes(screen) && !(screen === 'recover' && token)">Username{{ setupMode ? '' : ' or email' }}<input v-model="username" autocomplete="username" maxlength="254" required :disabled="busy" /></label>
        <label v-if="screen === 'recover' && !token">Recovery code<input v-model="recoveryCode" autocomplete="off" required :disabled="busy" /></label>
        <label v-if="!['forgot', 'verify'].includes(screen)">{{ setupMode || ['recover', 'invite'].includes(screen) ? 'New password (15–128 characters)' : 'Password' }}<input v-model="password" type="password" :autocomplete="setupMode || ['recover', 'invite'].includes(screen) ? 'new-password' : 'current-password'" :maxlength="migrationMode ? 4096 : 128" required :disabled="busy" autofocus /></label>
        <label v-if="setupMode || ['recover', 'invite'].includes(screen)">Repeat password<input v-model="confirmPassword" type="password" autocomplete="new-password" maxlength="128" required :disabled="busy" /></label>
        <p v-if="screen === 'recover'" class="small">Recovery signs out all devices and revokes existing passkeys and recovery codes. You can add new ones after signing in.</p>
        <button type="submit" class="action-btn" :disabled="busy">{{ busy ? 'Working…' : setupMode ? 'Create administrator account' : screen === 'forgot' ? 'Send recovery email' : screen === 'recover' ? 'Recover account' : screen === 'verify' ? 'Verify email' : screen === 'invite' ? 'Activate account' : 'Sign in' }}</button>
        <template v-if="screen === 'login' && state.accountsInitialized">
          <button class="inline-btn" type="button" :disabled="busy" @click="signInWithPasskey">Sign in with a passkey</button>
          <button class="inline-btn" type="button" @click="screen = 'forgot'; error = notice = ''">Forgot password?</button>
          <button class="inline-btn" type="button" @click="screen = 'recover'; error = notice = ''">Use a recovery code</button>
        </template>
        <p v-if="browserUrl"><a :href="browserUrl" target="_blank" rel="noopener noreferrer">Open secure browser sign-in</a><button class="inline-btn" type="button" @click="pollGeneration++; browserUrl = ''; notice = ''">Cancel browser sign-in</button></p>
        <button v-if="screen !== 'login'" class="inline-btn" type="button" @click="screen = 'login'; error = notice = ''">Back to sign in</button>
      </form>
      <div v-if="error || notice || state.message" class="small" :class="{ error: Boolean(error) }" role="status">{{ error || notice || state.message }}</div>
    </div>
  </PopupTransition>
</template>

<style scoped>
.webui-auth-card { width: min(540px, calc(100vw - 32px)); max-height: 88vh; overflow-y: auto; }
.webui-auth-form { text-align: left; }
.recovery-code-list { width: 100%; min-height: 15em; font-family: monospace; }
.webui-auth-card button { margin-top: 8px; }
</style>
