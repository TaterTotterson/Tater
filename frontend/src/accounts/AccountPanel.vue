<script setup lang="ts">
import { computed, onMounted, reactive, ref } from "vue";
import { appEndpoint, getJson, postJson } from "../shared/api";
import FocusedWorkspace from "../settings/components/FocusedWorkspace.vue";
import PeopleSettingsRow from "../settings/components/PeopleSettingsRow.vue";
import { usePasskey } from "./passkeys";

const props = withDefaults(defineProps<{ section?: "personal" | "management" }>(), { section: "personal" });
const emit = defineEmits<{ navigate: [page: string, personId?: string] }>();
type Editor = "password" | "passkeys" | "email" | "codes" | "sessions" | "invite" | "login" | "invitation" | "delivery" | "history";
const editor = ref<Editor | null>(null);
const selectedLoginId = ref("");
const profile = ref<any>(null);
const management = ref<any>(null);
const currentPassword = ref("");
const password = ref("");
const confirmation = ref("");
const email = ref("");
const passkeyName = ref("My passkey");
const codes = ref<string[]>([]);
const invitationUrl = ref("");
const legacyHistory = ref<any[] | null>(null);
const busy = ref(false);
const error = ref("");
const notice = ref("");
const invite = reactive({ person_id: "", username: "", email: "", display_name: "" });
const delivery = reactive({ public_url: "", smtp_host: "", smtp_port: 587, smtp_username: "", smtp_password: "", smtp_security: "starttls", from_email: "" });
const availablePeople = computed(() => (management.value?.people || []).filter((person: any) => !management.value.accounts.some((account: any) => account.person_id === person.id)));
const initials = computed(() => String(profile.value?.account.display_name || "U").trim().split(/\s+/).slice(0, 2).map(word => word[0]).join("").toUpperCase());
const activeAccounts = computed(() => (management.value?.accounts || []).filter((account: any) => account.active && !account.invitation_pending).length);
const selectedLogin = computed(() => (management.value?.accounts || []).find((account: any) => account.id === selectedLoginId.value));
const editorTitle = computed(() => {
  switch (editor.value) {
    case "password": return "Change password";
    case "passkeys": return "Passkeys";
    case "email": return "Recovery email";
    case "codes": return "Recovery codes";
    case "sessions": return "Signed-in devices";
    case "invite": return "Invite someone";
    case "login": return selectedLogin.value?.display_name || "Login access";
    case "invitation": return "Invitation ready";
    case "delivery": return "Sign-in address & email delivery";
    case "history": return "Previous shared conversations";
    default: return "";
  }
});
const showProof = computed(() => Boolean(editor.value && !["invitation", "history"].includes(editor.value)));
const passkeyUrl = computed(() => {
  try {
    const address = new URL(profile.value?.public_url || "");
    return address.protocol === "https:" || (address.protocol === "http:" && address.hostname === "localhost") ? address.href : "";
  } catch { return ""; }
});

function resetDelivery(configured: any) {
  for (const key of Object.keys(delivery) as Array<keyof typeof delivery>) {
    if (key !== "smtp_password" && configured[key] !== undefined) (delivery as any)[key] = configured[key];
  }
  delivery.smtp_password = "";
}

async function refresh() {
  profile.value = await getJson<any>(appEndpoint("/api/account"));
  email.value = profile.value.account.email;
  if (props.section === "management" && profile.value.account.is_admin) {
    management.value = await getJson<any>(appEndpoint("/api/accounts"));
    resetDelivery(management.value.delivery);
  }
}
async function run(operation: () => Promise<unknown>, message = "Saved.") {
  if (busy.value) return;
  error.value = notice.value = "";
  busy.value = true;
  try {
    await operation();
    await refresh();
    notice.value = message;
    currentPassword.value = "";
  } catch (reason) { error.value = reason instanceof Error ? reason.message : "Could not complete this request."; }
  finally { busy.value = false; }
}
const proof = () => ({ current_password: currentPassword.value });
const post = (path: string, body: Record<string, any> = {}) => postJson<any>(appEndpoint(path), { ...proof(), ...body });
async function savePassword() {
  await run(async () => {
    await post("/api/account/password", { password: password.value, confirm_password: confirmation.value });
    password.value = confirmation.value = "";
  }, "Password changed. Other devices have been signed out.");
}
async function addPasskey() {
  await run(async () => {
    const challenge = await post("/api/account/passkeys/options");
    const credential = await usePasskey(challenge.options, true);
    await postJson(appEndpoint("/api/account/passkeys/verify"), { ticket: challenge.ticket, credential, label: passkeyName.value });
  }, "Passkey added. You can now use it to sign in.");
}
async function createInvite() {
  await run(async () => {
    let personId = invite.person_id;
    if (!personId) {
      await postJson<any>(appEndpoint("/api/settings/people/action"), { action: "people_create", payload: { display_name: invite.display_name } });
      const all = await getJson<any>(appEndpoint("/api/accounts"));
      management.value = all;
      personId = all.people.find((person: any) => person.display_name === invite.display_name.trim())?.id || "";
      if (!personId) throw new Error("Create the Person in People settings, then select them here.");
      invite.person_id = personId;
    }
    const result = await post("/api/accounts/invite", { person_id: personId, username: invite.username, email: invite.email });
    invitationUrl.value = result.activation_url;
    editor.value = "invitation";
    invite.person_id = invite.username = invite.email = invite.display_name = "";
  }, "Invitation created. Share the private link below. If outgoing mail is configured, the invitation is also emailed.");
}

function statusFor(account: any): string {
  return account.invitation_pending ? "Invitation pending" : account.active ? "Active" : "Disabled";
}

function openEditor(next: Editor, accountId = "") {
  if (busy.value) return;
  selectedLoginId.value = accountId;
  error.value = notice.value = "";
  editor.value = next;
}

function hasUnsavedChanges() {
  const mail = management.value?.delivery;
  const deliveryDirty = editor.value === "delivery" && mail && Object.entries(delivery).some(([key, value]) =>
    key !== "smtp_password" && mail[key] !== undefined && String(value) !== String(mail[key]));
  return Boolean(codes.value.length || invitationUrl.value || password.value || confirmation.value || delivery.smtp_password ||
    Object.values(invite).some(Boolean) || deliveryDirty || (profile.value && email.value !== profile.value.account.email));
}

function closeEditor(navigation = false) {
  if (!navigation && busy.value) return;
  if (!navigation && hasUnsavedChanges()) {
    const confirmationMessage = codes.value.length ? "Leave without saving your new recovery codes?"
      : invitationUrl.value ? "Close this private invitation link?" : "Discard these unsaved account changes?";
    if (!window.confirm(confirmationMessage)) return;
  }
  editor.value = null;
  currentPassword.value = password.value = confirmation.value = "";
  codes.value = [];
  invitationUrl.value = "";
  invite.person_id = invite.username = invite.email = invite.display_name = "";
  if (management.value?.delivery) resetDelivery(management.value.delivery);
  if (profile.value) email.value = profile.value.account.email;
  error.value = notice.value = "";
}

async function replaceInvitation() {
  const account = selectedLogin.value;
  if (!account) return;
  await run(async () => {
    invitationUrl.value = (await post(`/api/accounts/${account.id}/invite`)).activation_url;
    editor.value = "invitation";
  }, "New invitation created. Previous invitation links no longer work.");
}

function generateRecoveryCodes() {
  if (!window.confirm("Generate new recovery codes? Your current codes will stop working.")) return;
  void run(async () => { codes.value = (await post("/api/account/recovery-codes")).recovery_codes; }, "Save these codes now. They will not be shown again.");
}

function toggleLogin(account: any) {
  if (account.active && !window.confirm(`Disable sign-in for ${account.display_name}?`)) return;
  void run(() => post(`/api/accounts/${account.id}/active`, { active: !account.active }), "Login access updated.");
}

function goToPerson(account: any) {
  emit("navigate", "people", account.person_id ? String(account.person_id) : undefined);
}
async function copy(value: string) {
  try {
    await navigator.clipboard.writeText(value);
    notice.value = "Copied. Keep this somewhere private.";
  } catch { error.value = "Select the text and copy it manually."; }
}
async function logout() {
  await postJson(appEndpoint("/api/auth/logout"));
  window.location.reload();
}
function historyText(row: any): string {
  const content = row.text || row.content;
  if (typeof content === "string") return content;
  if (Array.isArray(content)) return content.map(part => part.text || "").filter(Boolean).join("\n") || "Attachment";
  return "Attachment";
}
defineExpose({ hasUnsavedChanges });
onMounted(() => { void run(async () => {}, ""); });
</script>

<template>
  <div class="tpa-section account-settings" :aria-busy="busy">
    <p v-if="error" class="tv-notice error" role="alert">{{ error }}</p>
    <p v-if="notice && !editor" class="tv-notice" role="status">{{ notice }}</p>
    <div v-if="!profile" class="tv-empty">
      {{ error ? 'Your account could not be loaded.' : 'Loading your account…' }}
      <button v-if="error" class="tv-button" type="button" :disabled="busy" @click="run(async () => {}, '')">Try again</button>
    </div>
    <template v-else-if="section === 'personal'">
      <div class="tpa-list">
        <PeopleSettingsRow class="tpa-profile" :title="profile.account.display_name" :initials="initials"
          :description="`@${profile.account.username} · ${profile.account.is_admin ? 'Administrator' : 'Member'}`">
          <template v-if="profile.account.is_admin" #actions>
            <button class="tv-button" type="button" @click="goToPerson(profile.account)">View person</button>
          </template>
        </PeopleSettingsRow>
      </div>

      <div class="tpa-grid">
        <section class="tpa-list">
          <h2 class="tpa-group-heading">Sign-in methods</h2>
          <PeopleSettingsRow title="Password" description="Update your sign-in password." icon="shield">
            <template #actions><button class="tv-button" type="button" aria-label="Change password" @click="openEditor('password')">Change</button></template>
          </PeopleSettingsRow>
          <PeopleSettingsRow title="Passkeys" :description="`${profile.passkeys.length} saved`" icon="check">
            <template #actions><button class="tv-button" type="button" aria-label="Manage passkeys" @click="openEditor('passkeys')">Manage</button></template>
          </PeopleSettingsRow>
        </section>
        <section class="tpa-list">
          <h2 class="tpa-group-heading">Account recovery</h2>
          <PeopleSettingsRow title="Recovery email" :description="profile.account.email ? `${profile.account.email}${profile.account.email_verified ? ' · Verified' : ''}` : 'No email added'" icon="users">
            <template #actions><button class="tv-button" type="button" aria-label="Manage recovery email" @click="openEditor('email')">Manage</button></template>
          </PeopleSettingsRow>
          <PeopleSettingsRow title="Recovery codes" :description="`${profile.recovery_codes_remaining} codes remaining`" icon="shield">
            <template #actions><button class="tv-button" type="button" aria-label="Manage recovery codes" @click="openEditor('codes')">Manage</button></template>
          </PeopleSettingsRow>
        </section>
      </div>
      <div class="tpa-list">
        <PeopleSettingsRow title="Signed-in devices" description="Sign out sessions you no longer use." icon="server">
          <template #actions><button class="tv-button" type="button" @click="openEditor('sessions')">Manage devices</button></template>
        </PeopleSettingsRow>
      </div>
    </template>

    <template v-else-if="management">
      <header class="tpa-heading">
        <div><h2>Who can sign in</h2><p>Each login is linked to a person. Manage administrator access in People.</p></div>
        <div class="tpa-actions">
          <span class="tpa-muted">{{ activeAccounts }} active</span>
          <button class="tv-button primary" type="button" @click="openEditor('invite')">Invite someone</button>
        </div>
      </header>
      <section v-if="management.accounts.length" class="tpa-list" aria-label="Login accounts">
        <PeopleSettingsRow v-for="account in management.accounts" :key="account.id"
          :title="`${account.display_name}${account.id === profile.account.id ? ' (you)' : ''}`"
          :initials="String(account.display_name || '?').slice(0, 1).toUpperCase()"
          :description="`@${account.username} · ${account.is_admin ? 'Administrator' : 'Member'}`">
          <template #actions>
            <span class="tpa-status" :class="{ good: account.active && !account.invitation_pending, pending: account.invitation_pending }">{{ statusFor(account) }}</span>
            <button class="tv-button" type="button" :aria-label="`Manage login for ${account.display_name}`" @click="openEditor('login', account.id)">Manage login</button>
          </template>
        </PeopleSettingsRow>
      </section>
      <p v-else class="tv-empty">No login accounts yet.</p>
      <section class="tpa-list" aria-label="Account administration">
        <PeopleSettingsRow title="Sign-in address &amp; email delivery"
          :description="management.delivery.mail_configured ? 'Outgoing mail configured' : 'Set up passkeys, invitations, and email recovery.'" icon="plug">
          <template #actions><button class="tv-button" type="button" aria-label="Sign-in address and email settings" @click="openEditor('delivery')">Settings</button></template>
        </PeopleSettingsRow>
        <PeopleSettingsRow title="Previous shared conversations" description="Chat history from before individual accounts." icon="chat">
          <template #actions><button class="tv-button" type="button" @click="openEditor('history')">View history</button></template>
        </PeopleSettingsRow>
      </section>
      <div><button class="tv-button" type="button" @click="emit('navigate', 'people')">Manage people</button></div>
    </template>
    <p v-else-if="!profile.account.is_admin" class="tv-empty">Login accounts are managed by administrators.</p>

    <FocusedWorkspace :open="Boolean(editor && profile)" :title="editorTitle"
      :back-label="section === 'personal' ? 'Back to your account' : 'Back to login accounts'" @close="closeEditor">
      <div v-if="profile" class="tpa-section tpa-detail account-details-page" :aria-busy="busy">
        <p v-if="error" class="tv-notice error" role="alert">{{ error }}</p>
        <p v-if="notice" class="tv-notice" role="status">{{ notice }}</p>

        <section v-if="showProof" class="tpa-form tpa-account-proof" aria-label="Confirm security changes">
          <label>Current password
            <input v-model="currentPassword" type="password" autocomplete="current-password" maxlength="128" :disabled="busy" />
            <small class="tpa-muted">Enter your current password if you signed in more than five minutes ago.</small>
          </label>
        </section>

        <section v-if="editor === 'password'" class="tpa-box tpa-form">
          <h2>Sign-in &amp; password</h2>
          <form class="tpa-form" @submit.prevent="savePassword">
            <label>New password<input v-model="password" type="password" autocomplete="new-password" minlength="15" maxlength="128" required /><small class="tpa-muted">Use 15–128 characters.</small></label>
            <label>Repeat new password<input v-model="confirmation" type="password" autocomplete="new-password" maxlength="128" required /></label>
            <p class="tpa-muted">Updating your password signs out other devices.</p>
            <div class="tpa-actions tpa-detail-actions"><button class="tv-button primary" type="submit" :disabled="busy">Update password</button></div>
          </form>
        </section>

        <template v-else-if="editor === 'passkeys'">
          <section v-if="profile.passkeys.length" class="tpa-list" aria-label="Saved passkeys">
            <PeopleSettingsRow v-for="key in profile.passkeys" :key="key.id" :title="key.label" description="Saved passkey" icon="check">
              <template #actions><button class="tv-button danger" type="button" :disabled="busy" @click="run(() => post('/api/account/passkeys/remove', { credential_id: key.id }), 'Passkey removed.')">Remove</button></template>
            </PeopleSettingsRow>
          </section>
          <p v-else class="tv-empty">You haven’t added a passkey yet.</p>
          <section class="tpa-box tpa-form">
            <h2>Add a passkey</h2>
            <p class="tpa-muted">Sign in using your face, fingerprint, or device PIN. Use Apple Passwords, Google Password Manager, Windows Hello, or another compatible manager.</p>
            <p v-if="passkeyUrl" class="tpa-muted">Open <a :href="passkeyUrl" target="_blank" rel="noopener noreferrer">Tater in your browser</a> at its secure address to add one.</p>
            <p v-else class="tpa-muted">Configure a trusted HTTPS address in Login accounts to add a passkey.</p>
            <form class="tpa-form" @submit.prevent="addPasskey">
              <label>Passkey name<input v-model="passkeyName" maxlength="80" placeholder="For example, My iPhone" /></label>
              <div class="tpa-actions tpa-detail-actions"><button class="tv-button primary" type="submit" :disabled="busy || !passkeyUrl">Add passkey</button></div>
            </form>
          </section>
        </template>

        <section v-else-if="editor === 'email'" class="tpa-box tpa-form">
          <header class="tpa-heading"><h2>Email address</h2><span class="tpa-status" :class="{ good: profile.account.email_verified, pending: profile.account.email && !profile.account.email_verified }">{{ profile.account.email_verified ? 'Email verified' : profile.account.email ? 'Verification needed' : 'No email added' }}</span></header>
          <form class="tpa-form" @submit.prevent="run(() => post('/api/account/email', { email }), 'Recovery email updated. Verify it before using email recovery.')">
            <label>Recovery email address<input v-model="email" type="email" autocomplete="email" maxlength="254" placeholder="you@example.com" /></label>
            <p v-if="!profile.mail_configured" class="tpa-muted">Outgoing mail isn’t set up yet. {{ profile.account.is_admin ? 'Configure it in Login accounts to enable email recovery.' : 'Ask an administrator to set it up, or save recovery codes instead.' }}</p>
            <div class="tpa-actions tpa-detail-actions">
              <button class="tv-button primary" type="submit" :disabled="busy || email === profile.account.email">Save email</button>
              <button class="tv-button" type="button" :disabled="busy || !profile.mail_configured || !profile.account.email || email !== profile.account.email || profile.account.email_verified"
                @click="run(() => postJson(appEndpoint('/api/account/email/verify')), 'Verification email sent. Open the link in your inbox to finish.')">Send verification</button>
            </div>
          </form>
        </section>

        <section v-else-if="editor === 'codes'" class="tpa-box tpa-form">
          <h2>Account recovery</h2>
          <p class="tpa-muted">{{ profile.recovery_codes_remaining }} codes remaining. Each code works once. Generating a new set replaces your previous codes.</p>
          <template v-if="codes.length">
            <label>Your new recovery codes<textarea :value="codes.join('\n')" readonly class="tpa-codes" aria-label="New recovery codes" /></label>
            <div class="tpa-actions"><button class="tv-button" type="button" @click="copy(codes.join('\n'))">Copy codes</button><button class="tv-button primary" type="button" @click="codes = []">I saved these codes</button></div>
          </template>
          <div v-else><button class="tv-button primary" type="button" :disabled="busy" @click="generateRecoveryCodes">Generate new codes</button></div>
        </section>

        <section v-else-if="editor === 'sessions'" class="tpa-list">
          <PeopleSettingsRow title="This device" description="Current session" icon="server">
            <template #actions><button class="tv-button danger" type="button" :disabled="busy" @click="run(logout, '')">Sign out here</button></template>
          </PeopleSettingsRow>
          <PeopleSettingsRow title="Other devices" description="Sign out sessions you no longer use." icon="server">
            <template #actions><button class="tv-button" type="button" :disabled="busy" @click="run(() => post('/api/account/sessions/revoke'), 'All other devices have been signed out.')">Sign out other devices</button></template>
          </PeopleSettingsRow>
        </section>

        <section v-else-if="editor === 'invite' && management" class="tpa-box tpa-form">
          <h2>Create an invitation</h2>
          <form class="tpa-form" @submit.prevent="createInvite">
            <label>Person<select v-model="invite.person_id"><option value="">Create a new Person</option><option v-for="person in availablePeople" :key="person.id" :value="person.id">{{ person.display_name }}{{ person.is_admin ? ' (administrator)' : '' }}</option></select></label>
            <label v-if="!invite.person_id">Person’s name<input v-model="invite.display_name" maxlength="160" required /></label>
            <label>Username<input v-model="invite.username" autocomplete="off" minlength="3" maxlength="64" pattern="[a-zA-Z0-9][a-zA-Z0-9_.\-]{2,63}" required /><small class="tpa-muted">Letters, numbers, dots, underscores, or hyphens.</small></label>
            <label>Email (optional)<input v-model="invite.email" type="email" maxlength="254" /></label>
            <p class="tpa-muted">New people start as members. The recipient chooses their own password.</p>
            <div class="tpa-actions tpa-detail-actions"><button class="tv-button primary" type="submit" :disabled="busy">Create invitation</button></div>
          </form>
        </section>

        <section v-else-if="editor === 'invitation' && invitationUrl" class="tpa-box tpa-form" role="status">
          <h2>Private activation link</h2>
          <p class="tpa-muted">Share this link with the person you invited. It expires in 24 hours and can only be used once.</p>
          <label>Invitation link<textarea :value="invitationUrl" readonly rows="3" /></label>
          <div class="tpa-actions">
            <button class="tv-button primary" type="button" @click="copy(invitationUrl)">Copy invitation</button>
            <button class="tv-button" type="button" :disabled="busy" @click="invitationUrl = ''; closeEditor()">Done</button>
          </div>
        </section>

        <section v-else-if="editor === 'login' && selectedLogin" class="tpa-box tpa-form">
          <h2>Login access</h2>
          <dl class="tpa-facts">
            <div><dt>Username</dt><dd>@{{ selectedLogin.username }}</dd></div>
            <div><dt>Status</dt><dd>{{ statusFor(selectedLogin) }}</dd></div>
            <div><dt>Role</dt><dd>{{ selectedLogin.is_admin ? 'Administrator' : 'Member' }}</dd></div>
            <div><dt>Linked person</dt><dd>{{ selectedLogin.display_name }}</dd></div>
          </dl>
          <div class="tpa-actions tpa-detail-actions">
            <button v-if="selectedLogin.invitation_pending" class="tv-button" type="button" :disabled="busy" @click="replaceInvitation">Replace invitation</button>
            <button v-else class="tv-button" type="button" :class="{ danger: selectedLogin.active }" :disabled="busy"
              @click="toggleLogin(selectedLogin)">{{ selectedLogin.active ? 'Disable login' : 'Enable login' }}</button>
            <button class="tv-button" type="button" @click="goToPerson(selectedLogin)">View person</button>
          </div>
        </section>

        <section v-else-if="editor === 'delivery' && management" class="tpa-box tpa-form">
          <h2>Email and secure sign-in</h2>
          <form class="tpa-form" @submit.prevent="run(async () => { await post('/api/accounts/delivery', delivery); delivery.smtp_password = ''; }, 'Sign-in address and mail settings saved.')">
            <label>Tater web address<input v-model="delivery.public_url" type="url" placeholder="https://tater.example.com" /><small class="tpa-muted">Local HTTP works for password login and email links. Passkeys require trusted HTTPS or localhost.</small></label>
            <div class="tv-form-grid">
              <label>Outgoing mail server (SMTP)<input v-model="delivery.smtp_host" autocomplete="off" placeholder="smtp.example.com" /></label>
              <label>Port<input v-model.number="delivery.smtp_port" type="number" min="1" max="65535" /></label>
              <label>Connection security<select v-model="delivery.smtp_security"><option value="starttls">STARTTLS (usually port 587)</option><option value="ssl">SSL/TLS (usually port 465)</option></select></label>
              <label>Mail username<input v-model="delivery.smtp_username" autocomplete="off" /></label>
              <label>Mail password<input v-model="delivery.smtp_password" type="password" autocomplete="new-password" :placeholder="management.delivery.smtp_password_set ? 'Leave blank to keep saved password' : ''" /></label>
              <label>Sender email<input v-model="delivery.from_email" type="email" placeholder="tater@example.com" /></label>
            </div>
            <div class="tpa-actions tpa-detail-actions"><button class="tv-button primary" type="submit" :disabled="busy">Save address &amp; mail</button></div>
          </form>
        </section>

        <section v-else-if="editor === 'history'" class="tpa-box tpa-form">
          <h2>Shared history</h2>
          <p class="tpa-muted">These conversations are kept separately. New conversations belong to the person who is signed in.</p>
          <div><button class="tv-button" type="button" :disabled="busy" @click="run(async () => { legacyHistory = (await getJson<any>(appEndpoint('/api/accounts/legacy-history'))).messages; }, '')">Load previous conversations</button></div>
          <div v-if="legacyHistory !== null" class="tpa-history">
            <p v-if="!legacyHistory.length" class="tpa-muted">There are no previous shared conversations.</p>
            <article v-for="(row, index) in legacyHistory" :key="index"><strong>{{ row.role === 'assistant' ? 'Tater' : row.username || 'User' }}</strong><p>{{ historyText(row) }}</p></article>
          </div>
        </section>
      </div>
    </FocusedWorkspace>
  </div>
</template>
