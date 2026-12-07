<script setup lang="ts">
import { computed, onMounted, reactive, ref } from "vue";
import { appEndpoint, getJson, postJson } from "../shared/api";
import SettingsIcon from "../settings/components/SettingsIcon.vue";
import { usePasskey } from "./passkeys";

const props = withDefaults(defineProps<{ section?: "personal" | "management" }>(), { section: "personal" });
const emit = defineEmits<{ navigate: [page: string] }>();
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
const passkeyUrl = computed(() => {
  try {
    const address = new URL(profile.value?.public_url || "");
    return address.protocol === "https:" || (address.protocol === "http:" && address.hostname === "localhost") ? address.href : "";
  } catch { return ""; }
});

async function refresh() {
  profile.value = await getJson<any>(appEndpoint("/api/account"));
  email.value = profile.value.account.email;
  if (props.section === "management" && profile.value.account.is_admin) {
    management.value = await getJson<any>(appEndpoint("/api/accounts"));
    const configured = management.value.delivery;
    for (const key of Object.keys(delivery) as Array<keyof typeof delivery>) {
      if (key !== "smtp_password" && configured[key] !== undefined) (delivery as any)[key] = configured[key];
    }
  }
}
async function run(operation: () => Promise<unknown>, message = "Saved.") {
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
    invite.person_id = invite.username = invite.email = invite.display_name = "";
  }, "Invitation created. Share the private link below. If outgoing mail is configured, the invitation is also emailed.");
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
defineExpose({ hasUnsavedChanges: () => Boolean(codes.value.length || invitationUrl.value || password.value || confirmation.value || delivery.smtp_password || (profile.value && email.value !== profile.value.account.email)) });
onMounted(() => { void run(async () => {}, ""); });
</script>

<template>
  <div class="account-settings" :aria-busy="busy">
    <p v-if="error" class="tv-notice error" role="alert">{{ error }}</p>
    <p v-if="notice" class="tv-notice" role="status">{{ notice }}</p>
    <div v-if="!profile" class="tv-empty">{{ error ? 'Your account could not be loaded.' : 'Loading your account…' }} <button v-if="error" class="tv-button" type="button" @click="run(async () => {}, '')">Try again</button></div>
    <template v-else>
      <header v-if="section === 'personal'" class="tv-panel account-profile">
        <div class="account-avatar" aria-hidden="true">{{ initials }}</div>
        <div class="account-profile-copy"><span class="tv-eyebrow">Your account</span><h2>{{ profile.account.display_name }}</h2><p>@{{ profile.account.username }} <span aria-hidden="true">·</span> <span class="account-badge">{{ profile.account.is_admin ? 'Administrator' : 'Member' }}</span></p><small>Your login and personal conversations are linked to this Person.</small></div>
        <button v-if="profile.account.is_admin" class="tv-button" type="button" @click="emit('navigate', 'people')">Open People</button>
      </header>
      <header v-else class="tv-panel account-management-heading"><div><span class="tv-eyebrow">Administrator</span><h2>Login accounts</h2><p>Choose who can sign in to your Tater. Each account belongs to a Person.</p></div><button class="tv-button" type="button" @click="emit('navigate', 'people')">Manage People</button></header>

      <section class="account-proof" aria-label="Confirm security changes">
        <div><SettingsIcon name="shield" /><div><strong>Confirm security changes</strong><small>If you signed in more than five minutes ago, enter your current password before making a security change.</small></div></div>
        <label><span class="account-field-label">Current password</span><input v-model="currentPassword" type="password" autocomplete="current-password" maxlength="128" placeholder="Only needed for security changes" /></label>
      </section>

      <div v-if="section === 'personal'" class="account-card-grid">
        <section class="tv-panel account-card">
          <header><span class="account-icon"><SettingsIcon name="shield" /></span><div><h3>Sign-in &amp; password</h3><p>Keep your login secure.</p></div></header>
          <dl class="account-details"><div><dt>Username</dt><dd>{{ profile.account.username }}</dd></div><div><dt>Linked Person</dt><dd>{{ profile.account.display_name }}</dd></div></dl>
          <details class="account-expand"><summary>Change password</summary><form @submit.prevent="savePassword"><label>New password<input v-model="password" type="password" autocomplete="new-password" minlength="15" maxlength="128" required /><small>Use 15–128 characters. A few unrelated words work well.</small></label><label>Repeat new password<input v-model="confirmation" type="password" autocomplete="new-password" maxlength="128" required /></label><button class="tv-button primary" :disabled="busy">Update password</button><small>Other devices will be signed out.</small></form></details>
        </section>

        <section class="tv-panel account-card">
          <header><span class="account-icon"><SettingsIcon name="check" /></span><div><h3>Passkeys</h3><p>Sign in using your face, fingerprint, or device PIN.</p></div></header>
          <ul v-if="profile.passkeys.length" class="account-key-list"><li v-for="key in profile.passkeys" :key="key.id"><div><strong>{{ key.label }}</strong><small>Saved passkey</small></div><button class="tv-button danger" type="button" :disabled="busy" @click="run(() => post('/api/account/passkeys/remove', { credential_id: key.id }), 'Passkey removed.')">Remove</button></li></ul>
          <p v-else class="account-empty">You haven’t added a passkey yet.</p>
          <details class="account-expand"><summary>Add a passkey</summary><div class="account-expand-body"><p>Use Apple Passwords, Google Password Manager, Windows Hello, or another compatible manager.</p><p v-if="passkeyUrl">Open <a :href="passkeyUrl" target="_blank" rel="noopener noreferrer">Tater in your browser</a> at its secure address to add one.</p><p v-else>Passkeys need a trusted HTTPS hostname configured in Login accounts. Password login works over HTTP on your local network.</p><label>Passkey name<input v-model="passkeyName" maxlength="80" placeholder="For example, My iPhone" /></label><button class="tv-button primary" type="button" :disabled="busy || !passkeyUrl" @click="addPasskey">Add passkey</button></div></details>
        </section>

        <section class="tv-panel account-card">
          <header><span class="account-icon"><SettingsIcon name="users" /></span><div><h3>Recovery email</h3><p>A way back in if you forget your password.</p></div></header>
          <span class="account-status" :class="{ good: profile.account.email_verified }">{{ profile.account.email_verified ? 'Email verified' : profile.account.email ? 'Verification needed' : 'No email added' }}</span>
          <form @submit.prevent="run(() => post('/api/account/email', { email }), 'Recovery email updated. Verify it before using email recovery.')"><label>Email address<input v-model="email" type="email" autocomplete="email" maxlength="254" placeholder="you@example.com" /></label><div class="account-actions"><button class="tv-button primary" :disabled="busy || email === profile.account.email">Save email</button><button class="tv-button" type="button" :disabled="busy || !profile.mail_configured || !profile.account.email || email !== profile.account.email || profile.account.email_verified" @click="run(() => postJson(appEndpoint('/api/account/email/verify')), 'Verification email sent. Open the link in your inbox to finish.')">Send verification</button></div></form>
          <p v-if="!profile.mail_configured" class="account-hint">Outgoing mail isn’t set up yet. {{ profile.account.is_admin ? 'Configure it in Login accounts to enable email recovery.' : 'Ask an administrator to set it up, or save recovery codes instead.' }}</p>
        </section>

        <section class="tv-panel account-card">
          <header><span class="account-icon"><SettingsIcon name="shield" /></span><div><h3>Recovery codes</h3><p>Recover your account without email.</p></div></header>
          <div class="account-code-count"><strong>{{ profile.recovery_codes_remaining }}</strong><span>codes remaining</span></div><p>Save these somewhere private. Each code works once. Generating a new set replaces your previous codes.</p>
          <template v-if="codes.length"><label>Your new recovery codes<textarea :value="codes.join('\n')" readonly class="account-codes" aria-label="New recovery codes" /></label><div class="account-actions"><button class="tv-button" type="button" @click="copy(codes.join('\n'))">Copy codes</button><button class="tv-button primary" type="button" @click="codes = []">I saved these codes</button></div></template>
          <button v-else class="tv-button" type="button" :disabled="busy" @click="run(async () => { codes = (await post('/api/account/recovery-codes')).recovery_codes; }, 'Save these codes now. They will not be shown again.')">Generate new codes</button>
        </section>

        <section class="tv-panel account-card account-wide account-session-card"><div><h3>Signed-in devices</h3><p>Sign out other devices if you used a shared computer or no longer recognize a session.</p></div><div class="account-actions"><button class="tv-button" type="button" :disabled="busy" @click="run(() => post('/api/account/sessions/revoke'), 'All other devices have been signed out.')">Sign out other devices</button><button class="tv-button danger" type="button" :disabled="busy" @click="run(logout, '')">Sign out here</button></div></section>
      </div>

      <template v-else-if="management">
        <section class="tv-panel account-card"><header class="account-list-heading"><div><h3>People with login access</h3><p>Permissions come from each linked Person. Change administrator status in People.</p></div><span class="account-status">{{ activeAccounts }} active</span></header><ul class="account-list"><li v-for="account in management.accounts" :key="account.id"><span class="account-list-avatar" aria-hidden="true">{{ String(account.display_name).slice(0, 1).toUpperCase() }}</span><div class="account-list-copy"><strong>{{ account.display_name }} <small v-if="account.id === profile.account.id">(you)</small></strong><span>@{{ account.username }} · {{ account.is_admin ? 'Administrator' : 'Member' }}</span></div><span class="account-status" :class="{ good: account.active && !account.invitation_pending }">{{ account.invitation_pending ? 'Invitation pending' : account.active ? 'Active' : 'Disabled' }}</span><button v-if="account.invitation_pending" class="tv-button" type="button" :disabled="busy" @click="run(async () => { invitationUrl = (await post(`/api/accounts/${account.id}/invite`)).activation_url; }, 'New invitation created. Previous invitation links no longer work.')">Replace invitation</button><button v-else class="tv-button" :class="{ danger: account.active }" type="button" :disabled="busy" @click="run(() => post(`/api/accounts/${account.id}/active`, { active: !account.active }), 'Login access updated.')">{{ account.active ? 'Disable login' : 'Enable login' }}</button></li></ul></section>

        <section v-if="invitationUrl" class="tv-panel account-card account-invitation" role="status"><h3>Your invitation is ready</h3><p>Share this private link with the person you invited. It expires in 24 hours and can only be used once.</p><label>Private activation link<textarea :value="invitationUrl" readonly rows="3" /></label><div class="account-actions"><button class="tv-button primary" type="button" @click="copy(invitationUrl)">Copy invitation</button><button class="tv-button" type="button" @click="invitationUrl = ''">Done</button></div></section>

        <details class="tv-panel account-card account-expand account-admin-detail"><summary><span><strong>Invite someone to Tater</strong><small>Link an existing Person or create someone new.</small></span></summary><form @submit.prevent="createInvite"><div class="account-form-grid"><label>Person<select v-model="invite.person_id"><option value="">Create a new Person</option><option v-for="person in availablePeople" :key="person.id" :value="person.id">{{ person.display_name }}{{ person.is_admin ? ' (administrator)' : '' }}</option></select></label><label v-if="!invite.person_id">Person’s name<input v-model="invite.display_name" maxlength="160" required /></label><label>Username<input v-model="invite.username" autocomplete="off" minlength="3" maxlength="64" pattern="[a-zA-Z0-9][a-zA-Z0-9_.-]{2,63}" required /><small>Letters, numbers, dots, underscores, or hyphens.</small></label><label>Email (optional)<input v-model="invite.email" type="email" maxlength="254" /></label></div><p>New People start as members. The recipient chooses their own password.</p><button class="tv-button primary" :disabled="busy">Create invitation</button></form></details>

        <details class="tv-panel account-card account-expand account-admin-detail"><summary><span><strong>Sign-in address &amp; email delivery</strong><small>Set up passkeys, email invitations, and password recovery.</small></span><span class="account-status" :class="{ good: management.delivery.mail_configured }">{{ management.delivery.mail_configured ? 'Mail ready' : 'Mail not configured' }}</span></summary><form @submit.prevent="run(async () => { await post('/api/accounts/delivery', delivery); delivery.smtp_password = ''; }, 'Sign-in address and mail settings saved.')"><p>Choose the address people use to open Tater, then add the outgoing mail settings from your email provider. A local HTTP address works for passwords and email links. Use a trusted HTTPS hostname for passkeys and secure access. Recovery codes also work without email.</p><label>Tater web address<input v-model="delivery.public_url" type="url" placeholder="https://tater.example.com" /><small>Use a local HTTP address or a trusted HTTPS address. HTTP traffic is not encrypted; passkeys require HTTPS or localhost.</small></label><div class="account-form-grid"><label>Outgoing mail server (SMTP)<input v-model="delivery.smtp_host" autocomplete="off" placeholder="smtp.example.com" /></label><label>Port<input v-model.number="delivery.smtp_port" type="number" min="1" max="65535" /></label><label>Connection security<select v-model="delivery.smtp_security"><option value="starttls">STARTTLS (usually port 587)</option><option value="ssl">SSL/TLS (usually port 465)</option></select></label><label>Mail username<input v-model="delivery.smtp_username" autocomplete="off" /></label><label>Mail password<input v-model="delivery.smtp_password" type="password" autocomplete="new-password" :placeholder="management.delivery.smtp_password_set ? 'Leave blank to keep saved password' : ''" /></label><label>Sender email<input v-model="delivery.from_email" type="email" placeholder="tater@example.com" /></label></div><button class="tv-button primary" :disabled="busy">Save address &amp; mail</button></form></details>

        <details class="tv-panel account-card account-expand account-admin-detail"><summary><span><strong>Previous shared conversations</strong><small>View chat history saved before individual accounts.</small></span></summary><div class="account-expand-body"><p>These conversations are kept separately. New conversations belong to the person who is signed in.</p><button class="tv-button" type="button" :disabled="busy" @click="run(async () => { legacyHistory = (await getJson<any>(appEndpoint('/api/accounts/legacy-history'))).messages; }, '')">Load previous conversations</button><div v-if="legacyHistory !== null" class="account-history"><p v-if="!legacyHistory.length">There are no previous shared conversations.</p><article v-for="(row, index) in legacyHistory" :key="index"><strong>{{ row.role === 'assistant' ? 'Tater' : row.username || 'User' }}</strong><p>{{ historyText(row) }}</p></article></div></div></details>
      </template>
    </template>
  </div>
</template>

<style scoped>
.account-settings { display: grid; gap: 18px; min-width: 0; }
.account-settings h2, .account-settings h3, .account-settings p { margin: 0; }
.account-settings h3 { font-size: 15px; font-weight: 500; }
.account-settings p, .account-settings small { color: var(--tv-muted); font-size: 12px; line-height: 1.6; overflow-wrap: anywhere; }
.account-settings a { color: var(--accent-soft, var(--tv-accent)); }
.account-settings label { display: grid; gap: 7px; color: var(--tv-text); font-size: 12px; }
.account-settings input, .account-settings select, .account-settings textarea { width: 100%; min-width: 0; padding: 10px 12px; border: 1px solid var(--line); border-radius: 8px; background: var(--panel-2); color: var(--tv-text); font: inherit; }
.account-settings textarea { resize: vertical; }
.account-profile { display: flex; align-items: center; gap: 18px; padding: 24px !important; background: radial-gradient(ellipse at top left, var(--tv-accent-soft), transparent 70%), var(--panel) !important; }
.account-avatar { display: grid; place-items: center; width: 66px; height: 66px; flex: 0 0 auto; border: 1px solid color-mix(in srgb, var(--accent-soft) 40%, var(--line)); border-radius: 20px; color: var(--accent-soft); background: var(--panel); font-size: 24px; }
.account-profile-copy { display: grid; flex: 1; gap: 5px; min-width: 0; }
.account-settings .account-profile h2 { font-size: 23px; letter-spacing: -.5px; overflow-wrap: anywhere; }
.account-profile-copy p { display: flex; align-items: center; flex-wrap: wrap; gap: 8px; }
.account-badge { color: var(--accent-soft); }
.account-management-heading { display: flex; align-items: center; justify-content: space-between; gap: 16px; }
.account-proof { display: grid; grid-template-columns: 1fr minmax(210px, .75fr); gap: 18px; align-items: center; padding: 16px 18px; border: 1px solid var(--line); border-radius: 12px; }
.account-proof > div { display: flex; gap: 12px; align-items: flex-start; }
.account-proof svg { flex: 0 0 auto; margin-top: 2px; color: var(--accent-soft); }
.account-proof strong { font-size: 12px; font-weight: 500; }
.account-proof small { display: block; margin-top: 4px; }
.account-field-label { font-size: 11px; color: var(--tv-muted); }
.account-card-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 18px; align-items: start; }
.account-card { display: grid; align-content: start; gap: 17px; }
.account-card > header { display: flex; gap: 12px; align-items: flex-start; }
.account-card > header p { margin-top: 4px; }
.account-icon { display: grid; place-items: center; width: 34px; height: 34px; flex: 0 0 auto; border-radius: 10px; background: var(--tv-accent-soft); color: var(--accent-soft); }
.account-card form, .account-expand-body { display: grid; gap: 15px; }
.account-card form > button, .account-card > button, .account-expand-body > button { justify-self: start; }
.account-details { margin: 0; display: grid; gap: 11px; font-size: 12px; }
.account-details > div { display: flex; justify-content: space-between; gap: 12px; }
.account-details dt { color: var(--tv-muted); }
.account-details dd { margin: 0; text-align: right; overflow-wrap: anywhere; }
.account-expand { border-top: 1px solid var(--line); padding-top: 13px; }
.account-expand > summary { color: var(--accent-soft); font-size: 12px; cursor: pointer; }
.account-expand[open] > summary { margin-bottom: 18px; }
.account-actions { display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }
.account-status { display: inline-flex; align-items: center; justify-self: start; width: fit-content; padding: 4px 9px; border: 1px solid var(--line); border-radius: 20px; color: var(--tv-muted); font-size: 11px; line-height: 1.4; }
.account-status.good { color: #70cba3; border-color: #70cba33b; background: #70cba30b; }
.account-settings .account-empty { padding: 10px 0; }
.account-settings .account-hint { padding: 10px 12px; border-radius: 8px; background: var(--tv-accent-soft); }
.account-key-list, .account-list { list-style: none; padding: 0; margin: 0; }
.account-key-list li { display: flex; align-items: center; justify-content: space-between; gap: 10px; padding: 10px 0; border-bottom: 1px solid var(--line); }
.account-key-list strong, .account-key-list small { display: block; font-size: 12px; overflow-wrap: anywhere; }
.account-code-count { display: flex; align-items: baseline; gap: 9px; }
.account-code-count strong { color: var(--accent-soft); font-size: 29px; font-weight: 500; }
.account-code-count span { color: var(--tv-muted); font-size: 12px; }
.account-settings .account-codes { min-height: 230px; font-family: monospace; }
.account-wide { grid-column: 1 / -1; }
.account-session-card { display: flex; align-items: center; justify-content: space-between; gap: 20px; }
.account-session-card p { max-width: 470px; margin-top: 5px; }
.account-list-heading { justify-content: space-between; }
.account-list li { display: flex; align-items: center; gap: 13px; padding: 16px 0; border-top: 1px solid var(--line); }
.account-list-avatar { display: grid; place-items: center; flex: 0 0 auto; width: 38px; height: 38px; background: var(--panel-2); color: var(--accent-soft); border-radius: 12px; }
.account-list-copy { display: grid; flex: 1; gap: 4px; min-width: 0; }
.account-list-copy strong { font-size: 13px; font-weight: 500; overflow-wrap: anywhere; }
.account-list-copy span { color: var(--tv-muted); font-size: 12px; overflow-wrap: anywhere; }
.account-invitation { border-color: var(--accent-soft) !important; }
.account-form-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 16px; }
.account-admin-detail { display: block; border-top: 1px solid var(--line); }
.account-admin-detail > summary { display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap; gap: 10px; color: var(--tv-text); }
.account-admin-detail > summary > span:first-child { display: grid; gap: 4px; }
.account-admin-detail > summary > span:first-child::before { content: '+'; float: left; color: var(--accent-soft); position: absolute; margin-left: -17px; }
.account-admin-detail[open] > summary > span:first-child::before { content: '−'; }
.account-admin-detail > summary { padding-left: 17px; }
.account-admin-detail > summary::-webkit-details-marker { display: none; }
.account-admin-detail strong { font-size: 14px; font-weight: 500; }
.account-history { display: grid; gap: 12px; max-height: 440px; overflow: auto; }
.account-history article { padding: 12px; border-radius: 8px; background: var(--panel-2); }
.account-history strong { color: var(--accent-soft); font-size: 12px; }
.account-history p { white-space: pre-wrap; margin-top: 5px; }
@media (max-width: 1150px) { .account-card-grid { grid-template-columns: minmax(0, 1fr); } .account-session-card { align-items: flex-start; flex-direction: column; } }
@media (max-width: 700px) { .account-profile { flex-wrap: wrap; padding: 18px !important; } .account-profile > button { margin-left: 84px; } .account-proof, .account-form-grid { grid-template-columns: minmax(0, 1fr); } .account-management-heading { align-items: flex-start; flex-direction: column; } .account-list li { flex-wrap: wrap; } .account-list-copy { flex-basis: calc(100% - 60px); } .account-list .account-status { margin-left: 51px; } }
</style>
