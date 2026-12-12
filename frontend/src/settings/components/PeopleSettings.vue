<script setup lang="ts">
import { computed, nextTick, onBeforeUnmount, reactive, ref, watch } from "vue";
import { getJson, postJson } from "../../shared/api";
import FocusedWorkspace from "./FocusedWorkspace.vue";
import PeopleSettingsRow from "./PeopleSettingsRow.vue";
import UiIcon from "../../shared/UiIcon.vue";
import type { JsonRow, PeopleSettingsPayload } from "../types";

interface FaceUpload {
  filename: string;
  content_type: string;
  data_b64: string;
}

const props = withDefaults(defineProps<{
  payload: PeopleSettingsPayload;
  endpoint: string;
  actionEndpoint: string;
  initialTab?: string;
  initialSort?: string;
  initialPersonId?: string;
}>(), {
  initialTab: "people",
  initialSort: "recent",
});

const emit = defineEmits<{
  changed: [payload: PeopleSettingsPayload];
  notify: [message: string, tone?: string];
  tabChange: [tab: string];
  sortChange: [sort: string];
  accounts: [];
  faceSettings: [];
}>();

const data = ref<PeopleSettingsPayload>(props.payload || {});
const activeTab = ref(normalizeTab(props.initialTab));
const sortMode = ref(normalizeSort(props.initialSort));
const loading = ref(false);
const busy = ref("");
const error = ref("");
const notice = ref("");
const createName = ref("");
const creatingPerson = ref(false);
const selectedPersonId = ref("");
const selectedPersonTab = ref<"profile" | "identities" | "faces">("profile");
const selectedIdentityKey = ref("");
const selectedFaceId = ref("");
const selectedObservations = ref<string[]>([]);
const galleryTarget = ref("");
const galleryRows = ref<JsonRow[]>([]);
const galleryTotal = ref(0);
const galleryAllTotal = ref(0);
const galleryHasMore = ref(false);
const galleryLoading = ref(false);
const galleryError = ref("");
const galleryFilter = ref("all");
const galleryStatusCounts = ref<JsonRow>({});
const enrollmentOpen = ref(false);
const enrollmentPersonId = ref("");
const enrollmentUpload = ref<FaceUpload | null>(null);
const enrollmentPreview = ref("");
const cameraActive = ref(false);
const cameraVideo = ref<HTMLVideoElement | null>(null);
let cameraStream: MediaStream | null = null;
let cameraRequestId = 0;
let enrollmentFileRequestId = 0;
let galleryRequestId = 0;
const galleryPageSize = 48;

const personDraft = reactive({ display_name: "", is_admin: false, instructions: "" });
const faceDrafts = reactive<Record<string, { person_id: string; name: string; merge_target: string }>>({});
const identitySelections = reactive<Record<string, string>>({});

const people = computed<JsonRow[]>(() => Array.isArray(data.value.people) ? data.value.people : []);
const identities = computed<JsonRow[]>(() => Array.isArray(data.value.identities) ? data.value.identities : []);
const faces = computed<JsonRow[]>(() => Array.isArray(data.value.faces) ? data.value.faces : []);
const summaryMetrics = computed<JsonRow[]>(() => Array.isArray(data.value.summary_metrics) ? data.value.summary_metrics : []);
const faceStatus = computed<JsonRow>(() => data.value.face_id && typeof data.value.face_id === "object" ? data.value.face_id : {});
const selectedPerson = computed(() => people.value.find((person) => String(person.id || "") === selectedPersonId.value) || null);
const selectedFace = computed(() => faces.value.find((face) => String(face.id || "") === selectedFaceId.value) || null);
const selectedIdentity = computed(() => identities.value.find((identity) => identityKey(identity) === selectedIdentityKey.value) || null);
const personFaces = computed(() => faces.value.filter((face) => String(face.person_id || "") === selectedPersonId.value));
const focusedOpen = computed(() => Boolean(selectedPerson.value || selectedFace.value || selectedIdentity.value || enrollmentOpen.value || creatingPerson.value));
const focusedTitle = computed(() => {
  if (selectedFace.value) return String(selectedFace.value.name || "Unknown face");
  if (enrollmentOpen.value) return "Add a face";
  if (creatingPerson.value) return "Add a person";
  if (selectedIdentity.value) return String(selectedIdentity.value.label || selectedIdentity.value.external_id);
  return String(selectedPerson.value?.display_name || "");
});
const focusedDescription = computed(() => {
  if (selectedFace.value) return `${Number(selectedFace.value.capture_count || 0)} saved captures`;
  if (enrollmentOpen.value) return "Choose a person and provide a clear, front-facing photo.";
  if (selectedIdentity.value) return platformLabel(selectedIdentity.value.platform);
  return selectedPerson.value ? selectedPerson.value.is_admin ? "Administrator" : "Member" : "";
});
const focusedBackLabel = computed(() => selectedFace.value && selectedPerson.value
  ? `Back to ${selectedPerson.value.display_name}`
  : activeTab.value === "faces" ? "Back to Faces" : activeTab.value === "identities" ? "Back to Linked identities" : "Back to People");
const sortedPeople = computed(() => [...people.value].sort((left, right) => {
  const nameOrder = String(left.display_name || "").localeCompare(String(right.display_name || ""), undefined, { sensitivity: "base" });
  const leftFace = faceContext(left);
  const rightFace = faceContext(right);
  const seenOrder = timeRank(rightFace.last_seen) - timeRank(leftFace.last_seen);
  const faceOrder = Number(Boolean(rightFace.linked)) - Number(Boolean(leftFace.linked));
  if (sortMode.value === "name") return nameOrder;
  if (sortMode.value === "face") return faceOrder || seenOrder || nameOrder;
  return seenOrder || nameOrder;
}));

function normalizeTab(value: unknown): "people" | "faces" | "identities" {
  const token = String(value || "").trim();
  return token === "faces" || token === "identities" ? token : "people";
}

function normalizeSort(value: unknown): "recent" | "name" | "face" {
  const token = String(value || "").trim();
  return token === "name" || token === "face" ? token : "recent";
}

function setTab(value: unknown) {
  activeTab.value = normalizeTab(value);
  emit("tabChange", activeTab.value);
}

function setSort() {
  sortMode.value = normalizeSort(sortMode.value);
  emit("sortChange", sortMode.value);
}

function identityKey(identity: JsonRow): string {
  return `${String(identity.platform || "unknown")}:${String(identity.external_id || "")}`;
}

function faceContext(person: JsonRow): JsonRow {
  return person.face_id && typeof person.face_id === "object" ? person.face_id : {};
}

function aliases(person: JsonRow | null): JsonRow[] {
  return person && Array.isArray(person.aliases) ? person.aliases : [];
}

function initial(value: unknown, fallback = "P"): string {
  return String(value || "").trim().charAt(0).toUpperCase() || fallback;
}

function personSummary(person: JsonRow): string {
  const count = aliases(person).length;
  const face = faceContext(person);
  const profiles = Number(face.identity_count || 0);
  return `${count} linked ${count === 1 ? "identity" : "identities"} · ${profiles} face ${profiles === 1 ? "profile" : "profiles"}`;
}

function platformLabel(value: unknown): string {
  const token = String(value || "").trim();
  const labels: Record<string, string> = {
    webui: "WebUI",
    tater_open_webui: "Tater Open WebUI",
    little_spud: "Little Spud",
    homekit: "HomeKit",
    macos: "macOS",
    xbmc: "Kodi",
  };
  return labels[token] || token.replaceAll("_", " ").replace(/\b\w/g, (letter) => letter.toUpperCase()) || "Identity";
}

function timeRank(value: unknown): number {
  if (typeof value === "number") return Number.isFinite(value) ? value * (value < 1e12 ? 1000 : 1) : 0;
  const numeric = Number(value);
  if (String(value || "").trim() && Number.isFinite(numeric)) return numeric * (numeric < 1e12 ? 1000 : 1);
  const parsed = Date.parse(String(value || ""));
  return Number.isFinite(parsed) ? parsed : 0;
}

function timeLabel(value: unknown): string {
  const timestamp = timeRank(value);
  if (!timestamp) return "Not seen yet";
  const date = new Date(timestamp);
  const now = new Date();
  const dayOffset = Math.round((new Date(now.getFullYear(), now.getMonth(), now.getDate()).getTime() - new Date(date.getFullYear(), date.getMonth(), date.getDate()).getTime()) / 86400000);
  const time = date.toLocaleTimeString([], { hour: "numeric", minute: "2-digit" });
  if (dayOffset === 0) return `Today at ${time}`;
  if (dayOffset === 1) return `Yesterday at ${time}`;
  return date.toLocaleString([], { month: "short", day: "numeric", year: date.getFullYear() === now.getFullYear() ? undefined : "numeric", hour: "numeric", minute: "2-digit" });
}

function syncDrafts() {
  const faceIds = new Set<string>();
  faces.value.forEach((face) => {
    const id = String(face.id || "");
    if (!id) return;
    faceIds.add(id);
    faceDrafts[id] = {
      person_id: String(face.person_id || ""),
      name: String(face.local_name || ""),
      merge_target: "",
    };
  });
  Object.keys(faceDrafts).forEach((id) => { if (!faceIds.has(id)) delete faceDrafts[id]; });

  const identityIds = new Set<string>();
  identities.value.forEach((identity) => {
    const key = identityKey(identity);
    identityIds.add(key);
    identitySelections[key] = String(identity.person_id || "");
  });
  Object.keys(identitySelections).forEach((key) => { if (!identityIds.has(key)) delete identitySelections[key]; });

  if (selectedPersonId.value && !people.value.some((person) => String(person.id || "") === selectedPersonId.value)) closePerson();
  if (selectedFaceId.value && !faces.value.some((face) => String(face.id || "") === selectedFaceId.value)) closeGallery();
}

function faceDraft(face: JsonRow) {
  const id = String(face.id || "");
  if (!faceDrafts[id]) {
    faceDrafts[id] = { person_id: String(face.person_id || ""), name: String(face.local_name || ""), merge_target: "" };
  }
  return faceDrafts[id];
}

function applyPayload(next: PeopleSettingsPayload) {
  data.value = next || {};
  syncDrafts();
  emit("changed", data.value);
}

async function refresh() {
  loading.value = true;
  error.value = "";
  try {
    applyPayload(await getJson<PeopleSettingsPayload>(props.endpoint));
  } catch (refreshError) {
    error.value = refreshError instanceof Error ? refreshError.message : "People could not be loaded.";
  } finally {
    loading.value = false;
  }
}

async function runAction(action: string, payload: JsonRow, fallback: string): Promise<boolean> {
  if (busy.value) return false;
  busy.value = action;
  error.value = "";
  notice.value = "";
  try {
    const result = await postJson<JsonRow>(props.actionEndpoint, { action, payload });
    if (result.people && typeof result.people === "object") applyPayload(result.people as PeopleSettingsPayload);
    notice.value = String(result.message || fallback).trim() || fallback;
    emit("notify", notice.value, "success");
    return true;
  } catch (actionError) {
    error.value = actionError instanceof Error ? actionError.message : "People action failed.";
    emit("notify", error.value, "error");
    return false;
  } finally {
    busy.value = "";
  }
}

async function createPerson() {
  const name = createName.value.trim();
  if (!name) {
    error.value = "Enter a display name.";
    return;
  }
  if (await runAction("people_create", { values: { display_name: name } }, "Person created.")) {
    createName.value = "";
    creatingPerson.value = false;
  }
}

function openPerson(person: JsonRow) {
  selectedPersonId.value = String(person.id || "");
  selectedPersonTab.value = "profile";
  updatePersonDraft(person);
}

function updatePersonDraft(person: JsonRow) {
  Object.assign(personDraft, {
    display_name: String(person.display_name || "Person"),
    is_admin: Boolean(person.is_admin),
    instructions: String(person.instructions || ""),
  });
}

function closePerson() {
  selectedPersonId.value = "";
}

async function savePerson() {
  if (!selectedPersonId.value) return;
  const saved = await runAction("people_save", {
    person_id: selectedPersonId.value,
    values: { ...personDraft },
  }, "Person saved.");
  if (saved && selectedPerson.value) updatePersonDraft(selectedPerson.value);
}

async function deletePerson() {
  const person = selectedPerson.value;
  if (!person || !window.confirm(`Delete ${String(person.display_name || "this person")}? Identity links will be removed.`)) return;
  if (await runAction("people_delete", { person_id: String(person.id || "") }, "Person deleted.")) closePerson();
}

async function detachAlias(alias: JsonRow, personId = selectedPersonId.value) {
  if (!personId) return;
  await runAction("people_alias_detach", {
    person_id: personId,
    platform: String(alias.platform || ""),
    external_id: String(alias.external_id || ""),
  }, "Identity unlinked.");
}

async function linkIdentity(identity: JsonRow) {
  const personId = identitySelections[identityKey(identity)] || "";
  if (!personId) {
    error.value = "Choose a person for this identity.";
    return;
  }
  await runAction("people_alias_attach", {
    person_id: personId,
    platform: String(identity.platform || ""),
    external_id: String(identity.external_id || ""),
    label: String(identity.label || ""),
    kind: String(identity.kind || "user"),
  }, "Identity linked.");
}

async function forgetIdentity(identity: JsonRow) {
  const label = String(identity.label || identity.external_id || "this identity");
  if (!window.confirm(`Forget ${platformLabel(identity.platform)}: ${label}? Matching discovered chat and memory will be removed.`)) return;
  await runAction("people_identity_forget", {
    platform: String(identity.platform || ""),
    external_id: String(identity.external_id || ""),
  }, "Identity forgotten.");
}

async function saveFace(face: JsonRow, draft: { person_id: string; name: string }) {
  await runAction("people_face_save", {
    identity_id: String(face.id || ""),
    values: { person_id: draft.person_id, name: draft.name },
  }, "Face identity saved.");
}

async function mergeFace(face: JsonRow, draft: { merge_target: string }) {
  if (!draft.merge_target || !window.confirm("Merge this entire face profile into the selected profile?")) return;
  await runAction("people_face_merge", {
    identity_id: String(face.id || ""),
    values: { target_identity_id: draft.merge_target },
  }, "Face profiles merged.");
}

async function deleteFace(face: JsonRow) {
  if (!window.confirm("Remove this Face ID profile and all of its saved captures?")) return;
  await runAction("people_face_delete", { identity_id: String(face.id || "") }, "Face identity removed.");
}

async function loadGallery(reset = false) {
  const identityId = selectedFaceId.value;
  if (!identityId || (galleryLoading.value && !reset)) return;
  const requestId = ++galleryRequestId;
  if (reset) {
    galleryRows.value = [];
    galleryTotal.value = 0;
    galleryAllTotal.value = 0;
    galleryHasMore.value = false;
    selectedObservations.value = [];
  }
  galleryLoading.value = true;
  galleryError.value = "";
  try {
    const offset = reset ? 0 : galleryRows.value.length;
    const query = new URLSearchParams({
      offset: String(offset),
      limit: String(galleryPageSize),
      status: galleryFilter.value,
    });
    const result = await getJson<JsonRow>(`${props.endpoint}/faces/${encodeURIComponent(identityId)}/observations?${query.toString()}`);
    if (requestId !== galleryRequestId || identityId !== selectedFaceId.value) return;
    const incoming = Array.isArray(result.observations) ? result.observations as JsonRow[] : [];
    galleryRows.value = reset ? incoming : [...galleryRows.value, ...incoming];
    galleryTotal.value = Number(result.total || 0);
    galleryAllTotal.value = Number(result.all_total || 0);
    galleryHasMore.value = Boolean(result.has_more);
    galleryStatusCounts.value = result.status_counts && typeof result.status_counts === "object" ? result.status_counts as JsonRow : {};
  } catch (loadError) {
    if (requestId === galleryRequestId) {
      galleryError.value = loadError instanceof Error ? loadError.message : "Saved face images could not be loaded.";
    }
  } finally {
    if (requestId === galleryRequestId) galleryLoading.value = false;
  }
}

function openGallery(face: JsonRow) {
  selectedFaceId.value = String(face.id || "");
  selectedObservations.value = [];
  galleryTarget.value = "";
  galleryFilter.value = "all";
  void loadGallery(true);
}

function closeGallery() {
  galleryRequestId += 1;
  selectedFaceId.value = "";
  selectedObservations.value = [];
  galleryTarget.value = "";
  galleryRows.value = [];
  galleryLoading.value = false;
  galleryError.value = "";
  galleryStatusCounts.value = {};
}

function changeGalleryFilter() {
  void loadGallery(true);
}

function toggleObservation(id: unknown) {
  const token = String(id || "");
  const next = new Set(selectedObservations.value);
  if (next.has(token)) next.delete(token);
  else next.add(token);
  selectedObservations.value = [...next];
}

async function moveObservations() {
  if (!selectedFace.value || !selectedObservations.value.length || !galleryTarget.value) {
    error.value = "Select at least one image and choose a destination.";
    return;
  }
  const completed = await runAction("people_face_move_images", {
    identity_id: String(selectedFace.value.id || ""),
    values: { target_identity_id: galleryTarget.value, observation_ids: selectedObservations.value },
  }, "Face images moved.");
  if (completed && selectedFaceId.value) await loadGallery(true);
}

async function removeObservations() {
  if (!selectedFace.value || !selectedObservations.value.length) return;
  if (!window.confirm(`Permanently delete ${selectedObservations.value.length} selected face image${selectedObservations.value.length === 1 ? "" : "s"}?`)) return;
  const completed = await runAction("people_face_remove_images", {
    identity_id: String(selectedFace.value.id || ""),
    values: { observation_ids: selectedObservations.value },
  }, "Face images permanently deleted.");
  if (completed && selectedFaceId.value) await loadGallery(true);
}

async function setObservationTrust(trusted: boolean) {
  if (!selectedFace.value || !selectedObservations.value.length) return;
  const completed = await runAction("people_face_trust_images", {
    identity_id: String(selectedFace.value.id || ""),
    values: { observation_ids: selectedObservations.value, trusted },
  }, trusted ? "Face images trusted." : "Face images marked provisional.");
  if (completed && selectedFaceId.value) await loadGallery(true);
}

function referenceStatusLabel(value: unknown): string {
  const status = String(value || "unreviewed");
  if (status === "trusted") return "Trusted";
  if (status === "provisional") return "Provisional";
  return "Unreviewed";
}

function observationSource(observation: JsonRow): string {
  const source = observation.source && typeof observation.source === "object" ? observation.source as JsonRow : {};
  const kind = String(source.kind || "camera capture").replaceAll("_", " ");
  return kind.replace(/\b\w/g, (letter) => letter.toUpperCase());
}

function openEnrollment() {
  enrollmentOpen.value = true;
  enrollmentPersonId.value = "";
  enrollmentUpload.value = null;
  enrollmentPreview.value = "";
  error.value = "";
}

function stopCamera() {
  cameraRequestId += 1;
  cameraStream?.getTracks().forEach((track) => track.stop());
  cameraStream = null;
  cameraActive.value = false;
  if (cameraVideo.value) cameraVideo.value.srcObject = null;
}

function closeEnrollment() {
  stopCamera();
  enrollmentFileRequestId += 1;
  enrollmentOpen.value = false;
  enrollmentUpload.value = null;
  enrollmentPreview.value = "";
}

function closeFocused(navigation = false) {
  if (!navigation && busy.value) return;
  if (!navigation && hasUnsavedChanges() && !window.confirm("Discard these unsaved People settings?")) return;
  if (selectedFace.value) {
    if (selectedPerson.value && !navigation) {
      const draft = faceDraft(selectedFace.value);
      draft.person_id = String(selectedFace.value.person_id || "");
      draft.name = String(selectedFace.value.local_name || "");
      draft.merge_target = "";
      closeGallery();
      return;
    }
    closeGallery();
  }
  closeEnrollment();
  closePerson();
  creatingPerson.value = false;
  createName.value = "";
  if (selectedIdentity.value) identitySelections[selectedIdentityKey.value] = String(selectedIdentity.value.person_id || "");
  selectedIdentityKey.value = "";
}

function hasUnsavedChanges() {
  if (creatingPerson.value && createName.value.trim()) return true;
  if (enrollmentOpen.value && enrollmentUpload.value) return true;
  const identity = selectedIdentity.value;
  if (identity && identitySelections[selectedIdentityKey.value] !== String(identity.person_id || "")) return true;
  const face = selectedFace.value;
  if (face) {
    const draft = faceDraft(face);
    if (draft.person_id !== String(face.person_id || "") || draft.name !== String(face.local_name || "")) return true;
  }
  const person = selectedPerson.value;
  return Boolean(person && (personDraft.display_name !== String(person.display_name || "Person") ||
    personDraft.is_admin !== Boolean(person.is_admin) || personDraft.instructions !== String(person.instructions || "")));
}

async function fileToUpload(file: File): Promise<{ preview: string; upload: FaceUpload }> {
  if (file.size > 8 * 1024 * 1024) throw new Error("The face photo must be 8 MB or smaller.");
  const dataUrl = await new Promise<string>((resolve, reject) => {
    const reader = new FileReader();
    reader.onload = () => resolve(String(reader.result || ""));
    reader.onerror = () => reject(new Error("The selected face photo could not be read."));
    reader.readAsDataURL(file);
  });
  const comma = dataUrl.indexOf(",");
  if (comma < 0) throw new Error("The selected face photo could not be read.");
  return {
    preview: dataUrl,
    upload: { filename: file.name || "face-photo.jpg", content_type: file.type || "image/jpeg", data_b64: dataUrl.slice(comma + 1) },
  };
}

async function chooseEnrollmentFile(event: Event) {
  const file = (event.target as HTMLInputElement).files?.[0];
  if (!file) return;
  const requestId = ++enrollmentFileRequestId;
  try {
    const result = await fileToUpload(file);
    if (!enrollmentOpen.value || requestId !== enrollmentFileRequestId) return;
    enrollmentPreview.value = result.preview;
    enrollmentUpload.value = result.upload;
  } catch (fileError) {
    if (requestId === enrollmentFileRequestId) error.value = fileError instanceof Error ? fileError.message : "The face photo could not be read.";
  }
}

async function startCamera() {
  if (!navigator.mediaDevices?.getUserMedia) {
    error.value = "Camera capture requires HTTPS or localhost and a supported browser.";
    return;
  }
  stopCamera();
  const requestId = cameraRequestId;
  try {
    const stream = await navigator.mediaDevices.getUserMedia({ video: { facingMode: "user" }, audio: false });
    if (requestId !== cameraRequestId || !enrollmentOpen.value) {
      stream.getTracks().forEach((track) => track.stop());
      return;
    }
    cameraStream = stream;
    cameraActive.value = true;
    await nextTick();
    if (cameraVideo.value) {
      cameraVideo.value.srcObject = cameraStream;
      await cameraVideo.value.play();
    }
  } catch (cameraError) {
    if (requestId !== cameraRequestId) return;
    error.value = cameraError instanceof Error ? cameraError.message : "Camera access failed.";
    stopCamera();
  }
}

function captureCamera() {
  const video = cameraVideo.value;
  if (!video || !video.videoWidth || !video.videoHeight) {
    error.value = "Wait for the camera preview before taking the photo.";
    return;
  }
  const canvas = document.createElement("canvas");
  canvas.width = video.videoWidth;
  canvas.height = video.videoHeight;
  canvas.getContext("2d")?.drawImage(video, 0, 0);
  const dataUrl = canvas.toDataURL("image/jpeg", 0.9);
  enrollmentFileRequestId += 1;
  enrollmentPreview.value = dataUrl;
  enrollmentUpload.value = { filename: "camera-face.jpg", content_type: "image/jpeg", data_b64: dataUrl.split(",", 2)[1] || "" };
  stopCamera();
}

async function enrollFace() {
  if (!enrollmentPersonId.value) {
    error.value = "Choose a person for this face.";
    return;
  }
  if (!enrollmentUpload.value) {
    error.value = "Choose a face photo or take one with the camera first.";
    return;
  }
  const completed = await runAction("people_face_enroll", {
    values: { person_id: enrollmentPersonId.value, face_image: enrollmentUpload.value },
  }, "Face added to person.");
  if (completed) closeEnrollment();
}

watch(() => props.payload, (payload) => {
  data.value = payload || {};
  syncDrafts();
}, { immediate: true });

let openedPersonId = "";
watch([() => props.initialPersonId, people], ([id, list]) => {
  if (!id || id === openedPersonId) return;
  const person = list.find((row) => String(row.id) === id);
  if (person) {
    openedPersonId = id;
    openPerson(person);
  }
}, { immediate: true });
watch(() => props.initialPersonId, (id) => {
  if (id && !people.value.some((person) => String(person.id) === id)) void refresh();
}, { immediate: true });

defineExpose({ hasUnsavedChanges });
onBeforeUnmount(closeEnrollment);
</script>

<template>
  <section class="tset-resource tpeople tpa-section">
    <div v-if="!focusedOpen && (notice || error)" class="tv-notice" :class="{ error: Boolean(error) }" :role="error ? 'alert' : 'status'">{{ error || notice }}</div>
    <div class="tpa-heading">
      <nav class="workspace-management-tabs" aria-label="People sections">
        <button type="button" :aria-current="activeTab === 'people' ? 'page' : undefined" @click="setTab('people')">Directory</button>
        <button type="button" :aria-current="activeTab === 'faces' ? 'page' : undefined" @click="setTab('faces')">Faces</button>
        <button type="button" :aria-current="activeTab === 'identities' ? 'page' : undefined" @click="setTab('identities')">Linked identities</button>
      </nav>
      <div class="tpa-actions">
        <button class="tv-button" type="button" @click="emit('accounts')">Login accounts</button>
        <button class="tv-button" type="button" :disabled="loading" @click="refresh"><UiIcon name="refresh" />{{ loading ? 'Refreshing…' : 'Refresh' }}</button>
      </div>
    </div>

    <template v-if="activeTab === 'people'">
      <header class="tpa-heading">
        <div><h2>People Tater knows</h2><p>Manage names, response instructions, and linked identities.</p></div>
        <div class="tpa-actions">
          <label class="tpa-sort">Sort<select v-model="sortMode" @change="setSort"><option value="recent">Recently seen</option><option value="name">Name</option><option value="face">Face ID linked</option></select></label>
          <button class="tv-button primary" type="button" @click="creatingPerson = true"><UiIcon name="plus" />Add person</button>
        </div>
      </header>
      <div v-if="sortedPeople.length" class="tpa-list">
        <PeopleSettingsRow v-for="person in sortedPeople" :key="person.id" :title="person.display_name || 'Person'"
          :initials="initial(person.display_name)" :image="faceContext(person).image_src" :description="personSummary(person)">
          <template #metadata>
            <small v-if="faceContext(person).last_seen">{{ faceContext(person).last_seen_camera ? `Last seen at ${faceContext(person).last_seen_camera} · ` : '' }}{{ timeLabel(faceContext(person).last_seen) }}</small>
          </template>
          <template #actions>
            <span v-if="person.is_admin" class="tpa-status">Administrator</span>
            <button class="tv-button" type="button" :aria-label="`Manage ${person.display_name || 'person'}`" @click="openPerson(person)">Manage person</button>
          </template>
        </PeopleSettingsRow>
      </div>
      <p v-else class="tv-empty">No people yet. Create a person, then link discovered identities.</p>
    </template>

    <template v-else-if="activeTab === 'identities'">
      <header class="tpa-heading"><div><h2>Linked identities</h2><p>Connect a portal account or voice profile to the person who uses it.</p></div></header>
      <div v-if="identities.length" class="tpa-list">
        <PeopleSettingsRow v-for="identity in identities" :key="identityKey(identity)" :title="identity.label || identity.external_id"
          :initials="initial(platformLabel(identity.platform), 'I')" :description="platformLabel(identity.platform)">
          <template #actions>
            <span class="tpa-status" :class="identity.person_id ? 'good' : 'pending'">{{ identity.person_id ? identity.person_name || 'Linked' : 'Unlinked' }}</span>
            <button class="tv-button" type="button" :aria-label="`${identity.person_id ? 'Manage link for' : 'Link'} ${identity.label || identity.external_id}`"
              @click="selectedIdentityKey = identityKey(identity)">{{ identity.person_id ? 'Manage link' : 'Link' }}</button>
          </template>
        </PeopleSettingsRow>
      </div>
      <p v-else class="tv-empty">No portal or voice identities have been discovered yet.</p>
    </template>

    <template v-else>
      <header class="tpa-heading">
        <div><h2>Face gallery</h2><p>Review saved captures and link face profiles to people.</p></div>
        <div class="tpa-actions">
          <span class="tpa-status" :class="faceStatus.loaded ? 'good' : 'pending'">{{ faceStatus.loaded ? 'Model ready' : 'Model not ready' }}</span>
          <button class="tv-button primary" type="button" :disabled="!people.length" @click="openEnrollment"><UiIcon name="plus" />Add a face</button>
        </div>
      </header>
      <div v-if="faces.length" class="tpa-list">
        <PeopleSettingsRow v-for="face in faces" :key="face.id" :title="face.name || `Unknown face · ${String(face.id).slice(-6)}`"
          :image="face.image_src" :initials="initial(face.name, '?')" :description="`${Number(face.capture_count || 0)} captures · ${Number(face.event_count || 0)} events`">
          <template #metadata><small v-if="face.last_seen">{{ timeLabel(face.last_seen) }}</small></template>
          <template #actions>
            <span class="tpa-status" :class="face.review_required ? 'pending' : face.person_id ? 'good' : ''">{{ face.review_required ? 'Review needed' : face.person_id ? `Linked to ${face.person_name}` : 'Unlinked' }}</span>
            <button class="tv-button" type="button" @click="openGallery(face)">{{ Number(face.capture_count || 0) ? 'Open gallery' : 'Manage face' }}</button>
          </template>
        </PeopleSettingsRow>
      </div>
      <p v-else class="tv-empty">{{ faceStatus.enabled ? 'No faces have been added yet.' : 'Face recognition is off.' }}</p>
      <div><button class="tv-button" type="button" @click="emit('faceSettings')">Face recognition settings</button></div>
    </template>

    <details v-if="summaryMetrics.length" class="tpa-box">
      <summary class="tpa-muted">Directory summary</summary>
      <dl class="tpa-facts"><div v-for="metric in summaryMetrics" :key="metric.label"><dt>{{ metric.label }}</dt><dd>{{ Number(metric.value || 0) }}</dd></div></dl>
    </details>

    <FocusedWorkspace :open="focusedOpen" :title="focusedTitle" :description="focusedDescription" :back-label="focusedBackLabel" @close="closeFocused">
      <template v-if="selectedPerson && !selectedFace" #leading>
        <span class="tpa-mark" aria-hidden="true">
          <img v-if="faceContext(selectedPerson).image_src" :src="faceContext(selectedPerson).image_src" alt="" />
          <span v-else>{{ initial(selectedPerson.display_name) }}</span>
        </span>
      </template>
      <div class="tpa-section tpeople">
        <div v-if="notice || error" class="tv-notice" :class="{ error: Boolean(error) }" :role="error ? 'alert' : 'status'">{{ error || notice }}</div>

        <section v-if="creatingPerson" class="tpa-box tpa-form tpa-detail">
          <h2>Person details</h2>
          <form class="tpa-form" @submit.prevent="createPerson">
            <label>Display name<input v-model="createName" type="text" required /></label>
            <div class="tpa-actions tpa-detail-actions"><button class="tv-button primary" type="submit" :disabled="Boolean(busy)">Create person</button></div>
          </form>
        </section>

        <section v-else-if="selectedIdentity" class="tpa-box tpa-form tpa-detail">
          <h2>Identity link</h2>
          <dl class="tpa-facts">
            <div><dt>Platform</dt><dd>{{ platformLabel(selectedIdentity.platform) }}</dd></div>
            <div><dt>Identity ID</dt><dd>{{ selectedIdentity.external_id }}</dd></div>
            <div><dt>Type</dt><dd>{{ String(selectedIdentity.kind || 'user').replaceAll('_', ' ') }}</dd></div>
            <div v-if="selectedIdentity.source"><dt>Source</dt><dd>{{ selectedIdentity.source }}</dd></div>
            <div v-if="Number(selectedIdentity.fact_count || 0)"><dt>Stored facts</dt><dd>{{ selectedIdentity.fact_count }}</dd></div>
          </dl>
          <form class="tpa-form" @submit.prevent="linkIdentity(selectedIdentity)">
            <label>Person<select v-model="identitySelections[identityKey(selectedIdentity)]" required><option value="">Choose person…</option><option v-for="person in people" :key="person.id" :value="person.id">{{ person.display_name }}</option></select></label>
            <div class="tpa-actions tpa-detail-actions">
              <button class="tv-button primary" type="submit" :disabled="Boolean(busy) || !identitySelections[identityKey(selectedIdentity)]">{{ selectedIdentity.person_id ? 'Update link' : 'Link identity' }}</button>
              <button v-if="selectedIdentity.person_id" class="tv-button" type="button" :disabled="Boolean(busy)" @click="detachAlias(selectedIdentity, String(selectedIdentity.person_id))">Unlink</button>
              <button v-if="selectedIdentity.forgettable && !selectedIdentity.person_id" class="tv-button danger" type="button" :disabled="Boolean(busy)" @click="forgetIdentity(selectedIdentity)">Forget identity</button>
            </div>
          </form>
        </section>

        <template v-else-if="selectedFace">
          <section class="tpa-box tpa-form tpa-detail">
            <h2>Face profile</h2>
            <form class="tpa-form" @submit.prevent="saveFace(selectedFace, faceDraft(selectedFace))">
              <div class="tv-form-grid">
                <label>Person<select v-model="faceDraft(selectedFace).person_id"><option value="">Not linked</option><option v-for="person in people" :key="person.id" :value="person.id">{{ person.display_name }}</option></select></label>
                <label>Face name<input v-model="faceDraft(selectedFace).name" type="text" maxlength="80" placeholder="Used when not linked" /></label>
              </div>
              <div class="tpa-actions tpa-detail-actions">
                <button class="tv-button primary" type="submit" :disabled="Boolean(busy)">Save face profile</button>
                <button class="tv-button danger" type="button" :disabled="Boolean(busy)" @click="deleteFace(selectedFace)">Remove profile</button>
              </div>
            </form>
          </section>

          <section class="tpa-box tpa-form">
            <header class="tpa-heading"><div><h2>Saved captures</h2><p>Showing {{ galleryRows.length }} of {{ galleryTotal }} {{ galleryFilter === 'all' ? 'saved images' : `${galleryFilter} images` }}.</p></div></header>
        <div class="people-face-review-toolbar">
          <div><strong>Choose saved images</strong><span>Trust correct captures so they can improve matching. Move or remove incorrect ones.</span></div>
          <div class="people-face-review-selection-tools"><span class="people-face-selection-count">{{ selectedObservations.length }} selected</span><button class="tv-button" type="button" :disabled="!galleryRows.length || selectedObservations.length === galleryRows.length" @click="selectedObservations = galleryRows.map((row) => String(row.id))">Select shown</button><button class="tv-button" type="button" :disabled="!selectedObservations.length" @click="selectedObservations = []">Clear</button></div>
        </div>
        <div class="people-face-gallery-filters">
          <label>Status<select v-model="galleryFilter" @change="changeGalleryFilter"><option value="all">All ({{ galleryAllTotal }})</option><option value="trusted">Trusted ({{ Number(galleryStatusCounts.trusted || 0) }})</option><option value="provisional">Provisional ({{ Number(galleryStatusCounts.provisional || 0) }})</option><option value="unreviewed">Unreviewed ({{ Number(galleryStatusCounts.unreviewed || 0) }})</option></select></label>
          <span>Only trusted images are used to recognize a linked person.</span>
        </div>
        <div v-if="galleryError" class="tv-notice error">{{ galleryError }}</div>
        <div v-if="galleryRows.length" class="people-face-gallery">
          <button v-for="observation in galleryRows" :key="observation.id" class="people-face-capture" :class="{ 'is-selected': selectedObservations.includes(String(observation.id)) }" type="button" :aria-pressed="selectedObservations.includes(String(observation.id))" @click="toggleObservation(observation.id)">
            <img :src="observation.image_src" :alt="`Face captured ${timeLabel(observation.seen_at)}`" loading="lazy" />
            <span class="people-face-capture-meta"><span class="people-face-capture-time">{{ timeLabel(observation.seen_at) }}</span><span class="people-face-reference-status" :class="String(observation.reference_status || 'unreviewed')">{{ referenceStatusLabel(observation.reference_status) }}</span></span>
            <small class="people-face-capture-source">{{ observationSource(observation) }}</small>
            <span class="people-face-selection-mark">✓</span>
          </button>
        </div>
        <p v-else-if="!galleryLoading && !galleryError" class="people-empty-inline">No {{ galleryFilter === "all" ? "saved" : galleryFilter }} face images.</p>
        <button v-if="galleryHasMore" class="tv-button people-face-load-more" type="button" :disabled="galleryLoading" @click="loadGallery(false)">{{ galleryLoading ? "Loading…" : `Load more (${galleryRows.length} of ${galleryTotal})` }}</button>
        <div v-else-if="galleryLoading" class="people-face-gallery-loading">Loading saved images…</div>
        <div class="people-face-review-actions">
          <div class="people-face-trust-actions"><button class="tv-button primary" type="button" :disabled="Boolean(busy) || !selectedObservations.length" @click="setObservationTrust(true)">Trust selected</button><button class="tv-button" type="button" :disabled="Boolean(busy) || !selectedObservations.length" @click="setObservationTrust(false)">Mark provisional</button></div>
          <label class="people-face-destination">Move selected images to<select v-model="galleryTarget"><option value="">Choose face profile…</option><option v-for="face in faces.filter((candidate) => candidate.id !== selectedFace?.id)" :key="face.id" :value="face.id">{{ face.name || `Unknown face · ${String(face.id).slice(-6)}` }}</option><option value="__new_unknown__">New unknown face</option></select></label>
          <button class="tv-button" type="button" :disabled="Boolean(busy) || !selectedObservations.length || !galleryTarget" @click="moveObservations">Move selected</button><button class="tv-button danger" type="button" :disabled="Boolean(busy) || !selectedObservations.length" @click="removeObservations">Permanently delete</button>
        </div>
          </section>

          <section v-if="faces.some(candidate => candidate.id !== selectedFace?.id)" class="tpa-box tpa-form tpa-detail">
            <h2>Merge duplicate profiles</h2>
            <form class="tpa-form" @submit.prevent="mergeFace(selectedFace, faceDraft(selectedFace))">
              <label>Merge into<select v-model="faceDraft(selectedFace).merge_target" required><option value="">Choose face profile…</option><option v-for="candidate in faces.filter(candidate => candidate.id !== selectedFace?.id)" :key="candidate.id" :value="candidate.id">{{ candidate.name || `Unknown face · ${String(candidate.id).slice(-6)}` }}</option></select></label>
              <div class="tpa-actions tpa-detail-actions"><button class="tv-button" type="submit" :disabled="Boolean(busy) || !faceDraft(selectedFace).merge_target">Merge profiles</button></div>
            </form>
          </section>
        </template>

        <section v-else-if="enrollmentOpen" class="tpa-box tpa-form tpa-detail">
          <h2>Face enrollment</h2>
          <label>Person<select v-model="enrollmentPersonId"><option value="">Choose a person</option><option v-for="person in people" :key="person.id" :value="person.id">{{ person.display_name }}</option></select></label>
          <label>Face photo<input type="file" accept="image/jpeg,image/png,image/webp" capture="user" @change="chooseEnrollmentFile" /></label>
          <div class="tpa-actions">
            <button v-if="!cameraActive" class="tv-button" type="button" @click="startCamera">Use camera</button>
            <button v-if="cameraActive" class="tv-button primary" type="button" @click="captureCamera">Take photo</button>
            <button v-if="cameraActive" class="tv-button" type="button" @click="stopCamera">Stop camera</button>
          </div>
          <video v-show="cameraActive" ref="cameraVideo" class="tpeople-camera" muted playsinline />
          <img v-if="enrollmentPreview" class="tpeople-enrollment-preview" :src="enrollmentPreview" alt="Face enrollment preview" />
          <p class="tpa-muted">{{ faceStatus.loaded ? 'The photo will be checked before it is saved.' : 'Enable or load Face ID in Face recognition before adding a face.' }}</p>
          <div class="tpa-actions tpa-detail-actions">
            <button class="tv-button primary" type="button" :disabled="Boolean(busy) || !enrollmentPersonId || !enrollmentUpload" @click="enrollFace">{{ busy === 'people_face_enroll' ? 'Adding…' : 'Add face to person' }}</button>
            <button v-if="!faceStatus.loaded" class="tv-button" type="button" @click="emit('faceSettings')">Face recognition settings</button>
          </div>
        </section>

        <template v-else-if="selectedPerson">
          <nav class="workspace-management-tabs" aria-label="Person settings">
            <button type="button" :aria-current="selectedPersonTab === 'profile' ? 'page' : undefined" @click="selectedPersonTab = 'profile'">Profile</button>
            <button type="button" :aria-current="selectedPersonTab === 'identities' ? 'page' : undefined" @click="selectedPersonTab = 'identities'">Identities</button>
            <button type="button" :aria-current="selectedPersonTab === 'faces' ? 'page' : undefined" @click="selectedPersonTab = 'faces'">Faces</button>
          </nav>
          <section v-if="selectedPersonTab === 'profile'" class="tpa-box tpa-form tpa-detail">
            <h2>Person settings</h2>
            <form class="tpa-form" @submit.prevent="savePerson">
              <label>Display name<input v-model="personDraft.display_name" type="text" required /></label>
              <label class="tv-toggle people-admin-toggle"><input v-model="personDraft.is_admin" class="tv-checkbox" type="checkbox" /><span><strong>Administrator access</strong><small>Allow administrator tools from linked identities.</small></span></label>
              <label>Response instructions<textarea v-model="personDraft.instructions" rows="4" /><small class="tpa-muted">Used when Tater recognizes this person.</small></label>
              <div class="tpa-actions tpa-detail-actions">
                <button class="tv-button primary" type="submit" :disabled="Boolean(busy)">Save person</button>
                <button class="tv-button danger" type="button" :disabled="Boolean(busy)" @click="deletePerson">Remove person</button>
              </div>
            </form>
            <dl class="tpa-facts">
              <div><dt>Last seen</dt><dd>{{ timeLabel(faceContext(selectedPerson).last_seen) }}</dd></div>
              <div v-if="faceContext(selectedPerson).last_seen_camera"><dt>Camera</dt><dd>{{ faceContext(selectedPerson).last_seen_camera }}</dd></div>
              <div><dt>Face profiles</dt><dd>{{ Number(faceContext(selectedPerson).identity_count || 0) }}</dd></div>
              <div><dt>Saved captures</dt><dd>{{ Number(faceContext(selectedPerson).capture_count || 0) }}</dd></div>
            </dl>
          </section>
          <template v-else-if="selectedPersonTab === 'identities'">
            <section v-if="aliases(selectedPerson).length" class="tpa-list" aria-label="Linked identities">
              <PeopleSettingsRow v-for="alias in aliases(selectedPerson)" :key="identityKey(alias)" :title="alias.label || alias.external_id"
                :initials="initial(platformLabel(alias.platform), 'I')" :description="`${platformLabel(alias.platform)} · ${String(alias.kind || 'user').replaceAll('_', ' ')}`">
                <template #metadata><small>{{ alias.external_id }}</small></template>
                <template #actions><button class="tv-button" type="button" :disabled="Boolean(busy)" @click="detachAlias(alias)">Unlink</button></template>
              </PeopleSettingsRow>
            </section>
            <p v-else class="tv-empty">No identities linked yet.</p>
          </template>
          <template v-else>
            <section v-if="personFaces.length" class="tpa-list" aria-label="Linked faces">
              <PeopleSettingsRow v-for="face in personFaces" :key="face.id" :title="face.name || 'Linked face'"
                :image="face.image_src" :initials="initial(face.name, '?')" :description="`${Number(face.capture_count || 0)} captures`">
                <template #actions><button class="tv-button" type="button" @click="openGallery(face)">Open gallery</button></template>
              </PeopleSettingsRow>
            </section>
            <p v-else class="tv-empty">This person has no linked face profiles yet.</p>
          </template>
        </template>
      </div>
    </FocusedWorkspace>
  </section>
</template>
