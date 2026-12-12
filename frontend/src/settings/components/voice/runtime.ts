import { onBeforeUnmount, onMounted } from "vue";
import { postJson } from "../../../shared/api";
import type { JsonRow } from "../../types";

export function useVoiceRuntimeUpdates(
  endpoint: () => string,
  refresh: () => void,
  intervalMs: number,
) {
  let source: EventSource | null = null;
  let queuedRefresh: number | undefined;
  let pollTimer: number | undefined;

  function scheduleRefresh() {
    if (document.visibilityState !== "visible" || queuedRefresh !== undefined) return;
    queuedRefresh = window.setTimeout(() => {
      queuedRefresh = undefined;
      if (document.visibilityState === "visible") refresh();
    }, 150);
  }

  function connect() {
    if (source || document.visibilityState !== "visible" || typeof window.EventSource !== "function") return;
    source = new EventSource(`${endpoint()}/events`);
    source.addEventListener("update", scheduleRefresh);
  }

  function onVisibilityChange() {
    if (document.visibilityState === "visible") {
      connect();
      scheduleRefresh();
    } else {
      source?.close();
      source = null;
    }
  }

  onMounted(() => {
    connect();
    document.addEventListener("visibilitychange", onVisibilityChange);
    // Metrics still refresh periodically, including when the stream is unavailable.
    pollTimer = window.setInterval(scheduleRefresh, intervalMs);
  });
  onBeforeUnmount(() => {
    source?.close();
    window.clearInterval(pollTimer);
    window.clearTimeout(queuedRefresh);
    document.removeEventListener("visibilitychange", onVisibilityChange);
  });
}

export function clone<T>(value: T): T {
  return JSON.parse(JSON.stringify(value ?? {})) as T;
}

export function itemForms(payload: JsonRow, group?: string): JsonRow[] {
  const ui = payload.ui && typeof payload.ui === "object" ? payload.ui as JsonRow : {};
  const forms = Array.isArray(ui.item_forms) ? ui.item_forms as JsonRow[] : [];
  return group ? forms.filter((form) => String(form.group || "") === group) : forms;
}

export function fieldsToValues(fields: JsonRow[] = []): JsonRow {
  const values: JsonRow = {};
  fields.forEach((field) => {
    const key = String(field.key || field.id || "").trim();
    const type = String(field.type || "").trim().toLowerCase();
    if (!key || field.disabled || field.read_only || field.readonly || ["table", "readonly", "section", "led_preview"].includes(type)) return;
    values[key] = field.value ?? field.default ?? (String(field.type || "") === "checkbox" ? false : "");
  });
  return values;
}

export function sectionsToValues(sections: JsonRow[] = []): JsonRow {
  const values: JsonRow = {};
  sections.forEach((section) => Object.assign(values, fieldsToValues(Array.isArray(section.fields) ? section.fields : [])));
  return values;
}

export function formSections(form: JsonRow | null | undefined): JsonRow[] {
  return form && Array.isArray(form.sections) ? form.sections as JsonRow[] : [];
}

export const wakeSoundKeys = ["wake_sound_enabled", "wake_sound", "wake_sound_url"];

export function filterFormSections(form: JsonRow | null | undefined, include: (field: JsonRow) => boolean): JsonRow[] {
  return formSections(form).flatMap(section => {
    const fields = Array.isArray(section.fields) ? section.fields.filter(include) : [];
    return fields.length ? [{ ...section, fields }] : [];
  });
}

export function formFields(form: JsonRow | null | undefined): JsonRow[] {
  return form && Array.isArray(form.fields) ? form.fields as JsonRow[] : [];
}

export async function voiceAction(endpoint: string, action: string, payload: JsonRow = {}): Promise<JsonRow> {
  return postJson<JsonRow>(endpoint, { action, payload });
}

export function optionValue(option: unknown): string {
  if (option && typeof option === "object") {
    const row = option as JsonRow;
    return String(row.value ?? row.id ?? row.key ?? "");
  }
  return String(option ?? "");
}

export function optionLabel(option: unknown): string {
  if (option && typeof option === "object") {
    const row = option as JsonRow;
    return String(row.label ?? row.name ?? row.value ?? row.id ?? "");
  }
  return String(option ?? "");
}
