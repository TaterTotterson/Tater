import {
  computed, inject, onActivated, onBeforeUnmount, onDeactivated, onMounted,
  provide, reactive, ref, watch, type ComputedRef, type InjectionKey, type Ref,
} from "vue";
import { getJson } from "./api";

type Row = Record<string, any>;
type ShopKind = "cores" | "portals" | "verbas" | "integrations";
const updateKey: InjectionKey<{
  enabled: ComputedRef<boolean>;
  summary: ComputedRef<Row>;
  record: (group: Row, timestamp?: number) => void;
}> = Symbol("shopUpdates");

// KeepAlive preserves forms between visits. Only the visible view needs a timer.
function useVisibleCheck(
  enabled: () => boolean,
  interval: number,
  run: (signal: AbortSignal) => Promise<void>,
  initial: boolean,
) {
  let active = false;
  let timer = 0;
  let request: AbortController | undefined;
  const ready = () => active && enabled() && !document.hidden && navigator.onLine !== false;
  function stop() {
    window.clearTimeout(timer);
    request?.abort();
    request = undefined;
  }
  function schedule(delay: number) {
    window.clearTimeout(timer);
    if (ready() && !request) timer = window.setTimeout(check, delay);
  }
  async function check() {
    if (!ready() || request) return;
    const current = new AbortController();
    request = current;
    const timeout = window.setTimeout(() => current.abort(), 45_000);
    let next = interval;
    try {
      await run(current.signal);
    } catch {
      // A transient failure must not replace the last usable catalog.
      next = Math.min(interval, 60_000);
    } finally {
      window.clearTimeout(timeout);
      if (request === current) {
        request = undefined;
        schedule(next);
      }
    }
  }
  function resume() {
    if (ready()) schedule(180); // Coalesce focus, visibility and navigation events.
    else stop();
  }
  function pause() { active = false; stop(); }
  const events = ["focus", "online", "offline", "pageshow"];
  onMounted(() => {
    active = true;
    document.addEventListener("visibilitychange", resume);
    events.forEach(event => window.addEventListener(event, resume));
    schedule(initial ? 180 : interval);
  });
  onActivated(() => { if (!active) { active = true; resume(); } });
  onDeactivated(pause);
  onBeforeUnmount(() => {
    pause();
    document.removeEventListener("visibilitychange", resume);
    events.forEach(event => window.removeEventListener(event, resume));
  });
  watch(enabled, resume, { flush: "sync" });
  return { resume, stop, schedule };
}

export function provideUpdateSummary(
  enabled: ComputedRef<boolean>,
  endpoint: string | undefined,
  dashboard: () => Row | undefined,
) {
  const groups = reactive<Record<string, Row>>({});
  function record(group: Row, timestamp = 0) {
    if (!enabled.value || !group?.kind) return;
    const previous = groups[group.kind];
    const checked = Number(group.checked_at || timestamp);
    if (previous && checked <= previous.checked_at) return;
    const incomplete = group.error || group.errors?.length;
    const result = previous && incomplete && !group.count ? previous : group;
    groups[group.kind] = {
      ...result, checked_at: checked,
      error: incomplete ? "Some update sources are unavailable." : "",
    };
  }
  function accept(payload?: Row) {
    for (const group of payload?.updates?.groups || []) record(group, payload?.generated_at);
  }
  const summary = computed(() => {
    const rows = ["firmware", "cores", "integrations", "portals", "verbas"].map(key => groups[key]).filter(Boolean);
    const total = rows.reduce((sum, row) => sum + Number(row.count || 0), 0);
    const text = rows.filter(row => row.count).map(row => row.count + " " + row.label).join(", ");
    const fallback = rows.some(row => row.error) ? "Some update sources are unavailable." : "No updates currently available.";
    return { groups: rows, total, summary: text || fallback };
  });
  provide(updateKey, { enabled, summary, record });
  watch(dashboard, accept, { immediate: true });
  const checks = useVisibleCheck(() => enabled.value && !!endpoint, 60_000, async signal => {
    const payload = await getJson<Row>(endpoint!, { signal, cache: "no-store" });
    if (!signal.aborted) accept(payload);
  }, true);
  return {
    groups,
    reset() {
      checks.stop();
      for (const kind of Object.keys(groups)) delete groups[kind];
      checks.resume();
    },
  };
}

export function useDashboardUpdates(payload: () => Row | undefined) {
  const updates = inject(updateKey, null);
  return computed(() => updates?.summary.value.groups.length ? updates.summary.value : payload()?.updates || {});
}

export function useShopRefresh(
  kind: ShopKind, endpoint: string, shop: ComputedRef<Row>, busy: Ref<string>, section: () => string,
) {
  const updates = inject(updateKey, null);
  const warning = ref("");
  const interval = 5 * 60_000;
  const checks = useVisibleCheck(() => updates?.enabled.value ?? true, interval, async signal => {
    if (busy.value) return;
    const target = shop.value;
    try {
      const next = await getJson<Row>(endpoint, { signal, cache: "no-store" });
      if (signal.aborted || target !== shop.value || busy.value) return;
      if (!Array.isArray(next.installed) || !Array.isArray(next.catalog) || (next.errors?.length && !next.catalog.length)) {
        throw new Error("Incomplete catalog");
      }
      // Leave settings, runtime state, repository drafts and live workspaces untouched.
      for (const field of ["installed", "catalog", "updates_available", "update_group", "errors"]) {
        target[field] = next[field];
      }
      warning.value = "";
    } catch (error) {
      if (!signal.aborted) warning.value = "Couldn’t check for updates. Showing the last results and retrying automatically.";
      throw error;
    }
  }, false);
  watch(() => shop.value.update_group, group => updates?.record(group), { immediate: true });
  watch(() => updates?.summary.value.groups.find((row: Row) => row.kind === kind), group => {
    const current = shop.value.update_group;
    if (group?.checked_at > (current?.checked_at || 0) && !group.error &&
        (group.count !== current?.count || JSON.stringify(group.items) !== JSON.stringify(current?.items))) {
      checks.resume();
    }
  });
  watch(section, tab => { if (["store", "manage", "updates", "installed"].includes(tab)) checks.resume(); });
  watch(busy, value => {
    if (value) checks.stop();
    else checks.schedule(interval);
  }, { flush: "sync" });
  watch(shop, () => { warning.value = ""; });
  return warning;
}
