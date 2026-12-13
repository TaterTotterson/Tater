<script setup lang="ts">
import { computed, inject, nextTick, ref, watch } from "vue";
import type { JsonRow } from "../types";
import CoreManagerItem from "./CoreManagerItem.vue";
import CoreWorkspaceOverview from './CoreWorkspaceOverview.vue';
import UiIcon from '../../shared/UiIcon.vue';
import {collectionLayouts,overviewLayouts,previewFacts} from '../presentation';
import {workspaceKey} from '../drafts';
import {itemSummary,itemImage} from '../workspace';
import "../detail-layouts.css";

type ActionRunner = (action: string, payload: JsonRow, busyKey?: string, successText?: string) => Promise<JsonRow | null>;

const props = defineProps<{
  items: JsonRow[];
  ui: JsonRow;
  options?: JsonRow;
  run: ActionRunner;
  busy: (key: string) => boolean;
}>();

const metadata=inject(workspaceKey,ref<JsonRow>({}));
const presentation=computed(()=>String(props.options?.presentation||'stack'));
const isList=computed(()=>Boolean(props.options?.selector)||presentation.value==='list'||collectionLayouts.has(presentation.value));
const screen=computed(()=>props.options?.screen||{});
const isOverview=computed(()=>overviewLayouts.has(presentation.value));
const isTimeline=computed(()=>['events','timeline'].includes(presentation.value));
const isPicks=computed(()=>presentation.value==='picks');
const editorExpanded=ref(false);
const creating = ref(false);
const addButton = ref<HTMLButtonElement>();
const inspector = ref<HTMLElement>();
const search=ref('');
const page = ref(1);
const selectedItem = ref("");
const selectedIds = ref<string[]>([]);
const rows = computed(() => Array.isArray(props.items) ? props.items : []);
const pageSize = computed(() => Math.max(0, Math.floor(Number(props.options?.page_size || 0))));
const pageCount = computed(() => pageSize.value > 0 ? Math.max(1, Math.ceil(rows.value.length / pageSize.value)) : 1);
const serverPagination = computed<JsonRow | null>(() => props.options?.server_pagination && typeof props.options.server_pagination === "object" && props.options.server_pagination.enabled ? props.options.server_pagination : null);
const currentPage = computed(() => serverPagination.value ? Math.max(1, Number(serverPagination.value.page || 1)) : page.value);
const currentPageCount = computed(() => serverPagination.value ? Math.max(1, Number(serverPagination.value.page_count || 1)) : pageCount.value);
const pagedRows=computed(()=>{if(serverPagination.value||pageSize.value<=0)return rows.value;return rows.value.slice((page.value-1)*pageSize.value,page.value*pageSize.value);});
const listRows=computed(()=>pagedRows.value.filter(item=>`${item.title||item.id} ${itemSummary(item)}`.toLowerCase().includes(search.value.toLowerCase())));
const visibleRows=computed(()=>isList.value?listRows.value.filter(item=>itemId(item)===(selectedItem.value||itemId(listRows.value[0]))).slice(0,1):pagedRows.value);
const selectableIds = computed(() => rows.value.filter((item) => item.selectable).map(itemId).filter(Boolean));
const allSelected = computed(() => Boolean(selectableIds.value.length) && selectableIds.value.every((id) => selectedIds.value.includes(id)));
const bulkActions = computed<JsonRow[]>(() => Array.isArray(props.options?.bulk_actions) ? props.options!.bulk_actions.filter((entry: JsonRow) => entry.action) : []);

function text(value: unknown): string { return String(value ?? "").trim(); }
function itemId(item: JsonRow | undefined): string { return text(item?.id); }
function rowFacts(item:JsonRow){return previewFacts(item,metadata.value).slice(0,2);}
function chooseItem(item: JsonRow) {
  creating.value = false;
  selectedItem.value = itemId(item);
}
async function addItem() {
  creating.value = true;
  await nextTick();
  inspector.value?.focus();
}
async function closeCreate(result?: JsonRow) {
  creating.value = false;
  const createdId = result?.data?.account_id;
  const index = rows.value.findIndex(item => createdId && item.account_id === createdId);
  if (index >= 0) {
    search.value = "";
    if (pageSize.value) page.value = Math.floor(index / pageSize.value) + 1;
    await nextTick();
    selectedItem.value = itemId(rows.value[index]);
  }
  await nextTick();
  addButton.value?.focus();
}
function setSelected(id: string, selected: boolean) {
  const next = new Set(selectedIds.value);
  if (selected) next.add(id); else next.delete(id);
  selectedIds.value = [...next];
}
function selectAll(selected: boolean) {
  selectedIds.value = selected ? [...selectableIds.value] : [];
}
async function bulkAction(entry: JsonRow) {
  const minimum = Math.max(1, Number(entry.minimum_selected || 1));
  if (selectedIds.value.length < minimum) return;
  const confirmation = text(entry.confirm);
  if (confirmation && !window.confirm(confirmation)) return;
  const result = await props.run(text(entry.action), { ids: [...selectedIds.value], values: { identity_ids: [...selectedIds.value] } }, `bulk:${entry.action}`, text(entry.success_text) || "Done.");
  if (result) selectedIds.value = [];
}
async function movePage(direction: number) {
  const target = Math.min(currentPageCount.value, Math.max(1, currentPage.value + direction));
  if (target === currentPage.value) return;
  if (serverPagination.value) {
    const action = text(serverPagination.value.action);
    if (!action) return;
    await props.run(action, { page: target, page_size: Math.max(1, Number(serverPagination.value.page_size || pageSize.value || 1)) }, `page:${action}`, `Loaded page ${target}.`);
  } else {page.value = target;if(isList.value)selectedItem.value=itemId(pagedRows.value[0]);}
}

watch(rows, (items) => {
  const ids = new Set(items.map(itemId));
  selectedIds.value = selectedIds.value.filter((id) => ids.has(id));
  if (!ids.has(selectedItem.value)) selectedItem.value = itemId(items[0]);
  if (page.value > pageCount.value) page.value = pageCount.value;
}, { immediate: true });
watch(listRows,items=>{if(!items.some(item=>itemId(item)===selectedItem.value))selectedItem.value=itemId(items[0]);},{immediate:true});
</script>

<template>
  <div v-if="rows.length || isOverview || options?.createItem || $slots['list-controls']" class="tcx-native-items-wrap">
    <div v-if="bulkActions.length" class="core-manager-bulk-toolbar">
      <label class="core-manager-bulk-select-all"><input class="toggle-input" type="checkbox" :checked="allSelected" @change="selectAll(($event.target as HTMLInputElement).checked)" /><span>Select all</span></label><span class="small">{{ selectedIds.length }} selected</span><div class="core-manager-bulk-buttons"><button v-for="entry in bulkActions" :key="entry.action" type="button" :class="entry.tone === 'danger' ? 'inline-btn danger' : 'action-btn'" :disabled="selectedIds.length < Math.max(1, Number(entry.minimum_selected || 1)) || busy(`bulk:${entry.action}`)" @click="bulkAction(entry)">{{ entry.label || 'Apply to selected' }}</button></div>
    </div>

    <CoreWorkspaceOverview v-if="isOverview" :items="pagedRows" :context-items="options?.contextItems" :stats="options?.stats||[]" :screen="{...screen,layout:presentation}" :metadata="metadata"><template #default="{item}"><CoreManagerItem :key="`${item.group||''}:${itemId(item)}`" :item="item" :ui="ui" :run="run" :busy="busy" :selected="selectedIds.includes(itemId(item))" :preview="presentation!=='behavior'" :defer-visuals="['weather','forecast','network'].includes(presentation)" :defer-fields="presentation==='weather'?['environment_area_overview','weatherapi_daily_forecast']:presentation==='forecast'?['weatherapi_daily_forecast']:[]" @select="setSelected(itemId(item),$event)" /></template></CoreWorkspaceOverview>
    <div v-else :class="['cw-item-workspace',`cw-view-${presentation}`,{'cw-has-list':isList,'cw-editor-expanded':editorExpanded,'cw-timeline-workspace':isTimeline,'cw-picks-workspace':isPicks,'cw-compact-list':isList && screen.compact_list}]" :data-workspace-layout="presentation">
      <aside v-if="isList&&!editorExpanded" class="cw-item-list" :aria-label="options?.selector_label||'Workspace items'">
        <slot name="list-controls" />
        <header v-if="screen.label && !$slots['list-controls']" class="cw-collection-heading">
          <h3>{{ screen.label }}</h3>
          <button v-if="options?.createItem" ref="addButton" class="cw-text-button" type="button" @click="addItem">+ {{ options.createLabel || 'Add' }}</button>
          <span v-else>{{ serverPagination?.total_items??rows.length }} {{ screen.unit||'items' }}</span>
        </header>
        <label v-if="!options?.createItem || rows.length > 5" class="cw-list-search">
          <span>{{ options?.selector_label || "Find an item" }}</span>
          <input v-model="search" type="search" :placeholder="screen.search_placeholder || 'Search this page…'" />
        </label>
        <div :class="{'cw-collection-grid':isPicks,'cw-event-stream':isTimeline}">
          <button v-for="item in listRows" :key="itemId(item)" type="button" class="cw-item-list-row" :aria-current="!creating&&selectedItem===itemId(item)?'true':undefined" @click="chooseItem(item)">
            <img v-if="itemImage(item)" :src="itemImage(item)" alt="" loading="lazy" />
            <span v-else class="cw-row-symbol" aria-hidden="true"><UiIcon :name="item.icon || screen.icon || metadata.icon || 'cores'" /></span>
            <span><strong>{{ item.title||item.id }}</strong><small>{{ itemSummary(item) }}</small><span v-if="rowFacts(item).length" class="cw-row-facts"><span v-for="fact in rowFacts(item)" :key="fact.label"><b>{{ fact.label }}</b> {{ fact.value }}</span></span><span v-if="item.hero_badges?.length" class="cw-list-badges"><span v-for="badge in item.hero_badges" :key="badge.label">{{ badge.label }}</span></span></span>
            <span aria-hidden="true">›</span>
          </button>
        </div>
        <p v-if="!listRows.length" class="tv-empty compact">{{ rows.length ? "No matching entries on this page." : options?.empty_message || ui.empty_message || "No entries found." }}</p>
      </aside>
      <div v-if="!isList || visibleRows.length || editorExpanded || creating" ref="inspector" class="cw-item-inspector" :tabindex="creating ? -1 : undefined">
        <div v-if="isList && !options?.createItem && (editorExpanded || (!screen.inline_editor && visibleRows[0]?.preview_layout !== 'memory_record'))" class="cw-inspector-toolbar">
          <span>{{ editorExpanded?'Editing workspace':screen.context_label||'Details & settings' }}</span>
          <button class="cw-text-button" type="button" @click="editorExpanded=!editorExpanded">{{ editorExpanded?'Back to list':'Expand editor' }}</button>
        </div>
        <div class="core-tab-items" :class="options?.item_group ? `core-tab-items-group-${String(options.item_group).toLowerCase().replace(/[^a-z0-9_-]/g, '')}` : ''">
          <CoreManagerItem v-if="creating && options?.createItem" :item="options.createItem" :ui="ui" :run="run" :busy="busy" cancellable @saved="closeCreate" @cancel="closeCreate()" />
          <template v-else>
            <CoreManagerItem v-for="item in visibleRows" :key="`${item.group||''}:${itemId(item)}`" :item="item" :ui="ui" :run="run" :busy="busy" :preview="Boolean(options?.preview) || (isList && !editorExpanded && !screen.inline_editor)" :selected="selectedIds.includes(itemId(item))" @select="setSelected(itemId(item),$event)" />
          </template>
        </div>
      </div>
    </div>

    <div v-if="currentPageCount > 1" class="inline-row tcx-native-pagination"><button class="action-btn" type="button" :disabled="currentPage <= 1 || busy(`page:${serverPagination?.action || ''}`)" @click="movePage(-1)">Previous</button><span class="small">Page {{ currentPage }} of {{ currentPageCount }}</span><button class="action-btn" type="button" :disabled="currentPage >= currentPageCount || busy(`page:${serverPagination?.action || ''}`)" @click="movePage(1)">Next</button></div>
  </div>
  <div v-else class="tv-empty compact">{{ options?.empty_message || ui.empty_message || 'No entries found.' }}</div>
</template>
