<script setup lang="ts">
import {computed,nextTick,ref,watch} from 'vue';
import CoreManagerField from './CoreManagerField.vue';
import {fieldGroups} from '../workspace';
import type {JsonRow} from '../types';
const props=defineProps<{fields:JsonRow[];sections?:JsonRow[];values:JsonRow;metadata?:JsonRow;label?:string;layout?:string;primaryLabel?:string}>();
const emit=defineEmits<{update:[field:JsonRow,value:unknown];commit:[field:JsonRow];error:[message:string]}>();
const groups=computed(()=>fieldGroups(props.fields||[],props.sections||[],props.metadata||{}));
const flow=computed(()=>props.metadata?.editor==='flow');
const panels = computed(() => ["sections", "columns"].includes(props.layout || ""));
const orderedGroups = computed(() => groups.value.map(group => {
  const section = group.id.startsWith("section-") ? props.sections?.[Number(group.id.slice(8))] : undefined;
  return { ...group, label: section?.label || props.primaryLabel || group.label, collapsible: Boolean(section?.collapsible) };
}));
const selected=ref('');const active=computed(()=>groups.value.find(group=>group.id===selected.value)||groups.value[0]);
watch(groups,rows=>{if(!rows.some(row=>row.id===selected.value))selected.value=rows[0]?.id||'';},{immediate:true});
function revealInvalid(event: Event) {
  const target = event.target as HTMLElement;
  const group = target.closest<HTMLElement>("[data-field-group]");
  if (!group) return;
  selected.value = group.dataset.fieldGroup || "";
  const disclosure = target.closest("details");
  if (disclosure) disclosure.open = true;
  void nextTick(() => target.focus());
}
</script>
<template>
  <div class="cw-fields-editor" :class="{ 'cw-flow-editor': flow, 'cw-field-panels': panels, 'cw-field-columns': layout === 'columns' }" @invalid.capture="revealInvalid">
    <nav v-if="groups.length > 1 && !flow && !panels" class="cw-field-tabs" :aria-label="label || 'Editor sections'">
      <button v-for="group in groups" :key="group.id" type="button" :aria-current="active?.id===group.id?'page':undefined" @click="selected=group.id">{{ group.label }}</button>
    </nav>
    <component
      :is="panels ? (group.collapsible ? 'details' : 'section') : 'div'"
      v-for="group in orderedGroups" v-show="panels || flow || active?.id === group.id"
      :key="group.id" :data-field-group="group.id" :aria-label="group.label"
      :class="panels ? 'cw-field-panel' : 'form-grid tcx-native-fields'"
    >
      <component v-if="panels || flow" :is="panels && group.collapsible ? 'summary' : 'h3'" class="cw-flow-step-title">{{ group.label }}</component>
      <div :class="panels ? 'form-grid tcx-native-fields' : 'cw-field-content'">
        <p v-if="group.description" class="cw-field-help">{{ group.description }}</p>
        <CoreManagerField v-for="(field,index) in group.fields" :key="`${field.key||field.label||'field'}:${index}`" :field="field" :active="panels || flow || active?.id===group.id" :model-value="values[field.key]" :all-values="values" @update:model-value="emit('update',field,$event)" @commit="emit('commit',field)" @error="emit('error',$event)" />
      </div>
    </component>
  </div>
</template>

<style scoped>
.cw-field-content { display: contents; }
</style>
