<script setup lang="ts">
defineProps<{
  verbas?: string[];
  modelEnabled?: boolean;
  verba?: { enabled?: boolean; built_in_alternatives?: string[]; core_alternative?: string } | null;
}>();
const names = new Intl.ListFormat("en", { type: "conjunction" });
</script>

<template>
  <aside v-if="verbas?.length || verba?.built_in_alternatives?.length || verba?.core_alternative === 'environment_core'"
    class="tv-notice tool-overlap-notice" role="note">
    <strong v-if="verba ? verba.enabled : modelEnabled">Use one tool for this task</strong>
    <strong v-else>Before you enable this {{ verba ? "Verba" : "model" }}</strong>
    <div v-if="verbas?.length">
      {{ names.format(verbas) }} {{ verbas.length === 1 ? "is" : "are" }} already enabled.
      To use Tater’s built-in tool, disable {{ verbas.length === 1 ? "it" : "them" }} under <b>Verba → Installed</b>.
    </div>
    <div v-else-if="verba?.core_alternative === 'environment_core'">
      <b>Weather Forecast</b> and <b>Environment Core</b> can both answer weather questions.
      {{ verba.enabled ? "Tater may use either tool." : "If you enable this Verba, Tater may use either tool." }}
    </div>
    <div v-else>
      Tater already has built-in {{ verba?.built_in_alternatives?.join(" and ") }} enabled.
      To use this Verba, turn off the matching model in <b>Models &amp; intelligence → Audio &amp; video</b>.
    </div>
  </aside>
</template>

<style scoped>
.tool-overlap-notice {
  grid-column: 1 / -1;
  border-inline-start: 3px solid var(--tv-accent);
  background: color-mix(in srgb, var(--tv-accent) 7%, var(--tv-surface));
  overflow-wrap: anywhere;
  line-height: 1.5;
}
.tool-overlap-notice strong { color: var(--tv-text); }
</style>
