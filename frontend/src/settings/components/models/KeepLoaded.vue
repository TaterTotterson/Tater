<script setup lang="ts">
import { useId } from "vue";

defineProps<{ checked?: boolean; disabled?: boolean }>();
defineEmits<{ change: [value: boolean] }>();
const description = useId();
</script>

<template>
  <div class="keep-loaded">
    <button type="button" role="switch" :aria-checked="!!checked" :aria-describedby="description"
      :disabled="disabled" @click="$emit('change', !checked)">
      Keep loaded
      <span aria-hidden="true" />
    </button>
    <small :id="description">Load at startup for faster requests. Uses extra memory even when idle. <slot /></small>
  </div>
</template>

<style scoped>
.keep-loaded { display: grid; gap: .35rem; padding: .75rem; background: var(--tv-surface-strong); border-radius: .65rem; }
.keep-loaded button { display: flex; align-items: center; justify-content: space-between; gap: .55rem; font-size: .85rem; font-weight: 650; cursor: pointer; border: none; color: inherit; padding: 0; background: transparent; }
.keep-loaded button:disabled { opacity: .6; cursor: default; }
.keep-loaded span { display: flex; align-items: center; width: 2rem; height: 1.2rem; padding: .16rem; border-radius: 1rem; background: var(--tv-muted); }
.keep-loaded span::before { content: ""; width: .88rem; height: .88rem; background: var(--tv-surface); border-radius: 50%; }
.keep-loaded [aria-checked="true"] span { justify-content: flex-end; background: var(--tv-accent); }
.keep-loaded small { font-size: .77rem; line-height: 1.45; color: var(--tv-muted); }
</style>
