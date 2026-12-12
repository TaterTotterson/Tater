<script setup lang="ts">
import UiIcon from "../../shared/UiIcon.vue";

defineProps<{ title: string; description?: string; icon?: string; image?: string; initials?: string }>();
</script>

<template>
  <article class="tpa-row">
    <div class="tpa-identity">
      <span v-if="icon || image || initials" class="tpa-mark" aria-hidden="true">
        <img v-if="image" :src="image" alt="" loading="lazy" />
        <span v-else-if="initials">{{ initials }}</span>
        <UiIcon v-else :name="icon || 'users'" />
      </span>
      <div class="tpa-row-copy">
        <h3>{{ title }}</h3>
        <small v-if="description">{{ description }}</small>
        <slot name="metadata" />
      </div>
    </div>
    <div v-if="$slots.actions" class="tpa-actions" role="group" :aria-label="`${title} actions`">
      <slot name="actions" />
    </div>
  </article>
</template>
