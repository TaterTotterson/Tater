<script setup lang="ts">
import UiIcon from "../shared/UiIcon.vue";

defineProps<{ name: string; description?: string; icon: string }>();
</script>

<template>
  <div class="ti-identity">
    <span class="ti-icon" :data-icon="icon"><UiIcon :name="icon" /></span>
    <div>
      <strong>{{ name }}</strong>
      <small v-if="description">{{ description }}</small>
    </div>
  </div>
</template>
