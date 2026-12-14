<template>
  <span :class="badgeClass" class="inline-flex items-center px-2.5 py-0.5 rounded-full text-xs font-medium">
    <span :class="dotClass" class="w-1.5 h-1.5 rounded-full mr-1.5"></span>
    {{ statusText }}
  </span>
</template>

<script setup lang="ts">
import { computed } from 'vue'
import { useI18n } from 'vue-i18n'
import type { TaskStatus } from '@/api/types'

const { t, te } = useI18n()

const props = defineProps<{
  status: TaskStatus | string
}>()

const statusText = computed(() => {
  const key = `status.${props.status}`
  return te(key) ? t(key) : props.status
})

const badgeClass = computed(() => {
  const classMap: Record<string, string> = {
    active: 'bg-blue-100 text-blue-800',
    pending: 'bg-gray-100 text-gray-800',
    paused: 'bg-purple-100 text-purple-800',
    processing: 'bg-yellow-100 text-yellow-800',
    running: 'bg-yellow-100 text-yellow-800',
    merging: 'bg-blue-100 text-blue-800',
    completed: 'bg-green-100 text-green-800',
    failed: 'bg-red-100 text-red-800',
    partial_failed: 'bg-orange-100 text-orange-800',
    cancelled: 'bg-gray-100 text-gray-600',
  }
  return classMap[props.status] || 'bg-gray-100 text-gray-800'
})

const dotClass = computed(() => {
  const classMap: Record<string, string> = {
    active: 'bg-blue-500 animate-pulse',
    pending: 'bg-gray-400',
    paused: 'bg-purple-500',
    processing: 'bg-yellow-400 animate-pulse',
    running: 'bg-yellow-400 animate-pulse',
    merging: 'bg-blue-500 animate-pulse',
    completed: 'bg-green-500',
    failed: 'bg-red-500',
    partial_failed: 'bg-orange-500',
    cancelled: 'bg-gray-400',
  }
  return classMap[props.status] || 'bg-gray-400'
})
</script>
