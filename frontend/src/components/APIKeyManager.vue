<template>
  <div class="space-y-6">
    <!-- 标题和创建按钮 -->
    <div class="flex flex-col sm:flex-row sm:items-center justify-between gap-3">
      <div>
        <h3 class="text-lg font-semibold text-gray-900 flex items-center gap-2">
          <Key class="w-5 h-5 text-blue-600" />
          {{ $t('apiKey.title') }}
        </h3>
        <p class="text-xs text-gray-500 mt-1">{{ $t('apiKey.usageHint') }}</p>
      </div>
      <button
        @click="openCreateDialog"
        class="inline-flex items-center justify-center gap-1.5 px-4 py-2 bg-blue-600 text-white text-sm font-medium rounded-lg hover:bg-blue-700 focus:outline-none focus:ring-2 focus:ring-blue-500 focus:ring-offset-2 transition-colors"
      >
        <Plus class="w-4 h-4" />
        {{ $t('apiKey.createNew') }}
      </button>
    </div>

    <!-- Token 列表 -->
    <div v-if="loading" class="flex justify-center py-8">
      <LoadingSpinner />
    </div>

    <div v-else-if="apiKeys.length === 0" class="text-center py-8 text-gray-500 bg-gray-50 rounded-xl border border-dashed border-gray-200">
      <Key class="w-8 h-8 text-gray-300 mx-auto mb-2" />
      <p class="font-medium text-gray-700">{{ $t('apiKey.noTokens') }}</p>
      <p class="text-sm mt-1 text-gray-400">{{ $t('apiKey.noTokensDesc') }}</p>
    </div>

    <div v-else class="space-y-3">
      <div
        v-for="key in apiKeys"
        :key="key.key_id"
        class="bg-white border border-gray-200 rounded-xl p-4 hover:shadow-md transition-shadow"
        :class="{ 'opacity-65 bg-gray-50/70': isRevoked(key) }"
      >
        <div class="flex items-start justify-between gap-4">
          <div class="flex-1 min-w-0">
            <div class="flex flex-wrap items-center gap-2">
              <h4 class="text-base font-semibold text-gray-900 truncate">{{ key.name }}</h4>
              <span
                v-if="isRevoked(key)"
                class="px-2 py-0.5 text-xs font-medium rounded-full bg-gray-200 text-gray-700"
              >
                {{ $t('apiKey.revoked') }}
              </span>
              <span
                v-else-if="isExpired(key.expires_at)"
                class="px-2 py-0.5 text-xs font-medium rounded-full bg-red-100 text-red-800"
              >
                {{ $t('apiKey.expired') }}
              </span>
              <span
                v-else
                class="px-2 py-0.5 text-xs font-medium rounded-full bg-green-100 text-green-800"
              >
                {{ $t('apiKey.valid') }}
              </span>
            </div>

            <!-- Scopes 标签 -->
            <div v-if="key.scopes && key.scopes.length > 0" class="mt-2 flex flex-wrap gap-1.5">
              <span
                v-for="scope in key.scopes"
                :key="scope"
                class="inline-flex items-center px-2 py-0.5 rounded-md text-xs font-mono font-medium bg-blue-50 text-blue-700 border border-blue-100"
              >
                <Shield class="w-3 h-3 mr-1" />
                {{ scope }}
              </span>
            </div>

            <div class="mt-2.5 flex flex-wrap items-center gap-x-5 gap-y-1.5 text-xs text-gray-600">
              <div class="flex items-center gap-1.5">
                <Key class="w-3.5 h-3.5 text-gray-400" />
                <code class="bg-gray-100 px-2 py-0.5 rounded font-mono text-gray-800">
                  {{ key.key_prefix || key.prefix }}...
                </code>
              </div>
              <div class="flex items-center gap-1.5">
                <Calendar class="w-3.5 h-3.5 text-gray-400" />
                <span>{{ $t('apiKey.createdAt') }} {{ formatDate(key.created_at) }}</span>
              </div>
              <div v-if="key.expires_at" class="flex items-center gap-1.5">
                <Clock class="w-3.5 h-3.5 text-gray-400" />
                <span>{{ $t('apiKey.expiresAtLabel') }} {{ formatDate(key.expires_at) }}</span>
              </div>
              <div class="flex items-center gap-1.5">
                <Activity class="w-3.5 h-3.5 text-gray-400" />
                <span>
                  {{ $t('apiKey.lastUsed') }}:
                  {{ (key.last_used_at || key.last_used) ? formatDateTime(key.last_used_at || key.last_used) : $t('apiKey.neverUsed') }}
                </span>
              </div>
            </div>
          </div>

          <button
            v-if="!isRevoked(key)"
            @click="confirmRevoke(key)"
            class="inline-flex items-center gap-1 px-3 py-1.5 text-xs font-medium text-red-600 border border-red-200 bg-red-50/50 hover:bg-red-100 rounded-lg transition-colors flex-shrink-0"
            :title="$t('apiKey.revoke')"
          >
            <Trash2 class="w-3.5 h-3.5" />
            <span>{{ $t('apiKey.revoke') }}</span>
          </button>
        </div>
      </div>
    </div>

    <!-- 创建 API Key 对话框 -->
    <div
      v-if="showCreateDialog"
      class="fixed inset-0 bg-black/50 flex items-center justify-center z-50 p-4"
      @click.self="showCreateDialog = false"
    >
      <div class="bg-white rounded-2xl shadow-xl max-w-md w-full p-6">
        <h3 class="text-lg font-semibold text-gray-900 mb-4">{{ $t('apiKey.createNew') }}</h3>

        <form @submit.prevent="handleCreate" class="space-y-4">
          <div>
            <label for="token-name" class="block text-sm font-medium text-gray-700 mb-1">
              {{ $t('apiKey.tokenName') }} <span class="text-red-500">*</span>
            </label>
            <input
              id="token-name"
              v-model="createForm.name"
              type="text"
              required
              :placeholder="$t('apiKey.tokenNamePlaceholder')"
              class="w-full px-3 py-2 border border-gray-300 rounded-lg focus:ring-2 focus:ring-blue-500 focus:border-transparent text-sm"
            />
          </div>

          <!-- Scopes 选择 -->
          <div>
            <label class="block text-sm font-medium text-gray-700 mb-1">
              {{ $t('apiKey.scopes') }}
            </label>
            <p class="text-xs text-gray-500 mb-2">{{ $t('apiKey.scopesHint') }}</p>
            <div class="space-y-2 bg-gray-50 p-3 rounded-lg border border-gray-200">
              <label
                v-for="opt in scopeOptions"
                :key="opt.value"
                class="flex items-center gap-2.5 text-sm text-gray-700 cursor-pointer select-none"
              >
                <input
                  type="checkbox"
                  :value="opt.value"
                  v-model="createForm.scopes"
                  class="rounded border-gray-300 text-blue-600 focus:ring-blue-500 w-4 h-4"
                />
                <span>{{ $t(opt.labelKey) }}</span>
              </label>
            </div>
          </div>

          <!-- 有效期 -->
          <div>
            <label for="token-expires" class="block text-sm font-medium text-gray-700 mb-1">
              {{ $t('apiKey.expiresAt') }}
            </label>
            <select
              id="token-expires"
              v-model="createForm.expires_days"
              class="w-full px-3 py-2 border border-gray-300 rounded-lg focus:ring-2 focus:ring-blue-500 focus:border-transparent text-sm bg-white"
            >
              <option :value="30">{{ $t('apiKey.days30') }}</option>
              <option :value="90">{{ $t('apiKey.days90') }}</option>
              <option :value="180">{{ $t('apiKey.days180') }}</option>
              <option :value="365">{{ $t('apiKey.days365') }}</option>
              <option :value="null">{{ $t('apiKey.neverExpires') }}</option>
            </select>
          </div>

          <div class="flex gap-3 pt-4">
            <button
              type="submit"
              :disabled="creating || !createForm.name.trim()"
              class="flex-1 px-4 py-2 bg-blue-600 text-white text-sm font-medium rounded-lg hover:bg-blue-700 focus:outline-none focus:ring-2 focus:ring-blue-500 focus:ring-offset-2 disabled:opacity-50 disabled:cursor-not-allowed"
            >
              {{ creating ? $t('apiKey.creating') : $t('apiKey.create') }}
            </button>
            <button
              type="button"
              @click="showCreateDialog = false"
              class="flex-1 px-4 py-2 bg-gray-100 text-gray-700 text-sm font-medium rounded-lg hover:bg-gray-200 focus:outline-none focus:ring-2 focus:ring-gray-500 focus:ring-offset-2"
            >
              {{ $t('common.cancel') }}
            </button>
          </div>
        </form>
      </div>
    </div>

    <!-- 一次性明文展示对话框 -->
    <div
      v-if="createdKey"
      class="fixed inset-0 bg-black/50 flex items-center justify-center z-50 p-4"
      @click.self="createdKey = null"
    >
      <div class="bg-white rounded-2xl shadow-xl max-w-lg w-full p-6">
        <div class="flex items-center gap-3 mb-4">
          <div class="p-2 bg-green-100 rounded-full">
            <CheckCircle class="w-6 h-6 text-green-600" />
          </div>
          <div>
            <h3 class="text-lg font-semibold text-gray-900">{{ $t('apiKey.createSuccessTitle') }}</h3>
            <p class="text-xs text-gray-500">{{ createdKey.name }}</p>
          </div>
        </div>

        <div class="mb-4">
          <p class="text-sm text-gray-600 mb-2">
            {{ $t('apiKey.createSuccessDesc') }}
          </p>
          <div class="flex items-center gap-2 bg-gray-900 text-green-300 p-3.5 rounded-xl border border-gray-700">
            <code class="flex-1 text-sm font-mono break-all select-all">{{ createdKey.api_key }}</code>
            <button
              @click="copyToken"
              class="p-2 text-gray-300 hover:text-white bg-gray-800 hover:bg-gray-700 rounded-lg transition-colors flex-shrink-0"
              :title="$t('common.copy')"
            >
              <Copy class="w-4 h-4" />
            </button>
          </div>
          <div v-if="createdKey.scopes && createdKey.scopes.length > 0" class="mt-2.5 flex flex-wrap gap-1.5">
            <span
              v-for="scope in createdKey.scopes"
              :key="scope"
              class="px-2 py-0.5 text-xs font-mono rounded bg-blue-50 text-blue-700 border border-blue-100"
            >
              {{ scope }}
            </span>
          </div>
        </div>

        <div class="bg-amber-50 border border-amber-200 rounded-lg p-3 mb-4">
          <p class="text-xs text-amber-800">
            {{ $t('apiKey.createSuccessWarning') }}
          </p>
          <p class="text-xs text-amber-700 mt-1">
            {{ $t('apiKey.usageHint') }}
          </p>
        </div>

        <div class="flex gap-3">
          <button
            @click="copyToken"
            class="flex-1 inline-flex items-center justify-center gap-1.5 px-4 py-2 bg-gray-100 text-gray-800 text-sm font-medium rounded-lg hover:bg-gray-200"
          >
            <Copy class="w-4 h-4" />
            {{ $t('common.copy') }}
          </button>
          <button
            @click="createdKey = null"
            class="flex-1 px-4 py-2 bg-blue-600 text-white text-sm font-medium rounded-lg hover:bg-blue-700 focus:outline-none focus:ring-2 focus:ring-blue-500 focus:ring-offset-2"
          >
            {{ $t('apiKey.saved') }}
          </button>
        </div>
      </div>
    </div>

    <!-- 撤销确认对话框 -->
    <ConfirmDialog
      :model-value="!!revokeTarget"
      :title="$t('apiKey.confirmRevoke')"
      :message="$t('apiKey.confirmRevokeMsg', { name: revokeTarget?.name || '' })"
      :confirm-text="$t('apiKey.revoke')"
      :cancel-text="$t('common.cancel')"
      type="danger"
      @confirm="handleRevoke"
      @cancel="revokeTarget = null"
      @update:model-value="(v) => { if (!v) revokeTarget = null }"
    />
  </div>
</template>

<script setup lang="ts">
import { ref, onMounted } from 'vue'
import { useI18n } from 'vue-i18n'
import {
  Key,
  Calendar,
  Clock,
  Trash2,
  CheckCircle,
  Copy,
  Shield,
  Plus,
  Activity,
} from 'lucide-vue-next'
import * as apiKeyApi from '@/api/apiKeyApi'
import type { ApiKeyCreateResponse, ApiKeyItem } from '@/api/types'
import { formatDate, formatDateTime } from '@/utils/format'
import { showToast } from '@/utils/toast'
import LoadingSpinner from './LoadingSpinner.vue'
import ConfirmDialog from './ConfirmDialog.vue'

const { t } = useI18n()
const loading = ref(false)
const creating = ref(false)
const apiKeys = ref<ApiKeyItem[]>([])
const showCreateDialog = ref(false)
const createdKey = ref<ApiKeyCreateResponse | null>(null)
const revokeTarget = ref<ApiKeyItem | null>(null)

const scopeOptions = [
  { value: 'tasks:submit', labelKey: 'apiKey.scopeTasksSubmit' },
  { value: 'tasks:read', labelKey: 'apiKey.scopeTasksRead' },
  { value: 'queue:manage', labelKey: 'apiKey.scopeQueueManage' },
]

const createForm = ref<{
  name: string
  scopes: string[]
  expires_days: number | null
}>({
  name: '',
  scopes: ['tasks:submit', 'tasks:read'],
  expires_days: 90,
})

function isExpired(expiresAt?: string | null): boolean {
  if (!expiresAt) return false
  return new Date(expiresAt) < new Date()
}

function isRevoked(key: ApiKeyItem): boolean {
  return Boolean(key.revoked_at) || key.is_active === false
}

function openCreateDialog() {
  createForm.value = {
    name: '',
    scopes: ['tasks:submit', 'tasks:read'],
    expires_days: 90,
  }
  showCreateDialog.value = true
}

async function loadAPIKeys() {
  try {
    loading.value = true
    apiKeys.value = await apiKeyApi.listApiKeys()
  } catch (error: any) {
    console.error('Failed to load API keys:', error)
    showToast({ message: error.response?.data?.detail || t('apiKey.loadFailed'), type: 'error' })
  } finally {
    loading.value = false
  }
}

async function handleCreate() {
  if (!createForm.value.name.trim()) return
  try {
    creating.value = true
    const response = await apiKeyApi.createApiKey({
      name: createForm.value.name.trim(),
      scopes: createForm.value.scopes.length > 0 ? [...createForm.value.scopes] : undefined,
      expires_days: createForm.value.expires_days,
    })

    createdKey.value = response
    showCreateDialog.value = false
    await loadAPIKeys()
    showToast({ message: t('apiKey.createSuccess'), type: 'success' })
  } catch (error: any) {
    console.error('Failed to create API key:', error)
    const message = error.response?.data?.detail || t('apiKey.createFailed')
    showToast({ message, type: 'error' })
  } finally {
    creating.value = false
  }
}

function confirmRevoke(key: ApiKeyItem) {
  revokeTarget.value = key
}

async function handleRevoke() {
  if (!revokeTarget.value) return

  try {
    await apiKeyApi.revokeApiKey(revokeTarget.value.key_id)
    showToast({ message: t('apiKey.revokeSuccess'), type: 'success' })
    revokeTarget.value = null
    await loadAPIKeys()
  } catch (error: any) {
    console.error('Failed to revoke API key:', error)
    const message = error.response?.data?.detail || t('apiKey.revokeFailed')
    showToast({ message, type: 'error' })
  }
}

async function copyToken() {
  if (!createdKey.value?.api_key) return

  try {
    await navigator.clipboard.writeText(createdKey.value.api_key)
    showToast({ message: t('apiKey.copied'), type: 'success' })
  } catch (error) {
    console.error('Failed to copy:', error)
    showToast({ message: t('apiKey.copyFailed'), type: 'error' })
  }
}

onMounted(() => {
  loadAPIKeys()
})
</script>
