<template>
  <div>
    <!-- 页面标题 -->
    <div class="mb-6">
      <h1 class="text-2xl font-bold text-gray-900">{{ $t('queue.title') }}</h1>
      <p class="mt-1 text-sm text-gray-600">{{ $t('queue.stats') }}</p>
    </div>

    <div class="space-y-6">
      <!-- 4 卡 Worker / NPU 实时监控与控制面板 -->
      <div class="card">
        <div class="flex flex-col lg:flex-row lg:items-center justify-between gap-4 mb-5">
          <div>
            <h2 class="text-lg font-semibold text-gray-900 flex items-center gap-2">
              <Cpu class="w-5 h-5 text-primary-600" />
              {{ $t('worker.title') }}
            </h2>
            <p class="mt-0.5 text-xs text-gray-500">{{ $t('worker.subtitle') }}</p>
          </div>

          <div class="flex flex-wrap items-center gap-3">
            <!-- 汇总胶囊 -->
            <div class="flex flex-wrap items-center gap-1.5 text-xs">
              <span class="px-2.5 py-1 rounded-full bg-gray-100 text-gray-700 font-medium">
                {{ $t('worker.total') }}: {{ workerSummary.total }}
              </span>
              <span class="px-2.5 py-1 rounded-full bg-amber-50 text-amber-700 font-medium">
                {{ $t('worker.busy') }}: {{ workerSummary.busy }}
              </span>
              <span class="px-2.5 py-1 rounded-full bg-emerald-50 text-emerald-700 font-medium">
                {{ $t('worker.idle') }}: {{ workerSummary.idle }}
              </span>
              <span class="px-2.5 py-1 rounded-full bg-purple-50 text-purple-700 font-medium">
                {{ $t('worker.paused') }}: {{ workerSummary.paused }}
              </span>
              <span class="px-2.5 py-1 rounded-full bg-red-50 text-red-700 font-medium">
                {{ $t('worker.offline') }}: {{ workerSummary.offline }}
              </span>
            </div>

            <!-- 自动刷新开关 -->
            <label class="flex items-center cursor-pointer bg-gray-50 px-2.5 py-1.5 rounded-lg border border-gray-200 hover:bg-gray-100 transition-colors">
              <input type="checkbox" v-model="workerAutoRefresh" class="sr-only" />
              <div class="relative w-7 h-4 transition-colors rounded-full" :class="workerAutoRefresh ? 'bg-green-500' : 'bg-gray-300'">
                <div
                  class="absolute left-0.5 top-0.5 w-3 h-3 bg-white rounded-full transition-transform shadow-sm"
                  :class="workerAutoRefresh ? 'translate-x-3' : 'translate-x-0'"
                ></div>
              </div>
              <span class="ml-2 text-xs font-medium text-gray-600 select-none">{{ $t('worker.autoRefresh') }}</span>
            </label>

            <!-- 手动刷新 -->
            <button
              @click="fetchWorkers(true)"
              :disabled="workersLoading"
              class="inline-flex items-center px-3 py-1.5 text-xs font-medium bg-white border border-gray-200 text-gray-700 rounded-lg hover:bg-gray-50 transition-colors disabled:opacity-50"
            >
              <RefreshCw :class="{ 'animate-spin': workersLoading }" class="w-3.5 h-3.5 mr-1.5" />
              {{ $t('worker.refreshNow') }}
            </button>
          </div>
        </div>

        <!-- 4 卡 Worker 状态网格 -->
        <div v-if="workersLoading && workers.length === 0" class="py-12 flex justify-center">
          <LoadingSpinner size="md" :text="$t('common.loading')" />
        </div>

        <div v-else-if="workers.length === 0" class="py-10 text-center bg-gray-50 rounded-xl border border-dashed border-gray-200">
          <Server class="w-10 h-10 text-gray-300 mx-auto mb-2" />
          <p class="text-sm font-medium text-gray-700">{{ $t('worker.noWorkers') }}</p>
          <p class="text-xs text-gray-400 mt-1">{{ $t('worker.noWorkersDesc') }}</p>
        </div>

        <div v-else class="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-4 gap-4">
          <div
            v-for="(worker, idx) in workers"
            :key="worker.worker_id || getWorkerIndex(worker, idx)"
            class="rounded-xl border p-4 flex flex-col justify-between transition-all bg-white hover:shadow-md"
            :class="workerCardBorderClass(worker.state)"
          >
            <div>
              <!-- 卡片头部：NPU 编号 + 状态徽章 -->
              <div class="flex items-start justify-between gap-2 mb-3">
                <div class="min-w-0">
                  <div class="flex items-center gap-1.5">
                    <Cpu class="w-4 h-4 text-primary-600 flex-shrink-0" />
                    <h3 class="text-sm font-bold text-gray-900 truncate">
                      {{ $t('worker.cardTitle', { index: getWorkerIndex(worker, idx) }) }}
                    </h3>
                  </div>
                  <p v-if="worker.worker_id" class="text-[11px] font-mono text-gray-400 truncate mt-0.5" :title="worker.worker_id">
                    {{ worker.worker_id }}
                  </p>
                </div>

                <span
                  :class="workerStateBadgeClass(worker.state)"
                  class="inline-flex items-center px-2 py-0.5 rounded-full text-xs font-semibold flex-shrink-0"
                >
                  <span
                    :class="workerStateDotClass(worker.state)"
                    class="w-1.5 h-1.5 rounded-full mr-1.5"
                  ></span>
                  {{ workerStateLabel(worker.state) }}
                </span>
              </div>

              <!-- 当前任务信息 -->
              <div class="bg-gray-50 rounded-lg p-2.5 mb-3 min-h-[56px]">
                <div class="text-[11px] font-medium text-gray-400 uppercase tracking-wider mb-1">
                  {{ $t('worker.currentTask') }}
                </div>
                <div v-if="worker.current_task_id || worker.current_file_name" class="min-w-0">
                  <router-link
                    v-if="worker.current_task_id"
                    :to="`/tasks/${worker.current_task_id}`"
                    class="text-xs font-semibold text-primary-700 hover:text-primary-800 hover:underline block truncate"
                    :title="worker.current_file_name || worker.current_task_id"
                  >
                    {{ worker.current_file_name || worker.current_task_id }}
                  </router-link>
                  <div v-else class="text-xs font-semibold text-gray-800 truncate" :title="worker.current_file_name || ''">
                    {{ worker.current_file_name }}
                  </div>
                  <div v-if="worker.current_task_id" class="text-[11px] font-mono text-gray-400 mt-0.5">
                    {{ worker.current_task_id.slice(0, 12) }}
                  </div>
                </div>
                <div v-else class="text-xs text-gray-400 italic">
                  {{ $t('worker.noCurrentTask') }}
                </div>
              </div>

              <!-- 吞吐量与运行元信息 -->
              <div class="space-y-1.5 text-xs text-gray-600 mb-4">
                <div class="flex items-center justify-between">
                  <span class="text-gray-400 inline-flex items-center gap-1">
                    <Gauge class="w-3.5 h-3.5" />
                    {{ $t('worker.throughput') }}
                  </span>
                  <span class="font-semibold text-gray-900">
                    {{
                      worker.pages_per_min != null
                        ? $t('worker.pagesPerMin', { val: Number(worker.pages_per_min).toFixed(1) })
                        : '-'
                    }}
                  </span>
                </div>
                <div v-if="worker.pid || worker.port" class="flex items-center justify-between">
                  <span class="text-gray-400">{{ $t('worker.pidPort') }}</span>
                  <span class="font-mono text-gray-700">
                    {{ worker.pid || '-' }} / :{{ worker.port || '-' }}
                  </span>
                </div>
                <div v-if="worker.vllm_urls && worker.vllm_urls.length > 0" class="flex items-center justify-between">
                  <span class="text-gray-400">{{ $t('worker.vllmEndpoints') }}</span>
                  <span class="font-mono text-gray-700" :title="worker.vllm_urls.join(', ')">
                    {{ worker.vllm_urls.length }} endpoint(s)
                  </span>
                </div>
                <div class="flex items-center justify-between">
                  <span class="text-gray-400">{{ $t('worker.lastHeartbeat') }}</span>
                  <span class="text-gray-500" :title="formatDateTime(worker.updated_at)">
                    {{ worker.updated_at ? formatRelativeTime(worker.updated_at) : '-' }}
                  </span>
                </div>
              </div>
            </div>

            <!-- 单卡暂停/恢复按钮 -->
            <div class="pt-3 border-t border-gray-100">
              <button
                v-if="isWorkerPausedOrDraining(worker)"
                @click="handleResumeWorker(getWorkerIndex(worker, idx))"
                :disabled="workerActionLoading[getWorkerIndex(worker, idx)]"
                class="w-full inline-flex items-center justify-center px-3 py-2 text-xs font-semibold rounded-lg bg-emerald-50 text-emerald-700 border border-emerald-200 hover:bg-emerald-100 transition-colors disabled:opacity-50"
              >
                <RefreshCw
                  v-if="workerActionLoading[getWorkerIndex(worker, idx)]"
                  class="w-3.5 h-3.5 mr-1.5 animate-spin"
                />
                <Play v-else class="w-3.5 h-3.5 mr-1.5" />
                {{ workerActionLoading[getWorkerIndex(worker, idx)] ? $t('worker.resuming') : $t('worker.resume') }}
              </button>
              <button
                v-else
                @click="handlePauseWorker(getWorkerIndex(worker, idx))"
                :disabled="workerActionLoading[getWorkerIndex(worker, idx)]"
                class="w-full inline-flex items-center justify-center px-3 py-2 text-xs font-semibold rounded-lg bg-amber-50 text-amber-700 border border-amber-200 hover:bg-amber-100 transition-colors disabled:opacity-50"
              >
                <RefreshCw
                  v-if="workerActionLoading[getWorkerIndex(worker, idx)]"
                  class="w-3.5 h-3.5 mr-1.5 animate-spin"
                />
                <Pause v-else class="w-3.5 h-3.5 mr-1.5" />
                {{ workerActionLoading[getWorkerIndex(worker, idx)] ? $t('worker.pausing') : $t('worker.pause') }}
              </button>
            </div>
          </div>
        </div>
      </div>

      <!-- 队列统计卡片 -->
      <div>
        <h2 class="text-lg font-semibold text-gray-900 mb-4">{{ $t('queue.stats') }}</h2>
        <div class="grid grid-cols-1 md:grid-cols-3 gap-4">
          <StatCard
            :title="$t('queue.pending')"
            :value="queueStore.stats.pending"
            :subtitle="$t('queue.pending')"
            :icon="Clock"
            color="gray"
          />
          <StatCard
            :title="$t('queue.processing')"
            :value="queueStore.stats.processing"
            :subtitle="$t('queue.processing')"
            :icon="Loader"
            color="yellow"
          />
          <StatCard
            :title="$t('queue.total')"
            :value="queueStore.total"
            :subtitle="$t('queue.allTasks')"
            :icon="Database"
            color="blue"
          />
        </div>
      </div>

      <!-- 历史统计 -->
      <div class="card">
        <h2 class="text-lg font-semibold text-gray-900 mb-4">{{ $t('queue.historyStats') }}</h2>
        <div class="grid grid-cols-1 md:grid-cols-2 gap-4">
          <div class="p-4 bg-green-50 rounded-lg">
            <div class="flex items-center justify-between">
              <div>
                <p class="text-sm text-gray-600">{{ $t('queue.completed') }}</p>
                <p class="mt-1 text-2xl font-semibold text-green-600">{{ queueStore.stats.completed }}</p>
              </div>
              <CheckCircle class="w-10 h-10 text-green-500" />
            </div>
          </div>
          <div class="p-4 bg-red-50 rounded-lg">
            <div class="flex items-center justify-between">
              <div>
                <p class="text-sm text-gray-600">{{ $t('queue.failed') }}</p>
                <p class="mt-1 text-2xl font-semibold text-red-600">{{ queueStore.stats.failed }}</p>
              </div>
              <XCircle class="w-10 h-10 text-red-500" />
            </div>
          </div>
        </div>
        <div v-if="queueStore.lastUpdate" class="mt-4 text-xs text-gray-500 text-right">
          {{ $t('queue.lastUpdate') }}: {{ formatDateTime(queueStore.lastUpdate) }}
        </div>
      </div>

      <!-- 管理操作 -->
      <div class="card">
        <h2 class="text-lg font-semibold text-gray-900 mb-4">{{ $t('queue.management') }}</h2>

        <div class="space-y-4">
          <!-- 重置超时任务 -->
          <div class="flex items-start justify-between p-4 bg-gray-50 rounded-lg">
            <div class="flex-1">
              <h3 class="text-sm font-medium text-gray-900">{{ $t('queue.resetStale') }}</h3>
              <p class="mt-1 text-sm text-gray-600">
                {{ $t('queue.resetStaleDesc') }}
              </p>
              <div class="mt-2">
                <label class="text-xs text-gray-500">{{ $t('queue.timeoutMinutes') }}:</label>
                <input
                  v-model.number="resetStaleTimeout"
                  type="number"
                  min="5"
                  max="180"
                  class="ml-2 w-20 px-2 py-1 text-sm border border-gray-300 rounded focus:outline-none focus:ring-2 focus:ring-primary-500"
                />
              </div>
            </div>
            <button
              @click="handleResetStale"
              :disabled="resetting"
              class="btn btn-secondary flex items-center"
            >
              <RotateCcw :class="{ 'animate-spin': resetting }" class="w-4 h-4 mr-2" />
              {{ resetting ? $t('queue.resetting') : $t('queue.reset') }}
            </button>
          </div>

          <!-- 清理旧任务 -->
          <div class="flex items-start justify-between p-4 bg-gray-50 rounded-lg">
            <div class="flex-1">
              <h3 class="text-sm font-medium text-gray-900">{{ $t('queue.cleanupOld') }}</h3>
              <p class="mt-1 text-sm text-gray-600">
                {{ $t('queue.cleanupOldDesc') }}
              </p>
              <div class="mt-2">
                <label class="text-xs text-gray-500">{{ $t('queue.retentionDays') }}:</label>
                <input
                  v-model.number="cleanupFileDays"
                  type="number"
                  min="1"
                  max="90"
                  class="ml-2 w-20 px-2 py-1 text-sm border border-gray-300 rounded focus:outline-none focus:ring-2 focus:ring-primary-500"
                />
              </div>
            </div>
            <button
              @click="handleCleanupFiles"
              :disabled="cleaningFiles"
              class="btn btn-secondary flex items-center"
            >
              <Trash2 :class="{ 'animate-pulse': cleaningFiles }" class="w-4 h-4 mr-2" />
              {{ cleaningFiles ? $t('queue.cleaning') : $t('queue.cleanupTask') }}
            </button>
          </div>

          <!-- 健康检查 -->
          <div class="flex items-start justify-between p-4 bg-gray-50 rounded-lg">
            <div class="flex-1">
              <h3 class="text-sm font-medium text-gray-900">{{ $t('queue.healthCheck') }}</h3>
              <p class="mt-1 text-sm text-gray-600">
                {{ $t('queue.healthCheckDesc') }}
              </p>
              <div v-if="healthStatus" class="mt-2">
                <div
                  :class="healthStatus.status === 'healthy' ? 'text-green-600' : 'text-red-600'"
                  class="text-xs"
                >
                  {{ $t('queue.statusLabel') }}: {{ healthStatus.status === 'healthy' ? $t('queue.healthy') : $t('queue.unhealthy') }}
                </div>
              </div>
            </div>
            <button
              @click="handleHealthCheck"
              :disabled="checking"
              class="btn btn-secondary flex items-center"
            >
              <Activity :class="{ 'animate-pulse': checking }" class="w-4 h-4 mr-2" />
              {{ checking ? $t('queue.checking') : $t('queue.healthCheck') }}
            </button>
          </div>
        </div>
      </div>

      <!-- 操作日志 -->
      <div v-if="operationLogs.length > 0" class="card">
        <h2 class="text-lg font-semibold text-gray-900 mb-4">{{ $t('queue.operationLog') }}</h2>
        <div class="space-y-2">
          <div
            v-for="(log, index) in operationLogs"
            :key="index"
            class="flex items-start p-3 bg-gray-50 rounded-lg"
          >
            <component
              :is="log.type === 'success' ? CheckCircle : log.type === 'error' ? XCircle : Info"
              :class="{
                'text-green-600': log.type === 'success',
                'text-red-600': log.type === 'error',
                'text-blue-600': log.type === 'info'
              }"
              class="w-5 h-5 flex-shrink-0 mt-0.5"
            />
            <div class="ml-3 flex-1">
              <p class="text-sm text-gray-900">{{ log.message }}</p>
              <p class="mt-1 text-xs text-gray-500">{{ formatRelativeTime(log.timestamp) }}</p>
            </div>
          </div>
        </div>
        <div class="mt-4 text-center">
          <button
            @click="operationLogs = []"
            class="text-sm text-gray-600 hover:text-gray-900"
          >
            {{ $t('queue.clearLog') }}
          </button>
        </div>
      </div>

      <!-- 确认对话框 -->
      <ConfirmDialog
        v-model="showConfirmDialog"
        :title="confirmDialog.title"
        :message="confirmDialog.message"
        :type="confirmDialog.type"
        @confirm="confirmDialog.onConfirm"
      />
    </div>
  </div>
</template>

<script setup lang="ts">
import { ref, reactive, watch, onMounted, onUnmounted } from 'vue'
import { useI18n } from 'vue-i18n'
import { useQueueStore } from '@/stores'
import { workerApi } from '@/api'
import type { WorkerStatus, WorkerSummary, WorkerState } from '@/api/types'
import { formatDateTime, formatRelativeTime } from '@/utils/format'
import { showToast } from '@/utils/toast'
import StatCard from '@/components/StatCard.vue'
import ConfirmDialog from '@/components/ConfirmDialog.vue'
import LoadingSpinner from '@/components/LoadingSpinner.vue'
import {
  Clock,
  Loader,
  Database,
  CheckCircle,
  XCircle,
  RotateCcw,
  Trash2,
  Activity,
  Info,
  Cpu,
  Gauge,
  Pause,
  Play,
  RefreshCw,
  Server,
} from 'lucide-vue-next'

const { t } = useI18n()
const queueStore = useQueueStore()

// ==================== Worker / NPU 实时监控状态 ====================
const workers = ref<WorkerStatus[]>([])
const workerSummary = ref<WorkerSummary>({
  total: 0,
  busy: 0,
  idle: 0,
  paused: 0,
  offline: 0,
})
const workersLoading = ref(false)
const workerAutoRefresh = ref(true)
const workerActionLoading = reactive<Record<number, boolean>>({})
let workerRefreshTimer: number | null = null

function getWorkerIndex(worker: WorkerStatus, fallbackIdx: number): number {
  if (typeof worker.worker_index === 'number') return worker.worker_index
  if (typeof worker.npu_index === 'number') return worker.npu_index
  return fallbackIdx
}

function isWorkerPausedOrDraining(worker: WorkerStatus): boolean {
  return worker.state === 'paused' || worker.state === 'draining' || !!worker.draining || !!worker.disabled
}

function workerStateLabel(state: WorkerState | string): string {
  const map: Record<string, string> = {
    busy: t('worker.busy'),
    idle: t('worker.idle'),
    draining: t('worker.draining'),
    paused: t('worker.paused'),
    offline: t('worker.offline'),
  }
  return map[state] || state
}

function workerStateBadgeClass(state: WorkerState | string): string {
  const map: Record<string, string> = {
    busy: 'bg-amber-100 text-amber-800',
    idle: 'bg-emerald-100 text-emerald-800',
    draining: 'bg-orange-100 text-orange-800',
    paused: 'bg-purple-100 text-purple-800',
    offline: 'bg-red-100 text-red-700',
  }
  return map[state] || 'bg-gray-100 text-gray-700'
}

function workerStateDotClass(state: WorkerState | string): string {
  const map: Record<string, string> = {
    busy: 'bg-amber-500 animate-pulse',
    idle: 'bg-emerald-500',
    draining: 'bg-orange-500 animate-pulse',
    paused: 'bg-purple-500',
    offline: 'bg-red-500',
  }
  return map[state] || 'bg-gray-400'
}

function workerCardBorderClass(state: WorkerState | string): string {
  const map: Record<string, string> = {
    busy: 'border-amber-200',
    idle: 'border-emerald-200',
    draining: 'border-orange-200',
    paused: 'border-purple-200',
    offline: 'border-red-200 bg-red-50/20',
  }
  return map[state] || 'border-gray-200'
}

async function fetchWorkers(showSpinner = false) {
  if (showSpinner) workersLoading.value = true
  try {
    const res = await workerApi.listWorkers()
    workers.value = res.workers || []
    if (res.summary) {
      workerSummary.value = res.summary
    } else {
      workerSummary.value = {
        total: workers.value.length,
        busy: workers.value.filter((w) => w.state === 'busy').length,
        idle: workers.value.filter((w) => w.state === 'idle').length,
        paused: workers.value.filter((w) => w.state === 'paused' || w.state === 'draining').length,
        offline: workers.value.filter((w) => w.state === 'offline').length,
      }
    }
  } catch (err: any) {
    console.error('Failed to fetch workers:', err)
    if (showSpinner) {
      showToast({ message: err.response?.data?.detail || t('worker.loadFailed'), type: 'error' })
    }
  } finally {
    workersLoading.value = false
  }
}

async function handlePauseWorker(workerIndex: number) {
  workerActionLoading[workerIndex] = true
  try {
    await workerApi.pauseWorker(workerIndex)
    const msg = t('worker.pauseSuccess', { index: workerIndex })
    showToast({ message: msg, type: 'success' })
    addLog('info', msg)
    await fetchWorkers(false)
  } catch (err: any) {
    console.error('Failed to pause worker:', err)
    const msg = err.response?.data?.detail || t('worker.actionFailed')
    showToast({ message: msg, type: 'error' })
    addLog('error', `${t('worker.actionFailed')}: ${msg}`)
  } finally {
    workerActionLoading[workerIndex] = false
  }
}

async function handleResumeWorker(workerIndex: number) {
  workerActionLoading[workerIndex] = true
  try {
    await workerApi.resumeWorker(workerIndex)
    const msg = t('worker.resumeSuccess', { index: workerIndex })
    showToast({ message: msg, type: 'success' })
    addLog('success', msg)
    await fetchWorkers(false)
  } catch (err: any) {
    console.error('Failed to resume worker:', err)
    const msg = err.response?.data?.detail || t('worker.actionFailed')
    showToast({ message: msg, type: 'error' })
    addLog('error', `${t('worker.actionFailed')}: ${msg}`)
  } finally {
    workerActionLoading[workerIndex] = false
  }
}

function startWorkerPolling() {
  stopWorkerPolling()
  workerRefreshTimer = window.setInterval(() => {
    if (!document.hidden) {
      fetchWorkers(false)
    }
  }, 5000)
}

function stopWorkerPolling() {
  if (workerRefreshTimer) {
    clearInterval(workerRefreshTimer)
    workerRefreshTimer = null
  }
}

watch(workerAutoRefresh, (enabled) => {
  if (enabled) {
    fetchWorkers(false)
    startWorkerPolling()
  } else {
    stopWorkerPolling()
  }
})

onMounted(() => {
  fetchWorkers(true)
  if (workerAutoRefresh.value) {
    startWorkerPolling()
  }
})

onUnmounted(() => {
  stopWorkerPolling()
})

const resetStaleTimeout = ref(60)
const cleanupFileDays = ref(7)

const resetting = ref(false)
const cleaningFiles = ref(false)
const checking = ref(false)

const healthStatus = ref<any>(null)

interface OperationLog {
  type: 'success' | 'error' | 'info'
  message: string
  timestamp: string
}

const operationLogs = ref<OperationLog[]>([])

function addLog(type: OperationLog['type'], message: string) {
  operationLogs.value.unshift({
    type,
    message,
    timestamp: new Date().toISOString(),
  })
  // 只保留最近10条
  if (operationLogs.value.length > 10) {
    operationLogs.value = operationLogs.value.slice(0, 10)
  }
}

// 确认对话框
const showConfirmDialog = ref(false)
const confirmDialog = reactive({
  title: '',
  message: '',
  type: 'warning' as 'danger' | 'warning' | 'info',
  onConfirm: () => {},
})

async function handleResetStale() {
  confirmDialog.title = t('queue.confirmResetStale')
  confirmDialog.message = t('queue.confirmResetStaleMsg', { timeout: resetStaleTimeout.value })
  confirmDialog.type = 'warning'
  confirmDialog.onConfirm = async () => {
    resetting.value = true
    try {
      const response = await queueStore.resetStaleTasks(resetStaleTimeout.value)
      addLog('success', t('queue.resetSuccess', { count: response.reset_count || 0 }))
    } catch (err: any) {
      addLog('error', `${t('queue.resetFailed')}: ${err.message}`)
    } finally {
      resetting.value = false
    }
  }
  showConfirmDialog.value = true
}

async function handleCleanupFiles() {
  confirmDialog.title = t('queue.confirmCleanup')
  confirmDialog.message = t('queue.confirmCleanupMsg', { days: cleanupFileDays.value })
  confirmDialog.type = 'danger'
  confirmDialog.onConfirm = async () => {
    cleaningFiles.value = true
    try {
      const response = await queueStore.cleanupOldTasks(cleanupFileDays.value)
      addLog('success', t('queue.cleanupSuccess', { count: response.deleted_count || 0 }))
    } catch (err: any) {
      addLog('error', `${t('queue.cleanupFailed')}: ${err.message}`)
    } finally {
      cleaningFiles.value = false
    }
  }
  showConfirmDialog.value = true
}

async function handleHealthCheck() {
  checking.value = true
  try {
    const response = await queueStore.checkHealth()
    healthStatus.value = response
    addLog('success', t('queue.healthCheckSuccess'))
  } catch (err: any) {
    healthStatus.value = { status: 'unhealthy' }
    addLog('error', `${t('queue.healthCheckFailed')}: ${err.message}`)
  } finally {
    checking.value = false
  }
}
</script>
