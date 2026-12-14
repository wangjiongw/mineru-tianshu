<template>
  <div class="max-w-7xl mx-auto px-4 sm:px-6 lg:px-8 py-8 animate-fade-in">
    <!-- 页面标题与操作栏 -->
    <div class="mb-8 flex flex-col md:flex-row md:items-end justify-between gap-4">
      <div>
        <h1 class="text-2xl font-bold text-gray-900 flex items-center gap-2">
          <Layers class="w-7 h-7 text-primary-600" />
          {{ $t('batch.title') }}
        </h1>
        <p class="mt-1 text-sm text-gray-500">{{ $t('batch.desc') }}</p>
      </div>

      <div class="flex flex-wrap items-center gap-3">
        <!-- 自动刷新开关 -->
        <label
          class="flex items-center cursor-pointer bg-white px-3 py-2 rounded-lg border border-gray-200 shadow-sm hover:bg-gray-50 transition-colors"
          :title="$t('common.autoRefreshLabel')"
        >
          <input type="checkbox" v-model="autoRefresh" class="sr-only" />
          <div class="relative w-8 h-4 transition-colors rounded-full" :class="autoRefresh ? 'bg-green-500' : 'bg-gray-300'">
            <div
              class="absolute left-0.5 top-0.5 w-3 h-3 bg-white rounded-full transition-transform shadow-sm"
              :class="autoRefresh ? 'translate-x-4' : 'translate-x-0'"
            ></div>
          </div>
          <span class="ml-2 text-xs font-medium text-gray-600 select-none">{{ $t('common.autoRefreshLabel') }}</span>
        </label>

        <!-- 状态筛选 -->
        <div class="relative">
          <select
            v-model="statusFilter"
            @change="handleFilterChange"
            class="pl-3 pr-8 py-2 bg-white border border-gray-200 rounded-lg text-sm text-gray-700 shadow-sm focus:ring-2 focus:ring-primary-500 outline-none appearance-none cursor-pointer"
          >
            <option value="">{{ $t('batch.allStatuses') }}</option>
            <option value="active">{{ $t('status.active') }}</option>
            <option value="paused">{{ $t('status.paused') }}</option>
            <option value="completed">{{ $t('status.completed') }}</option>
            <option value="failed">{{ $t('status.failed') }}</option>
            <option value="cancelled">{{ $t('status.cancelled') }}</option>
          </select>
          <ChevronDown class="w-4 h-4 text-gray-400 pointer-events-none absolute right-2.5 top-2.5" />
        </div>

        <!-- 刷新按钮 -->
        <button
          @click="fetchBatches(true)"
          :disabled="loading"
          class="btn bg-white text-gray-700 border border-gray-200 hover:bg-gray-50 py-2 px-3.5 text-sm flex items-center shadow-sm disabled:opacity-50"
        >
          <RefreshCw :class="{ 'animate-spin': loading }" class="w-4 h-4 mr-1.5" />
          {{ $t('common.refresh') }}
        </button>

        <!-- 新建批次按钮 -->
        <button
          @click="openCreateModal"
          class="btn btn-primary py-2 px-4 text-sm flex items-center shadow-sm shadow-primary-500/30"
        >
          <Plus class="w-4 h-4 mr-1.5" />
          {{ $t('batch.createBatch') }}
        </button>
      </div>
    </div>

    <!-- 批次列表容器 -->
    <div v-if="loading && batches.length === 0" class="card flex flex-col items-center justify-center py-32">
      <LoadingSpinner size="lg" :text="$t('common.loading')" />
    </div>

    <div v-else-if="batches.length === 0" class="card flex flex-col items-center justify-center py-28 text-gray-500">
      <div class="w-20 h-20 bg-gray-50 rounded-full flex items-center justify-center mb-4 shadow-inner">
        <Layers class="w-10 h-10 text-gray-300" />
      </div>
      <p class="text-lg font-medium text-gray-900">{{ $t('batch.noBatches') }}</p>
      <p class="text-sm mt-1 max-w-md text-center text-gray-400">{{ $t('batch.noBatchesDesc') }}</p>
      <button
        @click="openCreateModal"
        class="mt-6 btn btn-primary py-2 px-4 text-sm flex items-center"
      >
        <Plus class="w-4 h-4 mr-1.5" />
        {{ $t('batch.createBatch') }}
      </button>
    </div>

    <div v-else class="space-y-4">
      <div
        v-for="batch in batches"
        :key="batch.batch_id"
        class="bg-white rounded-2xl shadow-sm hover:shadow-md border border-gray-100 overflow-hidden transition-all"
      >
        <!-- 批次头部与主信息 -->
        <div class="p-5 sm:p-6">
          <div class="flex flex-col lg:flex-row lg:items-start justify-between gap-4">
            <!-- 左侧：标题、ID、路径与元信息 -->
            <div class="min-w-0 flex-1">
              <div class="flex flex-wrap items-center gap-2.5">
                <h2 class="text-lg font-bold text-gray-900 truncate max-w-md" :title="batch.name">
                  {{ batch.name }}
                </h2>
                <StatusBadge :status="batch.status" />
                <span class="inline-flex items-center gap-1 text-xs text-gray-400 font-mono bg-gray-50 px-2 py-0.5 rounded border border-gray-100">
                  {{ batch.batch_id.slice(0, 12) }}
                  <button
                    @click="copyText(batch.batch_id)"
                    class="text-gray-400 hover:text-primary-600 transition-colors"
                    :title="$t('common.copy')"
                  >
                    <Copy class="w-3 h-3" />
                  </button>
                </span>
              </div>

              <div class="mt-2 flex flex-wrap items-center gap-x-5 gap-y-1 text-xs text-gray-500">
                <span class="inline-flex items-center gap-1" :title="formatDateTime(batch.created_at)">
                  <Clock class="w-3.5 h-3.5 text-gray-400" />
                  {{ $t('batch.createdAt') }}: {{ formatRelativeTime(batch.created_at) }}
                </span>
                <span v-if="batch.completed_at" class="inline-flex items-center gap-1" :title="formatDateTime(batch.completed_at)">
                  <CheckCircle class="w-3.5 h-3.5 text-green-500" />
                  {{ $t('batch.completedAt') }}: {{ formatRelativeTime(batch.completed_at) }}
                </span>
                <span v-if="batch.source_root" class="inline-flex items-center gap-1 font-mono truncate max-w-xs" :title="batch.source_root">
                  <FolderOpen class="w-3.5 h-3.5 text-gray-400 flex-shrink-0" />
                  {{ batch.source_root }}
                </span>
                <span v-if="batch.progress?.total_pages" class="inline-flex items-center gap-1">
                  <FileText class="w-3.5 h-3.5 text-gray-400" />
                  {{ $t('batch.totalPages') }}: <strong class="text-gray-700">{{ batch.progress.total_pages }}</strong>
                </span>
                <span v-if="batch.progress?.avg_processing_seconds != null" class="inline-flex items-center gap-1">
                  <Gauge class="w-3.5 h-3.5 text-gray-400" />
                  {{ $t('batch.avgSpeed') }}:
                  <strong class="text-gray-700">
                    {{ $t('batch.secondsPerTask', { sec: Number(batch.progress.avg_processing_seconds).toFixed(1) }) }}
                  </strong>
                </span>
              </div>
            </div>

            <!-- 右侧：批次控制按钮 -->
            <div class="flex flex-wrap items-center gap-2 flex-shrink-0">
              <button
                v-if="(batch.progress?.failed ?? 0) > 0"
                @click="confirmRetryFailed(batch)"
                :disabled="isBatchActionLoading(batch.batch_id)"
                class="inline-flex items-center px-3 py-1.5 text-xs font-medium rounded-lg border border-blue-200 bg-blue-50 text-blue-700 hover:bg-blue-100 transition-colors disabled:opacity-50"
              >
                <RotateCw :class="{ 'animate-spin': isBatchActionLoading(batch.batch_id, 'retry') }" class="w-3.5 h-3.5 mr-1" />
                {{ $t('batch.retryFailed') }} ({{ batch.progress.failed }})
              </button>

              <button
                v-if="canPauseBatch(batch)"
                @click="confirmPauseBatch(batch)"
                :disabled="isBatchActionLoading(batch.batch_id)"
                class="inline-flex items-center px-3 py-1.5 text-xs font-medium rounded-lg border border-amber-200 bg-amber-50 text-amber-700 hover:bg-amber-100 transition-colors disabled:opacity-50"
              >
                <Pause class="w-3.5 h-3.5 mr-1" />
                {{ $t('batch.pause') }}
              </button>

              <button
                v-if="canResumeBatch(batch)"
                @click="handleResumeBatch(batch)"
                :disabled="isBatchActionLoading(batch.batch_id)"
                class="inline-flex items-center px-3 py-1.5 text-xs font-medium rounded-lg border border-green-200 bg-green-50 text-green-700 hover:bg-green-100 transition-colors disabled:opacity-50"
              >
                <Play class="w-3.5 h-3.5 mr-1" />
                {{ $t('batch.resume') }}
              </button>

              <button
                v-if="canCancelBatch(batch)"
                @click="confirmCancelBatch(batch)"
                :disabled="isBatchActionLoading(batch.batch_id)"
                class="inline-flex items-center px-3 py-1.5 text-xs font-medium rounded-lg border border-red-200 bg-red-50 text-red-700 hover:bg-red-100 transition-colors disabled:opacity-50"
              >
                <XCircle class="w-3.5 h-3.5 mr-1" />
                {{ $t('batch.cancel') }}
              </button>

              <button
                @click="handleExportCsv(batch)"
                :disabled="isBatchActionLoading(batch.batch_id, 'csv')"
                class="inline-flex items-center px-3 py-1.5 text-xs font-medium rounded-lg border border-gray-200 bg-white text-gray-700 hover:bg-gray-50 transition-colors disabled:opacity-50"
              >
                <Download class="w-3.5 h-3.5 mr-1" />
                {{ $t('batch.exportCsv') }}
              </button>

              <button
                @click="toggleBatchTasks(batch.batch_id)"
                class="inline-flex items-center px-3 py-1.5 text-xs font-medium rounded-lg border border-primary-200 bg-primary-50 text-primary-700 hover:bg-primary-100 transition-colors"
              >
                <ChevronUp v-if="expandedBatches[batch.batch_id]" class="w-3.5 h-3.5 mr-1" />
                <ChevronDown v-else class="w-3.5 h-3.5 mr-1" />
                {{ expandedBatches[batch.batch_id] ? $t('batch.hideTasks') : $t('batch.viewTasks') }}
              </button>
            </div>
          </div>

          <!-- 多段进度条与状态分布 -->
          <div class="mt-5">
            <div class="flex items-center justify-between text-xs mb-1.5">
              <span class="font-medium text-gray-600">{{ $t('batch.progress') }}</span>
              <span class="font-semibold text-gray-900">
                {{ batch.progress?.completed ?? 0 }} / {{ batch.progress?.total ?? 0 }}
                ({{ progressPercent(batch.progress) }}%)
              </span>
            </div>

            <div class="w-full h-2.5 bg-gray-100 rounded-full overflow-hidden flex">
              <div
                v-if="segmentPercent(batch.progress, batch.progress?.completed) > 0"
                class="bg-emerald-500 h-full transition-all duration-300"
                :style="{ width: segmentPercent(batch.progress, batch.progress?.completed) + '%' }"
                :title="`${$t('batch.completed')}: ${batch.progress?.completed ?? 0}`"
              ></div>
              <div
                v-if="segmentPercent(batch.progress, (batch.progress?.processing ?? 0) + (batch.progress?.merging ?? 0)) > 0"
                class="bg-amber-400 h-full transition-all duration-300 animate-pulse"
                :style="{ width: segmentPercent(batch.progress, (batch.progress?.processing ?? 0) + (batch.progress?.merging ?? 0)) + '%' }"
                :title="`${$t('batch.processing')}: ${(batch.progress?.processing ?? 0) + (batch.progress?.merging ?? 0)}`"
              ></div>
              <div
                v-if="segmentPercent(batch.progress, batch.progress?.failed) > 0"
                class="bg-red-500 h-full transition-all duration-300"
                :style="{ width: segmentPercent(batch.progress, batch.progress?.failed) + '%' }"
                :title="`${$t('batch.failed')}: ${batch.progress?.failed ?? 0}`"
              ></div>
              <div
                v-if="segmentPercent(batch.progress, batch.progress?.paused) > 0"
                class="bg-purple-400 h-full transition-all duration-300"
                :style="{ width: segmentPercent(batch.progress, batch.progress?.paused) + '%' }"
                :title="`${$t('batch.paused')}: ${batch.progress?.paused ?? 0}`"
              ></div>
              <div
                v-if="segmentPercent(batch.progress, batch.progress?.cancelled) > 0"
                class="bg-gray-400 h-full transition-all duration-300"
                :style="{ width: segmentPercent(batch.progress, batch.progress?.cancelled) + '%' }"
                :title="`${$t('batch.cancelled')}: ${batch.progress?.cancelled ?? 0}`"
              ></div>
            </div>

            <!-- 状态统计胶囊 -->
            <div class="mt-3 flex flex-wrap items-center gap-2 text-xs">
              <span class="px-2 py-0.5 rounded-md bg-gray-100 text-gray-700 font-medium">
                {{ $t('batch.totalTasks') }}: {{ batch.progress?.total ?? 0 }}
              </span>
              <span class="px-2 py-0.5 rounded-md bg-emerald-50 text-emerald-700 font-medium">
                {{ $t('batch.completed') }}: {{ batch.progress?.completed ?? 0 }}
              </span>
              <span class="px-2 py-0.5 rounded-md bg-amber-50 text-amber-700 font-medium">
                {{ $t('batch.processing') }}: {{ batch.progress?.processing ?? 0 }}
              </span>
              <span v-if="(batch.progress?.merging ?? 0) > 0" class="px-2 py-0.5 rounded-md bg-blue-50 text-blue-700 font-medium">
                {{ $t('batch.merging') }}: {{ batch.progress?.merging ?? 0 }}
              </span>
              <span class="px-2 py-0.5 rounded-md bg-slate-100 text-slate-700 font-medium">
                {{ $t('batch.pending') }}: {{ batch.progress?.pending ?? 0 }}
              </span>
              <span
                v-if="(batch.progress?.failed ?? 0) > 0"
                class="px-2 py-0.5 rounded-md bg-red-50 text-red-700 font-semibold"
              >
                {{ $t('batch.failed') }}: {{ batch.progress?.failed ?? 0 }}
              </span>
              <span
                v-if="(batch.progress?.paused ?? 0) > 0"
                class="px-2 py-0.5 rounded-md bg-purple-50 text-purple-700 font-medium"
              >
                {{ $t('batch.paused') }}: {{ batch.progress?.paused ?? 0 }}
              </span>
              <span
                v-if="(batch.progress?.cancelled ?? 0) > 0"
                class="px-2 py-0.5 rounded-md bg-gray-100 text-gray-500 font-medium"
              >
                {{ $t('batch.cancelled') }}: {{ batch.progress?.cancelled ?? 0 }}
              </span>
            </div>
          </div>
        </div>

        <!-- 展开的批次关联任务列表 -->
        <div
          v-if="expandedBatches[batch.batch_id]"
          class="border-t border-gray-100 bg-gray-50/70 px-5 sm:px-6 py-4"
        >
          <div class="flex items-center justify-between mb-3">
            <h3 class="text-xs font-semibold uppercase tracking-wider text-gray-500">
              {{ $t('task.taskList') }} ({{ (batchTasksMap[batch.batch_id] || []).length }})
            </h3>
            <button
              @click="loadBatchTasks(batch.batch_id)"
              :disabled="batchTasksLoading[batch.batch_id]"
              class="inline-flex items-center text-xs text-primary-600 hover:text-primary-700 font-medium"
            >
              <RefreshCw :class="{ 'animate-spin': batchTasksLoading[batch.batch_id] }" class="w-3.5 h-3.5 mr-1" />
              {{ $t('common.refresh') }}
            </button>
          </div>

          <div v-if="batchTasksLoading[batch.batch_id]" class="py-6 flex justify-center">
            <LoadingSpinner size="sm" :text="$t('batch.loadingTasks')" />
          </div>

          <div
            v-else-if="!batchTasksMap[batch.batch_id] || batchTasksMap[batch.batch_id].length === 0"
            class="py-6 text-center text-sm text-gray-400"
          >
            {{ $t('batch.noBatchTasks') }}
          </div>

          <div v-else class="overflow-x-auto bg-white rounded-xl border border-gray-200/80">
            <table class="min-w-full divide-y divide-gray-200 text-sm">
              <thead class="bg-gray-50">
                <tr>
                  <th class="px-4 py-2.5 text-left text-xs font-semibold text-gray-500 uppercase">{{ $t('task.fileName') }}</th>
                  <th class="px-4 py-2.5 text-left text-xs font-semibold text-gray-500 uppercase w-28">{{ $t('task.status') }}</th>
                  <th class="px-4 py-2.5 text-left text-xs font-semibold text-gray-500 uppercase w-36">{{ $t('task.backend') }}</th>
                  <th class="px-4 py-2.5 text-left text-xs font-semibold text-gray-500 uppercase w-36">{{ $t('task.timeInfo') }}</th>
                  <th class="px-4 py-2.5 text-right text-xs font-semibold text-gray-500 uppercase w-28">{{ $t('task.actions') }}</th>
                </tr>
              </thead>
              <tbody class="divide-y divide-gray-100">
                <tr v-for="task in batchTasksMap[batch.batch_id]" :key="task.task_id" class="hover:bg-gray-50/80">
                  <td class="px-4 py-2.5">
                    <div class="font-medium text-gray-900 truncate max-w-xs" :title="task.file_name">
                      {{ task.file_name }}
                    </div>
                    <div class="text-xs text-gray-400 font-mono">{{ task.task_id.slice(0, 8) }}</div>
                  </td>
                  <td class="px-4 py-2.5 whitespace-nowrap">
                    <StatusBadge :status="task.status" />
                  </td>
                  <td class="px-4 py-2.5 whitespace-nowrap text-xs text-gray-600">
                    {{ formatBackendName(task.backend) }}
                  </td>
                  <td class="px-4 py-2.5 whitespace-nowrap text-xs text-gray-500">
                    <div>{{ formatRelativeTime(task.created_at) }}</div>
                    <div v-if="task.completed_at" class="text-gray-400">
                      {{ formatDuration(task.created_at, task.completed_at) }}
                    </div>
                  </td>
                  <td class="px-4 py-2.5 whitespace-nowrap text-right">
                    <div class="inline-flex items-center gap-1">
                      <router-link
                        :to="`/tasks/${task.task_id}`"
                        class="p-1.5 rounded text-gray-500 hover:text-primary-600 hover:bg-primary-50"
                        :title="$t('task.viewDetail')"
                      >
                        <Eye class="w-4 h-4" />
                      </router-link>
                      <button
                        v-if="['pending', 'processing', 'paused'].includes(task.status)"
                        @click="handleCancelBatchTask(batch.batch_id, task)"
                        class="p-1.5 rounded text-gray-400 hover:text-red-600 hover:bg-red-50"
                        :title="$t('task.cancelTask')"
                      >
                        <XCircle class="w-4 h-4" />
                      </button>
                    </div>
                  </td>
                </tr>
              </tbody>
            </table>
          </div>
        </div>
      </div>

      <!-- 分页 -->
      <div
        v-if="total > pageSize"
        class="bg-white rounded-xl border border-gray-200 px-6 py-4 flex items-center justify-between shadow-sm"
      >
        <div class="text-xs text-gray-500 hidden sm:block">
          {{ $t('common.pagination', { start: (currentPage - 1) * pageSize + 1, end: Math.min(currentPage * pageSize, total), total }) }}
        </div>
        <div class="flex gap-2 w-full sm:w-auto justify-between sm:justify-end">
          <button
            @click="changePage(currentPage - 1)"
            :disabled="currentPage === 1"
            class="p-2 bg-white border border-gray-200 rounded-lg text-gray-600 hover:bg-gray-50 disabled:opacity-50"
          >
            <ChevronLeft class="w-4 h-4" />
          </button>
          <div class="flex items-center px-4 bg-white border border-gray-200 rounded-lg text-sm">
            <span class="font-medium text-gray-700">{{ currentPage }}</span>
            <span class="text-gray-400 mx-2">/</span>
            <span class="text-gray-500">{{ totalPages }}</span>
          </div>
          <button
            @click="changePage(currentPage + 1)"
            :disabled="currentPage >= totalPages"
            class="p-2 bg-white border border-gray-200 rounded-lg text-gray-600 hover:bg-gray-50 disabled:opacity-50"
          >
            <ChevronRight class="w-4 h-4" />
          </button>
        </div>
      </div>
    </div>

    <!-- 新建批次 Modal -->
    <div
      v-if="showCreateModal"
      class="fixed inset-0 bg-black/50 backdrop-blur-xs flex items-center justify-center z-50 p-4"
      @click.self="showCreateModal = false"
    >
      <div class="bg-white rounded-2xl shadow-2xl max-w-lg w-full p-6 animate-fade-in">
        <div class="flex items-center justify-between mb-5">
          <h3 class="text-lg font-bold text-gray-900 flex items-center gap-2">
            <Layers class="w-5 h-5 text-primary-600" />
            {{ $t('batch.createBatchTitle') }}
          </h3>
          <button @click="showCreateModal = false" class="p-1 text-gray-400 hover:text-gray-600 rounded-lg">
            <X class="w-5 h-5" />
          </button>
        </div>

        <form @submit.prevent="handleCreateBatch" class="space-y-4">
          <div>
            <label class="block text-sm font-medium text-gray-700 mb-1">
              {{ $t('batch.batchName') }} <span class="text-red-500">*</span>
            </label>
            <input
              v-model="createForm.name"
              type="text"
              required
              :placeholder="$t('batch.batchNamePlaceholder')"
              class="w-full px-3.5 py-2 border border-gray-300 rounded-xl text-sm focus:ring-2 focus:ring-primary-500 outline-none"
            />
          </div>

          <div>
            <label class="block text-sm font-medium text-gray-700 mb-1">
              {{ $t('batch.sourceRoot') }}
            </label>
            <input
              v-model="createForm.source_root"
              type="text"
              :placeholder="$t('batch.sourceRootPlaceholder')"
              class="w-full px-3.5 py-2 border border-gray-300 rounded-xl text-sm font-mono focus:ring-2 focus:ring-primary-500 outline-none"
            />
          </div>

          <div>
            <label class="block text-sm font-medium text-gray-700 mb-1">
              {{ $t('batch.outputRoot') }}
            </label>
            <input
              v-model="createForm.output_root"
              type="text"
              :placeholder="$t('batch.outputRootPlaceholder')"
              class="w-full px-3.5 py-2 border border-gray-300 rounded-xl text-sm font-mono focus:ring-2 focus:ring-primary-500 outline-none"
            />
          </div>

          <!-- 默认解析参数 -->
          <div class="border-t border-gray-100 pt-4">
            <p class="text-xs font-semibold uppercase tracking-wider text-gray-500 mb-3">
              {{ $t('batch.defaultOptions') }}
            </p>
            <div class="grid grid-cols-1 sm:grid-cols-2 gap-3">
              <div>
                <label class="block text-xs font-medium text-gray-600 mb-1">{{ $t('batch.defaultBackend') }}</label>
                <select
                  v-model="createForm.backend"
                  class="w-full px-3 py-2 border border-gray-300 rounded-lg text-sm bg-white"
                >
                  <option value="">auto</option>
                  <option value="hybrid-auto-engine">hybrid-auto-engine</option>
                  <option value="vlm-auto-engine">vlm-auto-engine</option>
                  <option value="pipeline">pipeline</option>
                  <option value="paddleocr-vl-vllm">paddleocr-vl-vllm</option>
                </select>
              </div>
              <div>
                <label class="block text-xs font-medium text-gray-600 mb-1">{{ $t('batch.defaultLang') }}</label>
                <select
                  v-model="createForm.lang"
                  class="w-full px-3 py-2 border border-gray-300 rounded-lg text-sm bg-white"
                >
                  <option value="ch">ch</option>
                  <option value="en">en</option>
                  <option value="auto">auto</option>
                </select>
              </div>
              <div>
                <label class="block text-xs font-medium text-gray-600 mb-1">{{ $t('batch.defaultMethod') }}</label>
                <select
                  v-model="createForm.method"
                  class="w-full px-3 py-2 border border-gray-300 rounded-lg text-sm bg-white"
                >
                  <option value="auto">auto</option>
                  <option value="ocr">ocr</option>
                  <option value="txt">txt</option>
                </select>
              </div>
              <div>
                <label class="block text-xs font-medium text-gray-600 mb-1">{{ $t('batch.defaultPriority') }}</label>
                <input
                  v-model.number="createForm.priority"
                  type="number"
                  min="0"
                  max="100"
                  class="w-full px-3 py-2 border border-gray-300 rounded-lg text-sm"
                />
              </div>
            </div>
          </div>

          <div class="flex justify-end gap-3 pt-4 border-t border-gray-100">
            <button
              type="button"
              @click="showCreateModal = false"
              class="px-4 py-2 text-sm font-medium text-gray-700 bg-gray-100 hover:bg-gray-200 rounded-xl transition-colors"
            >
              {{ $t('common.cancel') }}
            </button>
            <button
              type="submit"
              :disabled="creating || !createForm.name.trim()"
              class="px-5 py-2 text-sm font-semibold text-white bg-primary-600 hover:bg-primary-700 rounded-xl shadow-sm disabled:opacity-50"
            >
              {{ creating ? $t('batch.creating') : $t('batch.create') }}
            </button>
          </div>
        </form>
      </div>
    </div>

    <!-- 确认对话框 -->
    <ConfirmDialog
      v-model="showConfirmDialog"
      :title="confirmDialog.title"
      :message="confirmDialog.message"
      :type="confirmDialog.type"
      @confirm="executeConfirmedAction"
    />
  </div>
</template>

<script setup lang="ts">
import { ref, reactive, computed, watch, onMounted, onUnmounted } from 'vue'
import { useI18n } from 'vue-i18n'
import { batchApi, taskApi } from '@/api'
import type { BatchItem, BatchProgress, Task } from '@/api/types'
import { formatDateTime, formatRelativeTime, formatDuration, formatBackendName } from '@/utils/format'
import { showToast } from '@/utils/toast'
import StatusBadge from '@/components/StatusBadge.vue'
import LoadingSpinner from '@/components/LoadingSpinner.vue'
import ConfirmDialog from '@/components/ConfirmDialog.vue'
import {
  Layers,
  RefreshCw,
  Plus,
  Clock,
  CheckCircle,
  FolderOpen,
  FileText,
  Gauge,
  RotateCw,
  Pause,
  Play,
  XCircle,
  Download,
  ChevronDown,
  ChevronUp,
  ChevronLeft,
  ChevronRight,
  Copy,
  Eye,
  X,
} from 'lucide-vue-next'

const { t } = useI18n()

const batches = ref<BatchItem[]>([])
const total = ref(0)
const currentPage = ref(1)
const pageSize = 20
const statusFilter = ref('')
const loading = ref(false)
const autoRefresh = ref(false)
let refreshTimer: number | null = null

const totalPages = computed(() => Math.ceil(total.value / pageSize) || 1)

// 操作状态
const activeActionBatchId = ref<string | null>(null)
const activeActionType = ref<string | null>(null)

function isBatchActionLoading(batchId: string, actionType?: string): boolean {
  if (activeActionBatchId.value !== batchId) return false
  if (actionType && activeActionType.value !== actionType) return false
  return true
}

// 展开批次关联任务
const expandedBatches = reactive<Record<string, boolean>>({})
const batchTasksMap = reactive<Record<string, Task[]>>({})
const batchTasksLoading = reactive<Record<string, boolean>>({})

// 创建模态框
const showCreateModal = ref(false)
const creating = ref(false)
const createForm = reactive({
  name: '',
  source_root: '',
  output_root: '',
  backend: '',
  lang: 'ch',
  method: 'auto',
  priority: 0,
})

// 确认对话框
const showConfirmDialog = ref(false)
const confirmDialog = reactive({
  title: '',
  message: '',
  type: 'warning' as 'info' | 'warning' | 'danger',
})
let pendingAction: (() => Promise<void>) | null = null

function progressPercent(progress?: BatchProgress): number {
  if (!progress || !progress.total) return 0
  return Math.min(100, Math.round((progress.completed / progress.total) * 100))
}

function segmentPercent(progress: BatchProgress | undefined, value: number | undefined): number {
  if (!progress || !progress.total || !value) return 0
  return Math.min(100, (value / progress.total) * 100)
}

function canPauseBatch(batch: BatchItem): boolean {
  if (['completed', 'cancelled', 'paused'].includes(batch.status)) return false
  return (batch.progress?.pending ?? 0) > 0 || ['active', 'pending', 'processing', 'running'].includes(batch.status)
}

function canResumeBatch(batch: BatchItem): boolean {
  return batch.status === 'paused' || (batch.progress?.paused ?? 0) > 0
}

function canCancelBatch(batch: BatchItem): boolean {
  return !['completed', 'cancelled'].includes(batch.status)
}

async function fetchBatches(showLoading = false) {
  if (showLoading) loading.value = true
  try {
    const res = await batchApi.listBatches({
      page: currentPage.value,
      page_size: pageSize,
      status: statusFilter.value || undefined,
    })
    batches.value = res.batches || []
    total.value = res.total ?? batches.value.length
  } catch (err: any) {
    console.error('Failed to load batches:', err)
    showToast({ message: err.response?.data?.detail || t('batch.loadFailed'), type: 'error' })
  } finally {
    loading.value = false
  }
}

function handleFilterChange() {
  currentPage.value = 1
  fetchBatches(true)
}

function changePage(page: number) {
  if (page >= 1 && page <= totalPages.value) {
    currentPage.value = page
    fetchBatches(true)
    window.scrollTo({ top: 0, behavior: 'smooth' })
  }
}

function openCreateModal() {
  createForm.name = ''
  createForm.source_root = ''
  createForm.output_root = ''
  createForm.backend = ''
  createForm.lang = 'ch'
  createForm.method = 'auto'
  createForm.priority = 0
  showCreateModal.value = true
}

async function handleCreateBatch() {
  if (!createForm.name.trim()) return
  creating.value = true
  try {
    const defaultOptions: Record<string, any> = {}
    if (createForm.backend) defaultOptions.backend = createForm.backend
    if (createForm.lang) defaultOptions.lang = createForm.lang
    if (createForm.method) defaultOptions.method = createForm.method
    if (createForm.priority) defaultOptions.priority = createForm.priority

    await batchApi.createBatch({
      name: createForm.name.trim(),
      source_root: createForm.source_root.trim() || undefined,
      output_root: createForm.output_root.trim() || undefined,
      default_options: Object.keys(defaultOptions).length > 0 ? defaultOptions : undefined,
    })
    showCreateModal.value = false
    showToast({ message: t('batch.createSuccess'), type: 'success' })
    currentPage.value = 1
    await fetchBatches(true)
  } catch (err: any) {
    console.error('Failed to create batch:', err)
    showToast({ message: err.response?.data?.detail || t('batch.createFailed'), type: 'error' })
  } finally {
    creating.value = false
  }
}

async function loadBatchTasks(batchId: string) {
  batchTasksLoading[batchId] = true
  try {
    const res = await batchApi.getBatch(batchId)
    batchTasksMap[batchId] = res.tasks || []
    // 顺带更新该批次的最新进度信息
    if (res.batch) {
      const idx = batches.value.findIndex((b) => b.batch_id === batchId)
      if (idx !== -1) batches.value[idx] = res.batch
    }
  } catch (err: any) {
    console.error('Failed to load batch detail:', err)
    showToast({ message: err.response?.data?.detail || t('batch.loadFailed'), type: 'error' })
  } finally {
    batchTasksLoading[batchId] = false
  }
}

async function toggleBatchTasks(batchId: string) {
  const next = !expandedBatches[batchId]
  expandedBatches[batchId] = next
  if (next) {
    await loadBatchTasks(batchId)
  }
}

function confirmRetryFailed(batch: BatchItem) {
  confirmDialog.title = t('batch.retryFailed')
  confirmDialog.message = t('batch.confirmRetryFailed', {
    name: batch.name,
    count: batch.progress?.failed ?? 0,
  })
  confirmDialog.type = 'info'
  pendingAction = async () => {
    activeActionBatchId.value = batch.batch_id
    activeActionType.value = 'retry'
    try {
      const res = await batchApi.retryFailedBatch(batch.batch_id)
      showToast({
        message: t('batch.retrySuccess', { count: res.retried_count ?? batch.progress?.failed ?? 0 }),
        type: 'success',
      })
      await fetchBatches()
      if (expandedBatches[batch.batch_id]) await loadBatchTasks(batch.batch_id)
    } catch (err: any) {
      showToast({ message: err.response?.data?.detail || t('batch.actionFailed'), type: 'error' })
    } finally {
      activeActionBatchId.value = null
      activeActionType.value = null
    }
  }
  showConfirmDialog.value = true
}

function confirmPauseBatch(batch: BatchItem) {
  confirmDialog.title = t('batch.pause')
  confirmDialog.message = t('batch.confirmPause', { name: batch.name })
  confirmDialog.type = 'warning'
  pendingAction = async () => {
    activeActionBatchId.value = batch.batch_id
    activeActionType.value = 'pause'
    try {
      await batchApi.pauseBatch(batch.batch_id)
      showToast({ message: t('batch.pauseSuccess'), type: 'success' })
      await fetchBatches()
      if (expandedBatches[batch.batch_id]) await loadBatchTasks(batch.batch_id)
    } catch (err: any) {
      showToast({ message: err.response?.data?.detail || t('batch.actionFailed'), type: 'error' })
    } finally {
      activeActionBatchId.value = null
      activeActionType.value = null
    }
  }
  showConfirmDialog.value = true
}

async function handleResumeBatch(batch: BatchItem) {
  activeActionBatchId.value = batch.batch_id
  activeActionType.value = 'resume'
  try {
    await batchApi.resumeBatch(batch.batch_id)
    showToast({ message: t('batch.resumeSuccess'), type: 'success' })
    await fetchBatches()
    if (expandedBatches[batch.batch_id]) await loadBatchTasks(batch.batch_id)
  } catch (err: any) {
    showToast({ message: err.response?.data?.detail || t('batch.actionFailed'), type: 'error' })
  } finally {
    activeActionBatchId.value = null
    activeActionType.value = null
  }
}

function confirmCancelBatch(batch: BatchItem) {
  confirmDialog.title = t('batch.cancel')
  confirmDialog.message = t('batch.confirmCancel', { name: batch.name })
  confirmDialog.type = 'danger'
  pendingAction = async () => {
    activeActionBatchId.value = batch.batch_id
    activeActionType.value = 'cancel'
    try {
      await batchApi.cancelBatch(batch.batch_id)
      showToast({ message: t('batch.cancelSuccess'), type: 'success' })
      await fetchBatches()
      if (expandedBatches[batch.batch_id]) await loadBatchTasks(batch.batch_id)
    } catch (err: any) {
      showToast({ message: err.response?.data?.detail || t('batch.actionFailed'), type: 'error' })
    } finally {
      activeActionBatchId.value = null
      activeActionType.value = null
    }
  }
  showConfirmDialog.value = true
}

async function handleExportCsv(batch: BatchItem) {
  activeActionBatchId.value = batch.batch_id
  activeActionType.value = 'csv'
  try {
    const { blob, fileName } = await batchApi.downloadBatchSummaryCsv(batch.batch_id)
    const url = URL.createObjectURL(blob)
    const link = document.createElement('a')
    link.href = url
    link.download = fileName
    document.body.appendChild(link)
    link.click()
    document.body.removeChild(link)
    URL.revokeObjectURL(url)
    showToast({ message: t('batch.exportSuccess'), type: 'success' })
  } catch (err: any) {
    console.error('Failed to export batch CSV:', err)
    showToast({ message: err.response?.data?.detail || t('batch.exportFailed'), type: 'error' })
  } finally {
    activeActionBatchId.value = null
    activeActionType.value = null
  }
}

function handleCancelBatchTask(batchId: string, task: Task) {
  confirmDialog.title = t('task.cancelTask')
  confirmDialog.message =
    task.status === 'processing' ? t('task.cancelProcessingWarning') : t('task.confirmCancel')
  confirmDialog.type = 'danger'
  pendingAction = async () => {
    try {
      await taskApi.cancelTask(task.task_id)
      showToast({ message: t('task.cancelSuccess'), type: 'success' })
      await loadBatchTasks(batchId)
      await fetchBatches()
    } catch (err: any) {
      showToast({ message: err.response?.data?.detail || t('task.cancelFailed'), type: 'error' })
    }
  }
  showConfirmDialog.value = true
}

async function executeConfirmedAction() {
  if (!pendingAction) return
  try {
    await pendingAction()
  } finally {
    pendingAction = null
  }
}

async function copyText(text: string) {
  try {
    await navigator.clipboard.writeText(text)
    showToast({ message: t('common.copy') + ' ' + t('common.success'), type: 'success' })
  } catch {
    showToast({ message: t('apiKey.copyFailed'), type: 'error' })
  }
}

watch(autoRefresh, (enabled) => {
  if (enabled) {
    fetchBatches(false)
    refreshTimer = window.setInterval(() => {
      if (!document.hidden) fetchBatches(false)
    }, 5000)
  } else if (refreshTimer) {
    clearInterval(refreshTimer)
    refreshTimer = null
  }
})

onMounted(() => {
  fetchBatches(true)
})

onUnmounted(() => {
  if (refreshTimer) {
    clearInterval(refreshTimer)
    refreshTimer = null
  }
})
</script>

<style scoped>
.animate-fade-in {
  animation: fadeIn 0.35s ease-out;
}
@keyframes fadeIn {
  from {
    opacity: 0;
    transform: translateY(8px);
  }
  to {
    opacity: 1;
    transform: translateY(0);
  }
}
</style>
