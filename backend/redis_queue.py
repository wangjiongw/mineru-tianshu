"""
MinerU Tianshu - Redis Task Queue
天枢 Redis 任务队列

高性能任务队列实现，用于解决 SQLite 单写锁瓶颈
支持优先级队列、可靠投递、水平扩展

架构:
    - Redis Sorted Set 实现优先级队列
    - Processing Set 跟踪进行中的任务
    - SQLite 仍保留任务元数据存储（历史记录、结果）
"""

import os
import time
import json
from datetime import datetime, timezone
from typing import Optional, Dict, List, Sequence, Set
from dataclasses import dataclass
from loguru import logger

try:
    import redis

    REDIS_AVAILABLE = True
except ImportError:
    REDIS_AVAILABLE = False
    logger.warning("⚠️  redis package not installed. Run: pip install redis")


KNOWN_CAPABILITIES = ("mineru-hybrid", "mineru-vlm", "mineru-pipeline", "default")


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        return int(raw.strip())
    except ValueError:
        return default


def capability_for_backend(backend: Optional[str]) -> str:
    """Map a task backend name to its scheduling capability queue name."""
    normalized = (backend or "").strip().lower()
    if "hybrid" in normalized:
        return "mineru-hybrid"
    if "vlm" in normalized and "paddleocr" not in normalized:
        return "mineru-vlm"
    if "pipeline" in normalized:
        return "mineru-pipeline"
    return "default"


def extract_group_id(task_data: Optional[Dict]) -> Optional[str]:
    """Extract fair-scheduling group identifier (batch_id / user_id / parent_task_id)."""
    if not isinstance(task_data, dict):
        return None
    for field in ("group_id", "batch_id", "user_id", "parent_task_id"):
        value = task_data.get(field)
        if value is not None:
            text = str(value).strip()
            if text:
                return text
    return None


def _parse_timestamp(value) -> Optional[float]:
    if value is None or value == "":
        return None
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    if isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            return float(text)
        except ValueError:
            pass
        try:
            iso = text[:-1] + "+00:00" if text.endswith("Z") else text
            dt = datetime.fromisoformat(iso)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            return dt.timestamp()
        except ValueError:
            return None
    return None


@dataclass
class RedisConfig:
    """Redis 配置"""

    host: str = "localhost"
    port: int = 6379
    db: int = 0
    password: Optional[str] = None
    socket_timeout: float = 5.0
    socket_connect_timeout: float = 5.0
    retry_on_timeout: bool = True

    # 实例与调度特性配置
    instance_id: str = "default"
    capability_routing: bool = False
    fair_scheduler_max_inflight_per_group: int = 3

    # 队列配置
    queue_key: str = "tianshu:task_queue"  # 优先级队列 (Sorted Set)
    processing_key: str = "tianshu:processing"  # 处理中任务 (Hash)
    claim_maintenance_key: str = "tianshu:claim_maintenance"  # claim/reconcile maintenance metadata
    claim_pause_key: str = "tianshu:claim_pause"  # explicit claim pause flag
    task_data_prefix: str = "tianshu:task:"  # 任务数据前缀 (Hash)
    cancel_key: str = ""  # 取消标记集合 (Set): tianshu:cancel:{instance_id}
    workers_key: str = ""  # Worker 实时遥测注册表 (Hash): tianshu:workers:{instance_id}
    group_inflight_key: str = ""  # 公平调度分组在途计数 (Hash): tianshu:group_inflight:{instance_id}

    # 超时配置
    task_timeout_seconds: int = 3600  # 任务超时时间 (1小时)
    claim_visibility_seconds: int = 300  # 任务可见性超时 (5分钟)

    def __post_init__(self) -> None:
        inst = (self.instance_id or "default").strip() or "default"
        self.instance_id = inst
        if not self.cancel_key:
            self.cancel_key = f"tianshu:cancel:{inst}"
        if not self.workers_key:
            self.workers_key = f"tianshu:workers:{inst}"
        if not self.group_inflight_key:
            self.group_inflight_key = f"tianshu:group_inflight:{inst}"

    @classmethod
    def from_env(cls) -> "RedisConfig":
        """从环境变量加载配置"""
        instance_id = (
            os.getenv("TIANSHU_INSTANCE_ID")
            or os.getenv("INSTANCE_ID")
            or "default"
        ).strip() or "default"
        return cls(
            host=os.getenv("REDIS_HOST", "localhost"),
            port=int(os.getenv("REDIS_PORT", "6379")),
            db=int(os.getenv("REDIS_DB", "0")),
            password=os.getenv("REDIS_PASSWORD") or None,
            instance_id=instance_id,
            capability_routing=_env_bool("REDIS_CAPABILITY_ROUTING", False),
            fair_scheduler_max_inflight_per_group=_env_int("FAIR_SCHEDULER_MAX_INFLIGHT_PER_GROUP", 3),
            queue_key=os.getenv("REDIS_QUEUE_KEY", "tianshu:task_queue"),
            processing_key=os.getenv("REDIS_PROCESSING_KEY", "tianshu:processing"),
            claim_maintenance_key=os.getenv("REDIS_CLAIM_MAINTENANCE_KEY", "tianshu:claim_maintenance"),
            claim_pause_key=os.getenv("REDIS_CLAIM_PAUSE_KEY", "tianshu:claim_pause"),
            cancel_key=os.getenv("REDIS_CANCEL_KEY") or f"tianshu:cancel:{instance_id}",
            workers_key=os.getenv("REDIS_WORKERS_KEY") or f"tianshu:workers:{instance_id}",
            group_inflight_key=os.getenv("REDIS_GROUP_INFLIGHT_KEY") or f"tianshu:group_inflight:{instance_id}",
            task_timeout_seconds=int(os.getenv("REDIS_TASK_TIMEOUT", "3600")),
        )


@dataclass
class QueueClaim:
    """Result of a Redis queue claim."""

    status: str
    task_id: Optional[str] = None
    error: Optional[str] = None

    @property
    def claimed(self) -> bool:
        return self.status == "claimed" and self.task_id is not None


class RedisTaskQueue:
    """
    Redis 任务队列

    使用 Sorted Set 实现优先级队列:
        - score = -priority * 1e10 + timestamp (优先级高的先出，同优先级按时间)
        - BZPOPMIN 阻塞获取最高优先级任务

    可靠投递:
        - 任务从 queue 移动到 processing set
        - Worker 心跳更新处理时间
        - 超时任务自动重新入队
    """

    def __init__(self, config: Optional[RedisConfig] = None):
        """
        初始化 Redis 队列

        Args:
            config: Redis 配置，默认从环境变量加载
        """
        if not REDIS_AVAILABLE:
            raise RuntimeError("redis package not installed. Run: pip install redis")

        self.config = config or RedisConfig.from_env()
        self._client: Optional[redis.Redis] = None
        self._connected = False
        self._claim_script_sha: Optional[str] = None

    @property
    def client(self) -> redis.Redis:
        """获取 Redis 客户端（延迟连接）"""
        if self._client is None:
            self._client = redis.Redis(
                host=self.config.host,
                port=self.config.port,
                db=self.config.db,
                password=self.config.password,
                socket_timeout=self.config.socket_timeout,
                socket_connect_timeout=self.config.socket_connect_timeout,
                retry_on_timeout=self.config.retry_on_timeout,
                decode_responses=True,
            )
        return self._client

    def is_available(self) -> bool:
        """检查 Redis 是否可用"""
        try:
            self.client.ping()
            self._connected = True
            return True
        except Exception as e:
            logger.warning(f"Redis not available: {e}")
            self._connected = False
            return False

    def _claim_script(self) -> str:
        return """
if redis.call('GET', KEYS[4]) then
  return { 'maintenance', false }
end
local item = redis.call('ZRANGE', KEYS[1], 0, 0, 'WITHSCORES')
if #item == 0 then
  return { 'empty', false }
end
local task_id = item[1]
local removed = redis.call('ZREM', KEYS[1], task_id)
if removed == 0 then
  return { 'empty', false }
end
redis.call('HSET', KEYS[2], task_id, ARGV[1])
redis.call('HSET', KEYS[3], 'last_claimed_at', ARGV[2], 'last_worker_id', ARGV[3])
return { 'claimed', task_id }
"""

    def _iter_hash_entries(self, key: str):
        """Iterate Redis hash entries using HSCAN when available, falling back to HGETALL."""
        client = self.client
        if hasattr(client, "hscan_iter"):
            for item in client.hscan_iter(key):
                yield item
            return
        if hasattr(client, "hscan"):
            cursor = 0
            while True:
                cursor, entries = client.hscan(key, cursor=cursor)
                for item in entries.items():
                    yield item
                if not cursor:
                    return
        if hasattr(client, "hgetall"):
            for item in client.hgetall(key).items():
                yield item

    def queue_key_for_capability(self, capability: Optional[str] = None) -> str:
        """Resolve Redis sorted-set key for a capability when capability routing is enabled."""
        if getattr(self.config, "capability_routing", False) and capability:
            return f"{self.config.queue_key}:{capability}"
        return self.config.queue_key

    def _candidate_queue_keys(self, capabilities: Optional[Sequence[str]] = None) -> List[str]:
        if not getattr(self.config, "capability_routing", False):
            return [self.config.queue_key]
        keys: List[str] = []
        if capabilities is not None:
            for cap in capabilities:
                if not cap:
                    continue
                qkey = self.queue_key_for_capability(cap)
                if qkey not in keys:
                    keys.append(qkey)
            return keys or [self.config.queue_key]
        for cap in KNOWN_CAPABILITIES:
            qkey = self.queue_key_for_capability(cap)
            if qkey not in keys:
                keys.append(qkey)
        if self.config.queue_key not in keys:
            keys.append(self.config.queue_key)
        return keys

    def _get_task_meta(self, task_id: str) -> Dict[str, str]:
        task_key = f"{self.config.task_data_prefix}{task_id}"
        if not hasattr(self.client, "hget"):
            return {}
        meta: Dict[str, str] = {}
        for field in ("priority", "capability", "group_id", "data"):
            val = self.client.hget(task_key, field)
            if val is not None:
                meta[field] = val.decode() if isinstance(val, bytes) else str(val)
        return meta

    def _get_task_group_id(self, task_id: str) -> Optional[str]:
        meta = self._get_task_meta(task_id)
        if meta.get("group_id"):
            return meta["group_id"]
        if meta.get("data"):
            try:
                parsed = json.loads(meta["data"])
                return extract_group_id(parsed)
            except (TypeError, json.JSONDecodeError):
                pass
        return None

    def _get_processing_entry(self, task_id: str) -> Dict:
        if not hasattr(self.client, "hget"):
            return {}
        raw = self.client.hget(self.config.processing_key, task_id)
        if raw is None:
            return {}
        if isinstance(raw, bytes):
            raw = raw.decode()
        try:
            parsed = json.loads(raw)
            return parsed if isinstance(parsed, dict) else {}
        except (TypeError, json.JSONDecodeError):
            return {}

    # ------------------------------------------------------------------
    # Fair scheduling / in-flight group quota helpers
    # ------------------------------------------------------------------
    def get_group_inflight(self, group_id: str) -> int:
        if not group_id:
            return 0
        try:
            raw = self.client.hget(self.config.group_inflight_key, group_id)
            return max(int(raw or 0), 0)
        except Exception:
            return 0

    def get_all_group_inflight(self) -> Dict[str, int]:
        counts: Dict[str, int] = {}
        try:
            if hasattr(self.client, "hlen") and self.client.hlen(self.config.group_inflight_key) == 0:
                return counts
            for group_id, raw_val in self._iter_hash_entries(self.config.group_inflight_key):
                gid = group_id.decode() if isinstance(group_id, bytes) else str(group_id)
                try:
                    val = int(raw_val or 0)
                except (TypeError, ValueError):
                    val = 0
                if val > 0:
                    counts[gid] = val
        except Exception as e:
            logger.debug(f"Failed to read group inflight counts: {e}")
        return counts

    def get_saturated_groups(self, max_inflight: Optional[int] = None) -> Set[str]:
        limit = (
            self.config.fair_scheduler_max_inflight_per_group
            if max_inflight is None
            else int(max_inflight)
        )
        if limit <= 0:
            return set()
        return {gid for gid, count in self.get_all_group_inflight().items() if count >= limit}

    def is_group_saturated(self, group_id: Optional[str], max_inflight: Optional[int] = None) -> bool:
        if not group_id:
            return False
        limit = (
            self.config.fair_scheduler_max_inflight_per_group
            if max_inflight is None
            else int(max_inflight)
        )
        if limit <= 0:
            return False
        return self.get_group_inflight(group_id) >= limit

    def increment_group_inflight(self, group_id: Optional[str]) -> int:
        if not group_id:
            return 0
        try:
            if hasattr(self.client, "hincrby"):
                return int(self.client.hincrby(self.config.group_inflight_key, group_id, 1))
            new_val = self.get_group_inflight(group_id) + 1
            self.client.hset(self.config.group_inflight_key, group_id, str(new_val))
            return new_val
        except Exception as e:
            logger.debug(f"Failed to increment group inflight for {group_id}: {e}")
            return 0

    def decrement_group_inflight(self, group_id: Optional[str]) -> int:
        if not group_id:
            return 0
        try:
            if hasattr(self.client, "hincrby"):
                new_val = int(self.client.hincrby(self.config.group_inflight_key, group_id, -1))
            else:
                new_val = self.get_group_inflight(group_id) - 1
                if new_val > 0:
                    self.client.hset(self.config.group_inflight_key, group_id, str(new_val))
            if new_val <= 0:
                self.client.hdel(self.config.group_inflight_key, group_id)
                return 0
            return new_val
        except Exception as e:
            logger.debug(f"Failed to decrement group inflight for {group_id}: {e}")
            return 0

    # ------------------------------------------------------------------
    # Running-task cancellation primitives
    # ------------------------------------------------------------------
    def request_cancel(self, task_id: str) -> bool:
        """Mark a running task for cooperative/subprocess cancellation."""
        try:
            self.client.sadd(self.config.cancel_key, task_id)
            return True
        except Exception as e:
            logger.error(f"❌ Failed to request cancel for task {task_id}: {e}")
            return False

    def is_cancel_requested(self, task_id: str) -> bool:
        """Check whether cancellation has been requested for task_id."""
        if not task_id:
            return False
        try:
            return bool(self.client.sismember(self.config.cancel_key, task_id))
        except Exception as e:
            logger.debug(f"Failed to check cancel status for task {task_id}: {e}")
            return False

    def clear_cancel(self, task_id: str) -> bool:
        """Remove cancellation flag for task_id."""
        if not task_id:
            return False
        try:
            return bool(self.client.srem(self.config.cancel_key, task_id))
        except Exception as e:
            logger.error(f"❌ Failed to clear cancel for task {task_id}: {e}")
            return False

    # ------------------------------------------------------------------
    # Live Worker telemetry registry
    # ------------------------------------------------------------------
    def report_worker_status(self, worker_id: str, payload: Dict, ttl: int = 60) -> bool:
        """Upsert a worker's live telemetry payload into Redis hash."""
        try:
            record = dict(payload or {})
            record["worker_id"] = worker_id
            if "updated_at" not in record or record["updated_at"] is None:
                record["updated_at"] = time.time()
            record["ttl"] = int(ttl)
            self.client.hset(self.config.workers_key, worker_id, json.dumps(record, ensure_ascii=False))
            if ttl and ttl > 0 and hasattr(self.client, "expire"):
                try:
                    self.client.expire(self.config.workers_key, max(int(ttl) * 3, 120))
                except Exception:
                    pass
            return True
        except Exception as e:
            logger.warning(f"⚠️ Failed to report worker status for {worker_id}: {e}")
            return False

    def list_worker_statuses(self, max_age_seconds: Optional[float] = 60) -> List[Dict]:
        """Return fresh worker telemetry records from Redis."""
        now = time.time()
        workers: List[Dict] = []
        try:
            for worker_id, raw_val in self._iter_hash_entries(self.config.workers_key):
                wid = worker_id.decode() if isinstance(worker_id, bytes) else str(worker_id)
                raw_text = raw_val.decode() if isinstance(raw_val, bytes) else raw_val
                try:
                    record = json.loads(raw_text)
                except (TypeError, json.JSONDecodeError):
                    continue
                if not isinstance(record, dict):
                    continue
                record.setdefault("worker_id", wid)
                if max_age_seconds is not None and max_age_seconds > 0:
                    updated_ts = _parse_timestamp(record.get("updated_at"))
                    if updated_ts is None or (now - updated_ts) > max_age_seconds:
                        continue
                workers.append(record)
        except Exception as e:
            logger.warning(f"⚠️ Failed to list worker statuses: {e}")
            return []

        workers.sort(
            key=lambda item: (
                int(item["npu_index"]) if isinstance(item.get("npu_index"), int) else 999,
                str(item.get("worker_id", "")),
            )
        )
        return workers

    def remove_worker_status(self, worker_id: str) -> bool:
        """Remove a worker entry from the live telemetry registry."""
        try:
            return bool(self.client.hdel(self.config.workers_key, worker_id))
        except Exception as e:
            logger.warning(f"⚠️ Failed to remove worker status for {worker_id}: {e}")
            return False

    def _claim_from_queue_atomic(self, queue_key: str, worker_id: str) -> QueueClaim:
        now = time.time()
        processing_data = json.dumps({"worker_id": worker_id, "claimed_at": now})
        if self._claim_script_sha is None:
            self._claim_script_sha = self.client.script_load(self._claim_script())

        result = self.client.evalsha(
            self._claim_script_sha,
            4,
            queue_key,
            self.config.processing_key,
            self.config.claim_maintenance_key,
            self.config.claim_pause_key,
            processing_data,
            str(now),
            worker_id,
        )
        status = result[0] if result else "empty"
        if status == "claimed":
            task_id = result[1]
            group_id = self._get_task_group_id(task_id)
            if group_id:
                updated_processing = json.dumps(
                    {"worker_id": worker_id, "claimed_at": now, "group_id": group_id}
                )
                self.client.hset(self.config.processing_key, task_id, updated_processing)
                self.increment_group_inflight(group_id)
            logger.debug(f"📤 Task {task_id} claimed by worker {worker_id}")
            return QueueClaim(status="claimed", task_id=task_id)
        if status == "maintenance":
            return QueueClaim(status="maintenance")
        return QueueClaim(status="empty")

    def _claim_from_queue_fair(
        self,
        queue_key: str,
        worker_id: str,
        saturated_groups: Set[str],
        scan_limit: int = 100,
    ) -> QueueClaim:
        if self.client.get(self.config.claim_pause_key):
            return QueueClaim(status="maintenance")
        if not hasattr(self.client, "zrange"):
            return self._claim_from_queue_atomic(queue_key, worker_id)

        candidates = self.client.zrange(queue_key, 0, max(int(scan_limit) - 1, 0))
        if not candidates:
            return QueueClaim(status="empty")

        now = time.time()
        for raw_task_id in candidates:
            task_id = raw_task_id.decode() if isinstance(raw_task_id, bytes) else str(raw_task_id)
            group_id = self._get_task_group_id(task_id)
            if group_id and group_id in saturated_groups:
                continue
            removed = self.client.zrem(queue_key, task_id)
            if not removed:
                continue
            entry = {"worker_id": worker_id, "claimed_at": now}
            if group_id:
                entry["group_id"] = group_id
            self.client.hset(self.config.processing_key, task_id, json.dumps(entry))
            self.client.hset(
                self.config.claim_maintenance_key,
                mapping={"last_claimed_at": str(now), "last_worker_id": worker_id},
            )
            if group_id:
                self.increment_group_inflight(group_id)
            logger.debug(f"📤 Task {task_id} claimed fairly by worker {worker_id} (group={group_id})")
            return QueueClaim(status="claimed", task_id=task_id)

        return QueueClaim(status="empty")

    def claim(
        self,
        worker_id: str,
        timeout: float = 1.0,
        capabilities: Optional[Sequence[str]] = None,
        fair: bool = True,
        max_inflight_per_group: Optional[int] = None,
        scan_limit: int = 100,
    ) -> QueueClaim:
        """Atomically move one eligible task from the sorted queue into processing."""
        queue_keys = self._candidate_queue_keys(capabilities)
        saturated_groups = self.get_saturated_groups(max_inflight_per_group) if fair else set()

        while True:
            try:
                for queue_key in queue_keys:
                    if saturated_groups:
                        claim_result = self._claim_from_queue_fair(
                            queue_key,
                            worker_id,
                            saturated_groups,
                            scan_limit=scan_limit,
                        )
                    else:
                        claim_result = self._claim_from_queue_atomic(queue_key, worker_id)

                    if claim_result.status in ("claimed", "maintenance"):
                        return claim_result
                return QueueClaim(status="empty")
            except Exception as e:
                if e.__class__.__name__ == "NoScriptError" or "NOSCRIPT" in str(e).upper():
                    self._claim_script_sha = None
                    continue
                logger.error(f"❌ Failed to claim task: {e}")
                self._connected = False
                return QueueClaim(status="unavailable", error=str(e))

    def set_claim_maintenance(self, reason: str = "maintenance") -> bool:
        """Pause new Redis claims without altering queue metadata."""
        try:
            self.client.set(self.config.claim_pause_key, reason)
            self.client.hset(self.config.claim_maintenance_key, mapping={"paused_at": str(time.time()), "pause_reason": reason})
            return True
        except Exception as e:
            logger.error(f"❌ Failed to pause Redis claims: {e}")
            return False

    def clear_claim_maintenance(self) -> bool:
        """Resume Redis claims."""
        try:
            self.client.delete(self.config.claim_pause_key)
            self.client.hset(self.config.claim_maintenance_key, mapping={"resumed_at": str(time.time())})
            return True
        except Exception as e:
            logger.error(f"❌ Failed to resume Redis claims: {e}")
            return False

    def is_claim_maintenance(self) -> bool:
        """Return whether new Redis claims are paused."""
        try:
            return bool(self.client.get(self.config.claim_pause_key))
        except Exception as e:
            logger.error(f"❌ Failed to read Redis claim maintenance flag: {e}")
            return False

    def enqueue(
        self,
        task_id: str,
        priority: int = 0,
        task_data: Optional[Dict] = None,
        capability: Optional[str] = None,
        group_id: Optional[str] = None,
    ) -> bool:
        """
        将任务加入队列

        Args:
            task_id: 任务ID
            priority: 优先级（数字越大越优先）
            task_data: 任务数据（可选，用于快速访问）
            capability: 可选能力队列标签（启用 REDIS_CAPABILITY_ROUTING 时生效）
            group_id: 可选公平调度分组标识（batch_id / user_id）

        Returns:
            bool: 是否成功入队
        """
        try:
            # 计算分数：优先级高的先出，同优先级按时间先后
            # score = -priority * 1e10 + timestamp
            timestamp = time.time()
            score = -priority * 1e10 + timestamp

            resolved_cap = (
                capability
                or (task_data.get("capability") if isinstance(task_data, dict) else None)
                or capability_for_backend(task_data.get("backend") if isinstance(task_data, dict) else None)
            )
            resolved_group = group_id or extract_group_id(task_data)
            target_queue_key = self.queue_key_for_capability(resolved_cap)

            pipe = self.client.pipeline()

            # 添加到优先级队列
            pipe.zadd(target_queue_key, {task_id: score})

            # 存储任务数据（用于快速访问、能力队列重入队、公平调度）
            if task_data or resolved_group or getattr(self.config, "capability_routing", False):
                task_key = f"{self.config.task_data_prefix}{task_id}"
                mapping = {
                    "task_id": task_id,
                    "priority": str(priority),
                    "enqueued_at": str(timestamp),
                    "capability": resolved_cap,
                }
                if resolved_group:
                    mapping["group_id"] = str(resolved_group)
                if task_data:
                    mapping["data"] = json.dumps(task_data)
                pipe.hset(task_key, mapping=mapping)
                # 设置过期时间（任务超时后自动清理）
                pipe.expire(task_key, self.config.task_timeout_seconds)

            pipe.execute()
            logger.debug(
                f"📥 Task {task_id} enqueued to {target_queue_key} "
                f"with priority {priority} (cap={resolved_cap}, group={resolved_group})"
            )
            return True

        except Exception as e:
            logger.error(f"❌ Failed to enqueue task {task_id}: {e}")
            return False

    def remove_pending(self, task_id: str) -> bool:
        """从待处理队列中移除任务（暂停或取消时使用）"""
        try:
            keys_to_remove = [self.config.queue_key]
            if getattr(self.config, "capability_routing", False):
                meta_cap = self._get_task_meta(task_id).get("capability")
                for cap in ([meta_cap] if meta_cap else []) + list(KNOWN_CAPABILITIES):
                    qkey = self.queue_key_for_capability(cap)
                    if qkey not in keys_to_remove:
                        keys_to_remove.append(qkey)

            pipe = self.client.pipeline()
            for qkey in keys_to_remove:
                pipe.zrem(qkey, task_id)
            pipe.delete(f"{self.config.task_data_prefix}{task_id}")
            results = pipe.execute()
            return any(bool(item) for item in results[:-1])
        except Exception as e:
            logger.warning(f"⚠️ Failed to remove pending task {task_id} from Redis: {e}")
            return False

    def dequeue(
        self,
        worker_id: str,
        timeout: float = 1.0,
        capabilities: Optional[Sequence[str]] = None,
    ) -> Optional[str]:
        """
        从队列获取任务

        Args:
            worker_id: Worker ID
            timeout: 阻塞超时时间（秒）
            capabilities: 可选能力队列过滤列表

        Returns:
            task_id: 任务ID，如果没有任务返回 None
        """
        claim = self.claim(worker_id, timeout=timeout, capabilities=capabilities)
        return claim.task_id if claim.claimed else None

    def complete(self, task_id: str, worker_id: str) -> bool:
        """
        标记任务完成

        从 processing hash 中移除任务并释放公平调度分组配额
        """
        try:
            proc_entry = self._get_processing_entry(task_id)
            group_id = proc_entry.get("group_id") or self._get_task_group_id(task_id)

            # 从 processing hash 移除
            self.client.hdel(self.config.processing_key, task_id)

            # 删除任务数据缓存
            task_key = f"{self.config.task_data_prefix}{task_id}"
            self.client.delete(task_key)

            if group_id:
                self.decrement_group_inflight(group_id)

            logger.debug(f"✅ Task {task_id} completed by worker {worker_id}")
            return True

        except Exception as e:
            logger.error(f"❌ Failed to complete task {task_id}: {e}")
            return False

    def fail(self, task_id: str, worker_id: str, requeue: bool = False) -> bool:
        """
        标记任务失败

        Args:
            task_id: 任务ID
            worker_id: Worker ID
            requeue: 是否重新入队

        Returns:
            bool: 是否成功
        """
        try:
            proc_entry = self._get_processing_entry(task_id)
            meta = self._get_task_meta(task_id)
            group_id = proc_entry.get("group_id") or meta.get("group_id") or self._get_task_group_id(task_id)

            # 从 processing hash 移除
            self.client.hdel(self.config.processing_key, task_id)

            if group_id:
                self.decrement_group_inflight(group_id)

            if requeue:
                # 重新入队（保持原优先级与能力队列）
                priority = int(meta.get("priority", "0") or 0)
                capability = meta.get("capability")
                target_queue_key = self.queue_key_for_capability(capability)

                timestamp = time.time()
                score = -priority * 1e10 + timestamp
                self.client.zadd(target_queue_key, {task_id: score})
                logger.info(f"🔄 Task {task_id} requeued to {target_queue_key} after failure")
            else:
                # 删除任务数据缓存
                task_key = f"{self.config.task_data_prefix}{task_id}"
                self.client.delete(task_key)
                logger.debug(f"❌ Task {task_id} failed (not requeued)")

            return True

        except Exception as e:
            logger.error(f"❌ Failed to mark task {task_id} as failed: {e}")
            return False

    def heartbeat(self, task_id: str, worker_id: str) -> bool:
        """
        更新任务心跳

        防止任务因超时被重新分配
        """
        try:
            existing = self._get_processing_entry(task_id)
            payload = {
                "worker_id": worker_id,
                "claimed_at": time.time(),  # 更新时间
            }
            if existing.get("group_id"):
                payload["group_id"] = existing["group_id"]
            self.client.hset(self.config.processing_key, task_id, json.dumps(payload))
            return True
        except Exception as e:
            logger.error(f"❌ Failed to update heartbeat for task {task_id}: {e}")
            return False

    def recover_stale_tasks(self, timeout_seconds: Optional[int] = None) -> int:
        """
        恢复超时任务

        检查 processing hash 中超时的任务，重新入队
        """
        timeout = timeout_seconds or self.config.claim_visibility_seconds
        recovered_count = 0
        now = time.time()

        try:
            # 获取所有处理中的任务
            processing_tasks = list(self._iter_hash_entries(self.config.processing_key))

            for raw_task_id, data_str in processing_tasks:
                task_id = raw_task_id.decode() if isinstance(raw_task_id, bytes) else str(raw_task_id)
                try:
                    data = json.loads(data_str.decode() if isinstance(data_str, bytes) else data_str)
                    claimed_at = data.get("claimed_at", 0)

                    if now - claimed_at > timeout:
                        # 任务超时，重新入队
                        worker_id = data.get("worker_id", "unknown")
                        logger.warning(f"⚠️  Task {task_id} timed out (worker: {worker_id}), requeuing...")

                        meta = self._get_task_meta(task_id)
                        group_id = data.get("group_id") or meta.get("group_id")

                        # 从 processing 移除
                        self.client.hdel(self.config.processing_key, task_id)
                        if group_id:
                            self.decrement_group_inflight(group_id)

                        # 重新入队（保持原优先级与能力队列）
                        priority = int(meta.get("priority", "0") or 0)
                        capability = meta.get("capability")
                        target_queue_key = self.queue_key_for_capability(capability)

                        score = -priority * 1e10 + now
                        self.client.zadd(target_queue_key, {task_id: score})
                        recovered_count += 1

                except json.JSONDecodeError:
                    logger.error(f"Invalid processing data for task {task_id}")

            if recovered_count > 0:
                logger.info(f"🔄 Recovered {recovered_count} stale tasks")

            return recovered_count

        except Exception as e:
            logger.error(f"❌ Failed to recover stale tasks: {e}")
            return 0

    def get_stats(self) -> Dict:
        """
        获取队列统计信息

        Returns:
            dict: 队列统计
        """
        try:
            by_capability: Dict[str, int] = {}
            if getattr(self.config, "capability_routing", False):
                pending_count = int(self.client.zcard(self.config.queue_key))
                for cap in KNOWN_CAPABILITIES:
                    count = int(self.client.zcard(self.queue_key_for_capability(cap)))
                    by_capability[cap] = count
                    pending_count += count
            else:
                pending_count = int(self.client.zcard(self.config.queue_key))

            processing_count = int(self.client.hlen(self.config.processing_key))

            stats: Dict = {
                "pending": pending_count,
                "processing": processing_count,
                "redis_connected": True,
            }
            if by_capability:
                stats["by_capability"] = by_capability
            return stats
        except Exception as e:
            logger.error(f"❌ Failed to get queue stats: {e}")
            return {
                "pending": 0,
                "processing": 0,
                "redis_connected": False,
                "error": str(e),
            }

    def clear_queue(self) -> bool:
        """
        清空队列（危险操作，仅用于测试/重置）

        Returns:
            bool: 是否成功
        """
        try:
            pipe = self.client.pipeline()
            pipe.delete(self.config.queue_key)
            for cap in KNOWN_CAPABILITIES:
                pipe.delete(f"{self.config.queue_key}:{cap}")
            pipe.delete(self.config.processing_key)
            pipe.delete(self.config.claim_maintenance_key)
            pipe.delete(self.config.claim_pause_key)
            pipe.delete(self.config.cancel_key)
            pipe.delete(self.config.workers_key)
            pipe.delete(self.config.group_inflight_key)
            # 清理所有任务数据
            if hasattr(self.client, "keys"):
                keys = self.client.keys(f"{self.config.task_data_prefix}*")
                if keys:
                    pipe.delete(*keys)
            pipe.execute()
            logger.warning("⚠️  Queue cleared!")
            return True
        except Exception as e:
            logger.error(f"❌ Failed to clear queue: {e}")
            return False


# 全局队列实例（延迟初始化）
# 使用特殊值 False 表示"已检查,确认禁用",避免重复检查和日志
# None: 未初始化
# False: 已确认禁用
# RedisTaskQueue: 已初始化的队列实例
_queue_instance: Optional[RedisTaskQueue] | bool | None = None


def get_redis_queue() -> Optional[RedisTaskQueue]:
    """
    获取 Redis 队列实例（单例模式）

    如果 Redis 不可用，返回 None（fallback 到 SQLite）

    Returns:
        RedisTaskQueue 或 None
    """
    global _queue_instance

    if not REDIS_AVAILABLE:
        return None

    # 如果已经确认禁用（_queue_instance == False），直接返回 None
    if _queue_instance is False:
        return None

    if _queue_instance is None:
        # 检查是否启用 Redis 队列
        if os.getenv("REDIS_QUEUE_ENABLED", "false").lower() != "true":
            logger.info("ℹ️  Redis queue disabled (REDIS_QUEUE_ENABLED != true)")
            # 设置为 False 表示已检查且确认禁用，下次调用直接返回
            _queue_instance = False
            return None

        try:
            _queue_instance = RedisTaskQueue()
            if _queue_instance.is_available():
                logger.info(
                    f"✅ Redis queue connected: " f"{_queue_instance.config.host}:{_queue_instance.config.port}"
                )
            else:
                logger.warning("⚠️  Redis queue not available, falling back to SQLite")
                _queue_instance = False  # 标记为已检查且不可用
        except Exception as e:
            logger.error(f"❌ Failed to initialize Redis queue: {e}")
            _queue_instance = False  # 标记为已检查且初始化失败

    # 返回实例（可能是 RedisTaskQueue 或 None）
    return _queue_instance if isinstance(_queue_instance, RedisTaskQueue) else None


if __name__ == "__main__":
    # 测试代码
    import os

    os.environ["REDIS_QUEUE_ENABLED"] = "true"

    queue = get_redis_queue()
    if queue and queue.is_available():
        print("✅ Redis connected!")

        # 测试入队
        queue.enqueue("test-task-1", priority=10)
        queue.enqueue("test-task-2", priority=5)
        queue.enqueue("test-task-3", priority=10)  # 同优先级，后入队

        # 测试出队（应该按优先级顺序）
        task1 = queue.dequeue("worker-1", timeout=1)
        print(f"Dequeued: {task1}")  # 应该是 test-task-1

        task2 = queue.dequeue("worker-1", timeout=1)
        print(f"Dequeued: {task2}")  # 应该是 test-task-3

        # 获取统计
        stats = queue.get_stats()
        print(f"Stats: {stats}")

        # 清理
        queue.clear_queue()
        print("✅ Test completed!")
    else:
        print("⚠️  Redis not available")
