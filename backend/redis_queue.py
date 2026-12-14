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
from typing import Optional, Dict
from dataclasses import dataclass
from loguru import logger

try:
    import redis

    REDIS_AVAILABLE = True
except ImportError:
    REDIS_AVAILABLE = False
    logger.warning("⚠️  redis package not installed. Run: pip install redis")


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

    # 队列配置
    queue_key: str = "tianshu:task_queue"  # 优先级队列 (Sorted Set)
    processing_key: str = "tianshu:processing"  # 处理中任务 (Set)
    claim_maintenance_key: str = "tianshu:claim_maintenance"  # claim/reconcile maintenance metadata
    claim_pause_key: str = "tianshu:claim_pause"  # explicit claim pause flag
    task_data_prefix: str = "tianshu:task:"  # 任务数据前缀 (Hash)

    # 超时配置
    task_timeout_seconds: int = 3600  # 任务超时时间 (1小时)
    claim_visibility_seconds: int = 300  # 任务可见性超时 (5分钟)

    @classmethod
    def from_env(cls) -> "RedisConfig":
        """从环境变量加载配置"""
        return cls(
            host=os.getenv("REDIS_HOST", "localhost"),
            port=int(os.getenv("REDIS_PORT", "6379")),
            db=int(os.getenv("REDIS_DB", "0")),
            password=os.getenv("REDIS_PASSWORD") or None,
            queue_key=os.getenv("REDIS_QUEUE_KEY", "tianshu:task_queue"),
            processing_key=os.getenv("REDIS_PROCESSING_KEY", "tianshu:processing"),
            claim_maintenance_key=os.getenv("REDIS_CLAIM_MAINTENANCE_KEY", "tianshu:claim_maintenance"),
            claim_pause_key=os.getenv("REDIS_CLAIM_PAUSE_KEY", "tianshu:claim_pause"),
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

    def claim(self, worker_id: str, timeout: float = 1.0) -> QueueClaim:
        """Atomically move one task from the sorted queue into processing."""
        deadline = time.monotonic() + max(timeout, 0.0)

        while True:
            try:
                now = time.time()
                processing_data = json.dumps({"worker_id": worker_id, "claimed_at": now})
                if self._claim_script_sha is None:
                    self._claim_script_sha = self.client.script_load(self._claim_script())

                result = self.client.evalsha(
                    self._claim_script_sha,
                    4,
                    self.config.queue_key,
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
                    logger.debug(f"📤 Task {task_id} claimed by worker {worker_id}")
                    return QueueClaim(status="claimed", task_id=task_id)
                if status == "maintenance":
                    return QueueClaim(status="maintenance")
                return QueueClaim(status="empty")
            except Exception as e:
                if e.__class__.__name__ == "NoScriptError" or "NOSCRIPT" in str(e).upper():
                    self._claim_script_sha = None
                    continue
                logger.error(f"❌ Failed to claim task: {e}")
                self._connected = False
                return QueueClaim(status="unavailable", error=str(e))

            if time.monotonic() >= deadline:
                return QueueClaim(status="empty")
            time.sleep(min(0.05, max(0.0, deadline - time.monotonic())))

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
    ) -> bool:
        """
        将任务加入队列

        Args:
            task_id: 任务ID
            priority: 优先级（数字越大越优先）
            task_data: 任务数据（可选，用于快速访问）

        Returns:
            bool: 是否成功入队
        """
        try:
            # 计算分数：优先级高的先出，同优先级按时间先后
            # score = -priority * 1e10 + timestamp
            timestamp = time.time()
            score = -priority * 1e10 + timestamp

            pipe = self.client.pipeline()

            # 添加到优先级队列
            pipe.zadd(self.config.queue_key, {task_id: score})

            # 存储任务数据（可选，用于快速访问）
            if task_data:
                task_key = f"{self.config.task_data_prefix}{task_id}"
                pipe.hset(
                    task_key,
                    mapping={
                        "task_id": task_id,
                        "priority": str(priority),
                        "enqueued_at": str(timestamp),
                        "data": json.dumps(task_data),
                    },
                )
                # 设置过期时间（任务超时后自动清理）
                pipe.expire(task_key, self.config.task_timeout_seconds)

            pipe.execute()
            logger.debug(f"📥 Task {task_id} enqueued with priority {priority}")
            return True

        except Exception as e:
            logger.error(f"❌ Failed to enqueue task {task_id}: {e}")
            return False

    def remove_pending(self, task_id: str) -> bool:
        """从待处理队列中移除任务（暂停或取消时使用）"""
        try:
            pipe = self.client.pipeline()
            pipe.zrem(self.config.queue_key, task_id)
            pipe.delete(f"{self.config.task_data_prefix}{task_id}")
            removed, _ = pipe.execute()
            return bool(removed)
        except Exception as e:
            logger.warning(f"⚠️ Failed to remove pending task {task_id} from Redis: {e}")
            return False

    def dequeue(
        self,
        worker_id: str,
        timeout: float = 1.0,
    ) -> Optional[str]:
        """
        从队列获取任务（阻塞式）

        使用 BZPOPMIN 原子操作获取最高优先级任务
        任务会移入 processing set，防止重复处理

        Args:
            worker_id: Worker ID
            timeout: 阻塞超时时间（秒）

        Returns:
            task_id: 任务ID，如果没有任务返回 None
        """
        claim = self.claim(worker_id, timeout=timeout)
        return claim.task_id if claim.claimed else None

    def complete(self, task_id: str, worker_id: str) -> bool:
        """
        标记任务完成

        从 processing set 中移除任务

        Args:
            task_id: 任务ID
            worker_id: Worker ID

        Returns:
            bool: 是否成功
        """
        try:
            # 从 processing set 移除
            self.client.hdel(self.config.processing_key, task_id)

            # 删除任务数据缓存
            task_key = f"{self.config.task_data_prefix}{task_id}"
            self.client.delete(task_key)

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
            # 从 processing set 移除
            self.client.hdel(self.config.processing_key, task_id)

            if requeue:
                # 重新入队（保持原优先级）
                task_key = f"{self.config.task_data_prefix}{task_id}"
                task_info = self.client.hgetall(task_key)
                priority = int(task_info.get("priority", "0"))

                timestamp = time.time()
                score = -priority * 1e10 + timestamp
                self.client.zadd(self.config.queue_key, {task_id: score})
                logger.info(f"🔄 Task {task_id} requeued after failure")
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

        Args:
            task_id: 任务ID
            worker_id: Worker ID

        Returns:
            bool: 是否成功
        """
        try:
            processing_data = json.dumps(
                {
                    "worker_id": worker_id,
                    "claimed_at": time.time(),  # 更新时间
                }
            )
            self.client.hset(self.config.processing_key, task_id, processing_data)
            return True
        except Exception as e:
            logger.error(f"❌ Failed to update heartbeat for task {task_id}: {e}")
            return False

    def recover_stale_tasks(self, timeout_seconds: Optional[int] = None) -> int:
        """
        恢复超时任务

        检查 processing set 中超时的任务，重新入队

        Args:
            timeout_seconds: 超时时间（秒），默认使用配置值

        Returns:
            int: 恢复的任务数量
        """
        timeout = timeout_seconds or self.config.claim_visibility_seconds
        recovered_count = 0
        now = time.time()

        try:
            # 获取所有处理中的任务
            processing_tasks = self.client.hgetall(self.config.processing_key)

            for task_id, data_str in processing_tasks.items():
                try:
                    data = json.loads(data_str)
                    claimed_at = data.get("claimed_at", 0)

                    if now - claimed_at > timeout:
                        # 任务超时，重新入队
                        worker_id = data.get("worker_id", "unknown")
                        logger.warning(f"⚠️  Task {task_id} timed out (worker: {worker_id}), requeuing...")

                        # 从 processing 移除
                        self.client.hdel(self.config.processing_key, task_id)

                        # 重新入队（默认优先级）
                        task_key = f"{self.config.task_data_prefix}{task_id}"
                        task_info = self.client.hgetall(task_key)
                        priority = int(task_info.get("priority", "0"))

                        score = -priority * 1e10 + now
                        self.client.zadd(self.config.queue_key, {task_id: score})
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
            pending_count = self.client.zcard(self.config.queue_key)
            processing_count = self.client.hlen(self.config.processing_key)

            return {
                "pending": pending_count,
                "processing": processing_count,
                "redis_connected": True,
            }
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
            pipe.delete(self.config.processing_key)
            pipe.delete(self.config.claim_maintenance_key)
            pipe.delete(self.config.claim_pause_key)
            # 清理所有任务数据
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
