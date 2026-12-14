"""
MinerU Tianshu - Authentication Database
认证数据库管理

管理用户、角色、API Key 的持久化存储
"""

import sqlite3
import hashlib
import json
import secrets
import time
import uuid
from contextlib import contextmanager
from typing import Any, Optional, List, Dict, Tuple
from datetime import datetime, timedelta, timezone
from loguru import logger

from .models import DEFAULT_API_KEY_SCOPES, VALID_API_KEY_SCOPES, User, UserCreate, UserRole

# ----------------------------------------------------------------------------
# 用户对象 TTL 缓存:避免每个认证请求都打 SQLite(在高并发/网络盘 DB 下是热点)
# ----------------------------------------------------------------------------
_user_cache: Dict[str, Tuple[float, Optional[User]]] = {}
USER_CACHE_TTL = 60.0  # 秒
_CACHE_MISS = object()  # 哨兵:区分"未缓存"和"缓存了 None"


def _cache_get(user_id: str):
    """返回缓存的 User(或 None);未缓存时返回 _CACHE_MISS"""
    entry = _user_cache.get(user_id)
    if not entry:
        return _CACHE_MISS
    ts, user = entry
    if time.time() - ts > USER_CACHE_TTL:
        return _CACHE_MISS
    return user


def _cache_put(user_id: str, user: Optional[User]) -> None:
    _user_cache[user_id] = (time.time(), user)


def invalidate_user_cache(user_id: str = None) -> None:
    """失效缓存:user_id=None 清空全部;否则只清该用户"""
    if user_id is None:
        _user_cache.clear()
    else:
        _user_cache.pop(user_id, None)


class AuthDB:
    """认证数据库管理类"""

    def __init__(self, db_path: str = None):
        """
        初始化认证数据库

        Args:
            db_path: 数据库文件路径 (复用主数据库)，默认从环境变量读取
        """
        # 导入所需模块
        import os
        from pathlib import Path

        # 优先使用传入的路径，其次使用环境变量，最后使用默认路径
        if db_path is None:
            # 获取项目根目录
            project_root = Path(__file__).parent.parent.parent
            default_db = project_root / "data" / "db" / "mineru_tianshu.db"
            db_path = os.getenv("DATABASE_PATH", str(default_db))
            # 确保父目录存在
            Path(db_path).parent.mkdir(parents=True, exist_ok=True)
            # 确保使用绝对路径
            db_path = str(Path(db_path).resolve())
        else:
            # 确保使用绝对路径
            db_path = str(Path(db_path).resolve())
        self.db_path = db_path
        self._init_db()

    def _get_conn(self):
        """获取数据库连接"""
        conn = sqlite3.connect(self.db_path, check_same_thread=False, timeout=30.0)
        conn.row_factory = sqlite3.Row
        return conn

    @contextmanager
    def get_cursor(self):
        """上下文管理器,自动提交和错误处理"""
        conn = self._get_conn()
        cursor = conn.cursor()
        try:
            yield cursor
            conn.commit()
        except Exception as e:
            conn.rollback()
            raise e
        finally:
            conn.close()

    def _init_db(self):
        """
        初始化认证相关数据表

        时区策略：
        - 数据库存储 UTC 时间（使用 datetime.utcnow()）
        - 前端显示本地时间（使用 dayjs.utc().local()）
        """
        with self.get_cursor() as cursor:
            # 用户表
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS users (
                    user_id TEXT PRIMARY KEY,
                    username TEXT UNIQUE NOT NULL,
                    email TEXT UNIQUE NOT NULL,
                    password_hash TEXT,
                    full_name TEXT,
                    role TEXT DEFAULT 'user',
                    is_active BOOLEAN DEFAULT 1,
                    is_sso BOOLEAN DEFAULT 0,
                    sso_provider TEXT,
                    sso_subject TEXT,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    last_login TIMESTAMP
                )
            """)

            # API Key 表 (兼容旧字段与 P1 Scoped API Keys 字段)
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS api_keys (
                    key_id TEXT PRIMARY KEY,
                    user_id TEXT NOT NULL,
                    key_hash TEXT NOT NULL,
                    key_prefix TEXT NOT NULL,
                    api_key_hash TEXT,
                    prefix TEXT,
                    name TEXT NOT NULL,
                    scopes TEXT DEFAULT '["tasks:submit", "tasks:read"]',
                    is_active BOOLEAN DEFAULT 1,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    expires_at TIMESTAMP,
                    revoked_at TIMESTAMP,
                    last_used_at TIMESTAMP,
                    last_used TIMESTAMP,
                    FOREIGN KEY (user_id) REFERENCES users (user_id) ON DELETE CASCADE
                )
            """)

            # 增量迁移旧版 api_keys 表
            cursor.execute("PRAGMA table_info(api_keys)")
            api_key_columns = {row["name"] for row in cursor.fetchall()}
            for col_name, col_def in (
                ("key_hash", "TEXT"),
                ("key_prefix", "TEXT"),
                ("api_key_hash", "TEXT"),
                ("prefix", "TEXT"),
                ("scopes", "TEXT"),
                ("is_active", "BOOLEAN DEFAULT 1"),
                ("revoked_at", "TIMESTAMP"),
                ("last_used_at", "TIMESTAMP"),
                ("last_used", "TIMESTAMP"),
            ):
                if col_name not in api_key_columns:
                    cursor.execute(f"ALTER TABLE api_keys ADD COLUMN {col_name} {col_def}")

            # 回填旧记录的新列名，保证平滑升级
            cursor.execute(
                """
                UPDATE api_keys
                SET key_hash = COALESCE(key_hash, api_key_hash),
                    key_prefix = COALESCE(key_prefix, prefix),
                    last_used_at = COALESCE(last_used_at, last_used)
                WHERE key_hash IS NULL OR key_prefix IS NULL
                   OR (last_used_at IS NULL AND last_used IS NOT NULL)
                """
            )

            # 创建索引
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_username ON users(username)")
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_email ON users(email)")
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_sso_subject ON users(sso_subject)")
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_api_key_hash ON api_keys(key_hash)")
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_api_key_prefix ON api_keys(key_prefix)")
            cursor.execute("CREATE INDEX IF NOT EXISTS idx_api_key_user ON api_keys(user_id)")

            # 修改 tasks 表，添加 user_id 字段 (如果不存在)
            try:
                cursor.execute("ALTER TABLE tasks ADD COLUMN user_id TEXT")
                cursor.execute("CREATE INDEX IF NOT EXISTS idx_task_user ON tasks(user_id)")
                logger.info("✅ Added user_id column to tasks table")
            except sqlite3.OperationalError:
                # 字段已存在，忽略
                pass

            # 添加 default_priority 列到 users 表 (如果不存在)
            try:
                cursor.execute("ALTER TABLE users ADD COLUMN default_priority INTEGER DEFAULT 0")
                logger.info("✅ Added default_priority column to users table")
            except sqlite3.OperationalError:
                pass

            # 创建默认管理员账户 (如果不存在)
            cursor.execute("SELECT COUNT(*) as count FROM users WHERE role = 'admin'")
            admin_count = cursor.fetchone()["count"]

            if admin_count == 0:
                admin_id = str(uuid.uuid4())
                admin_password = "admin123"  # 默认密码，生产环境应该修改
                password_hash = self._hash_password(admin_password)

                cursor.execute(
                    """
                    INSERT INTO users (user_id, username, email, password_hash, full_name, role)
                    VALUES (?, ?, ?, ?, ?, ?)
                """,
                    (admin_id, "admin", "admin@example.com", password_hash, "System Administrator", "admin"),
                )
                logger.warning(f"🔐 Created default admin account: admin / {admin_password}")
                logger.warning("⚠️  Please change the default password immediately!")

    @staticmethod
    def _hash_password(password: str) -> str:
        """哈希密码"""
        salt = secrets.token_hex(16)
        pwd_hash = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 100000)
        return f"{salt}${pwd_hash.hex()}"

    @staticmethod
    def _verify_password(password: str, password_hash: str) -> bool:
        """验证密码"""
        try:
            salt, pwd_hash = password_hash.split("$")
            new_hash = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 100000)
            return new_hash.hex() == pwd_hash
        except Exception:
            return False

    def create_user(self, user_data: UserCreate) -> User:
        """
        创建新用户

        Args:
            user_data: 用户创建数据

        Returns:
            User: 创建的用户对象

        Raises:
            ValueError: 用户名或邮箱已存在
        """
        user_id = str(uuid.uuid4())
        password_hash = self._hash_password(user_data.password)

        with self.get_cursor() as cursor:
            try:
                cursor.execute(
                    """
                    INSERT INTO users (user_id, username, email, password_hash, full_name, role)
                    VALUES (?, ?, ?, ?, ?, ?)
                """,
                    (
                        user_id,
                        user_data.username,
                        user_data.email,
                        password_hash,
                        user_data.full_name,
                        user_data.role.value,
                    ),
                )
            except sqlite3.IntegrityError as e:
                if "username" in str(e):
                    raise ValueError(f"Username '{user_data.username}' already exists")
                elif "email" in str(e):
                    raise ValueError(f"Email '{user_data.email}' already exists")
                raise ValueError(f"Failed to create user: {e}")

        return self.get_user_by_id(user_id)

    def get_user_by_id(self, user_id: str) -> Optional[User]:
        """根据用户ID获取用户(带 TTL 缓存)"""
        cached = _cache_get(user_id)
        if cached is not _CACHE_MISS:
            return cached
        with self.get_cursor() as cursor:
            cursor.execute("SELECT * FROM users WHERE user_id = ?", (user_id,))
            row = cursor.fetchone()
            user = self._row_to_user(row) if row else None
            _cache_put(user_id, user)
            return user

    def get_user_by_username(self, username: str) -> Optional[User]:
        """根据用户名获取用户"""
        with self.get_cursor() as cursor:
            cursor.execute("SELECT * FROM users WHERE username = ?", (username,))
            row = cursor.fetchone()
            if row:
                return self._row_to_user(row)
            return None

    def get_user_by_email(self, email: str) -> Optional[User]:
        """根据邮箱获取用户"""
        with self.get_cursor() as cursor:
            cursor.execute("SELECT * FROM users WHERE email = ?", (email,))
            row = cursor.fetchone()
            if row:
                return self._row_to_user(row)
            return None

    def authenticate_user(self, username: str, password: str) -> Optional[User]:
        """
        验证用户名和密码

        Args:
            username: 用户名
            password: 密码

        Returns:
            User: 认证成功返回用户对象，失败返回 None
        """
        with self.get_cursor() as cursor:
            cursor.execute("SELECT * FROM users WHERE username = ? AND is_active = 1", (username,))
            row = cursor.fetchone()

            if not row:
                return None

            password_hash = row["password_hash"]
            if not password_hash or not self._verify_password(password, password_hash):
                return None

            # 更新最后登录时间
            user_id = row["user_id"]
            cursor.execute("UPDATE users SET last_login = CURRENT_TIMESTAMP WHERE user_id = ?", (user_id,))
            user = self._row_to_user(row)

        invalidate_user_cache(user_id)
        return user

    def list_users(self, limit: int = 100, offset: int = 0) -> List[User]:
        """列出所有用户"""
        with self.get_cursor() as cursor:
            cursor.execute(
                """
                SELECT * FROM users
                ORDER BY created_at DESC
                LIMIT ? OFFSET ?
            """,
                (limit, offset),
            )
            return [self._row_to_user(row) for row in cursor.fetchall()]

    def update_user(self, user_id: str, **kwargs) -> bool:
        """
        更新用户信息

        Args:
            user_id: 用户ID
            **kwargs: 要更新的字段

        Returns:
            bool: 更新是否成功
        """
        allowed_fields = {"email", "full_name", "role", "is_active"}
        update_fields = {k: v for k, v in kwargs.items() if k in allowed_fields and v is not None}

        if not update_fields:
            return False

        set_clause = ", ".join([f"{k} = ?" for k in update_fields.keys()])
        values = list(update_fields.values())
        values.append(user_id)

        with self.get_cursor() as cursor:
            cursor.execute(f"UPDATE users SET {set_clause} WHERE user_id = ?", values)
            success = cursor.rowcount > 0
        if success:
            invalidate_user_cache(user_id)
        return success

    def get_user_default_priority(self, user_id: str) -> int:
        """获取用户默认任务优先级"""
        with self.get_cursor() as cursor:
            cursor.execute("SELECT default_priority FROM users WHERE user_id = ?", (user_id,))
            row = cursor.fetchone()
            return row["default_priority"] if row else 0

    def set_user_default_priority(self, user_id: str, priority: int) -> bool:
        """设置用户默认任务优先级"""
        with self.get_cursor() as cursor:
            cursor.execute(
                "UPDATE users SET default_priority = ? WHERE user_id = ?",
                (priority, user_id),
            )
            success = cursor.rowcount > 0
        return success

    def change_password(self, user_id: str, old_password: str, new_password: str) -> bool:
        """
        修改用户密码

        Args:
            user_id: 用户ID
            old_password: 旧密码
            new_password: 新密码

        Returns:
            bool: 修改是否成功

        Raises:
            ValueError: 旧密码错误或用户不存在
        """
        with self.get_cursor() as cursor:
            # 获取用户信息
            cursor.execute("SELECT password_hash, is_sso FROM users WHERE user_id = ?", (user_id,))
            row = cursor.fetchone()

            if not row:
                raise ValueError("User not found")

            # SSO 用户不能修改密码
            if row["is_sso"]:
                raise ValueError("SSO users cannot change password")

            # 验证旧密码
            password_hash = row["password_hash"]
            if not password_hash or not self._verify_password(old_password, password_hash):
                raise ValueError("Incorrect old password")

            # 更新密码
            new_password_hash = self._hash_password(new_password)
            cursor.execute("UPDATE users SET password_hash = ? WHERE user_id = ?", (new_password_hash, user_id))
            success = cursor.rowcount > 0

        if success:
            invalidate_user_cache(user_id)
        return success

    def delete_user(self, user_id: str) -> bool:
        """删除用户"""
        with self.get_cursor() as cursor:
            cursor.execute("DELETE FROM users WHERE user_id = ?", (user_id,))
            success = cursor.rowcount > 0
        invalidate_user_cache(user_id)
        return success

    @staticmethod
    def _normalize_scopes(scopes: Optional[List[str]]) -> List[str]:
        """校验并规范化 API Key 作用域列表"""
        if scopes is None:
            return list(DEFAULT_API_KEY_SCOPES)
        normalized: List[str] = []
        invalid: List[str] = []
        for raw in scopes:
            item = str(raw).strip()
            if not item:
                continue
            if item not in VALID_API_KEY_SCOPES:
                invalid.append(item)
            elif item not in normalized:
                normalized.append(item)
        if invalid:
            raise ValueError(
                f"Unsupported API key scope(s): {', '.join(invalid)}. "
                f"Allowed: {', '.join(VALID_API_KEY_SCOPES)}"
            )
        if not normalized:
            raise ValueError("At least one valid API key scope is required")
        return normalized

    @staticmethod
    def _parse_utc_timestamp(value: Optional[str]) -> Optional[datetime]:
        """解析数据库中的 UTC 时间戳为 naive UTC datetime"""
        if not value:
            return None
        raw = str(value).strip()
        if raw.endswith("Z"):
            raw = raw[:-1] + "+00:00"
        dt = datetime.fromisoformat(raw)
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
        return dt

    def create_api_key(
        self,
        user_id: str,
        name: str,
        expires_days: Optional[int] = None,
        scopes: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        """
        创建长期 Scoped API Key

        Args:
            user_id: 用户ID
            name: API Key 名称
            expires_days: 过期天数 (None 表示永不过期)
            scopes: 作用域列表 (默认 ["tasks:submit", "tasks:read"])

        Returns:
            dict: 包含 key_id, key_prefix, prefix, api_key, name, scopes, created_at, expires_at
        """
        normalized_scopes = self._normalize_scopes(scopes)
        key_id = str(uuid.uuid4())
        # 生成长期 API Key: ts_<random>
        api_key = f"ts_{secrets.token_urlsafe(32)}"
        key_prefix = api_key[:11]  # 例如 ts_abcd1234

        # SHA-256 哈希存储，绝不明文落库
        key_hash = hashlib.sha256(api_key.encode("utf-8")).hexdigest()

        # 统一使用 UTC 时间
        created_at = datetime.utcnow()
        expires_at = None
        if expires_days is not None:
            expires_at = created_at + timedelta(days=expires_days)

        with self.get_cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO api_keys (
                    key_id, user_id, key_hash, key_prefix, api_key_hash, prefix,
                    name, scopes, is_active, created_at, expires_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
            """,
                (
                    key_id,
                    user_id,
                    key_hash,
                    key_prefix,
                    key_hash,
                    key_prefix,
                    name,
                    json.dumps(normalized_scopes),
                    created_at.isoformat(),
                    expires_at.isoformat() if expires_at else None,
                ),
            )

        return {
            "key_id": key_id,
            "key_prefix": key_prefix,
            "prefix": key_prefix,
            "api_key": api_key,
            "name": name,
            "scopes": normalized_scopes,
            "created_at": created_at,
            "expires_at": expires_at,
        }

    def verify_api_key(self, api_key: str) -> Optional[User]:
        """
        验证 API Key 并返回关联用户（附带 api_key_scopes 与 api_key_id）

        Args:
            api_key: API Key 明文

        Returns:
            User: 用户对象，验证失败/已过期/已吊销返回 None
        """
        if not api_key or not api_key.strip():
            return None

        key_hash = hashlib.sha256(api_key.encode("utf-8")).hexdigest()

        with self.get_cursor() as cursor:
            cursor.execute(
                """
                SELECT
                    ak.key_id AS ak_key_id,
                    ak.scopes AS ak_scopes,
                    ak.expires_at AS ak_expires_at,
                    ak.revoked_at AS ak_revoked_at,
                    ak.is_active AS ak_is_active,
                    u.user_id, u.username, u.email, u.full_name, u.role,
                    u.is_active, u.is_sso, u.sso_provider, u.sso_subject,
                    u.created_at, u.last_login
                FROM api_keys ak
                JOIN users u ON ak.user_id = u.user_id
                WHERE (ak.key_hash = ? OR ak.api_key_hash = ?)
                LIMIT 1
            """,
                (key_hash, key_hash),
            )

            row = cursor.fetchone()
            if not row:
                return None

            if not row["ak_is_active"] or row["ak_revoked_at"] is not None or not row["is_active"]:
                return None

            expires_at = self._parse_utc_timestamp(row["ak_expires_at"])
            now_utc = datetime.utcnow()
            if expires_at is not None and expires_at <= now_utc:
                return None

            # 更新最后使用时间
            now_iso = now_utc.isoformat()
            cursor.execute(
                "UPDATE api_keys SET last_used_at = ?, last_used = ? WHERE key_id = ?",
                (now_iso, now_iso, row["ak_key_id"]),
            )

            parsed_scopes: Optional[List[str]] = None
            raw_scopes = row["ak_scopes"]
            if raw_scopes is not None:
                try:
                    loaded = json.loads(raw_scopes)
                    if isinstance(loaded, list):
                        parsed_scopes = [str(s) for s in loaded]
                except (TypeError, ValueError):
                    parsed_scopes = []

            user = self._row_to_user(row)
            return user.model_copy(
                update={
                    "api_key_scopes": parsed_scopes,
                    "api_key_id": row["ak_key_id"],
                }
            )

    def list_api_keys(self, user_id: str, include_revoked: bool = False) -> List[Dict[str, Any]]:
        """列出用户的所有 API Key（不包含明文与哈希）"""
        where_clause = "WHERE user_id = ?"
        if not include_revoked:
            where_clause += " AND revoked_at IS NULL AND is_active = 1"
        with self.get_cursor() as cursor:
            cursor.execute(
                f"""
                SELECT
                    key_id,
                    name,
                    COALESCE(key_prefix, prefix) AS key_prefix,
                    scopes,
                    is_active,
                    created_at,
                    expires_at,
                    revoked_at,
                    COALESCE(last_used_at, last_used) AS last_used_at
                FROM api_keys
                {where_clause}
                ORDER BY created_at DESC
            """,
                (user_id,),
            )
            items: List[Dict[str, Any]] = []
            for row in cursor.fetchall():
                raw_scopes = row["scopes"]
                if raw_scopes is None:
                    scopes_list = list(DEFAULT_API_KEY_SCOPES)
                else:
                    try:
                        loaded = json.loads(raw_scopes)
                        scopes_list = [str(s) for s in loaded] if isinstance(loaded, list) else []
                    except (TypeError, ValueError):
                        scopes_list = []
                prefix_val = row["key_prefix"] or ""
                last_used_val = row["last_used_at"]
                items.append(
                    {
                        "key_id": row["key_id"],
                        "name": row["name"],
                        "key_prefix": prefix_val,
                        "prefix": prefix_val,
                        "scopes": scopes_list,
                        "is_active": bool(row["is_active"]) and row["revoked_at"] is None,
                        "created_at": row["created_at"],
                        "expires_at": row["expires_at"],
                        "revoked_at": row["revoked_at"],
                        "last_used_at": last_used_val,
                        "last_used": last_used_val,
                    }
                )
            return items

    def revoke_api_key(self, key_id: str, user_id: str, allow_any: bool = False) -> bool:
        """吊销 API Key（写入 revoked_at 并置 is_active = 0）"""
        now_iso = datetime.utcnow().isoformat()
        with self.get_cursor() as cursor:
            if allow_any:
                cursor.execute(
                    """
                    UPDATE api_keys
                    SET revoked_at = ?, is_active = 0
                    WHERE key_id = ? AND revoked_at IS NULL
                    """,
                    (now_iso, key_id),
                )
            else:
                cursor.execute(
                    """
                    UPDATE api_keys
                    SET revoked_at = ?, is_active = 0
                    WHERE key_id = ? AND user_id = ? AND revoked_at IS NULL
                    """,
                    (now_iso, key_id, user_id),
                )
            return cursor.rowcount > 0

    def delete_api_key(self, key_id: str, user_id: str) -> bool:
        """吊销/删除 API Key"""
        return self.revoke_api_key(key_id, user_id)

    def get_or_create_sso_user(self, sso_subject: str, provider: str, user_info: Dict) -> User:
        """
        获取或创建 SSO 用户

        Args:
            sso_subject: SSO 用户唯一标识
            provider: SSO 提供者 (oidc/saml)
            user_info: SSO 返回的用户信息 (email, name, etc.)

        Returns:
            User: 用户对象
        """
        with self.get_cursor() as cursor:
            # 查找现有 SSO 用户
            cursor.execute(
                "SELECT * FROM users WHERE sso_subject = ? AND sso_provider = ?",
                (sso_subject, provider),
            )
            row = cursor.fetchone()

            if row:
                # 更新最后登录时间
                user_id = row["user_id"]
                cursor.execute("UPDATE users SET last_login = CURRENT_TIMESTAMP WHERE user_id = ?", (user_id,))
                user = self._row_to_user(row)
                invalidate_user_cache(user_id)
                return user

            # 创建新 SSO 用户
            user_id = str(uuid.uuid4())
            email = user_info.get("email", f"{sso_subject}@sso.local")
            username = user_info.get("preferred_username", sso_subject)
            full_name = user_info.get("name", username)

            cursor.execute(
                """
                INSERT INTO users (
                    user_id, username, email, full_name, role,
                    is_sso, sso_provider, sso_subject, last_login
                )
                VALUES (?, ?, ?, ?, ?, 1, ?, ?, CURRENT_TIMESTAMP)
            """,
                (user_id, username, email, full_name, UserRole.USER.value, provider, sso_subject),
            )

            return self.get_user_by_id(user_id)

    @staticmethod
    def _row_to_user(row: sqlite3.Row) -> User:
        """将数据库行转换为 User 对象"""
        return User(
            user_id=row["user_id"],
            username=row["username"],
            email=row["email"],
            full_name=row["full_name"],
            role=UserRole(row["role"]),
            is_active=bool(row["is_active"]),
            is_sso=bool(row["is_sso"]),
            sso_provider=row["sso_provider"],
            sso_subject=row["sso_subject"],
            created_at=datetime.fromisoformat(row["created_at"]),
            last_login=datetime.fromisoformat(row["last_login"]) if row["last_login"] else None,
        )


if __name__ == "__main__":
    # 测试代码
    from pathlib import Path

    test_db = "test_auth.db"
    auth_db = AuthDB(test_db)

    # 测试创建用户
    from .models import UserCreate

    user_data = UserCreate(username="testuser", email="test@example.com", password="password123", role=UserRole.USER)

    user = auth_db.create_user(user_data)
    print(f"Created user: {user}")

    # 测试认证
    auth_user = auth_db.authenticate_user("testuser", "password123")
    print(f"Authenticated: {auth_user}")

    # 测试创建 API Key
    api_key_data = auth_db.create_api_key(user.user_id, "Test API Key", expires_days=30)
    print(f"Created API Key: {api_key_data}")

    # 测试验证 API Key
    verified_user = auth_db.verify_api_key(api_key_data["api_key"])
    print(f"Verified user from API Key: {verified_user}")

    # 清理
    Path(test_db).unlink(missing_ok=True)
    print("✅ Test completed!")
