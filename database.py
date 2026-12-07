"""
Asynchronous SQLite persistence layer powered by ``aiosqlite``.

Manages:
1. ``cache``: Telegram ``file_id`` cache keyed by ``(url_hash, quality)``.
2. ``users``: User quota tracking, VIP flags, and viral referral counts.
3. ``pending_requests``: Short token storage for inline callback payloads
   (keeping Telegram ``callback_data`` safely under the 64-byte limit).
"""

from __future__ import annotations

import asyncio
import json
import secrets
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import aiosqlite


def _resolve_timezone(tz_name: str) -> timezone | ZoneInfo:
    """Resolve a timezone name safely, falling back cleanly if tzdata is missing."""
    try:
        return ZoneInfo(tz_name)
    except ZoneInfoNotFoundError:
        if tz_name.lower() == "asia/tehran":
            return timezone(timedelta(hours=3, minutes=30), name="Asia/Tehran")
        return timezone.utc


def is_vip_quality(quality: str) -> bool:
    """Return True if the selected quality requires VIP/referral unlock (1080p+)."""
    q = quality.strip().lower()
    if q.endswith("p") and q[:-1].isdigit():
        return int(q[:-1]) >= 1080
    return False


@dataclass(frozen=True, slots=True)
class CachedMedia:
    """Represents a cached Telegram media record."""

    url_hash: str
    quality: str
    file_id: str
    media_type: str
    title: str | None
    created_at: str


@dataclass(frozen=True, slots=True)
class UserRecord:
    """Represents a Telegram user row in SQLite."""

    user_id: int
    invited_by: int | None
    referrals_count: int
    daily_downloads: int
    last_download_date: str
    is_vip: bool
    created_at: str

    def has_vip_access(self, required_referrals: int = 1) -> bool:
        """Return True if user is manually VIP or met the referral threshold."""
        return self.is_vip or self.referrals_count >= required_referrals


@dataclass(frozen=True, slots=True)
class PendingRequest:
    """Short-lived link metadata tied to an inline keyboard token."""

    token: str
    user_id: int
    url: str
    url_hash: str
    title: str
    duration: int | None
    platform: str
    media_kind: str
    formats: list[dict[str, Any]]
    thumbnail_url: str | None
    created_at: int


class Database:
    """Async SQLite manager for cache, users, referrals, and pending requests."""

    def __init__(
        self,
        db_path: str | Path,
        *,
        free_daily_downloads: int = 3,
        required_referrals_for_vip: int = 1,
        timezone_name: str = "Asia/Tehran",
    ) -> None:
        self.db_path = Path(db_path)
        self.free_daily_downloads = free_daily_downloads
        self.required_referrals_for_vip = required_referrals_for_vip
        self._tz = _resolve_timezone(timezone_name)
        self._conn: aiosqlite.Connection | None = None
        self._lock = asyncio.Lock()

    def _today_str(self) -> str:
        """Return current YYYY-MM-DD in the configured timezone."""
        return datetime.now(self._tz).strftime("%Y-%m-%d")

    def _now_iso(self) -> str:
        """Return current ISO-8601 UTC timestamp."""
        return datetime.now(timezone.utc).isoformat(timespec="seconds")

    @property
    def conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("Database is not initialized. Call `await db.connect()` first.")
        return self._conn

    async def connect(self) -> None:
        """Open the SQLite connection, apply pragmas, and ensure tables exist."""
        if self.db_path.parent != Path("."):
            self.db_path.parent.mkdir(parents=True, exist_ok=True)

        self._conn = await aiosqlite.connect(self.db_path)
        self._conn.row_factory = aiosqlite.Row

        await self._conn.execute("PRAGMA journal_mode=WAL;")
        await self._conn.execute("PRAGMA synchronous=NORMAL;")
        await self._conn.execute("PRAGMA busy_timeout=5000;")

        await self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS cache (
                url_hash TEXT NOT NULL,
                quality TEXT NOT NULL,
                file_id TEXT NOT NULL,
                media_type TEXT NOT NULL DEFAULT 'video',
                title TEXT,
                created_at TEXT NOT NULL,
                PRIMARY KEY (url_hash, quality)
            );

            CREATE TABLE IF NOT EXISTS users (
                user_id INTEGER PRIMARY KEY,
                invited_by INTEGER,
                referrals_count INTEGER NOT NULL DEFAULT 0,
                daily_downloads INTEGER NOT NULL DEFAULT 0,
                last_download_date TEXT NOT NULL,
                is_vip INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS pending_requests (
                token TEXT PRIMARY KEY,
                user_id INTEGER NOT NULL,
                url TEXT NOT NULL,
                url_hash TEXT NOT NULL,
                title TEXT NOT NULL,
                duration INTEGER,
                platform TEXT NOT NULL,
                media_kind TEXT NOT NULL,
                formats_json TEXT NOT NULL,
                thumbnail_url TEXT,
                created_at INTEGER NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_pending_created_at
                ON pending_requests(created_at);
            """
        )
        await self._conn.commit()

    async def close(self) -> None:
        """Close the SQLite connection cleanly."""
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    # ------------------------------------------------------------------
    # Cache methods
    # ------------------------------------------------------------------

    async def get_cached_file(self, url_hash: str, quality: str) -> CachedMedia | None:
        """Fetch a cached Telegram ``file_id`` for ``(url_hash, quality)``."""
        async with self.conn.execute(
            """
            SELECT url_hash, quality, file_id, media_type, title, created_at
            FROM cache
            WHERE url_hash = ? AND quality = ?
            """,
            (url_hash, quality),
        ) as cursor:
            row = await cursor.fetchone()

        if row is None:
            return None

        return CachedMedia(
            url_hash=row["url_hash"],
            quality=row["quality"],
            file_id=row["file_id"],
            media_type=row["media_type"],
            title=row["title"],
            created_at=row["created_at"],
        )

    async def save_cached_file(
        self,
        url_hash: str,
        quality: str,
        file_id: str,
        media_type: str = "video",
        title: str | None = None,
    ) -> None:
        """Insert or update a cached Telegram ``file_id``."""
        async with self._lock:
            await self.conn.execute(
                """
                INSERT INTO cache (url_hash, quality, file_id, media_type, title, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(url_hash, quality) DO UPDATE SET
                    file_id = excluded.file_id,
                    media_type = excluded.media_type,
                    title = excluded.title,
                    created_at = excluded.created_at
                """,
                (url_hash, quality, file_id, media_type, title, self._now_iso()),
            )
            await self.conn.commit()

    async def delete_cached_file(self, url_hash: str, quality: str) -> None:
        """Invalidate a stale cache entry (e.g. if Telegram rejects an old file_id)."""
        async with self._lock:
            await self.conn.execute(
                "DELETE FROM cache WHERE url_hash = ? AND quality = ?",
                (url_hash, quality),
            )
            await self.conn.commit()

    # ------------------------------------------------------------------
    # User & Referral methods
    # ------------------------------------------------------------------

    @staticmethod
    def _row_to_user(row: aiosqlite.Row) -> UserRecord:
        return UserRecord(
            user_id=row["user_id"],
            invited_by=row["invited_by"],
            referrals_count=row["referrals_count"],
            daily_downloads=row["daily_downloads"],
            last_download_date=row["last_download_date"],
            is_vip=bool(row["is_vip"]),
            created_at=row["created_at"],
        )

    async def _reset_daily_if_needed_locked(self, row: aiosqlite.Row) -> UserRecord:
        """Reset daily_downloads when the calendar date changes (caller holds self._lock)."""
        today = self._today_str()
        if row["last_download_date"] != today:
            await self.conn.execute(
                """
                UPDATE users
                SET daily_downloads = 0, last_download_date = ?
                WHERE user_id = ?
                """,
                (today, row["user_id"]),
            )
            await self.conn.commit()
            return UserRecord(
                user_id=row["user_id"],
                invited_by=row["invited_by"],
                referrals_count=row["referrals_count"],
                daily_downloads=0,
                last_download_date=today,
                is_vip=bool(row["is_vip"]),
                created_at=row["created_at"],
            )
        return self._row_to_user(row)

    async def register_user(
        self,
        user_id: int,
        invited_by: int | None = None,
    ) -> tuple[UserRecord, bool, int | None]:
        """
        Ensure ``user_id`` exists in the ``users`` table.

        If the user is brand new and ``invited_by`` is a valid existing user
        different from ``user_id``, credit the inviter's ``referrals_count`` and
        automatically upgrade their ``is_vip`` flag once the threshold is reached.

        Returns:
            ``(user_record, is_new_user, credited_inviter_id)``
        """
        async with self._lock:
            async with self.conn.execute(
                "SELECT * FROM users WHERE user_id = ?",
                (user_id,),
            ) as cursor:
                existing = await cursor.fetchone()

            if existing is not None:
                user = await self._reset_daily_if_needed_locked(existing)
                return user, False, None

            valid_inviter: int | None = None
            if invited_by is not None and invited_by != user_id:
                async with self.conn.execute(
                    "SELECT 1 FROM users WHERE user_id = ?",
                    (invited_by,),
                ) as inv_cursor:
                    if await inv_cursor.fetchone() is not None:
                        valid_inviter = invited_by

            today = self._today_str()
            now_iso = self._now_iso()

            await self.conn.execute(
                """
                INSERT INTO users (
                    user_id, invited_by, referrals_count,
                    daily_downloads, last_download_date, is_vip, created_at
                )
                VALUES (?, ?, 0, 0, ?, 0, ?)
                """,
                (user_id, valid_inviter, today, now_iso),
            )

            if valid_inviter is not None:
                await self.conn.execute(
                    """
                    UPDATE users
                    SET referrals_count = referrals_count + 1,
                        is_vip = CASE
                            WHEN referrals_count + 1 >= ? THEN 1
                            ELSE is_vip
                        END
                    WHERE user_id = ?
                    """,
                    (self.required_referrals_for_vip, valid_inviter),
                )

            await self.conn.commit()

            new_user = UserRecord(
                user_id=user_id,
                invited_by=valid_inviter,
                referrals_count=0,
                daily_downloads=0,
                last_download_date=today,
                is_vip=False,
                created_at=now_iso,
            )
            return new_user, True, valid_inviter

    async def get_user(self, user_id: int) -> UserRecord:
        """Fetch user record, registering on the fly if unseen and resetting stale daily count."""
        user, _, _ = await self.register_user(user_id)
        return user

    async def set_vip_status(self, user_id: int, is_vip: bool = True) -> None:
        """Manually grant or revoke VIP status for a user."""
        await self.register_user(user_id)
        async with self._lock:
            await self.conn.execute(
                "UPDATE users SET is_vip = ? WHERE user_id = ?",
                (1 if is_vip else 0, user_id),
            )
            await self.conn.commit()

    async def check_and_reserve_download(
        self,
        user_id: int,
        quality: str,
    ) -> tuple[bool, str | None, UserRecord]:
        """
        Atomically verify VIP/quality/daily limits and reserve a download slot.

        Returns:
            ``(allowed, denial_reason, user_record)``
            where ``denial_reason`` is one of:
                - ``None`` (allowed)
                - ``"vip_required_for_1080p"``
                - ``"daily_limit_reached"``
        """
        async with self._lock:
            async with self.conn.execute(
                "SELECT * FROM users WHERE user_id = ?",
                (user_id,),
            ) as cursor:
                row = await cursor.fetchone()

            today = self._today_str()
            now_iso = self._now_iso()

            if row is None:
                await self.conn.execute(
                    """
                    INSERT INTO users (
                        user_id, invited_by, referrals_count,
                        daily_downloads, last_download_date, is_vip, created_at
                    )
                    VALUES (?, NULL, 0, 0, ?, 0, ?)
                    """,
                    (user_id, today, now_iso),
                )
                await self.conn.commit()
                user = UserRecord(
                    user_id=user_id,
                    invited_by=None,
                    referrals_count=0,
                    daily_downloads=0,
                    last_download_date=today,
                    is_vip=False,
                    created_at=now_iso,
                )
            else:
                user = await self._reset_daily_if_needed_locked(row)

            has_vip = user.has_vip_access(self.required_referrals_for_vip)

            if is_vip_quality(quality) and not has_vip:
                return False, "vip_required_for_1080p", user

            if not has_vip and user.daily_downloads >= self.free_daily_downloads:
                return False, "daily_limit_reached", user

            new_count = user.daily_downloads + 1
            await self.conn.execute(
                """
                UPDATE users
                SET daily_downloads = ?, last_download_date = ?
                WHERE user_id = ?
                """,
                (new_count, today, user_id),
            )
            await self.conn.commit()

            updated = UserRecord(
                user_id=user.user_id,
                invited_by=user.invited_by,
                referrals_count=user.referrals_count,
                daily_downloads=new_count,
                last_download_date=today,
                is_vip=user.is_vip,
                created_at=user.created_at,
            )
            return True, None, updated

    async def refund_download_slot(self, user_id: int) -> None:
        """Refund a previously reserved download slot when extraction/upload fails."""
        today = self._today_str()
        async with self._lock:
            await self.conn.execute(
                """
                UPDATE users
                SET daily_downloads = MAX(0, daily_downloads - 1)
                WHERE user_id = ? AND last_download_date = ?
                """,
                (user_id, today),
            )
            await self.conn.commit()

    # ------------------------------------------------------------------
    # Pending request token storage (for <64-byte callback_data)
    # ------------------------------------------------------------------

    async def create_pending_request(
        self,
        *,
        user_id: int,
        url: str,
        url_hash: str,
        title: str,
        duration: int | None,
        platform: str,
        media_kind: str,
        formats: list[dict[str, Any]],
        thumbnail_url: str | None = None,
    ) -> str:
        """Store URL metadata and return an 8-hex-char callback token."""
        token = secrets.token_hex(4)
        now_ts = int(time.time())

        async with self._lock:
            await self.conn.execute(
                """
                INSERT INTO pending_requests (
                    token, user_id, url, url_hash, title, duration,
                    platform, media_kind, formats_json, thumbnail_url, created_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    token,
                    user_id,
                    url,
                    url_hash,
                    title,
                    duration,
                    platform,
                    media_kind,
                    json.dumps(formats, ensure_ascii=False),
                    thumbnail_url,
                    now_ts,
                ),
            )
            await self.conn.commit()

        return token

    async def get_pending_request(self, token: str) -> PendingRequest | None:
        """Retrieve a pending download request by its short token."""
        async with self.conn.execute(
            "SELECT * FROM pending_requests WHERE token = ?",
            (token,),
        ) as cursor:
            row = await cursor.fetchone()

        if row is None:
            return None

        return PendingRequest(
            token=row["token"],
            user_id=row["user_id"],
            url=row["url"],
            url_hash=row["url_hash"],
            title=row["title"],
            duration=row["duration"],
            platform=row["platform"],
            media_kind=row["media_kind"],
            formats=json.loads(row["formats_json"]),
            thumbnail_url=row["thumbnail_url"],
            created_at=row["created_at"],
        )

    async def cleanup_old_pending_requests(self, max_age_seconds: int = 86400) -> int:
        """Delete stale pending_requests older than ``max_age_seconds``."""
        cutoff = int(time.time()) - max_age_seconds
        async with self._lock:
            cursor = await self.conn.execute(
                "DELETE FROM pending_requests WHERE created_at < ?",
                (cutoff,),
            )
            await self.conn.commit()
            return cursor.rowcount
