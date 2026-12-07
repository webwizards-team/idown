"""
Application configuration module.

Loads Telegram MTProto credentials, optional proxy settings, resource limits,
and quota parameters from environment variables or a `.env` file.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

from dotenv import load_dotenv

# Default resource & quota constants
DEFAULT_MAX_CONCURRENT_DOWNLOADS = 3
# 1.95 GiB in bytes (safely below Telegram's 2 GiB MTProto bot upload cap)
DEFAULT_MAX_FILE_SIZE_BYTES = int(1.95 * 1024 * 1024 * 1024)
DEFAULT_FREE_DAILY_DOWNLOADS = 3
DEFAULT_REQUIRED_REFERRALS_FOR_VIP = 1
DEFAULT_PROGRESS_UPDATE_INTERVAL = 3.5

_SUPPORTED_PROXY_SCHEMES = {
    "socks5": "socks5",
    "socks5h": "socks5",
    "socks4": "socks4",
    "http": "http",
}


def parse_proxy_url(proxy_url: str | None) -> dict[str, Any] | None:
    """
    Parse a proxy URI into a Pyrogram/Kurigram-compatible proxy dictionary.

    Supported formats:
        - socks5://user:pass@host:port
        - socks5h://host:port
        - socks4://host:port
        - http://user:pass@host:port

    Returns None when ``proxy_url`` is empty or None.
    """
    if not proxy_url or not proxy_url.strip():
        return None

    parsed = urlparse(proxy_url.strip())
    raw_scheme = (parsed.scheme or "").lower()
    if raw_scheme not in _SUPPORTED_PROXY_SCHEMES:
        raise ValueError(
            f"Unsupported PROXY_URL scheme '{raw_scheme}'. "
            f"Supported schemes: {', '.join(sorted(_SUPPORTED_PROXY_SCHEMES))}."
        )

    try:
        port = parsed.port
    except ValueError as exc:
        raise ValueError("Invalid PROXY_URL: port must be a valid integer (1-65535).") from exc

    if not parsed.hostname or port is None:
        raise ValueError(
            "Invalid PROXY_URL: both hostname and port are required "
            "(e.g., socks5://127.0.0.1:1080)."
        )

    proxy_dict: dict[str, Any] = {
        "scheme": _SUPPORTED_PROXY_SCHEMES[raw_scheme],
        "hostname": parsed.hostname,
        "port": int(port),
    }

    if parsed.username is not None:
        proxy_dict["username"] = unquote(parsed.username)
    if parsed.password is not None:
        proxy_dict["password"] = unquote(parsed.password)

    return proxy_dict


def _parse_int_env(name: str, default: int | None = None) -> int:
    """Read and validate an integer environment variable."""
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        if default is not None:
            return default
        raise ValueError(f"Missing required environment variable: {name}")
    try:
        return int(raw.strip())
    except ValueError as exc:
        raise ValueError(f"Environment variable {name} must be an integer, got {raw!r}.") from exc


def _parse_str_env(name: str, default: str | None = None) -> str:
    """Read and validate a non-empty string environment variable."""
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        if default is not None:
            return default
        raise ValueError(f"Missing required environment variable: {name}")
    return raw.strip()


def _parse_admin_ids(raw: str | None) -> frozenset[int]:
    """Parse a comma-separated list of Telegram numeric user IDs."""
    if not raw or not raw.strip():
        return frozenset()
    ids: set[int] = set()
    for part in raw.split(","):
        cleaned = part.strip()
        if cleaned:
            ids.add(int(cleaned))
    return frozenset(ids)


@dataclass(frozen=True, slots=True)
class Settings:
    """Immutable application settings loaded from environment."""

    api_id: int
    api_hash: str
    bot_token: str
    proxy_url: str | None = None
    pyrogram_proxy: dict[str, Any] | None = None
    bot_username: str | None = None
    session_name: str = "downloader_bot"
    db_path: Path = Path("bot_data.db")
    download_root: Path = Path("/tmp/downloads")
    cookies_file: Path | None = None
    max_concurrent_downloads: int = DEFAULT_MAX_CONCURRENT_DOWNLOADS
    max_file_size_bytes: int = DEFAULT_MAX_FILE_SIZE_BYTES
    free_daily_downloads: int = DEFAULT_FREE_DAILY_DOWNLOADS
    required_referrals_for_vip: int = DEFAULT_REQUIRED_REFERRALS_FOR_VIP
    progress_update_interval: float = DEFAULT_PROGRESS_UPDATE_INTERVAL
    timezone_name: str = "Asia/Tehran"
    admin_ids: frozenset[int] = frozenset()

    @classmethod
    def from_env(cls, env_file: str | Path | None = None) -> "Settings":
        """Load configuration from `.env` (if present) and OS environment variables."""
        load_dotenv(dotenv_path=env_file, override=False)

        api_id = _parse_int_env("API_ID")
        api_hash = _parse_str_env("API_HASH")
        bot_token = _parse_str_env("BOT_TOKEN")

        raw_proxy = os.getenv("PROXY_URL", "").strip() or None
        pyrogram_proxy = parse_proxy_url(raw_proxy)

        raw_username = os.getenv("BOT_USERNAME", "").strip().lstrip("@") or None
        session_name = os.getenv("SESSION_NAME", "downloader_bot").strip() or "downloader_bot"
        db_path = Path(os.getenv("DB_PATH", "bot_data.db").strip() or "bot_data.db")
        download_root = Path(os.getenv("DOWNLOAD_DIR", "/tmp/downloads").strip() or "/tmp/downloads")

        raw_cookies = os.getenv("COOKIES_FILE", "").strip()
        cookies_file = Path(raw_cookies) if raw_cookies else None

        max_concurrent = _parse_int_env("MAX_CONCURRENT_DOWNLOADS", DEFAULT_MAX_CONCURRENT_DOWNLOADS)
        max_file_size = _parse_int_env("MAX_FILE_SIZE_BYTES", DEFAULT_MAX_FILE_SIZE_BYTES)
        free_daily = _parse_int_env("FREE_DAILY_DOWNLOADS", DEFAULT_FREE_DAILY_DOWNLOADS)
        required_refs = _parse_int_env("REQUIRED_REFERRALS_FOR_VIP", DEFAULT_REQUIRED_REFERRALS_FOR_VIP)

        raw_interval = os.getenv("PROGRESS_UPDATE_INTERVAL", "").strip()
        progress_interval = (
            float(raw_interval) if raw_interval else DEFAULT_PROGRESS_UPDATE_INTERVAL
        )
        progress_interval = max(2.0, progress_interval)

        timezone_name = os.getenv("TZ", "Asia/Tehran").strip() or "Asia/Tehran"
        admin_ids = _parse_admin_ids(os.getenv("ADMIN_IDS"))

        return cls(
            api_id=api_id,
            api_hash=api_hash,
            bot_token=bot_token,
            proxy_url=raw_proxy,
            pyrogram_proxy=pyrogram_proxy,
            bot_username=raw_username,
            session_name=session_name,
            db_path=db_path,
            download_root=download_root,
            cookies_file=cookies_file,
            max_concurrent_downloads=max(1, max_concurrent),
            max_file_size_bytes=max(1, max_file_size),
            free_daily_downloads=max(0, free_daily),
            required_referrals_for_vip=max(1, required_refs),
            progress_update_interval=progress_interval,
            timezone_name=timezone_name,
            admin_ids=admin_ids,
        )
