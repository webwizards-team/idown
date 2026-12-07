"""
Media URL validation, format inspection, and asynchronous downloading via ``yt-dlp``.

Supports YouTube, Instagram (Reels/Posts), TikTok, SoundCloud, and Pinterest.
Includes pre-download and in-flight file size enforcement (<= 1.95 GiB),
real-time progress callbacks, FFmpeg merging/MP3 extraction, and friendly
Persian error mapping.
"""

from __future__ import annotations

import asyncio
import hashlib
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Awaitable, Callable
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import yt_dlp

from config import Settings

# ---------------------------------------------------------------------------
# Constants & URL patterns
# ---------------------------------------------------------------------------

_URL_REGEX = re.compile(r"https?://[^\s<>\"']+", re.IGNORECASE)
_PINTEREST_HOST_RE = re.compile(r"^(?:[a-z0-9-]+\.)*pinterest\.[a-z.]+$", re.IGNORECASE)

_TRACKING_QUERY_PARAMS = frozenset(
    {
        "si",
        "pp",
        "feature",
        "igsh",
        "igshid",
        "fbclid",
        "is_from_webapp",
        "sender_device",
        "_r",
        "_t",
        "share_id",
        "ref",
        "s",
        "t",
    }
)

_STANDARD_RES_TIERS = (240, 360, 480, 720, 1080, 1440, 2160)
_PREFERRED_TARGET_TIERS = (360, 480, 720, 1080)
_IMAGE_EXTENSIONS = frozenset({"jpg", "jpeg", "png", "webp"})


# ---------------------------------------------------------------------------
# Domain-specific exceptions (with user-friendly Persian messages)
# ---------------------------------------------------------------------------


class DownloaderError(Exception):
    """Base exception carrying a clean user-facing Persian message."""

    def __init__(self, persian_message: str, detail: str = "") -> None:
        super().__init__(detail or persian_message)
        self.persian_message = persian_message
        self.detail = detail


class InvalidURLError(DownloaderError):
    """Raised when no valid HTTP(S) URL is present."""

    def __init__(self) -> None:
        super().__init__(
            "❌ لینک وارد شده معتبر نیست.\n"
            "لطفاً یک لینک کامل با `http://` یا `https://` ارسال کنید."
        )


class UnsupportedPlatformError(DownloaderError):
    """Raised when the URL belongs to an unsupported platform."""

    def __init__(self, hostname: str = "") -> None:
        super().__init__(
            "❌ این پلتفرم پشتیبانی نمی‌شود.\n\n"
            "پلتفرم‌های پشتیبانی‌شده:\n"
            "• YouTube\n"
            "• Instagram (Reels / Posts)\n"
            "• TikTok\n"
            "• SoundCloud\n"
            "• Pinterest",
            detail=f"Unsupported host: {hostname}",
        )


class PrivateMediaError(DownloaderError):
    """Raised for private, followers-only, or login-walled posts."""


class AgeRestrictedError(DownloaderError):
    """Raised for age-restricted media requiring account cookies."""


class LiveStreamError(DownloaderError):
    """Raised when attempting to download an active live stream."""


class FileTooLargeError(DownloaderError):
    """Raised when estimated or actual file size exceeds 1.95 GB."""

    def __init__(self, size_bytes: int | None = None) -> None:
        size_hint = f" ({format_bytes(size_bytes)})" if size_bytes else ""
        super().__init__(
            f"⚠️ حجم این فایل{size_hint} بیشتر از سقف مجاز ربات (۱.۹۵ گیگابایت) است.\n"
            "لطفاً کیفیت پایین‌تری انتخاب کنید یا گزینه صوتی (MP3) را امتحان نمایید.",
            detail=f"File exceeds limit: {size_bytes}",
        )


class MediaNotFoundError(DownloaderError):
    """Raised when media is deleted, unavailable, or contains no downloadable stream."""


class GeoBlockedError(DownloaderError):
    """Raised when the source blocks the server's region."""


class ExtractionError(DownloaderError):
    """Raised for generic yt-dlp extraction or network errors."""


# ---------------------------------------------------------------------------
# Data models
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class FormatOption:
    """Represents a selectable quality option shown on the inline keyboard."""

    quality_key: str  # e.g. "360p", "720p", "1080p", "audio", "photo"
    label: str
    format_selector: str
    estimated_bytes: int | None = None
    is_audio: bool = False
    is_photo: bool = False
    needs_audio_merge: bool = False
    height: int | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "quality_key": self.quality_key,
            "label": self.label,
            "format_selector": self.format_selector,
            "estimated_bytes": self.estimated_bytes,
            "is_audio": self.is_audio,
            "is_photo": self.is_photo,
            "needs_audio_merge": self.needs_audio_merge,
            "height": self.height,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "FormatOption":
        return cls(
            quality_key=data["quality_key"],
            label=data["label"],
            format_selector=data["format_selector"],
            estimated_bytes=data.get("estimated_bytes"),
            is_audio=bool(data.get("is_audio", False)),
            is_photo=bool(data.get("is_photo", False)),
            needs_audio_merge=bool(data.get("needs_audio_merge", False)),
            height=data.get("height"),
        )


@dataclass(frozen=True, slots=True)
class MediaInfo:
    """Extracted metadata and available format options for a URL."""

    url: str
    normalized_url: str
    url_hash: str
    platform: str
    title: str
    duration: int | None
    media_kind: str  # "video", "audio", "photo"
    formats: list[FormatOption]
    thumbnail_url: str | None = None


@dataclass(frozen=True, slots=True)
class DownloadedMedia:
    """Result of a completed download stored inside the temporary directory."""

    file_path: Path
    thumb_path: Path | None
    media_type: str  # "video", "audio", "photo"
    title: str
    performer: str | None
    duration: int | None
    width: int | None
    height: int | None
    file_size: int


ProgressCallback = Callable[[dict[str, Any]], Awaitable[None]]
PostprocessCallback = Callable[[str], Awaitable[None]]


# ---------------------------------------------------------------------------
# Utility helpers
# ---------------------------------------------------------------------------


def format_bytes(num_bytes: int | float | None) -> str:
    """Format byte counts into human-readable strings (KB, MB, GB)."""
    if not num_bytes or num_bytes <= 0:
        return "نامشخص"
    value = float(num_bytes)
    for unit in ("B", "KB", "MB", "GB"):
        if value < 1024.0 or unit == "GB":
            return f"{value:.1f} {unit}" if unit != "B" else f"{int(value)} B"
        value /= 1024.0
    return f"{value:.1f} GB"


def format_duration(seconds: int | float | None) -> str:
    """Format seconds into MM:SS or HH:MM:SS."""
    if seconds is None or seconds < 0:
        return "--:--"
    total = int(seconds)
    hours, rem = divmod(total, 3600)
    minutes, secs = divmod(rem, 60)
    if hours > 0:
        return f"{hours:02d}:{minutes:02d}:{secs:02d}"
    return f"{minutes:02d}:{secs:02d}"


def extract_url(text: str) -> str | None:
    """Extract the first HTTP/HTTPS URL from arbitrary message text."""
    if not text:
        return None
    match = _URL_REGEX.search(text.strip())
    if not match:
        return None
    return match.group(0).rstrip(").,;]>\"'")


def detect_platform(url: str) -> str:
    """Validate URL syntax and return the supported platform display name."""
    parsed = urlparse(url)
    if parsed.scheme.lower() not in {"http", "https"} or not parsed.hostname:
        raise InvalidURLError()

    host = parsed.hostname.lower()
    if host.startswith("www."):
        bare = host[4:]
    elif host.startswith("m."):
        bare = host[2:]
    else:
        bare = host

    if bare in {"youtube.com", "music.youtube.com", "youtu.be", "youtube-nocookie.com"}:
        return "YouTube"
    if bare in {"instagram.com", "instagr.am"}:
        return "Instagram"
    if bare in {"tiktok.com", "vm.tiktok.com", "vt.tiktok.com"}:
        return "TikTok"
    if bare in {"soundcloud.com", "on.soundcloud.com"}:
        return "SoundCloud"
    if bare == "pin.it" or _PINTEREST_HOST_RE.match(bare):
        return "Pinterest"

    raise UnsupportedPlatformError(host)


def normalize_url(url: str) -> str:
    """
    Produce a canonical URL for consistent Telegram cache hits.

    Strips tracking parameters (e.g. ``si``, ``igsh``, ``utm_*``) and
    canonicalizes ``youtu.be/<id>`` links to ``youtube.com/watch?v=<id>``.
    """
    parsed = urlparse(url.strip())
    scheme = "https"
    host = (parsed.hostname or "").lower()
    path = parsed.path or ""

    # Canonicalize youtu.be short links -> youtube.com/watch?v=<id>
    if host in {"youtu.be", "www.youtu.be"} and path.strip("/"):
        video_id = path.strip("/").split("/")[0]
        return f"https://www.youtube.com/watch?v={video_id}"

    # Normalize YouTube host variants
    if host in {"m.youtube.com", "music.youtube.com", "youtube.com"}:
        host = "www.youtube.com"

    # Strip tracking query params
    clean_params = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=False)
        if k.lower() not in _TRACKING_QUERY_PARAMS and not k.lower().startswith("utm_")
    ]
    clean_params.sort(key=lambda item: item[0])
    query = urlencode(clean_params)

    # Trim trailing slash on non-root paths
    if len(path) > 1:
        path = path.rstrip("/")

    return urlunparse((scheme, host, path, "", query, ""))


def compute_url_hash(url: str) -> str:
    """Compute a SHA-256 hex digest of the canonicalized URL."""
    canonical = normalize_url(url)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def sanitize_filename(name: str, max_len: int = 80) -> str:
    """Sanitize a media title for Telegram file_name metadata."""
    cleaned = re.sub(r'[\\/:*?"<>|\r\n]+', "_", name).strip(" ._")
    if not cleaned:
        return "media"
    return cleaned[:max_len]


# ---------------------------------------------------------------------------
# yt-dlp error classification
# ---------------------------------------------------------------------------


def classify_ytdlp_error(exc: Exception) -> DownloaderError:
    """Map raw ``yt-dlp`` errors into user-friendly Persian exceptions."""
    if isinstance(exc, DownloaderError):
        return exc
    if isinstance(exc.__cause__, DownloaderError):
        return exc.__cause__
    if isinstance(exc.__context__, DownloaderError):
        return exc.__context__

    msg = str(exc)
    low = msg.lower()

    if "file exceeds limit" in low:
        return FileTooLargeError()

    if any(
        kw in low
        for kw in (
            "confirm your age",
            "age-restricted",
            "age restricted",
            "inappropriate for some users",
            "sign in to confirm you’re not a bot",
        )
    ):
        return AgeRestrictedError(
            "🔞 این ویدیو دارای محدودیت سنی (یا تأیید هویت) است و در حال حاضر قابل دانلود نیست.",
            detail=msg,
        )

    if any(
        kw in low
        for kw in (
            "private video",
            "is private",
            "account is private",
            "followers only",
            "login required",
            "you need to log in",
            "requested content is not available",
            "sign in to view",
        )
    ):
        return PrivateMediaError(
            "🔒 این محتوا خصوصی (Private) است یا نیازمند ورود به حساب کاربری است.",
            detail=msg,
        )

    if any(
        kw in low
        for kw in (
            "not made this video available in your country",
            "geo-restricted",
            "blocked in your country",
            "not available from your location",
        )
    ):
        return GeoBlockedError(
            "🌍 این محتوا در کشور سرور میزبان مسدود شده است (محدودیت جغرافیایی).",
            detail=msg,
        )

    if "live" in low and ("is live" in low or "live stream" in low or "premieres" in low):
        return LiveStreamError(
            "📡 دانلود پخش زنده (Live Stream) پشتیبانی نمی‌شود. پس از پایان پخش دوباره تلاش کنید.",
            detail=msg,
        )

    if any(
        kw in low
        for kw in (
            "unsupported url",
            "no video formats found",
            "video unavailable",
            "does not exist",
            "has been removed",
            "404",
            "copyright",
            "empty media response",
            "unable to extract",
        )
    ):
        return MediaNotFoundError(
            "😕 محتوای قابل دانلودی در این لینک پیدا نشد (ممکن است حذف شده یا صرفاً تصویر/متن غیرقابل استخراج باشد).",
            detail=msg,
        )

    return ExtractionError(
        "⚠️ خطا در استخراج یا دانلود از لینک مورد نظر.\n"
        "ممکن است لینک موقتی باشد یا سرور مبدا محدودیت ایجاد کرده باشد. لطفاً دوباره امتحان کنید.",
        detail=msg,
    )


# ---------------------------------------------------------------------------
# Format inspection helpers
# ---------------------------------------------------------------------------


def _estimate_format_size(fmt: dict[str, Any], duration: int | None) -> int | None:
    """Return exact or estimated byte size for a single yt-dlp format dictionary."""
    size = fmt.get("filesize") or fmt.get("filesize_approx")
    if size and size > 0:
        return int(size)
    tbr = fmt.get("tbr") or fmt.get("vbr") or fmt.get("abr")
    if tbr and duration and duration > 0:
        return int((float(tbr) * 1000.0 / 8.0) * float(duration))
    return None


def _snap_resolution(width: int | None, height: int | None) -> int | None:
    """
    Compute effective resolution tier using the short edge for vertical videos
    (e.g. 1080x1920 Reels/Shorts/TikTok maps cleanly to 1080p).
    """
    w = int(width) if width else 0
    h = int(height) if height else 0
    if w > 0 and h > 0:
        eff = min(w, h)
    elif h > 0:
        eff = h
    else:
        return None

    for tier in _STANDARD_RES_TIERS:
        if abs(eff - tier) <= 24:
            return tier
    return eff


def _codec_preference_score(fmt: dict[str, Any]) -> tuple[int, int, int, float]:
    """
    Rank video formats for Telegram compatibility & quality:
    H.264 (avc1) + MP4 > VP9 > AV1 > other, plus bitrate tie-breaker.
    """
    vcodec = (fmt.get("vcodec") or "").lower()
    ext = (fmt.get("ext") or "").lower()
    acodec = (fmt.get("acodec") or "none").lower()

    if "avc" in vcodec or "h264" in vcodec:
        codec_score = 3
    elif "vp9" in vcodec or "vp09" in vcodec:
        codec_score = 2
    elif "av01" in vcodec or "av1" in vcodec:
        codec_score = 1
    else:
        codec_score = 1

    ext_score = 2 if ext == "mp4" else 1
    mux_score = 1 if acodec != "none" else 0
    tbr = float(fmt.get("tbr") or fmt.get("vbr") or 0.0)
    return (codec_score, ext_score, mux_score, tbr)


def _best_audio_stream(formats: list[dict[str, Any]], duration: int | None) -> tuple[str | None, int | None]:
    """Pick the best audio-only stream and estimate its byte size."""
    audio_only = [
        f
        for f in formats
        if (f.get("vcodec") in (None, "none"))
        and (f.get("acodec") not in (None, "none"))
        and f.get("format_id")
    ]
    if not audio_only:
        return None, None

    audio_only.sort(
        key=lambda f: (
            1 if (f.get("ext") or "").lower() == "m4a" else 0,
            float(f.get("abr") or f.get("tbr") or 0.0),
        ),
        reverse=True,
    )
    best = audio_only[0]
    return str(best["format_id"]), _estimate_format_size(best, duration)


def _build_format_options(info: dict[str, Any], platform: str) -> tuple[str, list[FormatOption]]:
    """
    Build clean, deduplicated inline-keyboard quality options from yt-dlp metadata.
    Returns ``(media_kind, options)``.
    """
    formats: list[dict[str, Any]] = info.get("formats") or []
    duration_raw = info.get("duration")
    duration = int(duration_raw) if duration_raw else None

    video_formats = [
        f
        for f in formats
        if f.get("vcodec") not in (None, "none")
        and f.get("format_id")
        and (f.get("ext") or "").lower() not in _IMAGE_EXTENSIONS
    ]
    audio_formats = [
        f
        for f in formats
        if f.get("vcodec") in (None, "none")
        and f.get("acodec") not in (None, "none")
        and f.get("format_id")
    ]

    best_audio_id, best_audio_bytes = _best_audio_stream(formats, duration)

    # Estimate MP3 (192 kbps) output size
    mp3_est_bytes = int((192 * 1000 / 8) * duration) if duration else best_audio_bytes

    # Case 1: Audio-only platform (e.g. SoundCloud)
    if not video_formats and audio_formats:
        size_label = f" (~{format_bytes(mp3_est_bytes)})" if mp3_est_bytes else ""
        return "audio", [
            FormatOption(
                quality_key="audio",
                label=f"🎵 دانلود صوت (MP3){size_label}",
                format_selector="bestaudio/best",
                estimated_bytes=mp3_est_bytes,
                is_audio=True,
            )
        ]

    # Case 2: Image post (e.g. Pinterest / Instagram static photo)
    ext = (info.get("ext") or "").lower()
    if not video_formats and not audio_formats:
        if ext in _IMAGE_EXTENSIONS or info.get("url") or info.get("thumbnail"):
            return "photo", [
                FormatOption(
                    quality_key="photo",
                    label="🖼 دانلود تصویر با کیفیت اصلی",
                    format_selector="best",
                    estimated_bytes=None,
                    is_photo=True,
                )
            ]
        raise MediaNotFoundError(
            "😕 فرمت قابل دانلودی در این لینک پیدا نشد.",
            detail=f"No formats for platform {platform}",
        )

    # Case 3: Video (+ optional audio)
    buckets: dict[int, dict[str, Any]] = {}
    fallback_video: dict[str, Any] | None = None

    for fmt in video_formats:
        if fallback_video is None or _codec_preference_score(fmt) > _codec_preference_score(fallback_video):
            fallback_video = fmt

        res = _snap_resolution(fmt.get("width"), fmt.get("height"))
        if res is None:
            continue

        # Keep standard tiers plus non-standard heights >= 240p (capped at 1080p unless nothing lower exists)
        if res < 240:
            continue

        current_best = buckets.get(res)
        if current_best is None or _codec_preference_score(fmt) > _codec_preference_score(current_best):
            buckets[res] = fmt

    # Prefer familiar buckets (360p, 480p, 720p, 1080p) when many streams exist;
    # retain intermediate heights (like 540p/576p on Instagram/TikTok) if needed.
    selected_heights = sorted(h for h in buckets if h <= 1080)
    if not selected_heights and buckets:
        selected_heights = [min(buckets)]

    # If YouTube gives 240, 360, 480, 720, 1080, trim 240p when >=2 higher standard options exist
    if len(selected_heights) >= 3 and 240 in selected_heights:
        selected_heights.remove(240)

    options: list[FormatOption] = []
    for height in selected_heights:
        fmt = buckets[height]
        fmt_id = str(fmt["format_id"])
        is_muxed = (fmt.get("acodec") or "none").lower() != "none"

        fmt_size = _estimate_format_size(fmt, duration)
        if not is_muxed and fmt_size is not None and best_audio_bytes is not None:
            est_size: int | None = fmt_size + best_audio_bytes
        else:
            est_size = fmt_size

        if is_muxed:
            selector = f"{fmt_id}/best[height<={height}]/best"
        elif best_audio_id:
            selector = (
                f"{fmt_id}+{best_audio_id}/"
                f"{fmt_id}+bestaudio[ext=m4a]/"
                f"{fmt_id}+bestaudio/"
                f"bestvideo[height<={height}]+bestaudio/best"
            )
        else:
            selector = f"{fmt_id}+bestaudio/bestvideo[height<={height}]+bestaudio/best"

        size_str = f" (~{format_bytes(est_size)})" if est_size else ""
        options.append(
            FormatOption(
                quality_key=f"{height}p",
                label=f"🎬 {height}p{size_str}",
                format_selector=selector,
                estimated_bytes=est_size,
                needs_audio_merge=not is_muxed,
                height=height,
            )
        )

    # Fallback when video stream had unknown dimensions (common on some Pinterest/TikTok pins)
    if not options and fallback_video is not None:
        fmt_id = str(fallback_video["format_id"])
        is_muxed = (fallback_video.get("acodec") or "none").lower() != "none"
        est_size = _estimate_format_size(fallback_video, duration)
        selector = fmt_id if is_muxed else f"{fmt_id}+bestaudio/{fmt_id}"
        size_str = f" (~{format_bytes(est_size)})" if est_size else ""
        options.append(
            FormatOption(
                quality_key="best",
                label=f"🎬 کیفیت اصلی{size_str}",
                format_selector=selector,
                estimated_bytes=est_size,
                needs_audio_merge=not is_muxed,
                height=None,
            )
        )

    # Always append Audio Only (MP3) when audio exists or video can have audio extracted
    if audio_formats or any((f.get("acodec") or "none").lower() != "none" for f in video_formats):
        audio_size_str = f" (~{format_bytes(mp3_est_bytes)})" if mp3_est_bytes else ""
        options.append(
            FormatOption(
                quality_key="audio",
                label=f"🎵 Audio Only (MP3){audio_size_str}",
                format_selector="bestaudio/best",
                estimated_bytes=mp3_est_bytes,
                is_audio=True,
            )
        )

    return "video", options


# ---------------------------------------------------------------------------
# Public async extractor & downloader
# ---------------------------------------------------------------------------


def _base_ydl_opts(settings: Settings) -> dict[str, Any]:
    """Construct common yt-dlp options from application Settings."""
    opts: dict[str, Any] = {
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "socket_timeout": 30,
        "retries": 3,
        "fragment_retries": 3,
        "nocheckcertificate": False,
    }
    if settings.proxy_url:
        opts["proxy"] = settings.proxy_url
    if settings.cookies_file and settings.cookies_file.is_file():
        opts["cookiefile"] = str(settings.cookies_file)
    return opts


async def extract_media_info(url: str, settings: Settings) -> MediaInfo:
    """
    Validate URL and extract available formats via ``yt-dlp`` without downloading.
    """
    platform = detect_platform(url)
    normalized = normalize_url(url)
    url_hash = compute_url_hash(url)

    def _run_extract() -> dict[str, Any]:
        opts = _base_ydl_opts(settings)
        opts["extract_flat"] = False
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(url, download=False)
            if not info:
                raise MediaNotFoundError("😕 اطلاعاتی برای این لینک دریافت نشد.")
            return info

    try:
        raw_info = await asyncio.to_thread(_run_extract)
    except DownloaderError:
        raise
    except Exception as exc:
        raise classify_ytdlp_error(exc) from exc

    # Handle multi-entry wrappers (e.g., Instagram carousels) cleanly
    if raw_info.get("_type") == "playlist" or "entries" in raw_info:
        entries = [e for e in (raw_info.get("entries") or []) if e]
        if not entries:
            raise MediaNotFoundError("😕 هیچ آیتم قابل دانلودی در این پست یافت نشد.")
        raw_info = entries[0]

    if raw_info.get("is_live") or raw_info.get("live_status") == "is_live":
        raise LiveStreamError(
            "📡 امکان دانلود پخش زنده (Live) وجود ندارد.",
            detail="Live stream rejected",
        )

    media_kind, options = _build_format_options(raw_info, platform)
    title = (raw_info.get("title") or f"{platform} Media").strip()
    duration = int(raw_info["duration"]) if raw_info.get("duration") else None
    thumbnail_url = raw_info.get("thumbnail")

    return MediaInfo(
        url=url,
        normalized_url=normalized,
        url_hash=url_hash,
        platform=platform,
        title=title,
        duration=duration,
        media_kind=media_kind,
        formats=options,
        thumbnail_url=thumbnail_url,
    )


async def download_media(
    *,
    url: str,
    option: FormatOption,
    output_dir: Path,
    settings: Settings,
    on_progress: ProgressCallback | None = None,
    on_postprocess: PostprocessCallback | None = None,
) -> DownloadedMedia:
    """
    Download the selected quality into ``output_dir`` using ``yt-dlp``.

    Enforces ``settings.max_file_size_bytes`` before, during, and after download.
    """
    if option.estimated_bytes and option.estimated_bytes > settings.max_file_size_bytes:
        raise FileTooLargeError(option.estimated_bytes)

    output_dir.mkdir(parents=True, exist_ok=True)
    loop = asyncio.get_running_loop()

    def _dispatch_progress(payload: dict[str, Any]) -> None:
        if on_progress is not None:
            asyncio.run_coroutine_threadsafe(on_progress(payload), loop)

    def _dispatch_postprocess(stage: str) -> None:
        if on_postprocess is not None:
            asyncio.run_coroutine_threadsafe(on_postprocess(stage), loop)

    def _progress_hook(d: dict[str, Any]) -> None:
        total = d.get("total_bytes") or d.get("total_bytes_estimate") or 0
        downloaded = d.get("downloaded_bytes") or 0

        if total and total > settings.max_file_size_bytes:
            raise FileTooLargeError(int(total))
        if downloaded and downloaded > settings.max_file_size_bytes:
            raise FileTooLargeError(int(downloaded))

        if d.get("status") == "downloading":
            _dispatch_progress(
                {
                    "downloaded": int(downloaded),
                    "total": int(total),
                    "speed": d.get("speed"),
                    "eta": d.get("eta"),
                }
            )

    def _postprocessor_hook(d: dict[str, Any]) -> None:
        if d.get("status") == "started":
            _dispatch_postprocess(str(d.get("postprocessor") or "ffmpeg"))

    def _run_download() -> dict[str, Any]:
        opts = _base_ydl_opts(settings)
        opts.update(
            {
                "format": option.format_selector,
                "outtmpl": str(output_dir / "%(id)s.%(ext)s"),
                "restrictfilenames": True,
                "concurrent_fragment_downloads": 4,
                "progress_hooks": [_progress_hook],
                "postprocessor_hooks": [_postprocessor_hook],
            }
        )

        if option.is_audio:
            opts["writethumbnail"] = True
            opts["postprocessors"] = [
                {
                    "key": "FFmpegExtractAudio",
                    "preferredcodec": "mp3",
                    "preferredquality": "192",
                },
                {
                    "key": "FFmpegThumbnailsConvertor",
                    "format": "jpg",
                },
                {
                    "key": "FFmpegMetadata",
                    "add_metadata": True,
                },
                {
                    "key": "EmbedThumbnail",
                },
            ]
        elif not option.is_photo:
            opts["merge_output_format"] = "mp4"
            opts["writethumbnail"] = True
            opts["postprocessors"] = [
                {
                    "key": "FFmpegThumbnailsConvertor",
                    "format": "jpg",
                }
            ]

        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(url, download=True)
            if not info:
                raise MediaNotFoundError("😕 فایل پس از دانلود در دسترس نیست.")
            if info.get("_type") == "playlist" or "entries" in info:
                entries = [e for e in (info.get("entries") or []) if e]
                if not entries:
                    raise MediaNotFoundError("😕 هیچ آیتمی دانلود نشد.")
                info = entries[0]
            return info

    try:
        info = await asyncio.to_thread(_run_download)
    except DownloaderError:
        raise
    except Exception as exc:
        raise classify_ytdlp_error(exc) from exc

    # Locate the primary downloaded media file and optional thumbnail in output_dir
    files = [
        p
        for p in output_dir.iterdir()
        if p.is_file() and p.suffix.lower() not in {".part", ".ytdl", ".temp"}
    ]

    thumb_path: Path | None = None
    media_candidates: list[Path] = []

    for path in files:
        suffix = path.suffix.lower().lstrip(".")
        if option.is_photo and suffix in _IMAGE_EXTENSIONS:
            media_candidates.append(path)
        elif not option.is_photo and suffix in _IMAGE_EXTENSIONS:
            if thumb_path is None or suffix == "jpg":
                thumb_path = path
        else:
            media_candidates.append(path)

    if option.is_audio:
        mp3s = [p for p in media_candidates if p.suffix.lower() == ".mp3"]
        if mp3s:
            media_candidates = mp3s

    if not media_candidates:
        raise MediaNotFoundError("😕 فایل خروجی پس از پردازش یافت نشد.")

    # Pick the largest non-thumbnail file as the primary deliverable
    media_file = max(media_candidates, key=lambda p: p.stat().st_size)
    file_size = media_file.stat().st_size

    if file_size > settings.max_file_size_bytes:
        raise FileTooLargeError(file_size)

    # Extract dimensions & duration for clean Telegram streaming playback
    requested = info.get("requested_downloads") or []
    req_meta = requested[0] if requested else info

    duration_raw = info.get("duration") or req_meta.get("duration")
    duration = int(duration_raw) if duration_raw else None

    width_raw = req_meta.get("width") or info.get("width")
    height_raw = req_meta.get("height") or info.get("height")
    width = int(width_raw) if width_raw else None
    height = int(height_raw) if height_raw else None

    raw_title = (info.get("title") or "Media").strip()
    performer = (info.get("artist") or info.get("uploader") or info.get("channel") or None)
    if performer:
        performer = str(performer).strip()

    media_type = "audio" if option.is_audio else ("photo" if option.is_photo else "video")

    return DownloadedMedia(
        file_path=media_file,
        thumb_path=thumb_path,
        media_type=media_type,
        title=raw_title,
        performer=performer,
        duration=duration,
        width=width,
        height=height,
        file_size=file_size,
    )
