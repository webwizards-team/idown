"""
Telegram Media Downloader Bot (MTProto via Kurigram/Pyrogram + yt-dlp + aiosqlite).

Features:
- Up to 2 GB native MTProto uploads with real-time 3-4s progress bars
- Smart quality selection (360p/480p/720p/1080p + Audio Only MP3)
- Telegram file_id caching in SQLite to avoid redundant downloads
- Concurrency limiting via asyncio.Semaphore(3) with user queue notifications
- Strict try...finally temporary folder cleanup (/tmp/downloads/{user_id}_{timestamp}/)
- Daily free quota (3/day) + viral referral hook (1 referral unlocks VIP & 1080p)
"""

from __future__ import annotations

import asyncio
import html
import logging
import os
import shutil
import sys
import time
from pathlib import Path
from typing import Any
from urllib.parse import quote

from pyrogram import Client, filters, idle
from pyrogram.enums import ParseMode
from pyrogram.errors import BadRequest, FloodWait, MessageNotModified, RPCError
from pyrogram.handlers import CallbackQueryHandler, MessageHandler
from pyrogram.types import (
    CallbackQuery,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    Message,
)

from config import Settings
from database import CachedMedia, Database, UserRecord, is_vip_quality
from downloader import (
    DownloadedMedia,
    DownloaderError,
    FileTooLargeError,
    FormatOption,
    detect_platform,
    download_media,
    extract_media_info,
    extract_url,
    format_bytes,
    format_duration,
    sanitize_filename,
)

# ---------------------------------------------------------------------------
# Logging setup
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("downloader_bot")
logging.getLogger("pyrogram").setLevel(logging.WARNING)


# ---------------------------------------------------------------------------
# Real-time Progress Bar Tracker (Download & Upload)
# ---------------------------------------------------------------------------


class ProgressTracker:
    """Throttled progress updater editing a Telegram status message every ~3-4s."""

    def __init__(
        self,
        message: Message,
        *,
        phase: str,
        title: str,
        interval: float = 3.5,
    ) -> None:
        self.message = message
        self.phase = phase  # "download" or "upload"
        self.title = title
        self.interval = interval
        self._start_time = time.monotonic()
        self._last_edit_time = 0.0
        self._last_text = ""
        self._lock = asyncio.Lock()

    def reset_phase(self, phase: str) -> None:
        """Switch phase (e.g. from download to upload) and reset timers."""
        self.phase = phase
        self._start_time = time.monotonic()
        self._last_edit_time = 0.0
        self._last_text = ""

    @staticmethod
    def _render_bar(percent: float, width: int = 12) -> str:
        clamped = max(0.0, min(100.0, percent))
        filled = int((clamped / 100.0) * width)
        return "█" * filled + "░" * (width - filled)

    async def set_stage_text(self, text: str) -> None:
        """Immediately update status message for stage transitions (e.g. FFmpeg merge)."""
        async with self._lock:
            if text == self._last_text:
                return
            try:
                await self.message.edit_text(text, parse_mode=ParseMode.HTML)
                self._last_text = text
                self._last_edit_time = time.monotonic()
            except FloodWait as fw:
                self._last_edit_time = time.monotonic() + float(fw.value)
            except (MessageNotModified, RPCError):
                pass

    async def update(
        self,
        current: int,
        total: int,
        *,
        speed: float | None = None,
        eta: float | None = None,
    ) -> None:
        """Edit the progress message if the throttle interval has elapsed."""
        now = time.monotonic()
        if (now - self._last_edit_time) < self.interval:
            return

        async with self._lock:
            now = time.monotonic()
            if (now - self._last_edit_time) < self.interval:
                return

            elapsed = max(now - self._start_time, 0.1)
            calc_speed = float(speed) if speed and speed > 0 else (current / elapsed)

            if total > 0:
                percent = min(100.0, (current / total) * 100.0)
                bar = self._render_bar(percent)
                if eta is not None and eta >= 0:
                    eta_str = format_duration(eta)
                elif calc_speed > 0 and total > current:
                    eta_str = format_duration((total - current) / calc_speed)
                else:
                    eta_str = "00:00"
                progress_block = (
                    f"<code>[{bar}] {percent:.1f}%</code>\n"
                    f"📦 <b>حجم:</b> {format_bytes(current)} / {format_bytes(total)}\n"
                    f"⚡ <b>سرعت:</b> {format_bytes(calc_speed)}/s\n"
                    f"⏱ <b>زمان باقی‌مانده:</b> {eta_str}"
                )
            else:
                progress_block = (
                    f"📦 <b>دریافت‌شده:</b> {format_bytes(current)}\n"
                    f"⚡ <b>سرعت:</b> {format_bytes(calc_speed)}/s"
                )

            header = (
                "📥 <b>در حال دانلود از سرور مبدا...</b>"
                if self.phase == "download"
                else "📤 <b>در حال آپلود به تلگرام...</b>"
            )
            safe_title = html.escape(self.title[:90])
            text = f"{header}\n🎬 <i>{safe_title}</i>\n\n{progress_block}"

            if text == self._last_text:
                return

            try:
                await self.message.edit_text(text, parse_mode=ParseMode.HTML)
                self._last_text = text
                self._last_edit_time = time.monotonic()
            except FloodWait as fw:
                self._last_edit_time = time.monotonic() + float(fw.value)
            except (MessageNotModified, RPCError):
                pass


# ---------------------------------------------------------------------------
# Telegram helper functions
# ---------------------------------------------------------------------------


def _build_referral_link(bot_username: str | None, user_id: int) -> str:
    username = bot_username or "YOUR_BOT"
    return f"https://t.me/{username}?start=ref_{user_id}"


def _build_share_markup(referral_link: str) -> InlineKeyboardMarkup:
    share_text = "با این ربات پرسرعت ویدیو و موزیک از یوتیوب، اینستاگرام و تیک‌تاک تا ۲ گیگابایت دانلود کن! 🚀"
    share_url = (
        f"https://t.me/share/url?url={quote(referral_link, safe='')}"
        f"&text={quote(share_text, safe='')}"
    )
    return InlineKeyboardMarkup(
        [[InlineKeyboardButton("📨 دعوت از دوستان و دریافت اشتراک نامحدود", url=share_url)]]
    )


def _format_quota_summary(user: UserRecord, settings: Settings) -> str:
    if user.has_vip_access(settings.required_referrals_for_vip):
        return (
            "👑 <b>وضعیت حساب:</b> ویژه (VIP - نامحدود)\n"
            f"👥 <b>دعوت‌های موفق:</b> {user.referrals_count}\n"
            f"📊 <b>دانلود امروز:</b> {user.daily_downloads} (نامحدود + دسترسی 1080p)"
        )

    remaining = max(0, settings.free_daily_downloads - user.daily_downloads)
    return (
        "🆓 <b>وضعیت حساب:</b> رایگان\n"
        f"📊 <b>سهمیه امروز:</b> {remaining} از {settings.free_daily_downloads} دانلود باقی‌مانده\n"
        f"👥 <b>دعوت‌های موفق:</b> {user.referrals_count} از {settings.required_referrals_for_vip}\n"
        "💡 <i>با دعوت فقط ۱ دوست، دانلود نامحدود و کیفیت 1080p برای شما باز می‌شود!</i>"
    )


async def _prepare_telegram_thumb(thumb_path: Path | None, work_dir: Path) -> Path | None:
    """
    Resize thumbnail to <= 320px JPEG (<200 KB) using ffmpeg so Telegram always displays it.
    Returns None if unavailable or conversion fails.
    """
    if thumb_path is None or not thumb_path.is_file():
        return None

    out_thumb = work_dir / "tg_thumb.jpg"
    try:
        proc = await asyncio.create_subprocess_exec(
            "ffmpeg",
            "-y",
            "-loglevel",
            "error",
            "-i",
            str(thumb_path),
            "-vf",
            "scale='min(320,iw)':'min(320,ih)':force_original_aspect_ratio=decrease",
            "-q:v",
            "4",
            str(out_thumb),
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        await asyncio.wait_for(proc.wait(), timeout=15.0)
        if out_thumb.is_file() and 0 < out_thumb.stat().st_size <= 200 * 1024:
            return out_thumb
    except Exception:
        pass

    if thumb_path.suffix.lower() in {".jpg", ".jpeg"} and thumb_path.stat().st_size <= 200 * 1024:
        return thumb_path
    return None


def _extract_file_id(msg: Message) -> tuple[str, str]:
    """Extract (file_id, media_type) from a Pyrogram Message returned by send_*."""
    if msg.video:
        return msg.video.file_id, "video"
    if msg.audio:
        return msg.audio.file_id, "audio"
    if msg.photo:
        return msg.photo.file_id, "photo"
    if msg.animation:
        return msg.animation.file_id, "animation"
    if msg.document:
        return msg.document.file_id, "document"
    raise RuntimeError("Uploaded message contains no recognizable Telegram media file_id.")


async def _send_cached_media(
    client: Client,
    chat_id: int,
    cached: CachedMedia,
    caption: str,
) -> Message:
    """Send a cached Telegram file_id instantly using the matching MTProto method."""
    if cached.media_type == "video":
        return await client.send_video(
            chat_id=chat_id,
            video=cached.file_id,
            caption=caption,
            supports_streaming=True,
            parse_mode=ParseMode.HTML,
        )
    if cached.media_type == "audio":
        return await client.send_audio(
            chat_id=chat_id,
            audio=cached.file_id,
            caption=caption,
            parse_mode=ParseMode.HTML,
        )
    if cached.media_type == "photo":
        return await client.send_photo(
            chat_id=chat_id,
            photo=cached.file_id,
            caption=caption,
            parse_mode=ParseMode.HTML,
        )
    return await client.send_cached_media(
        chat_id=chat_id,
        file_id=cached.file_id,
        caption=caption,
        parse_mode=ParseMode.HTML,
    )


async def _upload_local_media(
    client: Client,
    chat_id: int,
    media: DownloadedMedia,
    tg_thumb: Path | None,
    caption: str,
    tracker: ProgressTracker,
) -> Message:
    """Upload a local media file via Pyrogram MTProto (supports up to 2 GB)."""

    async def _upload_progress(current: int, total: int) -> None:
        await tracker.update(current, total)

    thumb_arg = str(tg_thumb) if tg_thumb else None

    if media.media_type == "audio":
        return await client.send_audio(
            chat_id=chat_id,
            audio=str(media.file_path),
            caption=caption,
            duration=media.duration or 0,
            title=media.title[:64],
            performer=(media.performer or "Downloader Bot")[:64],
            thumb=thumb_arg,
            parse_mode=ParseMode.HTML,
            progress=_upload_progress,
        )

    if media.media_type == "photo":
        return await client.send_photo(
            chat_id=chat_id,
            photo=str(media.file_path),
            caption=caption,
            parse_mode=ParseMode.HTML,
            progress=_upload_progress,
        )

    return await client.send_video(
        chat_id=chat_id,
        video=str(media.file_path),
        caption=caption,
        duration=media.duration or 0,
        width=media.width or 0,
        height=media.height or 0,
        thumb=thumb_arg,
        supports_streaming=True,
        file_name=f"{sanitize_filename(media.title, 60)}.mp4",
        parse_mode=ParseMode.HTML,
        progress=_upload_progress,
    )


def _cleanup_temp_dir(temp_dir: Path) -> None:
    """Strictly remove temporary downloaded files and folder inside finally blocks."""
    if not temp_dir.exists():
        return
    try:
        for root, dirs, files in os.walk(temp_dir, topdown=False):
            for fname in files:
                fpath = os.path.join(root, fname)
                try:
                    os.remove(fpath)
                except OSError:
                    pass
            for dname in dirs:
                dpath = os.path.join(root, dname)
                try:
                    os.rmdir(dpath)
                except OSError:
                    pass
        shutil.rmtree(temp_dir, ignore_errors=True)
    except Exception as exc:
        logger.warning("Cleanup warning for %s: %s", temp_dir, exc)


# ---------------------------------------------------------------------------
# Bot Application Container
# ---------------------------------------------------------------------------


class BotApp:
    """Coordinates Pyrogram client handlers, database, concurrency semaphore, and queue."""

    def __init__(self, settings: Settings, db: Database) -> None:
        self.settings = settings
        self.db = db
        self.bot_username: str | None = settings.bot_username
        self.download_semaphore = asyncio.Semaphore(settings.max_concurrent_downloads)
        self._waiting_count = 0
        self._active_jobs: set[str] = set()

    def _build_quality_keyboard(
        self,
        token: str,
        options: list[FormatOption],
        user: UserRecord,
    ) -> InlineKeyboardMarkup:
        has_vip = user.has_vip_access(self.settings.required_referrals_for_vip)
        video_buttons: list[InlineKeyboardButton] = []
        extra_rows: list[list[InlineKeyboardButton]] = []

        for opt in options:
            cb_data = f"dl:{token}:{opt.quality_key}"
            if opt.is_audio or opt.is_photo:
                extra_rows.append([InlineKeyboardButton(opt.label, callback_data=cb_data)])
                continue

            label = opt.label
            if is_vip_quality(opt.quality_key) and not has_vip:
                label = f"🔒 {opt.quality_key} (VIP)"
            video_buttons.append(InlineKeyboardButton(label, callback_data=cb_data))

        rows: list[list[InlineKeyboardButton]] = []
        for idx in range(0, len(video_buttons), 2):
            rows.append(video_buttons[idx : idx + 2])
        rows.extend(extra_rows)
        return InlineKeyboardMarkup(rows)

    # ------------------------------------------------------------------
    # Message Handlers
    # ------------------------------------------------------------------

    async def handle_start(self, client: Client, message: Message) -> None:
        if not message.from_user:
            return
        user_id = message.from_user.id

        invited_by: int | None = None
        if message.command and len(message.command) > 1:
            payload = message.command[1].strip()
            if payload.startswith("ref_"):
                raw_ref = payload[4:]
                if raw_ref.isdigit():
                    invited_by = int(raw_ref)

        user, is_new, credited_inviter = await self.db.register_user(user_id, invited_by=invited_by)

        if is_new and credited_inviter is not None:
            try:
                inviter = await self.db.get_user(credited_inviter)
                vip_msg = (
                    "🎉 <b>تبریک! یک دوست با لینک دعوت شما عضو ربات شد.</b>\n"
                    "👑 حساب شما به <b>VIP</b> ارتقا یافت: دانلود نامحدود و کیفیت <b>1080p</b> فعال شد!"
                    if inviter.has_vip_access(self.settings.required_referrals_for_vip)
                    else f"🎉 یک دوست جدید با لینک شما عضو شد! (تعداد دعوت‌ها: {inviter.referrals_count})"
                )
                await client.send_message(credited_inviter, vip_msg, parse_mode=ParseMode.HTML)
            except RPCError:
                pass

        ref_link = _build_referral_link(self.bot_username, user_id)
        quota_text = _format_quota_summary(user, self.settings)

        welcome = (
            "👋 <b>سلام! به ربات هوشمند دانلودر خوش آمدید.</b>\n\n"
            "لینک ویدیو یا موسیقی خود را از پلتفرم‌های زیر ارسال کنید تا کیفیت‌های موجود را برایتان استخراج کنم:\n"
            "• 🎬 <b>YouTube</b> (تا 1080p + MP3)\n"
            "• 📸 <b>Instagram</b> (Reels / Posts)\n"
            "• 🎵 <b>TikTok</b>\n"
            "• 🎧 <b>SoundCloud</b>\n"
            "• 📌 <b>Pinterest</b>\n\n"
            f"📦 پشتیبانی از فایل‌های حجیم تا <b>۱.۹۵ گیگابایت</b>\n\n"
            f"{quota_text}\n\n"
            f"🔗 <b>لینک دعوت اختصاصی شما:</b>\n<code>{html.escape(ref_link)}</code>"
        )
        await message.reply_text(
            welcome,
            parse_mode=ParseMode.HTML,
            reply_markup=_build_share_markup(ref_link),
            disable_web_page_preview=True,
        )

    async def handle_help(self, _client: Client, message: Message) -> None:
        help_text = (
            "📖 <b>راهنمای استفاده از ربات دانلودر</b>\n\n"
            "۱️⃣ لینک پست یا ویدیو را از یکی از پلتفرم‌های پشتیبانی‌شده (YouTube، Instagram، TikTok، SoundCloud، Pinterest) ارسال کنید.\n"
            "۲️⃣ ربات کیفیت‌های قابل دانلود را بدون دانلود اولیه بررسی و نمایش می‌دهد.\n"
            "۳️⃣ کیفیت دلخواه (مثلاً 360p، 720p، 1080p یا Audio Only MP3) را انتخاب کنید.\n"
            "۴️⃣ فایل با نمایش درصد، سرعت و زمان باقی‌مانده دانلود و مستقیماً از طریق MTProto تا سقف <b>۱.۹۵ گیگابایت</b> برایتان ارسال می‌شود.\n\n"
            "💎 <b>حساب VIP رایگان:</b>\n"
            f"کاربران عادی روزانه {self.settings.free_daily_downloads} دانلود رایگان دارند. "
            f"با دعوت فقط {self.settings.required_referrals_for_vip} دوست از طریق لینک اختصاصی (/profile)، "
            "محدودیت روزانه برداشته شده و کیفیت 1080p نیز باز می‌شود!"
        )
        await message.reply_text(help_text, parse_mode=ParseMode.HTML)

    async def handle_profile(self, _client: Client, message: Message) -> None:
        if not message.from_user:
            return
        user_id = message.from_user.id
        user = await self.db.get_user(user_id)
        ref_link = _build_referral_link(self.bot_username, user_id)

        profile_text = (
            f"👤 <b>پروفایل کاربری شما</b>\n"
            f"🆔 <b>شناسه عددی:</b> <code>{user_id}</code>\n\n"
            f"{_format_quota_summary(user, self.settings)}\n\n"
            f"🔗 <b>لینک دعوت اختصاصی شما:</b>\n<code>{html.escape(ref_link)}</code>"
        )
        await message.reply_text(
            profile_text,
            parse_mode=ParseMode.HTML,
            reply_markup=_build_share_markup(ref_link),
            disable_web_page_preview=True,
        )

    async def handle_url_message(self, _client: Client, message: Message) -> None:
        raw_text = message.text or message.caption
        if not message.from_user or not raw_text:
            return

        user_id = message.from_user.id
        url = extract_url(raw_text)
        if not url:
            await message.reply_text(
                "❌ لینک معتبری در پیام شما پیدا نشد.\n"
                "لطفاً یک لینک از YouTube، Instagram، TikTok، SoundCloud یا Pinterest ارسال کنید."
            )
            return

        try:
            platform = detect_platform(url)
        except DownloaderError as err:
            await message.reply_text(err.persian_message)
            return

        user = await self.db.get_user(user_id)
        status_msg = await message.reply_text(
            f"🔍 <b>در حال بررسی لینک {platform} و دریافت کیفیت‌های موجود...</b>",
            parse_mode=ParseMode.HTML,
        )

        try:
            media_info = await extract_media_info(url, self.settings)
        except DownloaderError as err:
            await status_msg.edit_text(err.persian_message)
            return
        except Exception as exc:
            logger.exception("Unexpected error during format extraction for %s", url)
            await status_msg.edit_text(
                "⚠️ خطای غیرمنتظره‌ای در بررسی لینک رخ داد. لطفاً دوباره تلاش کنید."
            )
            return

        if not media_info.formats:
            await status_msg.edit_text("😕 هیچ کیفیت قابل دانلودی برای این لینک یافت نشد.")
            return

        token = await self.db.create_pending_request(
            user_id=user_id,
            url=media_info.url,
            url_hash=media_info.url_hash,
            title=media_info.title,
            duration=media_info.duration,
            platform=media_info.platform,
            media_kind=media_info.media_kind,
            formats=[opt.to_dict() for opt in media_info.formats],
            thumbnail_url=media_info.thumbnail_url,
        )

        keyboard = self._build_quality_keyboard(token, media_info.formats, user)
        safe_title = html.escape(media_info.title[:160])
        duration_line = (
            f"\n⏱ <b>مدت زمان:</b> {format_duration(media_info.duration)}"
            if media_info.duration
            else ""
        )

        await status_msg.edit_text(
            f"🌐 <b>پلتفرم:</b> {media_info.platform}\n"
            f"🎬 <b>عنوان:</b> {safe_title}"
            f"{duration_line}\n\n"
            "👇 کیفیت مورد نظر خود را انتخاب کنید:",
            parse_mode=ParseMode.HTML,
            reply_markup=keyboard,
        )

    # ------------------------------------------------------------------
    # Callback Handler (Quality Selection -> Cache Check -> Download -> Upload)
    # ------------------------------------------------------------------

    async def handle_quality_callback(self, client: Client, callback_query: CallbackQuery) -> None:
        if not callback_query.from_user or not callback_query.data or not callback_query.message:
            return

        parts = callback_query.data.split(":", maxsplit=2)
        if len(parts) != 3 or parts[0] != "dl":
            await callback_query.answer("⚠️ درخواست نامعتبر است.", show_alert=True)
            return

        _, token, quality_key = parts
        user_id = callback_query.from_user.id
        chat_id = callback_query.message.chat.id

        pending = await self.db.get_pending_request(token)
        if pending is None:
            await callback_query.answer(
                "⏳ این درخواست منقضی شده است. لطفاً لینک را مجدداً ارسال کنید.",
                show_alert=True,
            )
            return

        if pending.user_id != user_id:
            await callback_query.answer(
                "⛔ این دکمه متعلق به درخواست کاربر دیگری است.",
                show_alert=True,
            )
            return

        options = [FormatOption.from_dict(item) for item in pending.formats]
        selected_opt = next((o for o in options if o.quality_key == quality_key), None)
        if selected_opt is None:
            await callback_query.answer("❌ کیفیت انتخاب‌شده یافت نشد.", show_alert=True)
            return

        job_key = f"{user_id}:{token}:{quality_key}"
        if job_key in self._active_jobs:
            await callback_query.answer("⏳ این دانلود هم‌اکنون در حال انجام است.", show_alert=False)
            return

        # 1. Enforce VIP (1080p+) and daily quota atomically
        allowed, reason, user = await self.db.check_and_reserve_download(user_id, quality_key)
        if not allowed:
            ref_link = _build_referral_link(self.bot_username, user_id)
            if reason == "vip_required_for_1080p":
                await callback_query.answer(
                    "🔒 کیفیت 1080p مخصوص کاربران VIP است! با دعوت ۱ دوست این کیفیت را باز کنید.",
                    show_alert=True,
                )
                await client.send_message(
                    chat_id,
                    "🔒 <b>کیفیت 1080p ویژه کاربران VIP است!</b>\n\n"
                    f"با دعوت فقط <b>{self.settings.required_referrals_for_vip} دوست</b> از طریق لینک زیر، "
                    "هم کیفیت 1080p و هم دانلود نامحدود روزانه برای شما فعال می‌شود:\n\n"
                    f"🔗 <code>{html.escape(ref_link)}</code>",
                    parse_mode=ParseMode.HTML,
                    reply_markup=_build_share_markup(ref_link),
                    disable_web_page_preview=True,
                )
            else:
                await callback_query.answer(
                    "🚫 سهمیه ۳ دانلود رایگان امروز شما به پایان رسید!",
                    show_alert=True,
                )
                await client.send_message(
                    chat_id,
                    f"🚫 <b>سهمیه {self.settings.free_daily_downloads} دانلود رایگان امروز شما تکمیل شد.</b>\n\n"
                    f"برای دریافت <b>دانلود نامحدود و کیفیت 1080p</b>، فقط {self.settings.required_referrals_for_vip} "
                    "دوست را با لینک زیر به ربات دعوت کنید:\n\n"
                    f"🔗 <code>{html.escape(ref_link)}</code>",
                    parse_mode=ParseMode.HTML,
                    reply_markup=_build_share_markup(ref_link),
                    disable_web_page_preview=True,
                )
            return

        self._active_jobs.add(job_key)
        status_msg: Message | None = None

        try:
            safe_title = html.escape(pending.title[:160])
            caption = (
                f"🎬 <b>{safe_title}</b>\n"
                f"🌐 <b>منبع:</b> {pending.platform} | 🎚 <b>کیفیت:</b> {selected_opt.quality_key}"
            )
            if self.bot_username:
                caption += f"\n🤖 @{self.bot_username}"

            # 2. Check Telegram File Cache BEFORE touching disk or download semaphore
            cached = await self.db.get_cached_file(pending.url_hash, quality_key)
            if cached is not None:
                await callback_query.answer("⚡ فایل در کش یافت شد! در حال ارسال فوری...", show_alert=False)
                status_msg = await client.send_message(
                    chat_id,
                    "⚡ <b>فایل از حافظه کش بازیابی شد، در حال ارسال فوری...</b>",
                    parse_mode=ParseMode.HTML,
                )
                try:
                    await _send_cached_media(client, chat_id, cached, caption)
                    await status_msg.delete()
                    return
                except BadRequest as exc:
                    logger.warning(
                        "Stale cached file_id for (%s, %s): %s. Re-downloading.",
                        pending.url_hash,
                        quality_key,
                        exc,
                    )
                    await self.db.delete_cached_file(pending.url_hash, quality_key)
                except RPCError:
                    raise

            # 3. Pre-download size limit check (1.95 GB)
            if (
                selected_opt.estimated_bytes
                and selected_opt.estimated_bytes > self.settings.max_file_size_bytes
            ):
                raise FileTooLargeError(selected_opt.estimated_bytes)

            await callback_query.answer("⏳ درخواست شما ثبت شد...", show_alert=False)

            if status_msg is None:
                status_msg = await client.send_message(
                    chat_id,
                    "⏳ <b>در حال آماده‌سازی برای دانلود...</b>",
                    parse_mode=ParseMode.HTML,
                )

            # 4. Concurrency control via asyncio.Semaphore(3) + queue notice
            queued = False
            if self.download_semaphore.locked():
                queued = True
                self._waiting_count += 1
                queue_pos = self._waiting_count
                await status_msg.edit_text(
                    f"⏳ <b>سرور در حال پردازش {self.settings.max_concurrent_downloads} دانلود هم‌زمان است.</b>\n"
                    f"درخواست شما در صف قرار گرفت (نوبت فعلی: <b>{queue_pos}</b>).\n"
                    "به‌محض آزاد شدن ظرفیت، دانلود به‌صورت خودکار آغاز می‌شود...",
                    parse_mode=ParseMode.HTML,
                )

            try:
                async with self.download_semaphore:
                    if queued:
                        self._waiting_count = max(0, self._waiting_count - 1)
                        queued = False

                    await self._process_download_and_upload(
                        client=client,
                        chat_id=chat_id,
                        user_id=user_id,
                        url=pending.url,
                        url_hash=pending.url_hash,
                        title=pending.title,
                        option=selected_opt,
                        caption=caption,
                        status_msg=status_msg,
                    )
            finally:
                if queued:
                    self._waiting_count = max(0, self._waiting_count - 1)

        except DownloaderError as err:
            await self.db.refund_download_slot(user_id)
            if status_msg is not None:
                try:
                    await status_msg.edit_text(err.persian_message, parse_mode=ParseMode.HTML)
                except RPCError:
                    pass
            else:
                await client.send_message(chat_id, err.persian_message, parse_mode=ParseMode.HTML)

        except FloodWait as fw:
            await self.db.refund_download_slot(user_id)
            msg_text = f"⏳ تلگرام موقتاً محدودیت ارسال اعمال کرده است. لطفاً {fw.value} ثانیه دیگر تلاش کنید."
            if status_msg is not None:
                try:
                    await status_msg.edit_text(msg_text)
                except RPCError:
                    pass

        except Exception:
            logger.exception("Failed processing job %s for url %s", job_key, pending.url)
            await self.db.refund_download_slot(user_id)
            err_text = "❌ خطایی هنگام دانلود یا ارسال فایل رخ داد. سهمیه شما بازگردانده شد؛ لطفاً دوباره تلاش کنید."
            if status_msg is not None:
                try:
                    await status_msg.edit_text(err_text)
                except RPCError:
                    pass
            else:
                await client.send_message(chat_id, err_text)

        finally:
            self._active_jobs.discard(job_key)

    async def _process_download_and_upload(
        self,
        *,
        client: Client,
        chat_id: int,
        user_id: int,
        url: str,
        url_hash: str,
        title: str,
        option: FormatOption,
        caption: str,
        status_msg: Message,
    ) -> None:
        """
        Execute download into /tmp/downloads/{user_id}_{timestamp}/,
        upload via Pyrogram MTProto, save Telegram file_id to SQLite cache,
        and strictly clean up temporary files/folders in `finally`.
        """
        timestamp = int(time.time() * 1000)
        temp_dir = self.settings.download_root / f"{user_id}_{timestamp}"
        tracker = ProgressTracker(
            status_msg,
            phase="download",
            title=title,
            interval=self.settings.progress_update_interval,
        )

        async def _on_dl_progress(payload: dict[str, Any]) -> None:
            await tracker.update(
                payload["downloaded"],
                payload["total"],
                speed=payload.get("speed"),
                eta=payload.get("eta"),
            )

        async def _on_postprocess(_stage: str) -> None:
            safe_title = html.escape(title[:90])
            await tracker.set_stage_text(
                f"⚙️ <b>در حال پردازش و تبدیل فایل با FFmpeg...</b>\n🎬 <i>{safe_title}</i>"
            )

        try:
            temp_dir.mkdir(parents=True, exist_ok=True)

            await tracker.set_stage_text(
                f"📥 <b>شروع دانلود از سرور مبدا...</b>\n🎬 <i>{html.escape(title[:90])}</i>"
            )

            downloaded = await download_media(
                url=url,
                option=option,
                output_dir=temp_dir,
                settings=self.settings,
                on_progress=_on_dl_progress,
                on_postprocess=_on_postprocess,
            )

            tg_thumb = await _prepare_telegram_thumb(downloaded.thumb_path, temp_dir)

            tracker.reset_phase("upload")
            await tracker.set_stage_text(
                f"📤 <b>در حال آماده‌سازی آپلود ({format_bytes(downloaded.file_size)})...</b>\n"
                f"🎬 <i>{html.escape(title[:90])}</i>"
            )

            sent_msg = await _upload_local_media(
                client=client,
                chat_id=chat_id,
                media=downloaded,
                tg_thumb=tg_thumb,
                caption=caption,
                tracker=tracker,
            )

            file_id, media_type = _extract_file_id(sent_msg)
            await self.db.save_cached_file(
                url_hash=url_hash,
                quality=option.quality_key,
                file_id=file_id,
                media_type=media_type,
                title=title,
            )

            try:
                await status_msg.delete()
            except RPCError:
                pass

        finally:
            _cleanup_temp_dir(temp_dir)


# ---------------------------------------------------------------------------
# Entry point & Lifecycle Management
# ---------------------------------------------------------------------------


def _cleanup_stale_downloads(download_root: Path) -> None:
    """Remove leftover directories inside download_root from prior unclean shutdowns."""
    if not download_root.exists():
        download_root.mkdir(parents=True, exist_ok=True)
        return
    for entry in download_root.iterdir():
        if entry.is_dir():
            _cleanup_temp_dir(entry)


async def main() -> None:
    """Initialize config, database, Pyrogram MTProto client, and run until stopped."""
    try:
        settings = Settings.from_env()
    except ValueError as exc:
        logger.error("Configuration error: %s", exc)
        sys.exit(1)

    _cleanup_stale_downloads(settings.download_root)

    db = Database(
        settings.db_path,
        free_daily_downloads=settings.free_daily_downloads,
        required_referrals_for_vip=settings.required_referrals_for_vip,
        timezone_name=settings.timezone_name,
    )
    await db.connect()
    await db.cleanup_old_pending_requests()

    bot = BotApp(settings, db)

    client_kwargs: dict[str, Any] = {
        "name": settings.session_name,
        "api_id": settings.api_id,
        "api_hash": settings.api_hash,
        "bot_token": settings.bot_token,
        "workers": 16,
    }
    if settings.pyrogram_proxy:
        client_kwargs["proxy"] = settings.pyrogram_proxy

    app = Client(**client_kwargs)

    # Register handlers dynamically (safe across Python 3.10-3.15 event loops)
    app.add_handler(MessageHandler(bot.handle_start, filters.private & filters.command("start")))
    app.add_handler(MessageHandler(bot.handle_help, filters.private & filters.command("help")))
    app.add_handler(
        MessageHandler(
            bot.handle_profile,
            filters.private & filters.command(["profile", "account", "referral"]),
        )
    )
    app.add_handler(
        MessageHandler(
            bot.handle_url_message,
            filters.private & (filters.text | filters.caption) & ~filters.regex(r"^/"),
        )
    )
    app.add_handler(CallbackQueryHandler(bot.handle_quality_callback, filters.regex(r"^dl:")))

    await app.start()
    try:
        me = await app.get_me()
        bot.bot_username = me.username or settings.bot_username
        logger.info("Bot started as @%s (id=%s)", bot.bot_username, me.id)
        await idle()
    finally:
        logger.info("Shutting down bot...")
        try:
            await app.stop()
        except Exception:
            pass
        await db.close()
        logger.info("Shutdown complete.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
