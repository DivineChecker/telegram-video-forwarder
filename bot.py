"""
Telegram Video Forwarder — Bot Control Panel
============================================
Commands:
  python3 bot.py --login — sign in in the local terminal (OTP/2FA stay off bot chat)
  /login       — show account login status
  /setsource   — set source channel
  /setdest     — set destination channel
  /begin       — start forwarding (history + live)
  /stop        — stop forwarding
  /status      — current config & session state
  /stats       — forwarded count, uptime
"""

import asyncio
import argparse
import getpass
from http.server import BaseHTTPRequestHandler
import hashlib
import csv
import io
import json
import logging
import os
import tempfile
import sys
import time
from threading import Thread
from pathlib import Path
from typing import Optional

from dotenv import load_dotenv
from telegram import Update, ReplyKeyboardMarkup, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.ext import (
    Application, CommandHandler, ContextTypes,
    CallbackQueryHandler
)
from telethon import TelegramClient
from telethon import events, utils
from telethon.sessions import StringSession
from telethon.errors import (
    FloodWaitError, FileReferenceExpiredError
)
from telethon.tl.types import DocumentAttributeVideo, MessageMediaDocument
from telethon.tl.types import InputDocument, InputMediaDocument
from telethon.tl.functions.messages import SendMediaRequest

# ─── config ────────────────────────────────────────────────────────────────

load_dotenv()

BOT_TOKEN    = os.environ.get("BOT_TOKEN")
ADMIN_IDS = {int(x.strip()) for x in (os.environ.get("ADMIN_IDS") or os.environ.get("ADMIN_ID", "0")).split(",") if x.strip().isdigit()}
ADMIN_ID = next(iter(ADMIN_IDS), 0)  # retained for the login notification
API_ID       = int(os.environ.get("API_ID", "0"))
API_HASH     = os.environ.get("API_HASH", "")
# Store session in /app (always writable in container)
SESSION      = str(Path(os.getenv("SESSION_NAME", os.path.join(os.getcwd(), "data", "userbot"))).expanduser())
SESSION_STRING = os.getenv("SESSION_STRING", "")
STATE_FILE   = Path(os.getenv("STATE_FILE", os.path.join(os.getcwd(), "data", "state.json")))
POLL_SEC     = float(os.getenv("POLL_INTERVAL_SECONDS", "3"))
INCLUDE_GIFS = os.getenv("INCLUDE_GIFS", "false").lower() == "true"
LOG_CHANNEL  = os.getenv("LOG_CHANNEL", "")   # optional: channel id or @username for logs
MIN_DURATION = int(os.getenv("MIN_DURATION_SECONDS", "0"))
LIVE_MODE = os.getenv("LIVE_MODE", "true").lower() == "true"
MIN_SIZE_MB = float(os.getenv("MIN_SIZE_MB", "0"))
MAX_SIZE_MB = float(os.getenv("MAX_SIZE_MB", "0"))
MIN_WIDTH = int(os.getenv("MIN_WIDTH", "0"))
MIN_HEIGHT = int(os.getenv("MIN_HEIGHT", "0"))
INCLUDE_KEYWORDS = [x.strip().casefold() for x in os.getenv("INCLUDE_KEYWORDS", "").split(",") if x.strip()]
EXCLUDE_KEYWORDS = [x.strip().casefold() for x in os.getenv("EXCLUDE_KEYWORDS", "").split(",") if x.strip()]
SEND_TIMEOUT_SECONDS = int(os.getenv("SEND_TIMEOUT_SECONDS", "900"))
HEALTH_PORT = int(os.getenv("HEALTH_PORT", "8080"))

for name, val in [("BOT_TOKEN", BOT_TOKEN), ("API_ID", API_ID),
                  ("API_HASH", API_HASH), ("ADMIN_ID", ADMIN_ID)]:
    if not val:
        sys.exit(f"ERROR: {name} must be set in env")

# ─── logging ───────────────────────────────────────────────────────────────

logging.basicConfig(
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    level=logging.INFO, datefmt="%H:%M:%S",
)
log = logging.getLogger("bot")
logging.getLogger("telethon").setLevel(logging.WARNING)
logging.getLogger("httpx").setLevel(logging.WARNING)

# ─── state ─────────────────────────────────────────────────────────────────

def load_state() -> dict:
    if STATE_FILE.exists():
        loaded = json.loads(STATE_FILE.read_text())
        loaded.setdefault("source", None)
        loaded.setdefault("sources", [loaded["source"]] if loaded.get("source") else [])
        loaded.setdefault("dest", None)
        loaded.setdefault("last_id", 0)
        loaded.setdefault("last_ids", {})
        loaded.setdefault("forwarded", 0)
        loaded.setdefault("bytes_forwarded", 0)
        loaded.setdefault("failures", 0)
        loaded.setdefault("started_at", None)
        loaded.setdefault("paused", False)
        loaded.setdefault("delay", 0.4)
        loaded.setdefault("log_channel", LOG_CHANNEL)
        loaded.setdefault("caption_template", "{caption}")
        loaded.setdefault("sync_edits", False)
        loaded.setdefault("sync_deletes", False)
        loaded.setdefault("forwarded_keys", {})
        loaded.setdefault("forward_map", {})
        loaded.setdefault("daily", {})
        return loaded
    return {"source": None, "sources": [], "dest": None, "last_id": 0,
            "last_ids": {}, "forwarded": 0, "bytes_forwarded": 0,
            "failures": 0, "started_at": None, "paused": False,
            "delay": 0.4, "log_channel": LOG_CHANNEL,
            "caption_template": "{caption}", "sync_edits": False,
            "sync_deletes": False, "forwarded_keys": {}, "forward_map": {}, "daily": {}}

def save_state(s: dict):
    STATE_FILE.parent.mkdir(parents=True, exist_ok=True)
    STATE_FILE.write_text(json.dumps(s, indent=2))

state = load_state()
LOG_CHANNEL = state.get("log_channel") or LOG_CHANNEL

# ─── shared runtime ────────────────────────────────────────────────────────

# Ensure Telethon's SQLite session parent exists before TelegramClient opens it.
# This covers both the default ./data/userbot path and custom SESSION_NAME paths.
if not SESSION_STRING:
    Path(SESSION).parent.mkdir(parents=True, exist_ok=True)

# Userbot created at module level — /app is always writable
# Use StringSession if provided (recommended for Docker/cloud deployments)
if SESSION_STRING:
    userbot: TelegramClient = TelegramClient(
        StringSession(SESSION_STRING), API_ID, API_HASH,
        connection_retries=10,
        retry_delay=5,
        auto_reconnect=True,
        receive_updates=True,
    )
else:
    userbot: TelegramClient = TelegramClient(
        SESSION, API_ID, API_HASH,
        connection_retries=10,
        retry_delay=5,
        auto_reconnect=True,
        receive_updates=True,
    )
forward_task: Optional[asyncio.Task] = None
active_item_task: Optional[asyncio.Task] = None
watchdog_task: Optional[asyncio.Task] = None
bot_app: Optional[Application] = None
sync_source_ids: dict[int, str] = {}
sync_handlers_registered = False
health_server = None
last_heartbeat = time.monotonic()

# ─── helpers ───────────────────────────────────────────────────────────────

def is_admin(update: Update) -> bool:
    return bool(update.effective_user and update.effective_user.id in ADMIN_IDS)

def source_list() -> list[str]:
    values = state.get("sources") or ([state["source"]] if state.get("source") else [])
    return list(dict.fromkeys(str(x) for x in values if x))

async def forward_with_skip(msg, dest_entity, source_key: str) -> bool:
    global active_item_task
    for attempt in range(1, 4):
        active_item_task = asyncio.create_task(asyncio.wait_for(
            forward_one(msg, dest_entity, source_key), timeout=SEND_TIMEOUT_SECONDS
        ))
        try:
            if await active_item_task:
                return True
            if attempt < 3:
                wait = 5 * attempt
                log.warning("Forward of %s/%s failed; retrying in %ss (%s/3)", source_key, msg.id, wait, attempt + 1)
                await asyncio.sleep(wait)
        except asyncio.TimeoutError:
            log.warning("Timed out forwarding %s/%s (attempt %s/3)", source_key, msg.id, attempt)
            if attempt < 3:
                await asyncio.sleep(5 * attempt)
        except asyncio.CancelledError:
            if asyncio.current_task() and asyncio.current_task().cancelling():
                raise
            log.info("Skipped forwarding source message %s/%s", source_key, msg.id)
            return False
        finally:
            active_item_task = None
    return False

def is_video(msg) -> bool:
    if msg.video_note:
        return INCLUDE_GIFS
    if msg.video:
        return True
    media = msg.media
    doc = getattr(media, "document", None)
    if doc and str(getattr(doc, "mime_type", "") or "").lower().startswith("video/"):
        return True
    if isinstance(media, MessageMediaDocument) and media.document:
        for attr in media.document.attributes:
            if isinstance(attr, DocumentAttributeVideo):
                if getattr(attr, "round_message", False):
                    return INCLUDE_GIFS
                return True
    if INCLUDE_GIFS and msg.gif:
        return True
    return False

def passes_duration(msg) -> bool:
    if MIN_DURATION <= 0:
        return True
    media = msg.media
    if isinstance(media, MessageMediaDocument) and media.document:
        for attr in media.document.attributes:
            if isinstance(attr, DocumentAttributeVideo):
                return attr.duration >= MIN_DURATION
    return True

def video_document(msg):
    media = getattr(msg, "media", None)
    doc = getattr(media, "document", None)
    if not doc:
        return None
    if any(isinstance(a, DocumentAttributeVideo) for a in (doc.attributes or [])) or str(getattr(doc, "mime_type", "") or "").lower().startswith("video/"):
        return doc
    return None

def video_meta(msg) -> tuple[int, int, int]:
    doc = video_document(msg)
    size = int(getattr(doc, "size", 0) or 0) if doc else 0
    duration = 0
    width = height = 0
    if doc:
        for attr in doc.attributes or []:
            if isinstance(attr, DocumentAttributeVideo):
                duration = int(attr.duration or 0)
                width, height = int(attr.w or 0), int(attr.h or 0)
                break
    return size, duration, width * height

def passes_filters(msg) -> bool:
    size, duration, _ = video_meta(msg)
    if MIN_DURATION > 0 and duration and duration < MIN_DURATION:
        return False
    if MIN_SIZE_MB > 0 and size and size < MIN_SIZE_MB * 1024 * 1024:
        return False
    if MAX_SIZE_MB > 0 and size and size > MAX_SIZE_MB * 1024 * 1024:
        return False
    doc = video_document(msg)
    if doc and (MIN_WIDTH or MIN_HEIGHT):
        dims = next((a for a in (doc.attributes or []) if isinstance(a, DocumentAttributeVideo)), None)
        if dims and (dims.w < MIN_WIDTH or dims.h < MIN_HEIGHT):
            return False
    caption = (getattr(msg, "message", "") or "").casefold()
    if INCLUDE_KEYWORDS and not any(k in caption for k in INCLUDE_KEYWORDS):
        return False
    if EXCLUDE_KEYWORDS and any(k in caption for k in EXCLUDE_KEYWORDS):
        return False
    return True

def render_caption(msg, source: Optional[str] = None) -> str:
    template = state.get("caption_template", "{caption}")
    try:
        return template.format(caption=(msg.message or ""), source=source or state.get("source", ""), source_id=msg.id)
    except Exception:
        return msg.message or ""

def _parse_chat(val: str):
    val = val.strip()
    if val.lstrip("-").isdigit():
        return int(val)
    if val.startswith("https://t.me/") or val.startswith("t.me/"):
        val = val.rsplit("/", 1)[-1]
    return val

async def send_admin(text: str):
    if bot_app:
        for admin_id in ADMIN_IDS:
            try:
                await bot_app.bot.send_message(chat_id=admin_id, text=text)
            except Exception as e:
                log.warning("Could not notify admin %s: %s", admin_id, e)

async def send_log(text: str):
    """Send a log message to LOG_CHANNEL if configured, else just log locally."""
    log.info("[LOG] %s", text)
    if not bot_app or not LOG_CHANNEL:
        return
    try:
        # Try with markdown first
        await bot_app.bot.send_message(chat_id=LOG_CHANNEL, text=text, parse_mode="Markdown")
    except Exception as e1:
        log.warning("Log channel markdown failed (%s), retrying as plain text...", e1)
        try:
            # Strip markdown and retry as plain text
            plain = text.replace("`", "").replace("*", "").replace("_", "")
            await bot_app.bot.send_message(chat_id=LOG_CHANNEL, text=plain)
        except Exception as e2:
            log.error("Could not send to log channel %s: %s", LOG_CHANNEL, e2)

async def is_logged_in() -> bool:
    try:
        if not userbot.is_connected():
            await userbot.connect()
        return await userbot.is_user_authorized()
    except Exception:
        return False

# ─── login conversation ────────────────────────────────────────────────────

async def cmd_login(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    """Report auth status; credentials are entered only in local --login mode."""
    if not is_admin(update):
        return
    if not await is_logged_in():
        await update.message.reply_text(
            "User account isn't signed in. On your trusted server terminal run "
            "`python3 bot.py --login`; enter the code only at that terminal.",
            parse_mode="Markdown",
        )
        return
    me = await userbot.get_me()
    name = me.first_name or "account"
    username = f" (@{me.username})" if me.username else ""
    await update.message.reply_text(f"✅ User account signed in as {name}{username}.")


def run_terminal_login() -> int:
    """Sign in without exposing Telegram's one-time code to a bot chat."""
    if SESSION_STRING:
        print("SESSION_STRING is configured. Login with this setting is not supported; use a file-backed local session.", file=sys.stderr)
        return 2
    if not sys.stdin.isatty():
        print("Terminal login requires an interactive TTY. Run `python3 bot.py --login` in a trusted terminal.", file=sys.stderr)
        return 2

    phone = input("Telegram phone number (with country code): ").strip()
    if not phone:
        print("No phone number supplied.", file=sys.stderr)
        return 2

    async def login() -> int:
        try:
            await userbot.start(
                phone=phone,
                code_callback=lambda: getpass.getpass("Telegram login code (hidden): ").strip(),
                password=lambda: getpass.getpass("Telegram 2FA password (hidden): "),
                max_attempts=3,
            )
            me = await userbot.get_me()
            print(f"Signed in successfully as {me.first_name or 'account'}" + (f" (@{me.username})" if me.username else ""))
            print(f"Session saved at: {SESSION}.session")
            return 0
        except Exception as exc:
            log.error("Terminal sign-in failed: %s", exc)
            return 1
        finally:
            if userbot.is_connected():
                await userbot.disconnect()

    return asyncio.run(login())

# ─── forwarder ─────────────────────────────────────────────────────────────

async def _send_via_reference(msg, dest_peer, source_key: Optional[str] = None):
    doc = msg.media.document
    input_media = InputMediaDocument(
        id=InputDocument(
            id=doc.id,
            access_hash=doc.access_hash,
            file_reference=doc.file_reference,
        ),
        spoiler=False,
    )
    return await userbot(SendMediaRequest(
        peer=dest_peer,
        media=input_media,
        message=render_caption(msg, source_key),
        random_id=int.from_bytes(os.urandom(8), "big", signed=True),
    ))


async def _send_via_download(msg, dest_entity, retries=3, source_key: Optional[str] = None):
    for attempt in range(1, retries + 1):
        try:
            log.info("⬇️  Downloading msg %d (attempt %d/%d)...", msg.id, attempt, retries)
            video_bytes = await userbot.download_media(msg, bytes)
            if video_bytes is None:
                log.warning("msg %d returned no bytes", msg.id)
                return False

            mime_type = "video/mp4"
            attributes = []
            if hasattr(msg.media, "document") and msg.media.document:
                doc = msg.media.document
                mime_type = doc.mime_type or "video/mp4"
                attributes = doc.attributes or []

            sent = await userbot.send_file(
                dest_entity,
                file=video_bytes,
                caption=render_caption(msg, source_key),
                force_document=False,
                supports_streaming=True,
                mime_type=mime_type,
                attributes=attributes,
            )
            log.info("⚡ Sent msg %d via download (%d KB)", msg.id, len(video_bytes) // 1024)
            await send_log(f"⬇️ Forwarded msg `{msg.id}` from `{state.get('source')}` via download `({len(video_bytes)//1024} KB)`")
            return sent

        except ConnectionError as e:
            log.warning("Download connection error for msg %d (attempt %d): %s", msg.id, attempt, e)
            if attempt < retries:
                wait = attempt * 10
                log.info("Waiting %ds before retry...", wait)
                await asyncio.sleep(wait)
                # Reconnect before retrying
                try:
                    if not userbot.is_connected():
                        await userbot.connect()
                except Exception:
                    pass
            else:
                log.error("All %d download attempts failed for msg %d", retries, msg.id)
                return False
        except Exception as e:
            log.exception("Download failed for msg %d: %s", msg.id, e)
            return False
    return False


def extract_sent_ids(result) -> list[int]:
    if result is None:
        return []
    if isinstance(result, (list, tuple)):
        out = []
        for item in result:
            out.extend(extract_sent_ids(item))
        return out
    msg_id = getattr(result, "id", None)
    if msg_id:
        return [int(msg_id)]
    out = []
    for update in getattr(result, "updates", []) or []:
        message = getattr(update, "message", None)
        msg_id = getattr(message, "id", None)
        if msg_id:
            out.append(int(msg_id))
    return out


def sent_message_mapping_key(source_key: str, source_msg_id: int) -> str:
    return f"{source_key}|{int(source_msg_id)}"


async def forward_one(msg, dest_entity, source_key: str) -> bool:
    if not video_document(msg):
        log.warning("msg %d has no video document, skipping", msg.id)
        return False
    dest_key = str(state.get("dest"))
    key = f"{source_key}|{dest_key}|{msg.id}"
    if state.setdefault("forwarded_keys", {}).get(key):
        return True

    sent_result = None
    try:
        dest_peer = await userbot.get_input_entity(dest_entity)
        sent_result = await _send_via_reference(msg, dest_peer, source_key)
        log.info("⚡ Sent msg %d (server-side)", msg.id)
    except FloodWaitError as e:
        log.warning("FloodWait %ds", e.seconds)
        await asyncio.sleep(e.seconds + 1)
        try:
            dest_peer = await userbot.get_input_entity(dest_entity)
            sent_result = await _send_via_reference(msg, dest_peer, source_key)
        except Exception as retry_err:
            log.warning("Reference retry failed for msg %d: %s", msg.id, retry_err)
    except Exception as e:
        if isinstance(e, FileReferenceExpiredError):
            log.info("msg %d file reference expired; using download", msg.id)
        else:
            log.warning("Reference failed for msg %d (%s); trying download", msg.id, e)

    if not sent_result:
        try:
            sent_result = await _send_via_download(msg, dest_entity, source_key=source_key)
            if sent_result:
                size, _, _ = video_meta(msg)
                state["bytes_forwarded"] = int(state.get("bytes_forwarded", 0)) + size
        except Exception as e:
            log.exception("All methods failed for msg %d: %s", msg.id, e)

    if sent_result:
        state["forwarded"] = int(state.get("forwarded", 0)) + 1
        state["forwarded_keys"][key] = int(time.time())
        dest_ids = extract_sent_ids(sent_result)
        if dest_ids:
            state.setdefault("forward_map", {})[sent_message_mapping_key(source_key, msg.id)] = dest_ids
        day = time.strftime("%Y-%m-%d", time.gmtime())
        daily = state.setdefault("daily", {})
        daily[day] = int(daily.get(day, 0)) + 1
        save_state(state)
        await send_log(f"⚡ Forwarded msg `{msg.id}` from `{source_key}` → `{state.get('dest')}`")
        return True
    state["failures"] = int(state.get("failures", 0)) + 1
    save_state(state)
    return False


async def process_grouped_message(msg, source_entity, dest_entity, source_key: str) -> int:
    """Forward Telegram albums together, preserving their grouping and captions."""
    if not is_video(msg) or not passes_filters(msg):
        return 0
    grouped_id = getattr(msg, "grouped_id", None)
    if not grouped_id:
        return int(await forward_with_skip(msg, dest_entity, source_key))

    group_key = f"{source_key}|{state.get('dest')}|album|{grouped_id}"
    if state.setdefault("forwarded_keys", {}).get(group_key):
        return 0
    # Telegram albums contain at most 10 adjacent message IDs. Fetch the nearby
    # IDs and select only members with the same grouped_id.
    low, high = max(1, int(msg.id) - 10), int(msg.id) + 10
    try:
        nearby = await userbot.get_messages(source_entity, ids=list(range(low, high + 1)))
        items = sorted((item for item in nearby if item and getattr(item, "grouped_id", None) == grouped_id), key=lambda item: item.id)
    except Exception as e:
        log.warning("Could not fetch grouped media %s/%s: %s; forwarding item separately", source_key, msg.id, e)
        items = [msg]
    items = [item for item in items if is_video(item) and passes_filters(item)]
    if not items:
        return 0
    per_item_keys = {
        int(item.id): f"{source_key}|{state.get('dest')}|{item.id}"
        for item in items
    }
    if all(state.setdefault("forwarded_keys", {}).get(per_item_keys[int(item.id)]) for item in items):
        state["forwarded_keys"][group_key] = int(time.time())
        save_state(state)
        return 0
    if any(state.setdefault("forwarded_keys", {}).get(per_item_keys[int(item.id)]) for item in items):
        # A previous fallback partially delivered this album. Complete only
        # missing items rather than re-sending items that are already in dest.
        sent_count = 0
        for item in items:
            if not state["forwarded_keys"].get(per_item_keys[int(item.id)]):
                sent_count += int(await forward_with_skip(item, dest_entity, source_key))
        if all(state["forwarded_keys"].get(per_item_keys[int(item.id)]) for item in items):
            state["forwarded_keys"][group_key] = int(time.time())
            save_state(state)
        return sent_count
    # Since iteration is chronological, only send the group when its first
    # item is reached. Later members see the persisted album key and skip.
    if int(msg.id) != int(items[0].id):
        return 0
    try:
        sent = await asyncio.wait_for(
            userbot.forward_messages(dest_entity, messages=items, from_peer=source_entity),
            timeout=SEND_TIMEOUT_SECONDS,
        )
        if not sent:
            raise RuntimeError("Telegram returned no forwarded album messages")
        state["forwarded_keys"][group_key] = int(time.time())
        count = 0
        for item, dest_id in zip(items, extract_sent_ids(sent)):
            key = f"{source_key}|{state.get('dest')}|{item.id}"
            state["forwarded_keys"][key] = int(time.time())
            state.setdefault("forward_map", {})[sent_message_mapping_key(source_key, item.id)] = [dest_id]
            count += 1
        state["forwarded"] = int(state.get("forwarded", 0)) + count
        day = time.strftime("%Y-%m-%d", time.gmtime())
        state.setdefault("daily", {})[day] = int(state.setdefault("daily", {}).get(day, 0)) + count
        save_state(state)
        await send_log(f"🎞️ Forwarded grouped album ({count} video(s)) from `{source_key}`")
        return count
    except Exception as e:
        log.warning("Grouped album forward failed for %s/%s: %s; falling back to individual items", source_key, msg.id, e)
        state["forwarded_keys"].pop(group_key, None)
        save_state(state)
        count = 0
        for item in items:
            if await forward_with_skip(item, dest_entity, source_key):
                count += 1
        if count == len(items):
            state["forwarded_keys"][group_key] = int(time.time())
            save_state(state)
        return count


async def forward_source_loop(source_entity, dest_entity, source_key: str):
    global last_heartbeat
    last_id = int(state.setdefault("last_ids", {}).get(source_key,
                  state.get("last_id", 0) if source_key == state.get("source") else 0))
    count = 0
    started = time.monotonic()
    await send_admin(f"▶️ Scanning history of {source_key}...")

    async for msg in userbot.iter_messages(source_entity, reverse=True, min_id=last_id):
        while state.get("paused"):
            await asyncio.sleep(1)
        if forward_task and forward_task.cancelled():
            return
        if is_video(msg) and passes_filters(msg):
            count += await process_grouped_message(msg, source_entity, dest_entity, source_key)
        last_id = max(last_id, msg.id)
        state["last_ids"][source_key] = last_id
        if len(source_list()) == 1:
            state["last_id"] = last_id
        state["progress"] = {"source": source_key, "last_message": last_id,
                              "processed_videos": count,
                              "elapsed_seconds": int(time.monotonic() - started),
                              "updated_at": int(time.time())}
        last_heartbeat = time.monotonic()
        save_state(state)
        await asyncio.sleep(max(0, float(state.get("delay", 0.4))))

    await send_admin(f"✅ History pass complete for {source_key}: {count} video(s) forwarded.")
    if not LIVE_MODE:
        return

    log.info("History complete for %s; live polling enabled", source_key)
    while True:
        while state.get("paused"):
            last_heartbeat = time.monotonic()
            await asyncio.sleep(1)
        try:
            last_heartbeat = time.monotonic()
            found = False
            async for msg in userbot.iter_messages(source_entity, reverse=True, min_id=last_id):
                found = True
                if is_video(msg) and passes_filters(msg):
                    count += await process_grouped_message(msg, source_entity, dest_entity, source_key)
                last_id = max(last_id, msg.id)
                state["last_ids"][source_key] = last_id
                if len(source_list()) == 1:
                    state["last_id"] = last_id
                state["progress"] = {"source": source_key, "last_message": last_id,
                                      "processed_videos": count,
                                      "elapsed_seconds": int(time.monotonic() - started),
                                      "updated_at": int(time.time())}
                last_heartbeat = time.monotonic()
                save_state(state)
                await asyncio.sleep(max(0, float(state.get("delay", 0.4))))
            if not found:
                last_heartbeat = time.monotonic()
                await asyncio.sleep(POLL_SEC)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("Live poll error for %s: %s", source_key, e)
            await asyncio.sleep(max(POLL_SEC, 5))


async def forwarder_loop(sources, dest_entity):
    resolved = []
    for source in sources:
        try:
            entity = await userbot.get_entity(_parse_chat(source))
            resolved.append((entity, source))
        except Exception as e:
            log.error("Could not resolve source %s: %s", source, e)
            await send_admin(f"⚠️ Could not resolve source {source}: {e}")
    if not resolved:
        state["started_at"] = None
        save_state(state)
        return
    sync_source_ids.clear()
    sync_source_ids.update({int(utils.get_peer_id(entity)): source for entity, source in resolved})
    try:
        await asyncio.gather(*(forward_source_loop(entity, dest_entity, source) for entity, source in resolved))
    finally:
        if not LIVE_MODE:
            state["started_at"] = None
            state["paused"] = False
            save_state(state)


async def forwarding_supervisor(sources, dest_entity):
    """Restart a failed polling/history pass while preserving message checkpoints."""
    global last_heartbeat
    while True:
        try:
            await forwarder_loop(sources, dest_entity)
            return
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.exception("Forwarding loop crashed; will retry: %s", e)
            await send_admin(f"⚠️ Forwarder hit an error and will retry in 10s: {e}")
            last_heartbeat = time.monotonic()
            await asyncio.sleep(10)
            if not LIVE_MODE:
                state["started_at"] = None
                save_state(state)
                return


async def watchdog_loop():
    """Restart a forwarder whose Telethon iterator has stopped making progress."""
    global last_heartbeat
    while True:
        await asyncio.sleep(60)
        running = bool(forward_task and not forward_task.done())
        limit = max(180, int(POLL_SEC * 20))
        if running and not active_item_task and not state.get("paused") and time.monotonic() - last_heartbeat > limit:
            age = int(time.monotonic() - last_heartbeat)
            log.error("Forwarder heartbeat stale for %ss; restarting", age)
            await send_admin(f"⚠️ Forwarder stalled for {age}s; restarting from saved message checkpoints.")
            try:
                await stop_forwarding()
                ok, message = await start_forwarding()
                await send_admin(("✅ Watchdog restarted forwarder: " if ok else "❌ Watchdog restart failed: ") + message)
            except Exception as e:
                log.exception("Watchdog restart failed: %s", e)


async def start_forwarding():
    global forward_task, state

    if not await is_logged_in():
        return False, "Not logged in. Use /login first."
    sources = source_list()
    if not sources or not state["dest"]:
        return False, "Set source and destination first."
    if forward_task and not forward_task.done():
        return False, "Already running."

    try:
        await userbot.get_dialogs()
        try:
            dest_entity = await userbot.get_entity(_parse_chat(state["dest"]))
        except Exception:
            from telethon.tl.functions.channels import JoinChannelRequest
            try:
                await userbot(JoinChannelRequest(_parse_chat(state["dest"])))
                dest_entity = await userbot.get_entity(_parse_chat(state["dest"]))
            except Exception as join_err:
                return False, f"Cannot resolve destination: {join_err}"
    except Exception as e:
        return False, f"Could not resolve channels: {e}"

    state["started_at"] = time.time()
    state["paused"] = False
    save_state(state)

    global sync_handlers_registered
    if not sync_handlers_registered:
        userbot.add_event_handler(sync_edited_message, events.MessageEdited())
        userbot.add_event_handler(sync_deleted_messages, events.MessageDeleted())
        sync_handlers_registered = True

    forward_task = asyncio.get_event_loop().create_task(
        forwarding_supervisor(sources, dest_entity)
    )
    return True, "Started."


async def stop_forwarding():
    global forward_task
    if forward_task and not forward_task.done():
        forward_task.cancel()
        try:
            await forward_task
        except asyncio.CancelledError:
            pass
    state["started_at"] = None
    state["paused"] = False
    save_state(state)


async def sync_edited_message(event):
    if not state.get("sync_edits") or not state.get("dest"):
        return
    source_key = sync_source_ids.get(int(event.chat_id or 0))
    if not source_key:
        username = str(getattr(event.chat, "username", "") or "")
        source_key = next((src for src in source_list() if src == username or src == f"@{username}"), None)
    if not source_key:
        return
    dest_ids = state.get("forward_map", {}).get(sent_message_mapping_key(source_key, event.id), [])
    if not dest_ids:
        return
    try:
        dest_entity = await userbot.get_entity(_parse_chat(state["dest"]))
        for dest_id in dest_ids:
            await userbot.edit_message(dest_entity, dest_id, render_caption(event, source_key))
    except Exception as e:
        log.warning("Could not sync edited source message %s: %s", event.id, e)


async def sync_deleted_messages(event):
    if not state.get("sync_deletes") or not state.get("dest"):
        return
    source_keys = source_list()
    source_key = sync_source_ids.get(int(getattr(event, "chat_id", 0) or 0))
    if not source_key:
        return
    dest_ids = []
    deleted = set(int(x) for x in getattr(event, "deleted_ids", []) or [])
    for key, mapped in list((state.get("forward_map") or {}).items()):
        source, _, source_id = key.rpartition("|")
        if source in source_keys and source == source_key and source_id.isdigit() and int(source_id) in deleted:
            dest_ids.extend(mapped)
            state["forward_map"].pop(key, None)
    if dest_ids:
        try:
            dest_entity = await userbot.get_entity(_parse_chat(state["dest"]))
            await userbot.delete_messages(dest_entity, dest_ids, revoke=True)
            save_state(state)
        except Exception as e:
            log.warning("Could not sync deleted source message: %s", e)


async def sha256_video(msg) -> str:
    """Download a video to a temporary file and hash its exact bytes."""
    fd, path = tempfile.mkstemp(prefix="video-scan-", suffix=".bin")
    os.close(fd)
    try:
        result = await userbot.download_media(msg, file=path)
        if not result or not os.path.exists(path):
            raise RuntimeError("Telegram returned no downloaded file")
        digest = hashlib.sha256()
        with open(path, "rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.hexdigest()
    finally:
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass


async def scan_destination(update: Update):
    if not state.get("dest"):
        await update.message.reply_text("Set the destination first with /setdest.")
        return
    if forward_task and not forward_task.done():
        await update.message.reply_text("Stop forwarding before scanning: /stop")
        return
    try:
        entity = await userbot.get_entity(_parse_chat(state["dest"]))
    except Exception as e:
        await update.message.reply_text(f"Could not open destination: {e}")
        return

    status = await update.message.reply_text(
        f"🔎 Scanning destination {state['dest']}…\n"
        "Collecting video size/duration and checking exact file hashes. This can take a while."
    )
    hash_keepers: dict[str, int] = {}
    scanned = videos = bytes_total = seconds_total = 0
    exact_duplicates: list[dict] = []
    inventory: list[dict] = []
    try:
        async for msg in userbot.iter_messages(entity, reverse=True):
            scanned += 1
            if not is_video(msg) or not video_document(msg):
                continue
            size, duration, _ = video_meta(msg)
            doc = video_document(msg)
            video_attr = next((a for a in (doc.attributes or []) if isinstance(a, DocumentAttributeVideo)), None)
            videos += 1
            bytes_total += size
            seconds_total += duration
            row = {
                "message_id": int(msg.id),
                "date_utc": msg.date.isoformat() if msg.date else "",
                "size_bytes": size,
                "size_mib": round(size / (1024 * 1024), 3),
                "duration_seconds": duration,
                "width": int(video_attr.w or 0) if video_attr else 0,
                "height": int(video_attr.h or 0) if video_attr else 0,
                "sha256": "",
                "duplicate_of": "",
            }
            inventory.append(row)
            # Hash all videos: identical bytes can have different captions or
            # Telegram metadata, so size/duration buckets alone aren't proof.
            try:
                digest = await sha256_video(msg)
                row["sha256"] = digest
                keeper_id = hash_keepers.get(digest)
                if keeper_id is not None:
                    row["duplicate_of"] = keeper_id
                    exact_duplicates.append({
                        "delete_id": int(msg.id), "keep_id": keeper_id,
                        "size": size, "duration": duration, "sha256": digest,
                    })
                else:
                    hash_keepers[digest] = int(msg.id)
            except Exception as e:
                log.warning("Could not hash destination video %s: %s", msg.id, e)

            if scanned % 100 == 0:
                try:
                    await status.edit_text(f"🔎 Scanned {scanned} messages · {videos} videos · {len(exact_duplicates)} exact duplicates so far…")
                except Exception:
                    pass
    except Exception as e:
        await status.edit_text(f"❌ Scan stopped with an error after {scanned} messages: {e}")
        return

    state["pending_scan"] = {
        "dest": str(state["dest"]),
        "created_at": int(time.time()),
        "delete_ids": [item["delete_id"] for item in exact_duplicates],
        "duplicates": exact_duplicates,
    }
    save_state(state)
    summary = (
        f"✅ Scan complete for {state['dest']}\n"
        f"Messages checked: {scanned}\nVideos checked: {videos}\n"
        f"Total video data: {bytes_total / (1024**3):.2f} GiB · {seconds_total // 3600}h {(seconds_total % 3600) // 60}m\n"
        f"Exact duplicate copies: {len(exact_duplicates)}\n"
    )
    if exact_duplicates:
        sample = ", ".join(f"{item['delete_id']} (keeps {item['keep_id']})" for item in exact_duplicates[:20])
        summary += f"\nPreview (up to 20): {sample}\n\nTo permanently delete only the listed duplicate copies, send /scan confirm.\nTo discard the preview, send /scan cancel."
    else:
        summary += "No exact duplicate files found. Nothing will be deleted."
    await status.edit_text(summary)
    if inventory:
        output = io.StringIO()
        writer = csv.DictWriter(output, fieldnames=["message_id", "date_utc", "size_bytes", "size_mib", "duration_seconds", "width", "height", "sha256", "duplicate_of"])
        writer.writeheader()
        writer.writerows(inventory)
        await update.message.reply_document(
            document=io.BytesIO(output.getvalue().encode("utf-8")),
            filename="destination-video-scan.csv",
            caption="Per-video scan report. Duplicate rows are listed in the scan summary; deletion still requires /scan confirm.",
        )


async def confirm_scan_deletion(update: Update):
    pending = state.get("pending_scan") or {}
    ids = [int(x) for x in pending.get("delete_ids", [])]
    if not ids:
        await update.message.reply_text("No duplicate scan is waiting for confirmation. Run /scan first.")
        return
    if str(pending.get("dest")) != str(state.get("dest")):
        await update.message.reply_text("Destination changed since the scan. Run /scan again before confirming.")
        return
    if time.time() - int(pending.get("created_at", 0)) > 3600:
        state.pop("pending_scan", None)
        save_state(state)
        await update.message.reply_text("That scan preview expired. Run /scan again.")
        return
    if forward_task and not forward_task.done():
        await update.message.reply_text("Stop forwarding before deleting: /stop")
        return
    try:
        entity = await userbot.get_entity(_parse_chat(state["dest"]))
        verified_ids = []
        expected = {
            int(item["delete_id"]): {
                "keep_id": int(item["keep_id"]),
                "sha256": item["sha256"],
            }
            for item in pending.get("duplicates", [])
        }
        keeper_hashes: dict[int, Optional[str]] = {}
        stale = 0
        for msg_id in ids:
            current = await userbot.get_messages(entity, ids=msg_id)
            if not current or not video_document(current):
                stale += 1
                continue
            try:
                current_hash = await sha256_video(current)
            except Exception:
                stale += 1
                continue
            duplicate_info = expected.get(msg_id)
            if not duplicate_info or current_hash != duplicate_info["sha256"]:
                stale += 1
                continue
            keeper_id = duplicate_info["keep_id"]
            if keeper_id not in keeper_hashes:
                keeper = await userbot.get_messages(entity, ids=keeper_id)
                if keeper and video_document(keeper):
                    try:
                        keeper_hashes[keeper_id] = await sha256_video(keeper)
                    except Exception:
                        keeper_hashes[keeper_id] = None
                else:
                    keeper_hashes[keeper_id] = None
            if keeper_hashes.get(keeper_id) == current_hash:
                verified_ids.append(msg_id)
            else:
                stale += 1
        deleted = 0
        for start in range(0, len(verified_ids), 100):
            batch = verified_ids[start:start + 100]
            await userbot.delete_messages(entity, batch, revoke=True)
            deleted += len(batch)
        state.pop("pending_scan", None)
        save_state(state)
        await update.message.reply_text(f"🗑️ Deleted {deleted} verified duplicate message(s) from {state['dest']}. Kept the oldest copy in each exact-match group. Skipped {stale} changed or unavailable message(s).")
        await send_log(f"🗑️ Duplicate scan deleted {deleted} message(s) from {state['dest']}.")
    except Exception as e:
        await update.message.reply_text(f"❌ Delete failed: {e}\nThe preview is retained; you can retry /scan confirm.")


async def cmd_scan(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update): return
    action = (ctx.args[0].casefold() if ctx.args else "")
    if action == "confirm":
        await confirm_scan_deletion(update)
    elif action == "cancel":
        state.pop("pending_scan", None)
        save_state(state)
        await update.message.reply_text("Scan preview discarded. No messages deleted.")
    else:
        await scan_destination(update)

# ─── bot handlers ──────────────────────────────────────────────────────────

async def cmd_start(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update): return
    logged_in = await is_logged_in()
    kb = [["/login"], ["/setsource", "/setdest"], ["/begin", "/stop"], ["/pause", "/resume"], ["/scan", "/status"], ["/stats", "/restart"]]
    inline = InlineKeyboardMarkup([
        [InlineKeyboardButton("▶️ Begin", callback_data="control:begin"), InlineKeyboardButton("⏹ Stop", callback_data="control:stop")],
        [InlineKeyboardButton("⏸ Pause", callback_data="control:pause"), InlineKeyboardButton("▶️ Resume", callback_data="control:resume")],
        [InlineKeyboardButton("📊 Status", callback_data="control:status"), InlineKeyboardButton("🔎 Scan destination", callback_data="control:scan")],
    ])
    await update.message.reply_text(
        "👋 *Video Forwarder Bot*\n\n"
        f"{'✅ Userbot logged in' if logged_in else '⚠️ Not logged in — use /login first'}\n\n"
        "• /login — login your Telegram account\n"
        "• /setsource `@channel` — set source\n"
        "• /setdest `@channel or id` — set destination\n"
        "• /begin — start forwarding\n"
        "• /stop — stop forwarding\n"
        "• /status — current config\n"
        "• /stats — counters & uptime\n"
        "• /setstart `https://t.me/channel/123` — start from specific message\n"
        "• /restart — restart stuck session without re-forwarding\n"
        "• /setlogchannel `@channel` — set log channel\n"
        "• /addsource /rmsource /sources — manage multiple sources\n"
        "• /scan — preview exact duplicate videos in destination; `/scan confirm` deletes\n"
        "• /pause /resume /skip /setdelay — control forwarding\n"
        "• /setcaption `{caption}` — customize forwarded captions\n"
        "• /sync edits on|off; /sync deletes on|off — mirror edits/deletions\n"
        "• /backup /restore — backup or restore settings and counters",
        parse_mode="Markdown",
        reply_markup=ReplyKeyboardMarkup(kb, resize_keyboard=True),
    )
    await update.message.reply_text("Quick controls:", reply_markup=inline)

async def cmd_setsource(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update): return
    if forward_task and not forward_task.done():
        await update.message.reply_text("Stop forwarding first with /stop before changing sources.")
        return
    if not ctx.args:
        await update.message.reply_text("Usage: /setsource @username or channel_id")
        return
    state["source"] = ctx.args[0]
    state["last_id"] = 0
    state["sources"] = [ctx.args[0]]
    state["last_ids"] = {ctx.args[0]: 0}
    save_state(state)
    await update.message.reply_text(f"✅ Source set to `{state['source']}`", parse_mode="Markdown")
    await send_log(f"📥 Source set to `{state['source']}` by admin")


async def cmd_addsource(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update): return
    if forward_task and not forward_task.done():
        await update.message.reply_text("Stop forwarding first with /stop before changing sources.")
        return
    if not ctx.args:
        await update.message.reply_text("Usage: /addsource @channel_or_id")
        return
    value = ctx.args[0].strip()
    values = source_list()
    if value not in values:
        values.append(value)
    state["sources"] = values
    state["source"] = values[0] if values else None
    save_state(state)
    await update.message.reply_text("Sources: " + ", ".join(values))


async def cmd_rmsource(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update): return
    if forward_task and not forward_task.done():
        await update.message.reply_text("Stop forwarding first with /stop before changing sources.")
        return
    if not ctx.args:
        await update.message.reply_text("Usage: /rmsource @channel_or_id")
        return
    value = ctx.args[0].strip()
    values = [x for x in source_list() if x != value]
    state["sources"] = values
    state["source"] = values[0] if values else None
    save_state(state)
    await update.message.reply_text("Sources: " + (", ".join(values) if values else "none"))


async def cmd_sources(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update): return
    await update.message.reply_text("Sources: " + (", ".join(source_list()) if source_list() else "none"))

async def cmd_setdest(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update): return
    if forward_task and not forward_task.done():
        await update.message.reply_text("Stop forwarding first with /stop before changing destination.")
        return
    if not ctx.args:
        await update.message.reply_text("Usage: /setdest @username or channel_id")
        return
    if state.get("dest") != ctx.args[0]:
        state["last_id"] = 0
        state["last_ids"] = {}
        state["forwarded_keys"] = {}
        state["forward_map"] = {}
    state["dest"] = ctx.args[0]
    save_state(state)
    await update.message.reply_text(f"✅ Destination set to `{state['dest']}`", parse_mode="Markdown")
    await send_log(f"📤 Destination set to `{state['dest']}` by admin")

async def cmd_begin(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update): return
    if not ctx.args or ctx.args[0].casefold() != "confirm":
        saved = state.get("last_ids", {}).get(state.get("source"), state.get("last_id", 0))
        await update.message.reply_text(
            f"Start forwarding from the saved checkpoint (message {saved}) and keep watching for new videos?",
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton("Confirm begin", callback_data="control:begin_confirm"),
                InlineKeyboardButton("Cancel", callback_data="control:begin_cancel"),
            ]]),
        )
        return
    await update.message.reply_text("⏳ Starting forwarder...")
    ok, msg = await start_forwarding()
    await update.message.reply_text(("✅ " if ok else "❌ ") + msg)
    await send_log(f"{'▶️ Forwarding started' if ok else '❌ Start failed'}: {msg}")

async def cmd_stop(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update): return
    if ctx.args and ctx.args[0].casefold() == "confirm":
        await stop_forwarding()
        await update.message.reply_text("⛔ Forwarder stopped.")
        await send_log("⛔ Forwarding stopped by admin")
        return
    if forward_task and not forward_task.done():
        await update.message.reply_text(
            "Stop forwarding and cancel its current item? Send /stop confirm to proceed.",
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton("Confirm stop", callback_data="control:stop_confirm"),
                InlineKeyboardButton("Keep running", callback_data="control:cancel_stop"),
            ]]),
        )
        return
    await stop_forwarding()
    await update.message.reply_text("⛔ Forwarder stopped.")
    await send_log("⛔ Forwarding stopped by admin")

async def cmd_setlogchannel(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update): return
    if not ctx.args:
        await update.message.reply_text("Usage: /setlogchannel @channel or channel_id")
        return
    global LOG_CHANNEL
    LOG_CHANNEL = ctx.args[0].strip()
    state["log_channel"] = LOG_CHANNEL
    save_state(state)
    await update.message.reply_text(f"✅ Log channel set to `{LOG_CHANNEL}`", parse_mode="Markdown")
    await send_log(f"🗂 Log channel configured: `{LOG_CHANNEL}`")


async def cmd_setstart(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    """Set the starting message ID from a t.me link — skips everything before it."""
    if not is_admin(update): return
    if not ctx.args:
        await update.message.reply_text(
            "Usage: /setstart https://t.me/channel/474\n"
            "Bot will forward from message 474 onwards, ignoring earlier messages."
        )
        return
    link = ctx.args[0].strip()
    try:
        # Extract message ID from link like https://t.me/channel/474
        msg_id = int(link.rstrip("/").rsplit("/", 1)[-1])
        # Set last_id to one before so this message is included
        state["last_id"] = msg_id - 1
        save_state(state)
        await update.message.reply_text(
            f"✅ Start point set to message `{msg_id}`\n"
            f"Use /begin to start — messages before {msg_id} will be skipped.",
            parse_mode="Markdown"
        )
    except (ValueError, IndexError):
        await update.message.reply_text("❌ Invalid link. Use format: https://t.me/channel/474")


async def cmd_restart(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    """Restart a stuck forwarding session without resetting last_id (no re-forwarding)."""
    if not is_admin(update): return
    await update.message.reply_text("🔄 Restarting session...")

    # Stop current task if running
    global forward_task
    if forward_task and not forward_task.done():
        forward_task.cancel()
        try:
            await forward_task
        except asyncio.CancelledError:
            pass

    # Do NOT reset last_id — resume from exactly where we left off
    ok, msg = await start_forwarding()
    await update.message.reply_text(
        ("✅ Restarted! Resuming from message " +
         f"`{state['last_id']}`" if ok else "❌ " + msg),
        parse_mode="Markdown"
    )


async def cmd_status(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update): return
    logged_in = await is_logged_in()
    running = forward_task is not None and not forward_task.done()
    uptime = ""
    if state.get("started_at") and running:
        secs = int(time.time() - state["started_at"])
        h, m, s = secs // 3600, (secs % 3600) // 60, secs % 60
        uptime = f"\n⏱ Uptime: {h}h {m}m {s}s"
    await update.message.reply_text(
        f"*Status*\n"
        f"{'🔑 Logged in' if logged_in else '⚠️ Not logged in'}\n"
        f"{'🟢 Running' if running else '🔴 Stopped'}{uptime}\n\n"
        f"📥 Sources: `{', '.join(source_list()) or 'not set'}`\n"
        f"📤 Dest:   `{state.get('dest') or 'not set'}`\n"
        f"📦 Last msg id: `{state.get('last_id', 0)}`\n"
        f"📈 Progress: `{state.get('progress', {}).get('processed_videos', 0)} videos · msg {state.get('progress', {}).get('last_message', 'idle')}`\n"
        f"⏱ Delay: `{state.get('delay', 0.4)}s` · Live mode: `{LIVE_MODE}`\n"
        f"⏸ Paused: `{state.get('paused', False)}`",
        parse_mode="Markdown"
    )

async def cmd_stats(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update): return
    running = forward_task is not None and not forward_task.done()
    await update.message.reply_text(
        f"*Stats*\n"
        f"📨 Total forwarded: `{state.get('forwarded', 0)}`\n"
        f"📦 Data via download: `{state.get('bytes_forwarded', 0) / (1024**3):.2f} GiB`\n"
        f"❌ Failed: `{state.get('failures', 0)}`\n"
        f"📅 Today: `{state.get('daily', {}).get(time.strftime('%Y-%m-%d', time.gmtime()), 0)}`\n"
        f"{'🟢 Running' if running else '🔴 Stopped'}",
        parse_mode="Markdown"
    )


async def cmd_pause(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update): return
    if not forward_task or forward_task.done():
        await update.message.reply_text("Forwarding isn't running.")
        return
    state["paused"] = True
    save_state(state)
    await update.message.reply_text("⏸ Paused. Use /resume to continue.")


async def cmd_resume(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update): return
    if not forward_task or forward_task.done():
        await update.message.reply_text("Forwarding isn't running. Use /begin.")
        return
    state["paused"] = False
    save_state(state)
    await update.message.reply_text("▶️ Resumed.")


async def cmd_skip(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update): return
    global active_item_task
    if active_item_task and not active_item_task.done():
        active_item_task.cancel()
        await update.message.reply_text("⏭ Skipped the current video. The queue will continue.")
    else:
        await update.message.reply_text("No video is currently being forwarded.")


async def cmd_setdelay(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update): return
    try:
        delay = float(ctx.args[0])
        if delay < 0 or delay > 3600:
            raise ValueError
    except (IndexError, ValueError):
        await update.message.reply_text("Usage: /setdelay <0–3600 seconds>")
        return
    state["delay"] = delay
    save_state(state)
    await update.message.reply_text(f"✅ Delay between items set to {delay:g}s.")


async def cmd_setcaption(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update): return
    template = " ".join(ctx.args)
    if not template:
        await update.message.reply_text("Usage: /setcaption {caption} · placeholders: {caption}, {source}, {source_id}")
        return
    try:
        template.format(caption="sample", source="source", source_id=1)
    except Exception as e:
        await update.message.reply_text(f"Invalid template: {e}")
        return
    state["caption_template"] = template
    save_state(state)
    await update.message.reply_text("✅ Caption template saved.")


async def cmd_sync(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update): return
    if len(ctx.args) != 2 or ctx.args[0].casefold() not in {"edits", "deletes"} or ctx.args[1].casefold() not in {"on", "off"}:
        await update.message.reply_text("Usage: /sync edits on|off or /sync deletes on|off")
        return
    key = "sync_edits" if ctx.args[0].casefold() == "edits" else "sync_deletes"
    state[key] = ctx.args[1].casefold() == "on"
    save_state(state)
    await update.message.reply_text(f"✅ Sync {ctx.args[0]}: {ctx.args[1].casefold()}.")


async def cmd_backup(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update): return
    import io
    data = json.dumps(state, indent=2, ensure_ascii=False).encode("utf-8")
    await update.message.reply_document(document=io.BytesIO(data), filename="video-forwarder-backup.json", caption="Settings and counters backup (does not include Telegram credentials/session).")


async def cmd_restore(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    global LOG_CHANNEL
    if not is_admin(update): return
    source_message = update.message if update.message.document else update.message.reply_to_message
    if not source_message or not source_message.document:
        await update.message.reply_text("Attach a JSON file from /backup to the /restore command.")
        return
    if forward_task and not forward_task.done():
        await update.message.reply_text("Stop forwarding first with /stop, then restore.")
        return
    try:
        remote = await ctx.bot.get_file(source_message.document.file_id)
        raw = await remote.download_as_bytearray()
        data = json.loads(bytes(raw).decode("utf-8"))
        if not isinstance(data, dict):
            raise ValueError("Backup root must be a JSON object")
        allowed = {"source", "sources", "dest", "last_id", "last_ids", "forwarded", "bytes_forwarded", "failures", "delay", "log_channel", "caption_template", "sync_edits", "sync_deletes", "forwarded_keys", "forward_map", "daily"}
        state.clear()
        state.update({k: v for k, v in data.items() if k in allowed})
        state.setdefault("started_at", None)
        state.setdefault("paused", False)
        if "sources" not in state:
            state["sources"] = [state["source"]] if state.get("source") else []
        LOG_CHANNEL = state.get("log_channel", LOG_CHANNEL)
        save_state(state)
        await update.message.reply_text("✅ Backup restored. No API keys or user session were changed.")
    except Exception as e:
        await update.message.reply_text(f"❌ Could not restore backup: {e}")


async def cmd_health(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update): return
    running = bool(forward_task and not forward_task.done())
    await update.message.reply_text(f"Bot process: OK\nUser session: {'connected' if userbot.is_connected() else 'disconnected'}\nForwarder: {'running' if running else 'stopped'}\nHeartbeat age: {max(0, int(time.monotonic() - last_heartbeat))}s")


async def callback_control(update: Update, ctx: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not query or not query.from_user or query.from_user.id not in ADMIN_IDS:
        return
    await query.answer()
    action = query.data.partition(":")[2]
    if action == "begin":
        saved = state.get("last_ids", {}).get(state.get("source"), state.get("last_id", 0))
        await query.message.reply_text(
            f"Start from saved checkpoint (message {saved}) and keep watching for new videos?",
            reply_markup=InlineKeyboardMarkup([[
                InlineKeyboardButton("Confirm begin", callback_data="control:begin_confirm"),
                InlineKeyboardButton("Cancel", callback_data="control:begin_cancel"),
            ]]),
        )
    elif action == "begin_confirm":
        ok, text = await start_forwarding()
        await query.message.reply_text(("✅ " if ok else "❌ ") + text)
    elif action == "begin_cancel":
        await query.message.reply_text("Begin cancelled. Nothing changed.")
    elif action == "stop":
        await query.message.reply_text("Stop forwarding and cancel the current item?", reply_markup=InlineKeyboardMarkup([[
            InlineKeyboardButton("Confirm stop", callback_data="control:stop_confirm"),
            InlineKeyboardButton("Keep running", callback_data="control:cancel_stop"),
        ]]))
    elif action == "stop_confirm":
        await stop_forwarding()
        await query.message.reply_text("⛔ Forwarder stopped.")
    elif action == "cancel_stop":
        await query.message.reply_text("Stop cancelled. Forwarding continues.")
    elif action == "pause":
        state["paused"] = True
        save_state(state)
        await query.message.reply_text("⏸ Paused.")
    elif action == "resume":
        state["paused"] = False
        save_state(state)
        await query.message.reply_text("▶️ Resumed.")
    elif action == "status":
        running = bool(forward_task and not forward_task.done())
        await query.message.reply_text(f"Forwarder: {'running' if running else 'stopped'}\nSources: {', '.join(source_list()) or 'not set'}\nDestination: {state.get('dest') or 'not set'}\nLast ID: {state.get('last_id', 0)}")
    elif action == "scan":
        if not state.get("dest"):
            await query.message.reply_text("Set the destination first with /setdest.")
        else:
            class ScanUpdate:
                message = query.message
            await scan_destination(ScanUpdate())


# ─── main ──────────────────────────────────────────────────────────────────

async def post_init(app: Application):
    global bot_app, health_server, watchdog_task
    bot_app = app
    # Minimal loopback-only endpoint for Docker and local service monitors.
    class HealthHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/health":
                self.send_error(404)
                return
            running = bool(forward_task and not forward_task.done())
            payload = json.dumps({
                "ok": userbot.is_connected(),
                "userbot_connected": userbot.is_connected(),
                "forwarder_running": running,
                "heartbeat_age_seconds": max(0, int(time.monotonic() - last_heartbeat)),
            }).encode("utf-8")
            self.send_response(200 if userbot.is_connected() else 503)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
        def log_message(self, fmt, *args):
            log.debug("health: " + fmt, *args)
    from http.server import ThreadingHTTPServer
    health_server = ThreadingHTTPServer(("0.0.0.0", HEALTH_PORT), HealthHandler)
    Thread(target=health_server.serve_forever, name="health-http", daemon=True).start()
    watchdog_task = asyncio.create_task(watchdog_loop())
    log.info("Bot ready. Admin id=%s", ADMIN_ID)

    # Connect userbot (don't login yet — user will do /login)
    await userbot.connect()

    if await is_logged_in():
        me = await userbot.get_me()
        log.info("Userbot already logged in as %s", me.username or me.first_name)
        # Auto-resume forwarding if was running before restart
        if source_list() and state.get("dest") and state.get("started_at"):
            log.info("Auto-resuming previous session...")
            ok, msg = await start_forwarding()
            log.info("Resume: %s — %s", ok, msg)
    else:
        log.info("Userbot not logged in. Admin must use /login.")
        await send_admin("⚠️ Bot started but userbot is not logged in.\nSend /login to authenticate.")


async def run():
    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .post_init(post_init)
        .build()
    )
    app.add_handler(CommandHandler("start",     cmd_start))
    app.add_handler(CommandHandler("login", cmd_login))
    app.add_handler(CommandHandler("setsource", cmd_setsource))
    app.add_handler(CommandHandler("addsource", cmd_addsource))
    app.add_handler(CommandHandler("rmsource", cmd_rmsource))
    app.add_handler(CommandHandler("sources", cmd_sources))
    app.add_handler(CommandHandler("setdest",   cmd_setdest))
    app.add_handler(CommandHandler("begin",     cmd_begin))
    app.add_handler(CommandHandler("stop",      cmd_stop))
    app.add_handler(CommandHandler("setlogchannel", cmd_setlogchannel))
    app.add_handler(CommandHandler("setstart",  cmd_setstart))
    app.add_handler(CommandHandler("restart",   cmd_restart))
    app.add_handler(CommandHandler("status",    cmd_status))
    app.add_handler(CommandHandler("stats",     cmd_stats))
    app.add_handler(CommandHandler("pause", cmd_pause))
    app.add_handler(CommandHandler("resume", cmd_resume))
    app.add_handler(CommandHandler("skip", cmd_skip))
    app.add_handler(CommandHandler("setdelay", cmd_setdelay))
    app.add_handler(CommandHandler("setcaption", cmd_setcaption))
    app.add_handler(CommandHandler("sync", cmd_sync))
    app.add_handler(CommandHandler("backup", cmd_backup))
    app.add_handler(CommandHandler("restore", cmd_restore))
    app.add_handler(CommandHandler("health", cmd_health))
    app.add_handler(CommandHandler("scan", cmd_scan))
    app.add_handler(CallbackQueryHandler(callback_control, pattern=r"^control:"))

    log.info("Starting bot...")
    async with app:
        await app.initialize()
        await app.start()
        await app.updater.start_polling(drop_pending_updates=True)
        log.info("Bot polling. Send /start to your bot on Telegram.")
        try:
            await asyncio.Event().wait()
        finally:
            if watchdog_task and not watchdog_task.done():
                watchdog_task.cancel()
            if health_server:
                health_server.shutdown()


if __name__ == "__main__":
    if "--login" in sys.argv:
        raise SystemExit(run_terminal_login())
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        log.info("Stopped.")
