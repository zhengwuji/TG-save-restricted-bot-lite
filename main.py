import pyrogram
import pyrogram.utils

# PATCH: expand pyrogram channel/chat ID range for newer Telegram channels (fixes Peer id invalid)
pyrogram.utils.MIN_CHANNEL_ID = -1009999999999
pyrogram.utils.MIN_CHAT_ID = -999999999999

from pyrogram import Client, filters
from pyrogram.errors import (
    FloodWait,
    InviteHashExpired,
    UserAlreadyParticipant,
    UsernameNotOccupied,
)
from pyrogram.types import (
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    InputMediaAudio,
    InputMediaDocument,
    InputMediaPhoto,
    InputMediaVideo,
)

import json
import logging
import os
import re
import sqlite3
import subprocess
import threading
import time
from urllib.parse import parse_qs, urlparse

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
)
log = logging.getLogger("tgbot")

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(BASE_DIR, "config.json")
STATE_DB_PATH = os.path.join(BASE_DIR, "bot_state.db")

with open(CONFIG_PATH, "r", encoding="utf-8") as f:
    DATA = json.load(f)


def getenv(var):
    return os.environ.get(var) or DATA.get(var, None)


bot_token = getenv("TOKEN")
api_hash = getenv("HASH")
api_id = getenv("ID")

bot = Client("mybot", api_id=api_id, api_hash=api_hash, bot_token=bot_token)

ss = getenv("STRING")
if ss is not None:
    acc = Client("myacc", api_id=api_id, api_hash=api_hash, session_string=ss)
    acc.start()
else:
    acc = None

# Per-chat state DB (custom target, dedup toggle, saved keys) — separate from auth session DBs
_db_lock = threading.Lock()


def _init_state_db():
    with _db_lock:
        con = sqlite3.connect(STATE_DB_PATH, timeout=10)
        try:
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS chat_settings (
                    chat_id INTEGER PRIMARY KEY,
                    target_chat TEXT,
                    dedup_enabled INTEGER NOT NULL DEFAULT 0
                )
                """
            )
            con.execute(
                """
                CREATE TABLE IF NOT EXISTS saved_items (
                    chat_id INTEGER NOT NULL,
                    source_key TEXT NOT NULL,
                    saved_at INTEGER NOT NULL,
                    PRIMARY KEY (chat_id, source_key)
                )
                """
            )
            con.commit()
        finally:
            con.close()


def get_chat_settings(chat_id: int):
    with _db_lock:
        con = sqlite3.connect(STATE_DB_PATH, timeout=10)
        try:
            row = con.execute(
                "SELECT target_chat, dedup_enabled FROM chat_settings WHERE chat_id=?",
                (chat_id,),
            ).fetchone()
            if not row:
                return None, False
            return row[0], bool(row[1])
        finally:
            con.close()


def set_target_chat(chat_id: int, target_chat):
    with _db_lock:
        con = sqlite3.connect(STATE_DB_PATH, timeout=10)
        try:
            con.execute(
                """
                INSERT INTO chat_settings (chat_id, target_chat, dedup_enabled)
                VALUES (?, ?, 0)
                ON CONFLICT(chat_id) DO UPDATE SET target_chat=excluded.target_chat
                """,
                (chat_id, target_chat),
            )
            con.commit()
        finally:
            con.close()


def set_dedup_enabled(chat_id: int, enabled: bool):
    with _db_lock:
        con = sqlite3.connect(STATE_DB_PATH, timeout=10)
        try:
            con.execute(
                """
                INSERT INTO chat_settings (chat_id, target_chat, dedup_enabled)
                VALUES (?, NULL, ?)
                ON CONFLICT(chat_id) DO UPDATE SET dedup_enabled=excluded.dedup_enabled
                """,
                (chat_id, 1 if enabled else 0),
            )
            con.commit()
        finally:
            con.close()


def is_item_saved(chat_id: int, source_key: str) -> bool:
    with _db_lock:
        con = sqlite3.connect(STATE_DB_PATH, timeout=10)
        try:
            row = con.execute(
                "SELECT 1 FROM saved_items WHERE chat_id=? AND source_key=?",
                (chat_id, source_key),
            ).fetchone()
            return row is not None
        finally:
            con.close()


def mark_item_saved(chat_id: int, source_key: str):
    with _db_lock:
        con = sqlite3.connect(STATE_DB_PATH, timeout=10)
        try:
            con.execute(
                "INSERT OR IGNORE INTO saved_items (chat_id, source_key, saved_at) VALUES (?, ?, ?)",
                (chat_id, source_key, int(time.time())),
            )
            con.commit()
        finally:
            con.close()


_init_state_db()

# Per-chat cancel events (never limits concurrency or batch size)
_cancel_lock = threading.Lock()
_active_cancels: dict[int, list[threading.Event]] = {}


def register_cancel_event(chat_id: int) -> threading.Event:
    ev = threading.Event()
    with _cancel_lock:
        _active_cancels.setdefault(chat_id, []).append(ev)
    return ev


def unregister_cancel_event(chat_id: int, ev: threading.Event):
    with _cancel_lock:
        evs = _active_cancels.get(chat_id)
        if evs and ev in evs:
            evs.remove(ev)
            if not evs:
                _active_cancels.pop(chat_id, None)


def cancel_chat_tasks(chat_id: int) -> int:
    with _cancel_lock:
        evs = list(_active_cancels.get(chat_id, []))
    for ev in evs:
        ev.set()
    return len(evs)


# FloodWait retry helper
def call_with_floodwait(fn, cancel_event=None, max_retries: int = 3):
    for attempt in range(max_retries + 1):
        try:
            return fn()
        except FloodWait as e:
            wait_sec = max(1, int(getattr(e, "value", 5))) + 1
            log.warning("FloodWait %ss (attempt %s/%s)", wait_sec, attempt + 1, max_retries + 1)
            if attempt >= max_retries:
                raise
            if cancel_event is not None:
                if cancel_event.wait(wait_sec):
                    raise InterruptedError("Cancelled during FloodWait")
            else:
                time.sleep(wait_sec)


# In-memory throttled progress tracker (no temp status files on disk)
_progress_lock = threading.Lock()
_progress_state: dict[tuple, dict] = {}


def _make_progress_cb(smsg, label: str, key: tuple):
    with _progress_lock:
        _progress_state[key] = {"ts": 0.0, "pct": -100.0}

    def _cb(current, total):
        if not total or total <= 0:
            return
        pct = current * 100.0 / total
        now = time.monotonic()
        with _progress_lock:
            st = _progress_state.get(key)
            if st is None:
                return
            if (now - st["ts"] < 4.0 and abs(pct - st["pct"]) < 10.0) and pct < 100.0:
                return
            st["ts"] = now
            st["pct"] = pct
        try:
            bot.edit_message_text(smsg.chat.id, smsg.id, f"__{label}__ : **{pct:.1f}%**")
        except Exception:
            pass

    return _cb


def _clear_progress_key(key: tuple):
    with _progress_lock:
        _progress_state.pop(key, None)


def _safe_remove(path):
    if path and os.path.exists(path):
        try:
            os.remove(path)
        except Exception:
            pass


# Link parser supporting public, private (/c/), topic (/c/<id>/<topic>/<msg>), bot (/b/), ranges, multi-links, and query params
TG_URL_RE = re.compile(r"https?://t\.me/(?:(?!https?://)[^\s<>\"'])+", re.IGNORECASE)
_TRAILING_PUNCT = ",;，。；、)）]】」』>."
RANGE_RE = re.compile(r"^\s*(\d+)\s*(?:-\s*(\d+)\s*)?$")
_HORIZ_RANGE_RE = re.compile(r"^[ \t]*-[ \t]*(\d+)")


def _clean_tme_url(raw_url: str) -> str:
    return raw_url.rstrip(_TRAILING_PUNCT)


def extract_tme_links(text: str):
    if not text:
        return []
    return [_clean_tme_url(m.group(0)) for m in TG_URL_RE.finditer(text)]


def extract_tme_link(text: str):
    links = extract_tme_links(text)
    return links[0] if links else None


def _is_invite_url(url: str) -> bool:
    parts = [p for p in urlparse(url).path.split("/") if p]
    return bool(parts) and (parts[0].startswith("+") or parts[0] == "joinchat")


def extract_tme_invite_links(text: str):
    seen = set()
    invites = []
    for url in extract_tme_links(text):
        if _is_invite_url(url) and url not in seen:
            seen.add(url)
            invites.append(url)
    return invites


def _parse_single_tme_url(url: str, range_suffix: str = ""):
    parsed = urlparse(url)
    qs = parse_qs(parsed.query, keep_blank_values=True)
    single = "single" in qs
    parts = [p for p in parsed.path.split("/") if p]
    if not parts:
        return None

    if parts[0].startswith("+") or parts[0] == "joinchat":
        return None

    kind = "public"
    chat = None
    topic_id = None
    msg_part = None

    if parts[0] == "c":
        kind = "private"
        if len(parts) == 3 and parts[1].isdigit():
            chat = int("-100" + parts[1])
            msg_part = parts[2]
        elif len(parts) == 4 and parts[1].isdigit() and parts[2].isdigit():
            chat = int("-100" + parts[1])
            topic_id = int(parts[2])
            msg_part = parts[3]
        else:
            return None
    elif parts[0] == "b":
        kind = "bot"
        if len(parts) >= 3:
            chat = parts[1]
            msg_part = parts[2]
        else:
            return None
    else:
        if parts[0] == "s" and len(parts) >= 3:
            chat = parts[1]
            msg_part = parts[2]
        elif len(parts) == 2:
            chat = parts[0]
            msg_part = parts[1]
        elif len(parts) == 3 and parts[1].isdigit():
            chat = parts[0]
            topic_id = int(parts[1])
            msg_part = parts[2]
        else:
            return None

    # Only attach spaced trailing "- <num>" when msg_part is a single numeric id
    suffix = range_suffix if (range_suffix and msg_part.isdigit()) else ""
    msg_expr = (msg_part + suffix).strip()
    rm = RANGE_RE.match(msg_expr)
    if not rm:
        return None

    from_id = int(rm.group(1))
    to_id = int(rm.group(2)) if rm.group(2) else from_id
    if to_id < from_id:
        from_id, to_id = to_id, from_id

    return {
        "kind": kind,
        "chat": chat,
        "topic_id": topic_id,
        "from_id": from_id,
        "to_id": to_id,
        "single": single,
        "raw": url,
    }


def parse_tme_post_links(text: str):
    if not text:
        return []
    results = []
    for m in TG_URL_RE.finditer(text):
        raw_match = m.group(0)
        url = _clean_tme_url(raw_match)
        # Compute end offset after stripping trailing punctuation (if any)
        trailing_len = len(raw_match) - len(url)
        tail = text[m.end() - trailing_len:]
        rm = _HORIZ_RANGE_RE.match(tail)
        range_suffix = rm.group(0) if rm else ""
        info = _parse_single_tme_url(url, range_suffix=range_suffix)
        if info:
            results.append(info)
    return results


def parse_tme_post_link(text: str):
    links = parse_tme_post_links(text)
    return links[0] if links else None


def resolve_dest(message):
    target_str, _ = get_chat_settings(message.chat.id)
    if not target_str:
        return message.chat.id, message.id, False
    dest = int(target_str) if re.fullmatch(r"-?\d+", target_str) else target_str
    return dest, None, True


def get_message_type(msg):
    if msg is None or getattr(msg, "empty", False):
        return None
    if getattr(msg, "document", None) and getattr(msg.document, "file_id", None):
        return "Document"
    if getattr(msg, "video", None) and getattr(msg.video, "file_id", None):
        return "Video"
    if getattr(msg, "animation", None) and getattr(msg.animation, "file_id", None):
        return "Animation"
    if getattr(msg, "sticker", None) and getattr(msg.sticker, "file_id", None):
        return "Sticker"
    if getattr(msg, "voice", None) and getattr(msg.voice, "file_id", None):
        return "Voice"
    if getattr(msg, "audio", None) and getattr(msg.audio, "file_id", None):
        return "Audio"
    if getattr(msg, "photo", None) and getattr(msg.photo, "file_id", None):
        return "Photo"
    if getattr(msg, "text", None):
        return "Text"
    return None


def _media_group_bucket(msg_type: str):
    if msg_type in ("Photo", "Video"):
        return "visual"
    if msg_type == "Document":
        return "document"
    if msg_type == "Audio":
        return "audio"
    return None


def _send_single_private_msg(message, msg, dest_chat, reply_to, cancel_event=None):
    msg_type = get_message_type(msg)
    if not msg_type:
        return False, "Message empty or unsupported"

    if msg_type == "Text":
        call_with_floodwait(
            lambda: bot.send_message(
                dest_chat,
                msg.text,
                entities=msg.entities,
                reply_to_message_id=reply_to,
            ),
            cancel_event=cancel_event,
        )
        return True, None

    smsg = call_with_floodwait(
        lambda: bot.send_message(
            message.chat.id, "__Downloading__", reply_to_message_id=message.id
        ),
        cancel_event=cancel_event,
    )
    file_path = None
    thumb_path = None
    down_key = (message.chat.id, message.id, msg.id, "down")
    up_key = (message.chat.id, message.id, msg.id, "up")
    try:
        file_path = call_with_floodwait(
            lambda: acc.download_media(
                msg, progress=_make_progress_cb(smsg, "Downloaded", down_key)
            ),
            cancel_event=cancel_event,
        )
        _clear_progress_key(down_key)
        if not file_path:
            return False, "Download returned empty file"

        up_cb = _make_progress_cb(smsg, "Uploaded", up_key)

        if msg_type == "Document":
            if getattr(msg.document, "thumbs", None):
                try:
                    thumb_path = acc.download_media(msg.document.thumbs[0].file_id)
                except Exception:
                    thumb_path = None
            call_with_floodwait(
                lambda: bot.send_document(
                    dest_chat,
                    file_path,
                    thumb=thumb_path,
                    caption=msg.caption,
                    caption_entities=msg.caption_entities,
                    reply_to_message_id=reply_to,
                    progress=up_cb,
                ),
                cancel_event=cancel_event,
            )
        elif msg_type == "Video":
            if getattr(msg.video, "thumbs", None):
                try:
                    thumb_path = acc.download_media(msg.video.thumbs[0].file_id)
                except Exception:
                    thumb_path = None
            call_with_floodwait(
                lambda: bot.send_video(
                    dest_chat,
                    file_path,
                    duration=msg.video.duration,
                    width=msg.video.width,
                    height=msg.video.height,
                    thumb=thumb_path,
                    caption=msg.caption,
                    caption_entities=msg.caption_entities,
                    reply_to_message_id=reply_to,
                    progress=up_cb,
                ),
                cancel_event=cancel_event,
            )
        elif msg_type == "Animation":
            call_with_floodwait(
                lambda: bot.send_animation(
                    dest_chat, file_path, reply_to_message_id=reply_to
                ),
                cancel_event=cancel_event,
            )
        elif msg_type == "Sticker":
            call_with_floodwait(
                lambda: bot.send_sticker(
                    dest_chat, file_path, reply_to_message_id=reply_to
                ),
                cancel_event=cancel_event,
            )
        elif msg_type == "Voice":
            call_with_floodwait(
                lambda: bot.send_voice(
                    dest_chat,
                    file_path,
                    caption=msg.caption,
                    caption_entities=msg.caption_entities,
                    reply_to_message_id=reply_to,
                    progress=up_cb,
                ),
                cancel_event=cancel_event,
            )
        elif msg_type == "Audio":
            if getattr(msg.audio, "thumbs", None):
                try:
                    thumb_path = acc.download_media(msg.audio.thumbs[0].file_id)
                except Exception:
                    thumb_path = None
            call_with_floodwait(
                lambda: bot.send_audio(
                    dest_chat,
                    file_path,
                    thumb=thumb_path,
                    caption=msg.caption,
                    caption_entities=msg.caption_entities,
                    reply_to_message_id=reply_to,
                    progress=up_cb,
                ),
                cancel_event=cancel_event,
            )
        elif msg_type == "Photo":
            call_with_floodwait(
                lambda: bot.send_photo(
                    dest_chat,
                    file_path,
                    caption=msg.caption,
                    caption_entities=msg.caption_entities,
                    reply_to_message_id=reply_to,
                ),
                cancel_event=cancel_event,
            )
        return True, None
    finally:
        _clear_progress_key(down_key)
        _clear_progress_key(up_key)
        _safe_remove(file_path)
        _safe_remove(thumb_path)
        try:
            bot.delete_messages(message.chat.id, [smsg.id])
        except Exception:
            pass


def _send_media_group_private(message, group_msgs, dest_chat, reply_to, cancel_event=None):
    buckets = {_media_group_bucket(get_message_type(m)) for m in group_msgs}
    if None in buckets or len(buckets) != 1 or len(group_msgs) < 2:
        for m in group_msgs:
            if cancel_event and cancel_event.is_set():
                return False, "Cancelled"
            ok, err = _send_single_private_msg(message, m, dest_chat, reply_to, cancel_event)
            if not ok:
                return ok, err
        return True, None

    smsg = call_with_floodwait(
        lambda: bot.send_message(
            message.chat.id,
            f"__Downloading album ({len(group_msgs)} items)__",
            reply_to_message_id=message.id,
        ),
        cancel_event=cancel_event,
    )
    temp_files = []
    try:
        media_items = []
        for idx, m in enumerate(group_msgs, 1):
            if cancel_event and cancel_event.is_set():
                return False, "Cancelled"
            mtype = get_message_type(m)
            key = (message.chat.id, message.id, m.id, f"gdown{idx}")
            fpath = call_with_floodwait(
                lambda: acc.download_media(
                    m, progress=_make_progress_cb(smsg, f"Downloaded {idx}/{len(group_msgs)}", key)
                ),
                cancel_event=cancel_event,
            )
            _clear_progress_key(key)
            if not fpath:
                continue
            temp_files.append(fpath)

            tpath = None
            if mtype == "Video" and getattr(m.video, "thumbs", None):
                try:
                    tpath = acc.download_media(m.video.thumbs[0].file_id)
                except Exception:
                    tpath = None
            elif mtype == "Document" and getattr(m.document, "thumbs", None):
                try:
                    tpath = acc.download_media(m.document.thumbs[0].file_id)
                except Exception:
                    tpath = None
            elif mtype == "Audio" and getattr(m.audio, "thumbs", None):
                try:
                    tpath = acc.download_media(m.audio.thumbs[0].file_id)
                except Exception:
                    tpath = None
            if tpath:
                temp_files.append(tpath)

            cap = m.caption or ""
            ent = m.caption_entities
            if mtype == "Photo":
                media_items.append(InputMediaPhoto(fpath, caption=cap, caption_entities=ent))
            elif mtype == "Video":
                media_items.append(
                    InputMediaVideo(
                        fpath,
                        thumb=tpath,
                        duration=m.video.duration,
                        width=m.video.width,
                        height=m.video.height,
                        caption=cap,
                        caption_entities=ent,
                    )
                )
            elif mtype == "Document":
                media_items.append(
                    InputMediaDocument(fpath, thumb=tpath, caption=cap, caption_entities=ent)
                )
            elif mtype == "Audio":
                media_items.append(
                    InputMediaAudio(fpath, thumb=tpath, caption=cap, caption_entities=ent)
                )

        if not media_items:
            return False, "No downloadable media in group"

        call_with_floodwait(
            lambda: bot.send_media_group(
                dest_chat, media_items, reply_to_message_id=reply_to
            ),
            cancel_event=cancel_event,
        )
        return True, None
    except Exception as e:
        log.warning("send_media_group failed (%s), falling back to single", e)
        return False, str(e)
    finally:
        for f in temp_files:
            _safe_remove(f)
        try:
            bot.delete_messages(message.chat.id, [smsg.id])
        except Exception:
            pass


def handle_private(message, chatid, msgid, single=False, processed_groups=None, cancel_event=None):
    dest_chat, reply_to, forwarded_to_custom = resolve_dest(message)
    msg = call_with_floodwait(
        lambda: acc.get_messages(chatid, msgid),
        cancel_event=cancel_event,
    )
    if msg is None or getattr(msg, "empty", False):
        return False, "Message not found or deleted", None

    mgid = getattr(msg, "media_group_id", None)
    # Telegram appends ?single when copying links from album posts;
    # always fetch the whole media group when grouped (or ?single is present).
    if mgid or single:
        if mgid and processed_groups is not None and mgid in processed_groups:
            return True, "SKIP_GROUP", None
        try:
            group_msgs = call_with_floodwait(
                lambda: acc.get_media_group(chatid, msgid),
                cancel_event=cancel_event,
            )
            if group_msgs and len(group_msgs) > 1:
                ok, err = _send_media_group_private(
                    message, group_msgs, dest_chat, reply_to, cancel_event
                )
                if ok:
                    if processed_groups is not None:
                        actual_mgid = mgid or getattr(group_msgs[0], "media_group_id", None)
                        if actual_mgid:
                            processed_groups.add(actual_mgid)
                    if forwarded_to_custom:
                        bot.send_message(
                            message.chat.id,
                            f"✅ 已转存相册（{len(group_msgs)} 条）到目标频道",
                            reply_to_message_id=message.id,
                        )
                    return True, None, [m.id for m in group_msgs]
        except ValueError as e:
            if mgid:
                log.warning("get_media_group failed for %s/%s: %s", chatid, msgid, e)
        except Exception as e:
            log.warning("get_media_group failed for %s/%s: %s", chatid, msgid, e)

    ok, err = _send_single_private_msg(message, msg, dest_chat, reply_to, cancel_event)
    if ok and forwarded_to_custom:
        bot.send_message(
            message.chat.id,
            f"✅ 已转存消息 #{msgid} 到目标频道",
            reply_to_message_id=message.id,
        )
    return ok, err, [msgid]


# Server health status helper (redacted: no IPs, ports, secrets, or paths)
def _format_server_status() -> str:
    lines = ["**📊 服务器状态摘要**"]
    try:
        mem_info = {}
        with open("/proc/meminfo", "r", encoding="utf-8") as f:
            for line in f:
                parts = line.split()
                if len(parts) >= 2:
                    mem_info[parts[0].rstrip(":")] = int(parts[1])
        total_mb = mem_info.get("MemTotal", 0) // 1024
        avail_mb = mem_info.get("MemAvailable", 0) // 1024
        used_mb = max(0, total_mb - avail_mb)
        swap_t = mem_info.get("SwapTotal", 0) // 1024
        swap_f = mem_info.get("SwapFree", 0) // 1024
        lines.append(f"内存：`{used_mb} / {total_mb} MB`（可用 `{avail_mb} MB`）")
        lines.append(f"Swap/zram：`{max(0, swap_t - swap_f)} / {swap_t} MB`")
    except Exception:
        pass

    try:
        st = os.statvfs("/")
        d_total = st.f_blocks * st.f_frsize / (1024 ** 3)
        d_avail = st.f_bavail * st.f_frsize / (1024 ** 3)
        d_used = max(0.0, d_total - d_avail)
        lines.append(f"磁盘：`/` `{d_used:.1f} / {d_total:.1f} GB`（可用 `{d_avail:.1f} GB`）")
    except Exception:
        pass

    try:
        with open("/proc/loadavg", "r", encoding="utf-8") as f:
            la = " ".join(f.read().split()[:3])
        with open("/proc/uptime", "r", encoding="utf-8") as f:
            up_s = int(float(f.read().split()[0]))
        days, rem = divmod(up_s, 86400)
        hours, rem = divmod(rem, 3600)
        mins = rem // 60
        lines.append(f"负载：`{la}` | 运行：`{days}天 {hours}时 {mins}分`")
    except Exception:
        pass

    svc_list = [
        ("caddy", "caddy"),
        ("sub2api", "sub2api"),
        ("postgres", "postgresql@16-main"),
        ("redis", "redis-server"),
        ("docker", "docker"),
        ("fail2ban", "fail2ban"),
        ("zram-swap", "zram-swap"),
        ("tgbot", "tgbot"),
    ]
    svc_status = []
    for label, unit in svc_list:
        try:
            r = subprocess.run(
                ["systemctl", "is-active", unit],
                capture_output=True,
                text=True,
                timeout=3,
            )
            ok = r.stdout.strip() == "active"
            svc_status.append(f"{'🟢' if ok else '🔴'} {label}")
        except Exception:
            svc_status.append(f"⚪ {label}")
    for label, pat in (("xray", "/xray "), ("cloudflared", "cloudflared.bin")):
        try:
            r = subprocess.run(["pgrep", "-f", pat], capture_output=True, timeout=3)
            ok = r.returncode == 0
            svc_status.append(f"{'🟢' if ok else '🔴'} {label}")
        except Exception:
            svc_status.append(f"⚪ {label}")
    lines.append("\n**核心服务：**\n" + "  ".join(svc_status[:5]) + "\n" + "  ".join(svc_status[5:]))
    return "\n".join(lines)


USAGE = """**FOR PUBLIC CHATS**

__just send post/s link__

**FOR PRIVATE CHATS**

__first send invite link of the chat (unnecessary if the account of string session already member of the chat)
then send post/s link (also supports topic links `/c/id/topic/msg`)__

**FOR BOT CHATS**

```
https://t.me/b/botusername/4321
```

**MULTI POSTS**

__支持范围链接，也支持一次粘贴多条链接（换行或空格分隔，可混用不同频道/私密链接/范围/`?single`）__

```
https://t.me/xxxx/1001-1010
https://t.me/c/xxxx/101 - 120

https://t.me/xxxx/1191
https://t.me/xxxx/1192
```

**COMMANDS**
- `/status` — 查看服务器运行状态摘要
- `/cancel` — 取消当前对话正在执行的批量任务
- `/settarget <频道ID|@用户名|off>` — 设置当前对话的自定义转存目标
- `/target` — 查看当前转存目标与去重开关
- `/dedup on|off` — 开启/关闭当前对话的链接去重（默认 `off`）
- `/myid` — 查看当前对话 Chat ID
"""


@bot.on_message(filters.command(["start", "help"]))
def send_start(client, message):
    mention = message.from_user.mention if message.from_user else "there"
    bot.send_message(
        message.chat.id,
        f"__👋 Hi **{mention}**, I am Save Restricted Bot, I can send you restricted content by its post link__\n\n{USAGE}",
        reply_markup=InlineKeyboardMarkup(
            [[InlineKeyboardButton("🌐 Source Code", url="https://github.com/bipinkrish/Save-Restricted-Bot")]]
        ),
        reply_to_message_id=message.id,
    )


@bot.on_message(filters.command(["status"]))
def cmd_status(client, message):
    log.info("cmd /status chat=%s", message.chat.id)
    bot.send_message(
        message.chat.id,
        _format_server_status(),
        reply_to_message_id=message.id,
    )


@bot.on_message(filters.command(["myid"]))
def cmd_myid(client, message):
    uid = message.from_user.id if message.from_user else "N/A"
    bot.send_message(
        message.chat.id,
        f"Chat ID: `{message.chat.id}`\nUser ID: `{uid}`",
        reply_to_message_id=message.id,
    )


@bot.on_message(filters.command(["cancel"]))
def cmd_cancel(client, message):
    n = cancel_chat_tasks(message.chat.id)
    log.info("cmd /cancel chat=%s cancelled=%s", message.chat.id, n)
    if n > 0:
        bot.send_message(
            message.chat.id,
            f"🛑 已发送取消信号（{n} 个进行中的任务将在当前条目完成后停止）",
            reply_to_message_id=message.id,
        )
    else:
        bot.send_message(
            message.chat.id,
            "当前没有正在执行的批量任务。",
            reply_to_message_id=message.id,
        )


@bot.on_message(filters.command(["target"]))
def cmd_target(client, message):
    target_str, dedup = get_chat_settings(message.chat.id)
    t_disp = target_str if target_str else "当前对话（默认）"
    d_disp = "开启 (`on`)" if dedup else "关闭 (`off`)"
    bot.send_message(
        message.chat.id,
        f"当前转存目标：`{t_disp}`\n去重开关：{d_disp}",
        reply_to_message_id=message.id,
    )


@bot.on_message(filters.command(["settarget"]))
def cmd_settarget(client, message):
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2:
        bot.send_message(
            message.chat.id,
            "用法：`/settarget -100xxxxxxxxxx`、`/settarget @channel` 或 `/settarget off`",
            reply_to_message_id=message.id,
        )
        return
    arg = parts[1].strip()
    if arg.lower() == "off":
        set_target_chat(message.chat.id, None)
        log.info("cmd /settarget off chat=%s", message.chat.id)
        bot.send_message(
            message.chat.id,
            "已清除自定义转存目标，恢复发送到当前对话。",
            reply_to_message_id=message.id,
        )
        return
    dest = int(arg) if re.fullmatch(r"-?\d+", arg) else arg
    try:
        ch = bot.get_chat(dest)
        set_target_chat(message.chat.id, str(dest))
        log.info("cmd /settarget chat=%s target=%s", message.chat.id, dest)
        bot.send_message(
            message.chat.id,
            f"✅ 已设置转存目标：**{ch.title or ch.first_name or dest}** (`{dest}`)",
            reply_to_message_id=message.id,
        )
    except Exception as e:
        bot.send_message(
            message.chat.id,
            f"❌ 无法访问目标 `{arg}`：{e}\n请确保机器人已加入该频道并拥有发送权限。",
            reply_to_message_id=message.id,
        )


@bot.on_message(filters.command(["dedup"]))
def cmd_dedup(client, message):
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2 or parts[1].strip().lower() not in ("on", "off"):
        _, cur = get_chat_settings(message.chat.id)
        bot.send_message(
            message.chat.id,
            f"用法：`/dedup on` 或 `/dedup off`\n当前状态：`{'on' if cur else 'off'}`",
            reply_to_message_id=message.id,
        )
        return
    enabled = parts[1].strip().lower() == "on"
    set_dedup_enabled(message.chat.id, enabled)
    log.info("cmd /dedup=%s chat=%s", enabled, message.chat.id)
    bot.send_message(
        message.chat.id,
        f"✅ 当前对话去重已{'开启' if enabled else '关闭'}。",
        reply_to_message_id=message.id,
    )


@bot.on_message(
    filters.text
    & ~filters.command(["start", "help", "status", "cancel", "target", "settarget", "dedup", "myid"])
)
def save(client, message):
    text = message.text or ""
    if "t.me/" not in text.lower():
        return

    # Join invite links (also allow mixed invite + post links in one message)
    invites = extract_tme_invite_links(text)
    infos = parse_tme_post_links(text)

    if not invites and not infos:
        log.info("ignored non-post t.me link chat=%s", message.chat.id)
        return

    cancel_ev = register_cancel_event(message.chat.id)
    try:
        for i_idx, invite in enumerate(invites):
            if cancel_ev.is_set():
                bot.send_message(message.chat.id, "🛑 任务已取消。", reply_to_message_id=message.id)
                return
            log.info("invite chat=%s (%s/%s)", message.chat.id, i_idx + 1, len(invites))
            if acc is None:
                bot.send_message(message.chat.id, "**String Session is not Set**", reply_to_message_id=message.id)
                break
            try:
                call_with_floodwait(lambda: acc.join_chat(invite), cancel_event=cancel_ev)
                bot.send_message(message.chat.id, "**Chat Joined**", reply_to_message_id=message.id)
            except UserAlreadyParticipant:
                bot.send_message(message.chat.id, "**Chat already Joined**", reply_to_message_id=message.id)
            except InviteHashExpired:
                bot.send_message(message.chat.id, "**Invalid or Expired Link**", reply_to_message_id=message.id)
            except InterruptedError:
                bot.send_message(message.chat.id, "🛑 任务已取消。", reply_to_message_id=message.id)
                return
            except Exception as e:
                log.warning("join_chat failed chat=%s err=%s", message.chat.id, e)
                bot.send_message(message.chat.id, f"**Error** : __{e}__", reply_to_message_id=message.id)
            if i_idx < len(invites) - 1 or infos:
                if cancel_ev.wait(1):
                    bot.send_message(message.chat.id, "🛑 任务已取消。", reply_to_message_id=message.id)
                    return

        if not infos:
            return

        dest_chat, reply_to, forwarded_to_custom = resolve_dest(message)
        _, dedup_on = get_chat_settings(message.chat.id)

        # Expand all links into ordered items (no batch cap, no concurrency limit).
        # Deduplicate identical (kind, chat, msgid) within the same message to prevent accidental double sends.
        items = []
        seen_in_batch = set()
        for info in infos:
            for msgid in range(info["from_id"], info["to_id"] + 1):
                src_key = f"{info['kind']}:{info['chat']}:{msgid}"
                if src_key in seen_in_batch:
                    continue
                seen_in_batch.add(src_key)
                items.append((info, msgid, src_key))

        total_items = len(items)
        multi_link = len(infos) > 1
        log.info(
            "job start chat=%s links=%s total=%s dedup=%s",
            message.chat.id, len(infos), total_items, dedup_on,
        )

        processed_groups = set()
        skip_links = set()
        ok_count = 0
        fail_count = 0
        skipped_dedup = 0
        skipped_group = 0

        for idx, (info, msgid, src_key) in enumerate(items):
            if cancel_ev.is_set():
                bot.send_message(
                    message.chat.id,
                    f"🛑 任务已在消息 `#{msgid}` 前取消。",
                    reply_to_message_id=message.id,
                )
                log.info("job cancelled chat=%s at=%s/%s", message.chat.id, idx + 1, total_items)
                return

            kind = info["kind"]
            chat = info["chat"]
            single = info["single"]
            link_id = (kind, chat, info["raw"])
            if link_id in skip_links:
                continue

            if dedup_on and is_item_saved(message.chat.id, src_key):
                skipped_dedup += 1
                continue

            did_work = False
            if kind in ("private", "bot"):
                if acc is None:
                    bot.send_message(message.chat.id, "**String Session is not Set**", reply_to_message_id=message.id)
                    fail_count += 1
                    skip_links.add(link_id)
                    continue
                did_work = True
                try:
                    ok, err, saved_ids = handle_private(
                        message, chat, msgid, single=single,
                        processed_groups=processed_groups, cancel_event=cancel_ev,
                    )
                    if ok:
                        if err == "SKIP_GROUP":
                            skipped_group += 1
                            did_work = False
                        else:
                            ok_count += 1
                            if saved_ids:
                                for sid in saved_ids:
                                    mark_item_saved(message.chat.id, f"{kind}:{chat}:{sid}")
                    elif err:
                        fail_count += 1
                        log.warning("private fail chat=%s src=%s/%s err=%s", message.chat.id, chat, msgid, err)
                        bot.send_message(message.chat.id, f"**Error** : __{err}__", reply_to_message_id=message.id)
                except InterruptedError:
                    bot.send_message(message.chat.id, "🛑 任务已取消。", reply_to_message_id=message.id)
                    return
                except Exception as e:
                    fail_count += 1
                    log.warning("private exc chat=%s src=%s/%s err=%s", message.chat.id, chat, msgid, e)
                    bot.send_message(message.chat.id, f"**Error** : __{e}__", reply_to_message_id=message.id)
            else:
                try:
                    msg = call_with_floodwait(lambda: bot.get_messages(chat, msgid), cancel_event=cancel_ev)
                except UsernameNotOccupied:
                    fail_count += 1
                    skip_links.add(link_id)
                    bot.send_message(
                        message.chat.id,
                        "**The username is not occupied by anyone**",
                        reply_to_message_id=message.id,
                    )
                    continue
                except InterruptedError:
                    bot.send_message(message.chat.id, "🛑 任务已取消。", reply_to_message_id=message.id)
                    return
                except Exception as e:
                    msg = None
                    log.warning("public get_messages failed chat=%s src=%s/%s err=%s", message.chat.id, chat, msgid, e)

                copied = False
                skip_this_group = False
                if msg is not None and not getattr(msg, "empty", False):
                    mgid = getattr(msg, "media_group_id", None)
                    try:
                        # Telegram appends ?single when copying links from album posts;
                        # always copy the full media group instead of forcing a single message.
                        if mgid or single:
                            if mgid and mgid in processed_groups:
                                copied = True
                                skip_this_group = True
                            else:
                                did_work = True
                                try:
                                    copied_msgs = call_with_floodwait(
                                        lambda: bot.copy_media_group(dest_chat, msg.chat.id, msg.id, reply_to_message_id=reply_to),
                                        cancel_event=cancel_ev,
                                    )
                                    if mgid:
                                        processed_groups.add(mgid)
                                    copied = True
                                    log.info(
                                        "public copy_media_group ok chat=%s src=%s/%s mgid=%s count=%s",
                                        message.chat.id, msg.chat.id, msg.id, mgid,
                                        len(copied_msgs) if copied_msgs else 0,
                                    )
                                    if forwarded_to_custom:
                                        bot.send_message(message.chat.id, f"✅ 已转存相册 #{msgid} 到目标频道", reply_to_message_id=message.id)
                                except ValueError as ve:
                                    if mgid:
                                        raise
                                    log.info("single param not a media group src=%s/%s: %s", msg.chat.id, msg.id, ve)
                                    call_with_floodwait(
                                        lambda: bot.copy_message(dest_chat, msg.chat.id, msg.id, reply_to_message_id=reply_to),
                                        cancel_event=cancel_ev,
                                    )
                                    copied = True
                                    if forwarded_to_custom:
                                        bot.send_message(message.chat.id, f"✅ 已转存消息 #{msgid} 到目标频道", reply_to_message_id=message.id)
                        else:
                            did_work = True
                            call_with_floodwait(
                                lambda: bot.copy_message(dest_chat, msg.chat.id, msg.id, reply_to_message_id=reply_to),
                                cancel_event=cancel_ev,
                            )
                            copied = True
                            if forwarded_to_custom:
                                bot.send_message(message.chat.id, f"✅ 已转存消息 #{msgid} 到目标频道", reply_to_message_id=message.id)
                        if copied:
                            if skip_this_group:
                                skipped_group += 1
                            else:
                                ok_count += 1
                                mark_item_saved(message.chat.id, src_key)
                    except InterruptedError:
                        bot.send_message(message.chat.id, "🛑 任务已取消。", reply_to_message_id=message.id)
                        return
                    except Exception as e:
                        log.warning(
                            "public copy failed chat=%s src=%s/%s mgid=%s single=%s err=%s",
                            message.chat.id, msg.chat.id, msg.id, mgid, single, e,
                        )
                        copied = False

                if not copied:
                    if acc is None:
                        bot.send_message(message.chat.id, "**String Session is not Set**", reply_to_message_id=message.id)
                        fail_count += 1
                        skip_links.add(link_id)
                        continue
                    did_work = True
                    try:
                        ok, err, saved_ids = handle_private(
                            message, chat, msgid, single=single,
                            processed_groups=processed_groups, cancel_event=cancel_ev,
                        )
                        if ok:
                            if err == "SKIP_GROUP":
                                skipped_group += 1
                                did_work = False
                            else:
                                ok_count += 1
                                if saved_ids:
                                    for sid in saved_ids:
                                        mark_item_saved(message.chat.id, f"{kind}:{chat}:{sid}")
                        elif err:
                            fail_count += 1
                            log.warning("public fallback fail chat=%s src=%s/%s err=%s", message.chat.id, chat, msgid, err)
                            bot.send_message(message.chat.id, f"**Error** : __{err}__", reply_to_message_id=message.id)
                    except InterruptedError:
                        bot.send_message(message.chat.id, "🛑 任务已取消。", reply_to_message_id=message.id)
                        return
                    except Exception as e:
                        fail_count += 1
                        log.warning("public fallback exc chat=%s src=%s/%s err=%s", message.chat.id, chat, msgid, e)
                        bot.send_message(message.chat.id, f"**Error** : __{e}__", reply_to_message_id=message.id)

            if did_work and idx < total_items - 1:
                if cancel_ev.wait(3):
                    bot.send_message(
                        message.chat.id,
                        f"🛑 任务已在消息 `#{items[idx + 1][1]}` 前取消。",
                        reply_to_message_id=message.id,
                    )
                    return

        if multi_link:
            summary = f"✅ 批量处理完成：成功 {ok_count} 条"
            if fail_count > 0:
                summary += f"，失败 {fail_count} 条"
            if skipped_dedup > 0:
                summary += f"，跳过重复 {skipped_dedup} 条"
            if skipped_group > 0:
                summary += f"，合并同相册 {skipped_group} 条"
            bot.send_message(message.chat.id, summary, reply_to_message_id=message.id)
        elif skipped_dedup > 0:
            bot.send_message(
                message.chat.id,
                f"ℹ️ 已跳过 {skipped_dedup} 条重复记录。",
                reply_to_message_id=message.id,
            )
        log.info(
            "job done chat=%s links=%s ok=%s fail=%s skipped_dedup=%s skipped_group=%s",
            message.chat.id, len(infos), ok_count, fail_count, skipped_dedup, skipped_group,
        )
    finally:
        unregister_cancel_event(message.chat.id, cancel_ev)


log.info("Starting save-restricted-bot (acc_enabled=%s)", acc is not None)
bot.run()
