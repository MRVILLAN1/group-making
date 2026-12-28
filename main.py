# VILLAN PUBLIC BOT public-v12 (per-user login, no session env)
# public-v12: 10 channel 3-minute gap se, FloodWait par ruk kar retry;
# banne ke baad source public channel ka link poochho, uski videos naye
# channelon me forward aur text messages forward karke pin automatic.
# public-v11: Add Channel automate — login account ke apne public
# channel ki list apne aap, select par bot add, Make Admin se admin.
# Public user name + base username de -> bot 10 public channel banaye.
# Koi bhi apna channel/group add kar sake. Owner main ID se sab connected
# group/channel par message, pin button se single text pin, aur daily
# 9 / 2 / raat 7 baje sare channels me automatic broadcast.
#
# IMPORTANT: Channel BOT se nahi banta. Har user bot me /login karta hai,
# usi ke account se uske 10 channel bante hain, wahi creator/owner rahega.
# Env me SESSION_STRING ki jarurat nahi. Session DB me encrypted save hoti
# hai, user kabhi bhi /logout kar sakta hai.

import os
import re
import json
import time
import random
import sqlite3
import logging
import asyncio
import shutil
from datetime import datetime, timezone, timedelta

from pyrogram import Client, filters, idle, raw
from pyrogram.types import InlineKeyboardMarkup, InlineKeyboardButton, BotCommand
from pyrogram.errors import FloodWait

import pyrogram.utils as _pyro_utils
_pyro_utils.MIN_CHANNEL_ID = -100999999999999

_loop = asyncio.new_event_loop()
asyncio.set_event_loop(_loop)

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s")
logger = logging.getLogger("VILLAN_PUBLIC_BOT")
logging.getLogger("pyrogram.session.session").setLevel(logging.ERROR)
logging.getLogger("pyrogram.connection.connection").setLevel(logging.WARNING)

VERSION = "public-v22"  # public-v14: create progress/countdown + connected chats permanent
def _env_int(name, default=0):
    try:
        return int(os.environ.get(name, "") or default)
    except ValueError:
        raise SystemExit(f"Env {name} me sirf number dalo, text nahi.")


API_ID = _env_int("API_ID")
API_HASH = os.environ.get("API_HASH", "")
BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
OWNER_ID = _env_int("OWNER_ID")
PORT = _env_int("PORT", 8000)
COOLDOWN_HOURS = float(os.environ.get("CREATE_COOLDOWN_HOURS", "24") or 24)
DB_FILE = os.environ.get("DB_FILE", "data.db")
BACKUP_CHAT_ID = _env_int("BACKUP_CHAT_ID")
UPDATES_CHANNEL_ID = _env_int("UPDATES_CHANNEL_ID")
DRIVE_FOLDER_ID = os.environ.get("DRIVE_FOLDER_ID", "")
YOUTUBE_STREAM_KEY = os.environ.get("YOUTUBE_STREAM_KEY", "")
VIDEO_DIR = os.environ.get("VIDEO_DIR", "videos")
IST = timezone(timedelta(hours=5, minutes=30))
DAILY_SLOTS = [(9, 0), (14, 0), (19, 0)]  # subah 9, dopahar 2, raat 7 IST

bot = Client("villan_public_bot", api_id=API_ID, api_hash=API_HASH,
             bot_token=BOT_TOKEN, in_memory=True)

STATES = {}          # uid -> mode: broadcast/pin/daily_set/add/create_title/(create_base,title)
CREATE_LOCK = asyncio.Lock()
BOT_ID = None
BOT_USERNAME = None
USER_CLIENTS = {}   # uid -> logged-in Client
LOGIN_TEMPS = {}    # uid -> {client, phone, phone_code_hash}
LIVE = {"task": None, "process": None, "started_at": None, "videos": 0, "stopping": False}
CHANNEL_BROADCAST = {"running": False}  # public-v10: ek time par ek channel broadcast
ADD_CHANNEL_CACHE = {}  # public-v11: uid -> apne public channels ki list
ADD_AFTER_LOGIN = set()  # public-v11: login ke baad seedha channel list dikhao
ADD_ALL_RUNNING = set()  # public-v11: "Sab Add + Admin" dobara na chale
PENDING_CREATE_FORWARD = {}  # public-v12: uid -> naye bane channel, forward ke liye
CREATE_GAP_SECONDS = 180  # har channel ke beech 3 minute
CREATE_CANCEL = set()  # public-v14: uid jinhone create rokne ko bola
BACKUP_LOCK = asyncio.Lock()

# ---------------- DB ----------------
_db_lock = asyncio.Lock()


def _db():
    conn = sqlite3.connect(DB_FILE, timeout=30)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.row_factory = sqlite3.Row
    return conn


def db_init():
    conn = _db()
    conn.executescript("""
    CREATE TABLE IF NOT EXISTS chats(
        chat_id INTEGER PRIMARY KEY, title TEXT, username TEXT,
        chat_type TEXT, source TEXT, added_by INTEGER,
        active INTEGER DEFAULT 1, created_at INTEGER);
    CREATE TABLE IF NOT EXISTS settings(k TEXT PRIMARY KEY, v TEXT);
    CREATE TABLE IF NOT EXISTS creates(user_id INTEGER, ts INTEGER);
    CREATE TABLE IF NOT EXISTS daily_log(slot TEXT PRIMARY KEY, ts INTEGER);
    CREATE TABLE IF NOT EXISTS user_sessions(
        user_id INTEGER PRIMARY KEY, session_enc TEXT, username TEXT,
        created_at INTEGER);
    CREATE TABLE IF NOT EXISTS copyright_alerts(
        chat_id INTEGER PRIMARY KEY, state TEXT, alerted_at INTEGER);
    CREATE TABLE IF NOT EXISTS channel_broadcast_sent(
        source_chat_id INTEGER, dest_chat_id INTEGER, message_id INTEGER,
        sent_at INTEGER,
        PRIMARY KEY(source_chat_id, dest_chat_id, message_id));
    CREATE TABLE IF NOT EXISTS channel_forward_texts(
        source_chat_id INTEGER, dest_chat_id INTEGER, message_id INTEGER,
        dest_message_id INTEGER, pinned INTEGER DEFAULT 0, sent_at INTEGER,
        PRIMARY KEY(source_chat_id, dest_chat_id, message_id));
    """)  # public-v10/v12: duplicate na jaye; text pin fail ho to wahi pin retry ho
    cols = [r[1] for r in conn.execute("PRAGMA table_info(chats)").fetchall()]
    if "creator_username" not in cols:
        conn.execute("ALTER TABLE chats ADD COLUMN creator_username TEXT DEFAULT ''")
    conn.commit()
    conn.close()


def setting_get(k, default=""):
    conn = _db()
    row = conn.execute("SELECT v FROM settings WHERE k=?", (k,)).fetchone()
    conn.close()
    return row["v"] if row else default


def setting_set(k, v):
    conn = _db()
    conn.execute("INSERT INTO settings(k,v) VALUES(?,?) "
                 "ON CONFLICT(k) DO UPDATE SET v=excluded.v", (k, v))
    conn.commit()
    conn.close()


def chat_save(chat_id, title, username, chat_type, source, added_by, creator_username=""):
    conn = _db()
    conn.execute(
        "INSERT INTO chats(chat_id,title,username,chat_type,source,added_by,active,created_at,creator_username) "
        "VALUES(?,?,?,?,?,?,1,?,?) ON CONFLICT(chat_id) DO UPDATE SET "
        "title=excluded.title, username=excluded.username, chat_type=excluded.chat_type, "
        "source=CASE WHEN chats.active=0 THEN excluded.source ELSE chats.source END, "
        "added_by=CASE WHEN chats.active=0 THEN excluded.added_by ELSE chats.added_by END, "
        "creator_username=CASE WHEN chats.active=0 OR chats.creator_username='' "
        "THEN excluded.creator_username ELSE chats.creator_username END, active=1",
        (int(chat_id), title or "", username or "", chat_type, source,
         int(added_by), int(time.time()), (creator_username or "").lstrip("@")))
    conn.commit()
    conn.close()


def chats_all(chat_type=None):
    """Connected chats. Updates/Backup channel kabhi is list me nahi aayega,
    taaki wahan broadcast/daily/pin galti se na jaye."""
    conn = _db()
    sql = "SELECT * FROM chats WHERE active=1"
    params = []
    if chat_type:
        sql += " AND chat_type=?"
        params.append(chat_type)
    for sys_id in (UPDATES_CHANNEL_ID, BACKUP_CHAT_ID):
        if sys_id:
            sql += " AND chat_id != ?"
            params.append(sys_id)
    rows = conn.execute(sql + " ORDER BY created_at", params).fetchall()
    conn.close()
    return [dict(r) for r in rows]


def chats_by_user(uid):
    conn = _db()
    rows = conn.execute("SELECT * FROM chats WHERE active=1 AND added_by=? "
                        "ORDER BY created_at", (int(uid),)).fetchall()
    conn.close()
    return [dict(r) for r in rows]


def chat_deactivate(chat_id):
    conn = _db()
    conn.execute("UPDATE chats SET active=0 WHERE chat_id=?", (int(chat_id),))
    conn.commit()
    conn.close()



# public-v10: channel broadcast duplicate record
def channel_broadcast_done_ids(source_chat_id, dest_chat_id):
    conn = _db()
    rows = conn.execute(
        "SELECT message_id FROM channel_broadcast_sent "
        "WHERE source_chat_id=? AND dest_chat_id=?",
        (int(source_chat_id), int(dest_chat_id))).fetchall()
    conn.close()
    return {int(r["message_id"]) for r in rows}


def channel_broadcast_mark(source_chat_id, dest_chat_id, message_ids):
    ids = [int(x) for x in message_ids]
    if not ids:
        return
    conn = _db()
    conn.executemany(
        "INSERT OR IGNORE INTO channel_broadcast_sent"
        "(source_chat_id,dest_chat_id,message_id,sent_at) VALUES(?,?,?,?)",
        [(int(source_chat_id), int(dest_chat_id), mid, int(time.time()))
         for mid in ids])
    conn.commit()
    conn.close()

# public-v12: source text destination me gaya ho lekin pin fail hua ho to
# dobara forward kiye bina wahi message pin karne ka record
def channel_forward_text_get(source_chat_id, dest_chat_id, message_id):
    conn = _db()
    row = conn.execute(
        "SELECT dest_message_id, pinned FROM channel_forward_texts "
        "WHERE source_chat_id=? AND dest_chat_id=? AND message_id=?",
        (int(source_chat_id), int(dest_chat_id), int(message_id))).fetchone()
    conn.close()
    return dict(row) if row else None


def channel_forward_text_save(source_chat_id, dest_chat_id, message_id,
                              dest_message_id, pinned):
    conn = _db()
    conn.execute(
        "INSERT INTO channel_forward_texts"
        "(source_chat_id,dest_chat_id,message_id,dest_message_id,pinned,sent_at) "
        "VALUES(?,?,?,?,?,?) ON CONFLICT(source_chat_id,dest_chat_id,message_id) "
        "DO UPDATE SET dest_message_id=excluded.dest_message_id, "
        "pinned=excluded.pinned, sent_at=excluded.sent_at",
        (int(source_chat_id), int(dest_chat_id), int(message_id),
         int(dest_message_id), 1 if pinned else 0, int(time.time())))
    conn.commit()
    conn.close()


def last_create_ts(uid):
    conn = _db()
    row = conn.execute("SELECT MAX(ts) AS t FROM creates WHERE user_id=?",
                       (int(uid),)).fetchone()
    conn.close()
    return row["t"] or 0


def record_create(uid):
    conn = _db()
    conn.execute("INSERT INTO creates(user_id,ts) VALUES(?,?)", (int(uid), int(time.time())))
    conn.commit()
    conn.close()


# ---------------- per-user login session ----------------
def _fernet():
    import base64, hashlib
    from cryptography.fernet import Fernet
    key = base64.urlsafe_b64encode(hashlib.sha256(BOT_TOKEN.encode()).digest())
    return Fernet(key)


def session_save(uid, session_string, username=""):
    enc = _fernet().encrypt(session_string.encode()).decode()
    conn = _db()
    conn.execute("INSERT INTO user_sessions(user_id,session_enc,username,created_at) "
                 "VALUES(?,?,?,?) ON CONFLICT(user_id) DO UPDATE SET "
                 "session_enc=excluded.session_enc, username=excluded.username",
                 (int(uid), enc, username or "", int(time.time())))
    conn.commit()
    conn.close()


def session_get(uid):
    conn = _db()
    row = conn.execute("SELECT session_enc FROM user_sessions WHERE user_id=?",
                       (int(uid),)).fetchone()
    conn.close()
    if not row:
        return ""
    try:
        return _fernet().decrypt(row["session_enc"].encode()).decode()
    except Exception:
        return ""


def session_delete(uid):
    conn = _db()
    conn.execute("DELETE FROM user_sessions WHERE user_id=?", (int(uid),))
    conn.commit()
    conn.close()


def has_login(uid):
    return bool(session_get(uid))


async def get_user_client(uid):
    """User ka logged-in client lao (pool se ya DB session se start karke).
    Login na ho / session mar gayi ho to None."""
    uid = int(uid)
    client = USER_CLIENTS.get(uid)
    if client is not None:
        return client
    sess = session_get(uid)
    if not sess:
        return None
    client = Client(f"user_{uid}", api_id=API_ID, api_hash=API_HASH,
                    session_string=sess, in_memory=True)
    try:
        await client.start()
    except Exception as e:
        logger.warning("user %s session fail: %s", uid, e)
        session_delete(uid)
        schedule_backup()
        return None
    USER_CLIENTS[uid] = client
    return client


async def drop_user_client(uid):
    client = USER_CLIENTS.pop(int(uid), None)
    if client is not None:
        try:
            await client.stop()
        except Exception:
            pass


# ---------------- helpers ----------------
def is_owner(uid):
    return OWNER_ID and int(uid) == OWNER_ID


def valid_username(name):
    return bool(re.fullmatch(r"[a-z][a-z0-9_]{4,31}", name or ""))


def title_from_base(base, number, kind):
    pretty = re.sub(r"[_\d]+", " ", base).strip().title() or "Villan"
    return f"{pretty} {number}"[:128]


def username_candidates(base, kind):
    """Owner ke diye 1 username se milte-julte username, ek-ek karke.
    Jo pehla khali milega wahi lagega (caller check karta hai)."""
    base = re.sub(r"[^a-z0-9_]", "", base.lower())[:24]
    seen = set()
    for _ in range(60):
        n = random.randint(100, 99999)
        if kind == "group":
            options = [f"{base}{n}group", f"{base}group{n}",
                       f"{base}_{n}_group", f"{base}{n}grp"]
        else:
            options = [f"{base}{n}", f"{base}_{n}",
                       f"{base}{n}official", f"the{base}{n}"]
        for cand in options:
            cand = cand[:32].rstrip("_")
            if valid_username(cand) and cand not in seen:
                seen.add(cand)
                yield cand


async def flood_retry(coro_fn):
    try:
        return await coro_fn()
    except FloodWait as e:
        await asyncio.sleep(min(int(e.value) + 1, 300))
        return await coro_fn()


async def _sleep_countdown(seconds, on_tick=None):
    """public-v12: lambi wait chhote hisso me, progress update ke saath."""
    remaining = int(seconds)
    while remaining > 0:
        if on_tick is not None:
            try:
                await on_tick(remaining)
            except Exception:
                pass
        step = min(5, remaining)  # public-v15: waiting time har 5 sec fresh (owner ki pasand)
        await asyncio.sleep(step)
        remaining -= step


async def flood_retry_create(coro_fn, on_wait=None, attempts=20):
    """public-v12: channel banane me FloodWait aaye to pura utna ruk kar
    wahi kaam dobara try karo; ek fail par 10 channel wala kaam na ruke."""
    last_err = None
    for _ in range(attempts):
        try:
            return await coro_fn()
        except FloodWait as e:
            last_err = e
            wait = int(e.value) + 5
            await _sleep_countdown(
                wait,
                (lambda rem: on_wait(rem)) if on_wait is not None else None)
    raise last_err


def full_privileges():
    from pyrogram.types import ChatPrivileges
    return ChatPrivileges(
        can_manage_chat=True, can_delete_messages=True,
        can_manage_video_chats=True, can_restrict_members=True,
        can_promote_members=True, can_change_info=True,
        can_invite_users=True, can_post_messages=True,
        can_edit_messages=True, can_pin_messages=True,
        can_manage_topics=True)


def bot_privileges():
    from pyrogram.types import ChatPrivileges
    return ChatPrivileges(
        can_manage_chat=True, can_delete_messages=True,
        can_post_messages=True, can_edit_messages=True,
        can_pin_messages=True, can_invite_users=True,
        can_change_info=False, can_restrict_members=False,
        can_promote_members=False)


async def make_admin(client, chat_id, user_id, privileges, creator_id=None):
    """Add + promote. Returns '' success, warna warn string."""
    if not user_id or int(user_id) == (creator_id or 0):
        return ""
    try:
        await flood_retry_create(
            lambda: client.promote_chat_member(
                chat_id, int(user_id), privileges=privileges))
        return ""
    except Exception:
        pass
    try:
        await flood_retry_create(
            lambda: client.add_chat_members(chat_id, int(user_id)))
    except Exception:
        try:
            peer = await client.resolve_peer(int(user_id))
            chan = await client.resolve_peer(chat_id)
            await flood_retry_create(lambda: client.invoke(
                raw.functions.channels.InviteToChannel(
                    channel=chan, users=[peer])))
        except Exception:
            pass
    try:
        await flood_retry_create(
            lambda: client.promote_chat_member(
                chat_id, int(user_id), privileges=privileges))
        return ""
    except Exception as e:
        return str(e)


async def create_public_chat(client, kind, base, number, title=None, used=None,
                             on_wait=None):  # public-v12
    """Public channel ya group banao, milta-julta khali username lagao.
    Returns (chat_id, username) ya (None, error)."""
    title = title or title_from_base(base, number, kind)
    try:
        upd = await flood_retry_create(lambda: client.invoke(
            raw.functions.channels.CreateChannel(
                title=title, about="",
                broadcast=(kind == "channel"),
                megagroup=(kind == "group"), forum=False)), on_wait=on_wait)
    except Exception as e:
        return None, f"create fail: {e}"
    cid = None
    for ch in getattr(upd, "chats", []) or []:
        if getattr(ch, "id", None):
            cid = int(f"-100{ch.id}")
            break
    if not cid:
        return None, "chat id nahi mili"
    last_err = ""
    for cand in username_candidates(base, kind):
        if used is not None and cand in used:
            continue
        try:
            peer = await client.resolve_peer(cid)
            # public-v12: username lagane par FloodWait aaye to channel
            # delete mat karo; ruk kar wahi username dobara try karo.
            await flood_retry_create(lambda: client.invoke(
                raw.functions.channels.UpdateUsername(
                    channel=peer, username=cand)), on_wait=on_wait)
            return cid, cand
        except FloodWait as e:
            last_err = f"FloodWait {e.value}s"
            break
        except Exception as e:
            last_err = str(e)  # username taken/invalid -> agla try karo
            continue
    # Username nahi laga = public nahi hua, orphan private mat chhodo
    try:
        peer = await client.resolve_peer(cid)
        await client.invoke(raw.functions.channels.DeleteChannel(channel=peer))
    except Exception:
        pass
    return None, f"username nahi mila: {last_err}"


def start_keyboard(uid):
    rows = [
        [InlineKeyboardButton("📢 10 Channel Banao", callback_data="create")],
        [InlineKeyboardButton("➕ Add My Channel", callback_data="add"),  # public-v11
         InlineKeyboardButton("📋 My Chats", callback_data="mychats")],
    ]
    if is_owner(uid):
        rows.append([InlineKeyboardButton("📢 Broadcast", callback_data="broadcast"),
                     InlineKeyboardButton("📌 Pin", callback_data="pin")])
        rows.append([InlineKeyboardButton("📅 Daily Broadcast Set", callback_data="daily_set"),
                     InlineKeyboardButton("👑 Owner Panel", callback_data="panel")])
        rows.append([InlineKeyboardButton("🔴 Live Stream Chalao", callback_data="live_start"),
                     InlineKeyboardButton("⏹ Live Band Karo", callback_data="live_stop")])
    if has_login(uid):
        rows.append([InlineKeyboardButton("✅ Login Hai", callback_data="login"),
                     InlineKeyboardButton("🚪 Logout", callback_data="logout")])
    else:
        rows.append([InlineKeyboardButton("🔐 Login Karo", callback_data="login")])
    rows.append([InlineKeyboardButton("🆔 ID Nikalo", callback_data="get_id"),
                 InlineKeyboardButton("❓ Help", callback_data="help")])
    return InlineKeyboardMarkup(rows)


HELP_TEXT = (
    "❓ **Help**\n\n"
    "📢 **10 Channel Banao** — bot pehle channel ka name puchega (10 ke 10 "
    "ka same name), phir base username puchega. Usi se milte-julte alag-alag "
    "username par 10 public channel ban jayenge, tum full admin hoge. "
    "Har channel ke beech 3 minute ka gap rahega (kul ~27-30 minute). "
    "Banne ke baad bot source public channel ka link puchega — link doge "
    "to uski saari video naye channelon me forward aur text pin ho "
    "jayega automatic, Skip bhi kar sakte ho.\n"
    "➕ **Add My Channel** — login ke baad tumhare apne public channel "
    "ki list apne aap aayegi. Channel select karo, bot add ho jayega, "
    "phir **Make Admin** dabao, bas connect ho gaya. Sab ek saath karna "
    "ho to **Sab Add + Admin Karo** dabao.\n"
    "📋 **My Chats** — tumhare banaye/add kiye channel-group ki list.\n"
    "🔐 **Login** — 10 channel banane ke liye pehle apne account se login "
    "karna hoga, channel tumhare hi account se banenge, tum hi owner hoge."
)


# ---------------- create flow: 10 channel ----------------
async def ask_create(message, uid):
    """Step 1: channel ka name poochho (10 ke 10 ka same name)."""
    if not has_login(uid):
        kb = InlineKeyboardMarkup([[InlineKeyboardButton(
            "🔐 Login Karo", callback_data="login")]])
        await message.reply("🔐 Pehle **login** karo. Channel tumhare hi "
                            "account se banenge, tum hi owner rahoge.",
                            reply_markup=kb)
        return
    if not is_owner(uid) and COOLDOWN_HOURS > 0:
        wait = COOLDOWN_HOURS * 3600 - (time.time() - last_create_ts(uid))
        if wait > 0:
            hrs = int(wait // 3600)
            mins = int((wait % 3600) // 60)
            await message.reply(f"⏳ Tumne abhi 10 channel banaye the. "
                                f"Agli baar **{hrs} ghante {mins} minute** baad banega.")
            return
    STATES[uid] = "create_title"
    await message.reply("📢 **10 Channel banayenge!**\n\n"
                        "1️⃣ Pehle **channel ka name** bhejo.\n"
                        "10 ke 10 channel ka name yahi same rahega.\n"
                        "⏳ Har channel ke beech 3 minute ka gap rahega, "
                        "kul lagbhag 27-30 minute lagenge.")


async def do_create10(message, uid, title, base, creator_username="",
                      description="", photo_path=None):
    """Ek name + ek base username se 10 public channel, alag-alag username.
    public-v12: har channel ke beech 3 minute gap, FloodWait par ruk kar
    retry, progress me kitne bane + agla kitni der me. Banne ke baad
    source public channel ka link poochho forward/pin ke liye."""
    creator = await get_user_client(uid)
    if creator is None:
        kb = InlineKeyboardMarkup([[InlineKeyboardButton(
            "🔐 Login Karo", callback_data="login")]])
        await message.reply("🔐 Login nahi hai ya session khatam ho gayi. "
                            "Dobara login karo.", reply_markup=kb)
        return
    if CREATE_LOCK.locked():
        await message.reply("⏳ Ek create pehle se chal raha hai, line me lag gaye ho. "
                            "Thoda wait karo, tumhara bhi banega.")
    async with CREATE_LOCK:
        status = await message.reply(
            f"📢 **10 channel ban rahe hain...**\n"
            f"Name: **{title}**\nBase username: `@{base}`\n"
            f"⏳ 0/10 ban gaya. Har channel ke beech **3 minute** ka gap "
            f"rahega, kul lagbhag 27-30 minute lagenge. Bot band mat karo.")
        made = []  # [(chat_id, username)]
        warns = []
        used = set()

        async def show_progress(line):
            baki = 10 - len(made)
            made_text = ""
            if made:
                made_text = "\n" + "\n".join(
                    f"{i}. https://t.me/{u}" for i, (_c, u) in enumerate(made, 1))
            kb = InlineKeyboardMarkup([[InlineKeyboardButton(
                "⏹ Create Roko", callback_data=f"create_cancel:{uid}")]])
            try:
                await status.edit(
                    f"📢 **10 channel ban rahe hain...**\n"
                    f"Name: **{title}**\n"
                    f"✅ **Ban gaya: {len(made)}/10**\n"
                    f"⏳ **Baki: {baki} channel**\n"
                    f"{line}{made_text}", reply_markup=kb)
            except Exception:
                pass

        def _fmt_wait(sec):
            sec = int(sec)
            if sec >= 60:
                return f"{sec // 60} minute {sec % 60} second"
            return f"{sec} second"

        async def flood_wait_progress(remaining):
            await show_progress(
                f"⏳ Telegram ne roka hai (FloodWait). "
                f"**{_fmt_wait(remaining)}** ruk kar bot khud dobara "
                f"try karega, kaam ruka nahi hai.")

        attempts = 0
        CREATE_CANCEL.discard(uid)
        while len(made) < 10 and attempts < 20:
            if uid in CREATE_CANCEL:
                warns.append("Tumne create rok diya. Jo ban gaye wo connected rahenge.")
                break
            attempts += 1
            await show_progress(
                f"🔨 Channel {len(made) + 1}/10 ban raha hai...")
            number = random.randint(1000, 9999)
            cid, res = await create_public_chat(
                creator, "channel", base, number, title=title, used=used,
                on_wait=flood_wait_progress)
            if not cid:
                warns.append(f"Channel {len(made) + 1} try fail: {res}")
                low = str(res).lower()
                if any(x in low for x in ("channels_too_much",
                                          "user_restricted",
                                          "user_banned",
                                          "auth_key_unregistered")):
                    warns.append("Telegram account par limit/restriction hai, "
                                 "isliye aage nahi ban payega. Kuch ghante "
                                 "baad ya dusre account se try karo.")
                    break
                if attempts < 20:
                    # public-v12: fail par bhi 3 minute ruk kar dobara try,
                    # taaki flood limit aur na badhe
                    await _sleep_countdown(
                        CREATE_GAP_SECONDS,
                        lambda rem: show_progress(
                            f"⚠️ Ek try fail hua.\n"
                            f"⏱ **Waiting time bacha: {_fmt_wait(rem)}**\n"
                            f"Uske baad channel {len(made) + 1}/10 dobara try hoga."))
                continue
            used.add(res)
            if description:
                try:
                    await creator.set_chat_description(cid, description[:255])
                except Exception:
                    pass
            if photo_path:
                try:
                    await creator.set_chat_photo(cid, photo=photo_path)
                except Exception:
                    pass
            # public-v12: bot ko naye channel me admin automatic, taaki
            # baad me forward/pin bina user ke kuch kiye ho jaye
            w = await make_admin(creator, cid, BOT_ID, bot_privileges(), uid)
            if w:
                warns.append(f"@{res} me bot admin fail: {w}")
            if OWNER_ID and OWNER_ID != uid:
                await make_admin(creator, cid, OWNER_ID, full_privileges(), uid)
            chat_save(cid, title, res, "channel", "created", uid, creator_username)
            made.append((cid, res))
            schedule_backup()
            if len(made) < 10:
                await _sleep_countdown(
                    CREATE_GAP_SECONDS,
                    lambda rem: show_progress(
                        f"⏱ **3 minute waiting — bacha: {_fmt_wait(rem)}**\n"
                        f"⏳ Agla channel ({len(made) + 1}/10) uske baad banega.\n"
                        f"🕐 Kul bacha samay lagbhag: "
                        f"**{_fmt_wait(rem + max(0, 9 - len(made)) * CREATE_GAP_SECONDS)}**"))
        if len(made) == 10:
            record_create(uid)  # cooldown sirf pure 10 banne par
        if made:
            schedule_backup()
            if OWNER_ID and OWNER_ID != uid:
                try:
                    await bot.send_message(
                        OWNER_ID,
                        f"📢 Naye {len(made)} channel bane\n"
                        f"👤 Creator: @{creator_username or 'username nahi'}\n"
                        f"Name: {title}\n"
                        + "\n".join(f"https://t.me/{u}" for _, u in made))
                except Exception:
                    pass
        text = (f"✅ **Ban gaya: {len(made)}/10**\n⏳ **Baki: {10-len(made)}**\n"
                f"Name: **{title}**\n")
        for n, (_cid, uname) in enumerate(made, 1):
            text += f"\n{n}. https://t.me/{uname}"
        if made:
            text += ("\n\n👑 Tum sab ke **owner** ho — sab kar sakte ho. "
                     "Sab bot se connected hain, bot admin bhi hai.")
        if warns:
            text += "\n\n⚠️ " + "\n⚠️ ".join(warns[:12])
        try:
            await status.edit(text)
        except Exception:
            await message.reply(text)
        if made:
            # public-v12: banne ke baad poochho kya forward karna hai
            PENDING_CREATE_FORWARD[uid] = {
                "dests": list(made), "title": title}
            STATES[uid] = "create_forward"
            kb = InlineKeyboardMarkup([[InlineKeyboardButton(
                "⏭ Skip Karo, Forward Nahi Karna",
                callback_data="skip_create_forward")]])
            await message.reply(
                "📤 **In naye channelon me kya forward karna hai?**\n\n"
                "Jis **public channel** se lana hai uska **link bhejo**, "
                "jaise `https://t.me/channelname`\n"
                "Source jaisa hai waisa hi naye channelon me ho jayega — "
                "saari **video forward** hongi aur jo **text** hoga wo "
                "forward hokar **pin** bhi ho jayega automatic.\n\n"
                "Forward nahi karna to Skip dabao.", reply_markup=kb)


# ---------------- add existing channel/group ----------------
def parse_chat_ref(message):
    origin = getattr(message, "forward_origin", None)
    if origin is not None:
        chat = getattr(origin, "chat", None) or getattr(origin, "sender_chat", None)
        if chat is not None and getattr(chat, "id", None):
            return chat.id
    text = (message.text or "").strip()
    m = re.search(r"t\.me/(?:\+|joinchat/)([A-Za-z0-9_-]+)", text)
    if m:
        return ("invite", text[text.find("t.me/"):].split()[0])
    m = re.search(r"(?:t\.me/|@)([A-Za-z][A-Za-z0-9_]{4,31})", text)
    if m:
        return m.group(1)
    m = re.search(r"t\.me/c/(\d+)", text)
    if m:
        return int(f"-100{m.group(1)}")
    if re.fullmatch(r"-100\d+", text):
        return int(text)
    return None


async def do_add(client, message, uid):
    ref = parse_chat_ref(message)
    joined_via_invite = False
    if isinstance(ref, tuple) and ref[0] == "invite":
        try:
            joined = await bot.join_chat("https://" + ref[1])
            ref = joined.id
            joined_via_invite = True
        except Exception as e:
            await message.reply(f"❌ Invite link se join nahi hua: {e}\n"
                                f"Bot ko admin banakar @username bhejo.")
            return
    if ref is None:
        await message.reply("❌ Samajh nahi aaya. Apne channel/group ka "
                            "**@username** bhejo, jaise `@mychannel`")
        return
    try:
        chat = await bot.get_chat(ref)
    except Exception as e:
        await message.reply(f"❌ Chat nahi mila: {e}\nPehle bot ko us channel/group "
                            f"me **admin** banao, phir @username bhejo.")
        return
    ctype = str(getattr(chat.type, "value", chat.type)).lower()
    kind = "channel" if "channel" in ctype else "group"
    if ctype not in ("channel", "supergroup", "group", "forum"):
        await message.reply("❌ Ye channel/group nahi hai.")
        return
    # Bot admin hai ya nahi
    try:
        me_member = await bot.get_chat_member(chat.id, BOT_ID)
        if str(getattr(me_member.status, "value", me_member.status)).lower() \
                not in ("administrator", "creator", "owner"):
            raise RuntimeError("bot admin nahi hai")
    except Exception:
        if joined_via_invite:
            try:
                await bot.leave_chat(chat.id)
            except Exception:
                pass
        await message.reply("❌ Bot us chat me admin nahi hai. Pehle bot ko "
                            "**admin** banao (Post Messages + Pin Messages ON), "
                            "phir dobara @username bhejo.")
        return
    # Bhejne wala khud admin/owner hai ya nahi (owner exempt)
    if not is_owner(uid):
        try:
            member = await bot.get_chat_member(chat.id, uid)
            if str(getattr(member.status, "value", member.status)).lower() \
                    not in ("administrator", "creator", "owner"):
                await message.reply("❌ Tum us chat ke admin/owner nahi ho, "
                                    "isliye add nahi kar sakte.")
                return
        except Exception:
            await message.reply("❌ Tum us chat ke admin/owner nahi ho, "
                                "isliye add nahi kar sakte.")
            return
    chat_save(chat.id, chat.title or "", chat.username or "", kind, "added", uid,
              message.from_user.username or "")
    schedule_backup()
    link = f"https://t.me/{chat.username}" if chat.username else str(chat.id)
    await message.reply(f"✅ **Connect ho gaya!**\n{chat.title}\n🔗 {link}\n\n"
                        f"Ab ye bot se connected hai.")


# ---------------- public-v11: Add Channel automate ----------------
# Add Channel dabate hi login account ke apne PUBLIC channel ki list
# apne aap aati hai (sirf public channel, group/private nahi).
# Select karne par bot channel me add hota hai, Make Admin dabane par
# bot admin (Post + Pin) ban jata hai aur channel connect ho jata hai.
# Ye sab user ke login wale account se hota hai.
ADD_PAGE_SIZE = 8


def _status_name(member):
    return str(getattr(getattr(member, "status", None), "value",
                       getattr(member, "status", ""))).lower()


async def _my_role_ok(user_client, chat):
    """User is channel ka owner/admin hai kya (bot ko add/admin sirf
    wahi bana sakta hai). Admin ho to add-admin permission bhi chahiye."""
    if getattr(chat, "is_creator", None):
        return True
    is_admin = getattr(chat, "is_admin", None)
    is_creator = getattr(chat, "is_creator", None)
    if is_admin is False and is_creator is False:
        return False  # pakka owner/admin nahi, faltu call mat karo
    try:
        member = await user_client.get_chat_member(chat.id, "me")
    except Exception:
        return False
    status = _status_name(member)
    if status in ("creator", "owner"):
        return True
    if status != "administrator":
        return False
    priv = getattr(member, "privileges", None)
    if priv is None:
        return True
    return bool(getattr(priv, "can_promote_members", False))


async def _bot_is_admin(chat_id):
    try:
        member = await bot.get_chat_member(chat_id, BOT_ID)
        return _status_name(member) in ("administrator", "creator", "owner")
    except Exception:
        return False


async def fetch_my_public_channels(uid):
    """Login account ke dialogs se sirf apne public channel nikalo.
    Login/session na ho to None."""
    user_client = await get_user_client(uid)
    if user_client is None:
        return None
    candidates = []
    async for dialog in user_client.get_dialogs():
        chat = getattr(dialog, "chat", None)
        if chat is None or not getattr(chat, "id", None):
            continue
        ctype = str(getattr(getattr(chat, "type", None), "value",
                            getattr(chat, "type", ""))).lower()
        if ctype != "channel":
            continue  # sirf public channel, group nahi
        username = getattr(chat, "username", None)
        if not username:
            continue  # private channel nahi
        if chat.id in (UPDATES_CHANNEL_ID, BACKUP_CHAT_ID):
            continue
        candidates.append(chat)
    sem = asyncio.Semaphore(10)

    async def check(chat):
        async with sem:
            if not await _my_role_ok(user_client, chat):
                return None
            return {"chat_id": int(chat.id), "title": chat.title or "",
                    "username": chat.username or "",
                    "connected": False, "bot_admin": False}

    results = await asyncio.gather(*(check(c) for c in candidates),
                                   return_exceptions=True)
    items = [r for r in results if isinstance(r, dict)]
    connected_ids = {int(c["chat_id"]) for c in chats_all()}
    for item in items:
        if item["chat_id"] in connected_ids:
            item["connected"] = True
            item["bot_admin"] = await _bot_is_admin(item["chat_id"])
    # Jo baki hai wo pehle, tick wala (connected + bot admin) baad me
    items.sort(key=lambda x: (x["connected"] and x["bot_admin"],
                              x["title"].lower()))
    ADD_CHANNEL_CACHE[int(uid)] = items
    return items


def _add_list_text_kb(uid, page):
    items = ADD_CHANNEL_CACHE.get(int(uid), [])
    total_pages = max(1, (len(items) + ADD_PAGE_SIZE - 1) // ADD_PAGE_SIZE)
    page = max(0, min(page, total_pages - 1))
    pending = [i for i in items if not (i["connected"] and i["bot_admin"])]
    done = len(items) - len(pending)
    text = (f"➕ **Apne Public Channel** ({len(items)})\n"
            f"✅ Connect ho gaye: {done} • ⏳ Baki: {len(pending)}\n\n"
            f"Channel select karo, bot add ho jayega. Phir **Make Admin** "
            f"dabana hai, bas connect ho jayega.")
    rows = []
    if pending:
        rows.append([InlineKeyboardButton(
            f"🚀 Sab Add + Admin Karo ({len(pending)})",
            callback_data="addall")])
    for item in items[page * ADD_PAGE_SIZE:(page + 1) * ADD_PAGE_SIZE]:
        tick = "✅" if (item["connected"] and item["bot_admin"]) else "📢"
        label = f"{tick} {item['title']} (@{item['username']})"[:60]
        rows.append([InlineKeyboardButton(
            label, callback_data=f"addch:{item['chat_id']}")])
    nav = []
    if page > 0:
        nav.append(InlineKeyboardButton("⬅️ Pichle",
                                        callback_data=f"addpage:{page - 1}"))
    if total_pages > 1:
        nav.append(InlineKeyboardButton(f"{page + 1}/{total_pages}",
                                        callback_data="addnoop"))
    if page < total_pages - 1:
        nav.append(InlineKeyboardButton("Agale ➡️",
                                        callback_data=f"addpage:{page + 1}"))
    if nav:
        rows.append(nav)
    rows.append([InlineKeyboardButton("🔄 List Refresh Karo",
                                      callback_data="addrefresh"),
                 InlineKeyboardButton("✍️ @username se Add Karo",
                                      callback_data="addmanual")])
    return text, InlineKeyboardMarkup(rows)


async def _safe_edit(message, text, reply_markup=None):
    try:
        await message.edit(text, reply_markup=reply_markup)
        return message
    except Exception:
        return await message.reply(text, reply_markup=reply_markup)


async def show_add_channels(message, uid, page=0, refetch=True):
    """Add Channel ki list dikhao. Login na ho to pehle login bolo."""
    if not has_login(uid):
        ADD_AFTER_LOGIN.add(int(uid))
        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton("🔐 Login Karo", callback_data="login")],
            [InlineKeyboardButton("✍️ @username se Add Karo",
                                  callback_data="addmanual")]])
        await message.reply(
            "🔐 Pehle **login** karo. Login ke baad tumhare apne public "
            "channel ki list apne aap aa jayegi, select karke bot ko "
            "add + admin kar sakoge.", reply_markup=kb)
        return
    if refetch or int(uid) not in ADD_CHANNEL_CACHE:
        status = await message.reply(
            "⏳ Tumhare public channel dhoondh raha hoon...")
        items = await fetch_my_public_channels(uid)
        if items is None:
            ADD_AFTER_LOGIN.add(int(uid))
            kb = InlineKeyboardMarkup([
                [InlineKeyboardButton("🔐 Login Karo", callback_data="login")],
                [InlineKeyboardButton("✍️ @username se Add Karo",
                                      callback_data="addmanual")]])
            await _safe_edit(
                status,
                "🔐 Login session khatam ho gayi hai. Dobara **login** "
                "karo, phir channel list apne aap aa jayegi.",
                reply_markup=kb)
            return
        if not items:
            kb = InlineKeyboardMarkup([
                [InlineKeyboardButton("🔄 Dobara Dekho",
                                      callback_data="addrefresh")],
                [InlineKeyboardButton("✍️ @username se Add Karo",
                                      callback_data="addmanual")]])
            await _safe_edit(
                status,
                "❌ Tumhara koi **public channel** nahi mila jisme tum "
                "owner/admin ho.\n\nChannel public hona chahiye "
                "(@username wala) aur tum uske owner/admin hone chahiye.",
                reply_markup=kb)
            return
        text, kb = _add_list_text_kb(uid, page)
        await _safe_edit(status, text, reply_markup=kb)
        return
    if int(uid) not in ADD_CHANNEL_CACHE:
        await show_add_channels(message, uid, page=page, refetch=True)
        return
    text, kb = _add_list_text_kb(uid, page)
    await _safe_edit(message, text, reply_markup=kb)


async def _verify_my_channel(uid, chat_id):
    """Select kiya channel sach me user ka public channel hai kya.
    Returns (user_client, chat) ya (None, error_text)."""
    user_client = await get_user_client(uid)
    if user_client is None:
        return None, "🔐 Login session khatam ho gayi hai. Dobara login karo."
    try:
        chat = await user_client.get_chat(chat_id)
    except Exception as e:
        return None, f"❌ Channel nahi mila: {e}"
    ctype = str(getattr(getattr(chat, "type", None), "value",
                        getattr(chat, "type", ""))).lower()
    if ctype != "channel" or not getattr(chat, "username", None):
        return None, "❌ Ye public channel nahi hai."
    if not await _my_role_ok(user_client, chat):
        return None, ("❌ Tum is channel ke owner/admin nahi ho, isliye "
                      "bot ko add/admin nahi kar sakte.")
    return user_client, chat


def _mark_connected(uid, chat_id):
    for item in ADD_CHANNEL_CACHE.get(int(uid), []):
        if item["chat_id"] == int(chat_id):
            item["connected"] = True
            item["bot_admin"] = True


async def _connect_channel(uid, chat, creator_username=""):
    chat_save(chat.id, chat.title or "", chat.username or "", "channel",
              "added", uid, creator_username or "")
    schedule_backup()
    _mark_connected(uid, chat.id)


async def select_add_channel(message, uid, chat_id, creator_username=""):
    """Channel select hua: bot ko channel me add karo, phir Make Admin
    button do."""
    for item in ADD_CHANNEL_CACHE.get(int(uid), []):
        if item["chat_id"] == int(chat_id) and item["connected"] \
                and item["bot_admin"]:
            await message.reply(
                f"✅ **{item['title']}** pehle se connected hai, bot admin "
                f"bhi hai. Kuch karna nahi hai.")
            return
    status = await message.reply("⏳ Bot ko channel me add kar raha hoon...")
    user_client, chat_or_err = await _verify_my_channel(uid, chat_id)
    if user_client is None:
        await _safe_edit(status, chat_or_err)
        return
    chat = chat_or_err
    if await _bot_is_admin(chat.id):
        await _connect_channel(uid, chat, creator_username)
        await _safe_edit(
            status,
            f"✅ **Connect ho gaya!**\n📢 {chat.title}\n"
            f"🔗 https://t.me/{chat.username}\nBot pehle se admin tha.")
        return
    added = False
    bot_ref = f"@{BOT_USERNAME}" if BOT_USERNAME else BOT_ID
    try:
        await flood_retry(lambda: user_client.add_chat_members(
            chat.id, bot_ref))
        added = True
    except Exception:
        try:
            peer = await user_client.resolve_peer(bot_ref)
            chan = await user_client.resolve_peer(chat.id)
            await user_client.invoke(raw.functions.channels.InviteToChannel(
                channel=chan, users=[peer]))
            added = True
        except Exception:
            added = False
    kb = InlineKeyboardMarkup([[
        InlineKeyboardButton("👑 Make Admin", callback_data=f"makeadmin:{chat.id}")]])
    if added:
        text = (f"✅ Bot **{chat.title}** me add ho gaya.\n\n"
                f"Ab **Make Admin** dabao, bot admin (Post + Pin) ban "
                f"jayega aur channel connect ho jayega.")
    else:
        text = (f"📢 **{chat.title}** select ho gaya.\n\n"
                f"Ab **Make Admin** dabao, bot seedha admin (Post + Pin) "
                f"ban jayega aur channel connect ho jayega.")
    await _safe_edit(status, text, reply_markup=kb)


async def make_bot_admin(message, uid, chat_id, creator_username=""):
    """Make Admin daba: login account se bot ko admin banao, connect karo."""
    status = await message.reply("⏳ Bot ko admin bana raha hoon...")
    user_client, chat_or_err = await _verify_my_channel(uid, chat_id)
    if user_client is None:
        await _safe_edit(status, chat_or_err)
        return
    chat = chat_or_err
    err = ""
    if not await _bot_is_admin(chat.id):
        try:
            err = await flood_retry(lambda: make_admin(
                user_client, chat.id, BOT_ID, bot_privileges()))
        except Exception as e:
            err = str(e)
    if err or not await _bot_is_admin(chat.id):
        kb = InlineKeyboardMarkup([
            [InlineKeyboardButton("👑 Make Admin Dobara Try Karo",
                                  callback_data=f"makeadmin:{chat.id}")],
            [InlineKeyboardButton("✍️ @username se Add Karo",
                                  callback_data="addmanual")]])
        await _safe_edit(
            status,
            f"❌ Bot admin nahi ban paya: {err or 'permission nahi mili'}\n\n"
            f"Channel me tum owner/admin ho aur **Add New Admins** "
            f"permission ON hai, ye check karo. Ya channel settings se "
            f"bot ko khud admin (Post + Pin ON) banakar @username bhej do.",
            reply_markup=kb)
        return
    await _connect_channel(uid, chat, creator_username)
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("➕ Aur Channel Add Karo",
                              callback_data="addrefresh")],
        [InlineKeyboardButton("📋 My Chats", callback_data="mychats")]])
    await _safe_edit(
        status,
        f"✅ **Connect ho gaya!**\n📢 {chat.title}\n"
        f"🔗 https://t.me/{chat.username}\n"
        f"Bot admin ban gaya hai (Post + Pin).",
        reply_markup=kb)


async def add_all_channels(message, uid, creator_username=""):
    """Sab Add + Admin Karo: baki saare channel ek-ek karke add + admin."""
    uid = int(uid)
    if uid in ADD_ALL_RUNNING:
        await message.reply("⏳ Sab Add + Admin pehle se chal raha hai.")
        return
    items = ADD_CHANNEL_CACHE.get(uid)
    if items is None:
        status = await message.reply(
            "⏳ Tumhare public channel dhoondh raha hoon...")
        items = await fetch_my_public_channels(uid)
        if items is None:
            await _safe_edit(status, "🔐 Pehle login karo, phir try karo.")
            return
    pending = [i for i in items
               if not (i["connected"] and i["bot_admin"])]
    if not pending:
        await message.reply("✅ Saare channel pehle se connected hain.")
        return
    user_client = await get_user_client(uid)
    if user_client is None:
        await message.reply("🔐 Pehle login karo, phir try karo.")
        return
    ADD_ALL_RUNNING.add(uid)
    status = await message.reply(
        f"🚀 **Sab Add + Admin chal raha hai** ({len(pending)} channel)...")
    ok, fail, fails = 0, 0, []
    last_edit = 0.0
    try:
        for idx, item in enumerate(pending, 1):
            err = ""
            try:
                if not await _bot_is_admin(item["chat_id"]):
                    err = await flood_retry(lambda it=item: make_admin(
                        user_client, it["chat_id"], BOT_ID,
                        bot_privileges()))
                if err or not await _bot_is_admin(item["chat_id"]):
                    raise RuntimeError(err or "bot admin nahi bana")
                chat = await user_client.get_chat(item["chat_id"])
                await _connect_channel(uid, chat, creator_username)
                ok += 1
            except Exception as e:
                fail += 1
                fails.append(f"{item['title']} (@{item['username']}): "
                             f"{str(e)[:80]}")
            if idx == len(pending) or time.time() - last_edit > 5:
                last_edit = time.time()
                await _safe_edit(
                    status,
                    f"🚀 **Sab Add + Admin chal raha hai**\n"
                    f"✅ Ho gaya: {ok} • ❌ Fail: {fail} • "
                    f"⏳ Baki: {len(pending) - idx}")
            await asyncio.sleep(0.7)
    finally:
        ADD_ALL_RUNNING.discard(uid)
    text = (f"🚀 **Sab Add + Admin ho gaya!**\n"
            f"✅ Connect: {ok} • ❌ Fail: {fail}")
    if fails:
        text += "\n\nFail wale:\n" + "\n".join(
            f"• {f}" for f in fails[:10])
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("➕ Channel List Dekho",
                              callback_data="addrefresh")],
        [InlineKeyboardButton("📋 My Chats", callback_data="mychats")]])
    await _safe_edit(status, text, reply_markup=kb)


# ---------------- payload (text/media + formatting) ----------------
def entities_to_json(entities):
    out = []
    for e in entities or []:
        out.append({"type": getattr(e.type, "name", str(e.type)),
                    "offset": e.offset, "length": e.length,
                    "url": getattr(e, "url", None)})
    return out


def entities_from_json(data):
    if not data:
        return None
    from pyrogram import enums
    from pyrogram.types import MessageEntity
    out = []
    for d in data:
        try:
            out.append(MessageEntity(
                type=enums.MessageEntityType[str(d["type"]).upper()],
                offset=d["offset"], length=d["length"], url=d.get("url")))
        except Exception:
            continue
    return out or None


def payload_from_message(message):
    if message.text and not message.media:
        return {"kind": "text", "text": message.text,
                "entities": entities_to_json(message.entities)}
    for kind in ("photo", "video", "document", "animation", "audio", "voice"):
        media = getattr(message, kind, None)
        if media:
            return {"kind": kind, "file_id": media.file_id,
                    "caption": message.caption or "",
                    "entities": entities_to_json(message.caption_entities)}
    return None


async def send_payload(client, chat_id, payload, local_path=None):
    """Ek chat me payload bhejo. local_path ho to file se (userbot fallback),
    warna file_id se (bot)."""
    entities = entities_from_json(payload.get("entities"))
    if payload["kind"] == "text":
        return await flood_retry(lambda: client.send_message(
            chat_id, payload["text"], entities=entities))
    fn = getattr(client, f"send_{payload['kind']}")
    source = local_path or payload["file_id"]
    return await flood_retry(lambda: fn(
        chat_id, source, caption=payload.get("caption") or None,
        caption_entities=entities))


DEAD_ERRORS = ("chat not found", "bot was kicked", "bot is not a member",
               "user not participant", "chat_admin_required",
               "channel_private", "peer_id_invalid", "not a member")


def maybe_deactivate(chat_id, err):
    # public-v14: connected chat apne aap kabhi nahi hatega.
    # Error aaye to sirf report hoga; hatana sirf owner/user ke
    # ek-click Hatao button se hoga.
    return False


# ---------------- send to all connected ----------------
async def send_copy_to_all(source_msg, chat_type=None):
    """Owner ka message sab connected chats me bhejo. Bot copy pehle,
    fail ho to payload se userbot (media download karke). Duplicate nahi."""
    payload = payload_from_message(source_msg)
    ok, fail, fails = 0, 0, []
    local_path = None
    for c in chats_all(chat_type):
        sent, last_err = None, None
        try:
            sent = await flood_retry(lambda: bot.copy_message(
                c["chat_id"], source_msg.chat.id, source_msg.id))
        except Exception as e:
            last_err = e
        if not sent and payload:
            try:
                if payload["kind"] != "text" and not local_path:
                    local_path = await bot.download_media(source_msg)
                creator = await get_user_client(c["added_by"])
                if creator is None:
                    raise RuntimeError("creator login nahi hai")
                sent = await send_payload(creator, c["chat_id"], payload, local_path)
            except Exception as e:
                last_err = e
        if sent:
            ok += 1
        else:
            fail += 1
            fails.append(c["username"] or str(c["chat_id"]))
            if last_err:
                maybe_deactivate(c["chat_id"], last_err)
        await asyncio.sleep(0.7)
    if local_path:
        try:
            os.remove(local_path)
        except Exception:
            pass
    return ok, fail, fails


async def send_text_pin_all(text, entities=None):
    """Single text sab jagah bhejo + pin karo. Message ek hi baar jayega,
    pin fail ho to dusra client wahi message pin karega, naya nahi bhejega."""
    ok, fail, fails = 0, 0, []
    for c in chats_all():
        msg, sender, last_err = None, None, None
        creator = await get_user_client(c["added_by"])
        clients = [bot] + ([creator] if creator is not None else [])
        for client in clients:
            try:
                msg = await flood_retry(
                    lambda cl=client: cl.send_message(c["chat_id"], text,
                                                      entities=entities))
                sender = client
                break
            except Exception as e:
                last_err = e
        pinned = False
        if msg:
            for client in ([sender] + [cl for cl in clients if cl is not sender]):
                try:
                    await flood_retry(lambda cl=client: cl.pin_chat_message(
                        c["chat_id"], msg.id, disable_notification=True))
                    pinned = True
                    break
                except Exception as e:
                    last_err = e
        if pinned:
            ok += 1
        else:
            fail += 1
            fails.append(c["username"] or str(c["chat_id"]))
            if last_err and not msg:
                maybe_deactivate(c["chat_id"], last_err)
        await asyncio.sleep(0.7)
    return ok, fail, fails



# ---------------- public-v10: ek Broadcast button, channel videos ----------------
def parse_public_channel_link(message):
    """Public group/channel ka link/@username pehchano.
    Query, message-id, topic-id wala link bhi chalega. Invite/private
    link (t.me/+..., t.me/c/...) public source nahi hai."""
    if not message.text:
        return None
    media = getattr(message, "media", None)
    if media and "web_page" not in str(media).lower():
        return None
    text = message.text.strip()
    m = re.search(
        r"(?:https?://)?(?:www\.)?(?:t\.me|telegram\.me)/"
        r"(?:s/)?([A-Za-z][A-Za-z0-9_]{4,31})"
        r"(?:/\d+){0,2}/?(?:\?[^\s#]*)?(?:#[^\s]*)?",
        text, flags=re.IGNORECASE)
    if m:
        return m.group(1)
    m = re.fullmatch(r"@([A-Za-z][A-Za-z0-9_]{4,31})", text)
    if m:
        return m.group(1)
    return None


def looks_like_telegram_link(message):
    if not message.text:
        return False
    return bool(re.search(r"(?:t\.me|telegram\.me)/", message.text,
                          flags=re.IGNORECASE))


async def flood_retry_long(coro_fn, attempts=12):
    """Bade broadcast me FloodWait aaye to utna ruk kar wahi kaam dobara.
    Ek hi retry par haar nahi manega."""
    last_err = None
    for _ in range(attempts):
        try:
            return await coro_fn()
        except FloodWait as e:
            last_err = e
            await asyncio.sleep(min(int(e.value) + 1, 300))
    raise last_err


def _forwarded_source_ids(result, chunk_ids):
    """Forward result se source message IDs pehchano, taaki partial
    success par galat video duplicate-record me mark na ho."""
    messages = result if isinstance(result, (list, tuple)) else [result]
    messages = [m for m in messages if m is not None]
    if len(messages) == len(chunk_ids):
        return list(chunk_ids), len(messages)
    found = []
    wanted = set(chunk_ids)
    for msg in messages:
        candidates = [getattr(msg, "forward_from_message_id", None)]
        origin = getattr(msg, "forward_origin", None)
        if origin is not None:
            candidates.extend([
                getattr(origin, "message_id", None),
                getattr(origin, "id", None),
            ])
        for cand in candidates:
            try:
                cand = int(cand)
            except (TypeError, ValueError):
                continue
            if cand in wanted and cand not in found:
                found.append(cand)
                break
    return found, len(messages)


def _is_fatal_broadcast_error(err):
    text = str(err).lower()
    return any(x in text for x in (
        "chat_admin_required", "channel_private", "peer_id_invalid",
        "bot was kicked", "bot is not a member", "user not participant",
        "chat not found", "not a member", "forwards_restricted",
        "chat_forwards_restricted", "protected content"))


def _safe_display(text):
    return re.sub(r"[*_`\[\]]", "", str(text or ""))[:120]


async def _edit_status(status, text, reply_markup=None):
    try:
        await status.edit(text, reply_markup=reply_markup)
    except Exception:
        pass


async def run_channel_broadcast(status, source_ref, uid):
    """Public source channel ki saari videos sab connected chats me forward.
    Bot source aur destinations me admin hona chahiye. Nayi videos ke liye
    auto-forward nahi hai; owner dobara link dega to sirf bachi hui jayengi."""
    done_kb = InlineKeyboardMarkup([[InlineKeyboardButton(
        "❌ Done / Band karo", callback_data="done_mode")]])
    try:
        # public-v19: bot history nahi padh sakta (BOT_METHOD_INVALID),
        # isliye content owner ke login account se padha jayega.
        reader = await get_user_client(uid)
        if reader is None:
            await _edit_status(
                status,
                "🔐 Pehle bot me **login** karo. Link ka andar ka content "
                "tumhare login account se padha jayega, bot history nahi "
                "padh sakta. Login karke phir link bhejo.", done_kb)
            return
        try:
            source = await flood_retry_long(lambda: reader.get_chat(source_ref))
        except Exception as e:
            await _edit_status(
                status,
                f"❌ Public channel nahi mila: {e}\n"
                "Sahi channel link bhejo, aur bot ko us channel me "
                "**admin** banao.", done_kb)
            return
        ctype = str(getattr(source.type, "value", source.type)).lower()
        if ctype not in ("channel", "supergroup", "group") or not getattr(source, "username", None):
            await _edit_status(
                status,
                "❌ Ye public group/channel nahi hai. Broadcast ke liye "
                "public group ya channel ka link bhejo, jaise "
                "`https://t.me/groupname`. Link aage forward nahi kiya gaya.",
                done_kb)
            return
        destinations = [c for c in chats_all()
                        if int(c["chat_id"]) != int(source.id)]
        if not destinations:
            await _edit_status(
                status,
                "❌ Abhi koi connected group/channel nahi hai. Pehle "
                "destination connect karo, phir channel link bhejo.", done_kb)
            return

        await _edit_status(
            status,
            f"📢 **Channel broadcast shuru**\n"
            f"Source: **{_safe_display(source.title or source.username)}**\n"
            f"📦 Content dhoondh raha hoon...")
        video_ids = []
        offset_id = 0
        seen_offsets = set()
        last_edit = 0.0
        while True:
            if offset_id in seen_offsets:
                break
            seen_offsets.add(offset_id)
            async def fetch_batch(oid=offset_id):
                return [msg async for msg in reader.get_chat_history(
                    source.id, limit=200, offset_id=oid)]
            batch = await asyncio.wait_for(
                flood_retry_long(fetch_batch), timeout=120)
            if not batch:
                break
            for msg in batch:
                # public-v13: sirf video nahi, source ke andar ka saara
                # asli content (text/photo/video/PDF/audio) jayega.
                # Service/empty message skip hoga.
                if getattr(msg, "service", None) or getattr(msg, "empty", None):
                    continue
                if (msg.text or msg.caption or getattr(msg, "media", None)):
                    video_ids.append(int(msg.id))
            offset_id = int(batch[-1].id)
            if time.time() - last_edit >= 10:
                last_edit = time.time()
                await _edit_status(
                    status,
                    f"📢 **Channel broadcast shuru**\n"
                    f"Source: **{_safe_display(source.title or source.username)}**\n"
                    f"📦 Content mila abhi tak: `{len(video_ids)}`\n"
                    "⏳ Aur dhoondh raha hoon, wait karo...")
            if len(batch) < 200:
                break
        video_ids.reverse()  # purani se nayi, numberwise order
        # public-v22: same content baar-baar na jaye — duplicate ID hatao
        seen_ids = set(); unique_ids = []
        for mid in video_ids:
            if mid not in seen_ids:
                seen_ids.add(mid); unique_ids.append(mid)
        video_ids = unique_ids
        if not video_ids:
            await _edit_status(
                status,
                f"❌ **{_safe_display(source.title or source.username)}** me koi content nahi mila.",
                done_kb)
            return

        total_videos = len(video_ids)
        total_dests = len(destinations)
        sent_total = skipped_total = failed_total = 0
        completed_dests = 0
        fail_reports = []
        last_progress = 0.0

        stop_kb = InlineKeyboardMarkup([[InlineKeyboardButton(
            "⏹ Stop", callback_data="broadcast_stop")]])
        CHANNEL_BROADCAST["stop"] = False
        current_dest_no = [0]

        async def progress(dest_title="", force=False):
            nonlocal last_progress
            now = time.time()
            if not force and now - last_progress < 5:
                return
            last_progress = now
            grand_total = max(1, total_videos * total_dests)
            done_all = sent_total + skipped_total
            pct = min(100, int(done_all * 100 / grand_total))
            hearts = " ".join("❤️" if i < pct // 10 else "🤍"
                              for i in range(10))
            current = (f"\n┣⪼ 📍 **Abhi ja raha hai: {dest_title} "
                       f"({current_dest_no[0]}/{total_dests})**"
                       if dest_title else "")
            await _edit_status(
                status,
                f"╭━━━━❰ᴘʀᴏɢʀᴇss ʙᴀʀ❱━➣\n"
                f"┣⪼ {hearts} **{pct}%**\n"
                f"┣⪼ 📦 **Content: {total_videos} | Channel: "
                f"{completed_dests}/{total_dests} complete**{current}\n"
                f"┣⪼ ✅ **Forward: {sent_total} | ⏭ Skip: "
                f"{skipped_total} | ❌ Fail: {failed_total}**\n"
                f"╰━━➣ **MR. VILLAIN 2.0**", stop_kb)

        async def forward_any(dest_id, ids):
            try:
                return await flood_retry_long(
                    lambda: bot.forward_messages(dest_id, source.id, ids))
            except Exception:
                return await flood_retry_long(
                    lambda: reader.forward_messages(dest_id, source.id, ids))

        await progress(force=True)
        for dest_no, dest in enumerate(destinations, 1):
            if CHANNEL_BROADCAST.get("stop"):
                break
            current_dest_no[0] = dest_no
            dest_id = int(dest["chat_id"])
            dest_title = _safe_display(dest.get("title") or dest.get("username") or str(dest_id))
            already = channel_broadcast_done_ids(source.id, dest_id)
            pending = [mid for mid in video_ids if mid not in already]
            skipped_total += total_videos - len(pending)
            dest_sent = dest_failed = 0
            dest_error = ""
            await progress(dest_title, force=True)

            # public-v10: 20-20 ke hisse, taaki 300+ videos par bhi
            # FloodWait sambhle aur progress beech-beech me dikhe.
            for start in range(0, len(pending), 20):
                if CHANNEL_BROADCAST.get("stop"):
                    break
                chunk = pending[start:start + 20]
                try:
                    result = await forward_any(dest_id, list(chunk))
                    sent_ids, returned = _forwarded_source_ids(result, chunk)
                    if sent_ids:
                        channel_broadcast_mark(source.id, dest_id, sent_ids)
                    dest_sent += len(sent_ids)
                    sent_total += len(sent_ids)
                    missing = len(chunk) - len(sent_ids)
                    if missing:
                        dest_failed += missing
                        dest_error = (
                            f"{returned}/{len(chunk)} forward hue; "
                            "baaki ka source ID pakka nahi mila")
                except Exception as bulk_err:
                    if _is_fatal_broadcast_error(bulk_err):
                        dest_failed += len(pending) - start
                        dest_error = str(bulk_err)
                        break
                    # public-v10: poora hissa fail ho to ek-ek try karo,
                    # ek kharab video baaki videos ko na roke.
                    fatal_midway = False
                    for pos, mid in enumerate(chunk):
                        try:
                            await forward_any(dest_id, mid)
                            channel_broadcast_mark(source.id, dest_id, [mid])
                            dest_sent += 1
                            sent_total += 1
                        except Exception as e:
                            dest_error = str(e)
                            if _is_fatal_broadcast_error(e):
                                dest_failed += len(chunk) - pos
                                fatal_midway = True
                                break
                            dest_failed += 1
                        await asyncio.sleep(0.35)
                    if fatal_midway:
                        # Is destination ki baaki pending videos bhi fail
                        # gin lo, warna report total se kam dikhega.
                        dest_failed += len(pending) - (start + len(chunk))
                        break
                    if dest_failed and not dest_error:
                        dest_error = str(bulk_err)
                await progress(dest_title)
                await asyncio.sleep(1)

            failed_total += dest_failed
            completed_dests += 1
            if dest_failed:
                label = _safe_display(dest.get("username") or dest_title)
                fail_reports.append(
                    f"{label}: {dest_failed} fail"
                    + (f" ({_safe_display(dest_error[:100])})" if dest_error else ""))
                if dest_error:
                    maybe_deactivate(dest_id, dest_error)
            if completed_dests % 5 == 0:
                schedule_backup()
            await progress(force=True)
            await asyncio.sleep(1)

        text = (
            f"{'⏹ **Broadcast rok diya gaya!**' if CHANNEL_BROADCAST.get('stop') else '✅ **Channel broadcast ho gaya!**'}\n"
            f"Source: **{_safe_display(source.title or source.username)}**\n"
            f"📦 Content: `{total_videos}` • Destination: `{total_dests}`\n"
            f"✅ Forward: `{sent_total}` • ⏭ Duplicate skip: "
            f"`{skipped_total}` • ❌ Fail: `{failed_total}`\n"
            "Dobara wahi link bhejoge to pehle gaya content duplicate "
            "nahi jayengi, sirf bacha/naya jayega.")
        if fail_reports:
            text += "\n\n❌ **Fail destination:**\n" + "\n".join(
                fail_reports[:15])
            if len(fail_reports) > 15:
                text += f"\n...aur {len(fail_reports) - 15} destination fail"
        text += "\n\nAgla message/link bhejo, ya Done dabao."
        await _edit_status(status, text, done_kb)
    except Exception as e:
        logger.exception("channel broadcast fail")
        await _edit_status(
            status,
            f"❌ Channel broadcast ruk gaya: {e}\n"
            "Jo content ja chuka hai wo record ho gaya hai; dobara link "
            "bhejoge to duplicate nahi jayengi.", done_kb)
    finally:
        CHANNEL_BROADCAST["running"] = False
        schedule_backup()



# ---------------- public-v12: naye channelon me source forward + pin ----------------
async def run_create_forward(status, uid, source_ref, dests):
    """Naye bane channelon me source public channel jaisa hai waisa karo:
    saari videos forward, text messages forward karke pin automatic.
    Login account se hoga, bot ko naye channelon me admin bhi automatic
    bana diya jayega. Duplicate record public-v10 wala hi reuse hota hai."""
    done_kb = InlineKeyboardMarkup([[InlineKeyboardButton(
        "✅ Done", callback_data="done_mode")]])
    skip_kb = InlineKeyboardMarkup([[InlineKeyboardButton(
        "⏭ Skip Karo, Forward Nahi Karna",
        callback_data="skip_create_forward")]])
    original_dests = list(dests)

    def restore_pending():
        # public-v12: galat link/fail par naye channel ki list na khoye,
        # user sahi link dobara bhej sake ya Skip kar sake
        PENDING_CREATE_FORWARD[uid] = {"dests": original_dests, "title": ""}
        if STATES.get(uid) is None:
            STATES[uid] = "create_forward"

    try:
        creator = await get_user_client(uid)
        if creator is None:
            restore_pending()
            await _edit_status(
                status,
                "❌ Login nahi hai ya session khatam ho gayi. Dobara "
                "login karo, phir source channel ka link bhejo. Forward "
                "nahi karna to Skip dabao.", skip_kb)
            return
        try:
            source = await flood_retry_long(lambda: creator.get_chat(source_ref))
        except Exception as e:
            restore_pending()
            await _edit_status(
                status,
                f"❌ Public channel nahi mila: {e}\n"
                "Sahi public channel ka link dobara bhejo, jaise "
                "`https://t.me/channelname`. Forward nahi karna to "
                "Skip dabao.", skip_kb)
            return
        ctype = str(getattr(source.type, "value", source.type)).lower()
        if ctype != "channel" or not getattr(source, "username", None):
            restore_pending()
            await _edit_status(
                status,
                "❌ Ye public channel nahi hai. Public channel ka link "
                "dobara bhejo, jaise `https://t.me/channelname`. Forward "
                "nahi karna to Skip dabao.", skip_kb)
            return
        dests = [(int(cid), uname) for cid, uname in dests
                 if int(cid) != int(source.id)]
        if not dests:
            restore_pending()
            await _edit_status(
                status,
                "❌ Source channel hi destination hai, forward karne ke "
                "liye dusra channel link bhejo, ya Skip dabao.", skip_kb)
            return

        # public-v12: bot ko naye channelon me admin automatic (login
        # account se), user ko alag se kuch na karna pade
        await _edit_status(
            status,
            f"📤 **Forward shuru ho raha hai**\n"
            f"Source: **{_safe_display(source.title or source.username)}**\n"
            f"👑 Bot ko naye channelon me admin pakka kar raha hoon...")
        admin_warns = []
        for dest_id, uname in dests:
            w = await make_admin(creator, dest_id, BOT_ID,
                                 bot_privileges(), uid)
            if w:
                admin_warns.append(f"@{uname} me bot admin fail: {w}")

        await _edit_status(
            status,
            f"📤 **Forward shuru**\n"
            f"Source: **{_safe_display(source.title or source.username)}**\n"
            f"🎬 Videos aur text dhoondh raha hoon...")
        items = []  # [(message_id, "video"/"text")] purani se nayi order me
        offset_id = 0
        while True:
            async def fetch_batch(oid=offset_id):
                return [msg async for msg in creator.get_chat_history(
                    source.id, limit=200, offset_id=oid)]
            batch = await flood_retry_long(fetch_batch)
            if not batch:
                break
            for msg in batch:
                document = getattr(msg, "document", None)
                mime = str(getattr(document, "mime_type", "") or "").lower()
                if getattr(msg, "video", None) or mime.startswith("video/"):
                    items.append((int(msg.id), "video"))
                elif getattr(msg, "text", None) and not getattr(msg, "media", None):
                    items.append((int(msg.id), "text"))
            offset_id = int(batch[-1].id)
            if len(batch) < 200:
                break
        items.reverse()  # public-v12: source jaisa order, purani se nayi
        total_videos = sum(1 for _, k in items if k == "video")
        total_texts = sum(1 for _, k in items if k == "text")
        if not items:
            restore_pending()
            await _edit_status(
                status,
                f"❌ **{_safe_display(source.title or source.username)}** "
                "me koi video ya text nahi mila. Dusra channel link "
                "bhejo, ya Skip dabao.", skip_kb)
            return

        total_dests = len(dests)
        sent_total = pinned_total = skipped_total = failed_total = 0
        completed_dests = 0
        fail_reports = []
        last_progress = 0.0

        async def progress(dest_label="", force=False):
            nonlocal last_progress
            now = time.time()
            if not force and now - last_progress < 5:
                return
            last_progress = now
            current = f"\n📍 Abhi: **@{dest_label}**" if dest_label else ""
            await _edit_status(
                status,
                f"📤 **Naye channelon me forward chal raha hai**\n"
                f"Source: **{_safe_display(source.title or source.username)}**\n"
                f"📦 Content: `{total_videos}` • 📝 Text: `{total_texts}` • "
                f"Channel: `{completed_dests}/{total_dests}` ho gaya{current}\n"
                f"✅ Video forward: `{sent_total}` • 📌 Text pin: "
                f"`{pinned_total}` • ⏭ Duplicate skip: `{skipped_total}` • "
                f"❌ Fail: `{failed_total}`\n"
                "⏳ FloodWait aaya to bot ruk kar apne aap aage badhega.")

        await progress(force=True)
        for dest_id, uname in dests:
            already = channel_broadcast_done_ids(source.id, dest_id)
            pending = []
            for mid, kind in items:
                if kind == "text":
                    rec = channel_forward_text_get(source.id, dest_id, mid)
                    if rec and rec.get("pinned"):
                        skipped_total += 1
                        continue
                    if mid in already and not rec:
                        skipped_total += 1
                        continue
                elif mid in already:
                    skipped_total += 1
                    continue
                pending.append((mid, kind))
            dest_failed = 0
            dest_error = ""
            await progress(uname, force=True)

            video_buffer = []

            async def flush_videos():
                """Buffer ki videos 20-20 ke hisso me forward karo.
                Fatal error ho to False, warna True."""
                nonlocal sent_total, dest_failed, dest_error
                while video_buffer:
                    chunk = video_buffer[:20]
                    del video_buffer[:20]
                    try:
                        result = await flood_retry_long(
                            lambda ids=list(chunk): creator.forward_messages(
                                dest_id, source.id, ids))
                        sent_ids, returned = _forwarded_source_ids(result, chunk)
                        if sent_ids:
                            channel_broadcast_mark(source.id, dest_id, sent_ids)
                        sent_total += len(sent_ids)
                        missing = len(chunk) - len(sent_ids)
                        if missing:
                            dest_failed += missing
                            dest_error = (
                                f"{returned}/{len(chunk)} forward hue; "
                                "baaki ka source ID pakka nahi mila")
                    except Exception as bulk_err:
                        if _is_fatal_broadcast_error(bulk_err):
                            dest_failed += len(chunk) + len(video_buffer)
                            video_buffer.clear()
                            dest_error = str(bulk_err)
                            return False
                        for pos, mid in enumerate(chunk):
                            try:
                                await flood_retry_long(
                                    lambda one=mid: creator.forward_messages(
                                        dest_id, source.id, one))
                                channel_broadcast_mark(source.id, dest_id, [mid])
                                sent_total += 1
                            except Exception as e:
                                dest_error = str(e)
                                if _is_fatal_broadcast_error(e):
                                    dest_failed += (len(chunk) - pos
                                                    + len(video_buffer))
                                    video_buffer.clear()
                                    return False
                                dest_failed += 1
                            await asyncio.sleep(0.35)
                    await progress(uname)
                    await asyncio.sleep(1)
                return True

            fatal = False
            for idx, (mid, kind) in enumerate(pending):
                if kind == "video":
                    video_buffer.append(mid)
                    if len(video_buffer) >= 20:
                        if not await flush_videos():
                            dest_failed += len(pending) - idx - 1
                            fatal = True
                            break
                    continue
                # text: pehle usse pehle ki videos, phir text forward + pin
                if video_buffer and not await flush_videos():
                    dest_failed += len(pending) - idx
                    fatal = True
                    break
                try:
                    rec = channel_forward_text_get(source.id, dest_id, mid)
                    if rec and rec.get("dest_message_id") and not rec.get("pinned"):
                        # public-v12: text pehle ja chuka hai, sirf pin retry
                        dest_mid = int(rec["dest_message_id"])
                    else:
                        result = await flood_retry_long(
                            lambda one=mid: creator.forward_messages(
                                dest_id, source.id, one))
                        msg = result[0] if isinstance(result, (list, tuple)) else result
                        dest_mid = int(msg.id)
                        channel_forward_text_save(
                            source.id, dest_id, mid, dest_mid, False)
                    await flood_retry_long(
                        lambda dm=dest_mid: creator.pin_chat_message(
                            dest_id, dm, disable_notification=True))
                    channel_forward_text_save(
                        source.id, dest_id, mid, dest_mid, True)
                    channel_broadcast_mark(source.id, dest_id, [mid])
                    pinned_total += 1
                except Exception as e:
                    dest_error = str(e)
                    if _is_fatal_broadcast_error(e):
                        dest_failed += len(pending) - idx
                        fatal = True
                        break
                    dest_failed += 1
                await progress(uname)
                await asyncio.sleep(0.35)
            if not fatal and video_buffer:
                await flush_videos()

            failed_total += dest_failed
            completed_dests += 1
            if dest_failed:
                fail_reports.append(
                    f"@{uname}: {dest_failed} fail"
                    + (f" ({_safe_display(dest_error[:100])})"
                       if dest_error else ""))
            schedule_backup()
            await progress(force=True)
            await asyncio.sleep(1)

        text = (
            f"✅ **Forward ho gaya!**\n"
            f"Source: **{_safe_display(source.title or source.username)}**\n"
            f"📦 Content: `{total_videos}` • 📝 Text: `{total_texts}` • "
            f"Naye channel: `{total_dests}`\n"
            f"✅ Video forward: `{sent_total}` • 📌 Text pin: "
            f"`{pinned_total}` • ⏭ Duplicate skip: `{skipped_total}` • "
            f"❌ Fail: `{failed_total}`\n"
            "Source jaisa hai waisa hi naye channelon me ho gaya hai.")
        if admin_warns:
            text += "\n\n⚠️ " + "\n⚠️ ".join(admin_warns[:10])
        if fail_reports:
            text += "\n\n❌ **Fail channel:**\n" + "\n".join(fail_reports[:15])
        await _edit_status(status, text, done_kb)
    except Exception as e:
        logger.exception("create forward fail")
        restore_pending()
        await _edit_status(
            status,
            f"❌ Forward ruk gaya: {e}\n"
            "Jo ja chuka hai wo record ho gaya hai; wahi link dobara "
            "bhejoge to duplicate nahi jayega, sirf bacha hua jayega. "
            "Forward nahi karna to Skip dabao.", skip_kb)
    finally:
        CHANNEL_BROADCAST["running"] = False
        schedule_backup()


# ---------------- daily broadcast ----------------
def daily_payload_from_message(message):
    return payload_from_message(message)


async def send_daily_payload(payload):
    ok, fail = 0, 0
    local_path = None
    for c in chats_all("channel"):  # daily sirf channels me (owner ka bola)
        sent, last_err = None, None
        try:
            sent = await send_payload(bot, c["chat_id"], payload)
        except Exception as e:
            last_err = e
        if not sent:
            try:
                if payload["kind"] != "text" and not local_path:
                    local_path = await bot.download_media(payload["file_id"])
                creator = await get_user_client(c["added_by"])
                if creator is None:
                    raise RuntimeError("creator login nahi hai")
                sent = await send_payload(creator, c["chat_id"], payload, local_path)
            except Exception as e:
                last_err = e
        if sent:
            ok += 1
        else:
            fail += 1
            logger.warning("daily fail %s: %s", c["chat_id"], last_err)
            if last_err:
                maybe_deactivate(c["chat_id"], last_err)
        await asyncio.sleep(0.7)
    if local_path:
        try:
            os.remove(local_path)
        except Exception:
            pass
    return ok, fail


def mark_past_daily_slots():
    """Daily set karte time aaj ke guzre hue slot skip mark karo,
    taaki set karte hi purane broadcast na chalein."""
    now = datetime.now(IST)
    conn = _db()
    for hh, mm in DAILY_SLOTS:
        if (now.hour, now.minute) >= (hh, mm):
            slot = f"{now.date().isoformat()} {hh:02d}:{mm:02d}"
            conn.execute("INSERT OR IGNORE INTO daily_log(slot,ts) VALUES(?,?)",
                         (slot, int(time.time())))
    conn.commit()
    conn.close()


async def daily_scheduler():
    while True:
        try:
            now = datetime.now(IST)
            for hh, mm in DAILY_SLOTS:
                slot_dt = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
                # Slot time ho gaya ho aur 3 ghante ke andar ho to bhejo
                # (bot band tha to catch-up, usse purana miss chhod do)
                if slot_dt <= now <= slot_dt + timedelta(hours=3):
                    slot = f"{now.date().isoformat()} {hh:02d}:{mm:02d}"
                    conn = _db()
                    row = conn.execute("SELECT slot FROM daily_log WHERE slot=?",
                                       (slot,)).fetchone()
                    if not row:
                        conn.execute("INSERT INTO daily_log(slot,ts) VALUES(?,?)",
                                     (slot, int(time.time())))
                        conn.commit()
                        conn.close()
                        raw_payload = setting_get("daily_message")
                        if raw_payload:
                            ok, fail = await send_daily_payload(json.loads(raw_payload))
                            logger.info("DAILY %s ok=%s fail=%s", slot, ok, fail)
                            if OWNER_ID:
                                try:
                                    await bot.send_message(
                                        OWNER_ID, f"📅 Daily broadcast {slot} IST\n"
                                                  f"✅ {ok} channels • ❌ {fail} fail")
                                except Exception:
                                    pass
                    else:
                        conn.close()
        except Exception as e:
            logger.warning("daily scheduler error: %s", e)
        await asyncio.sleep(30)


# ---------------- DB backup (redeploy par data na ude) ----------------
async def backup_db():
    """DB ka pakka snapshot backup chat me bhejo.
    WAL wala fresh data bhi snapshot me aata hai, isliye redeploy par
    connected chats gayab nahi hote."""
    if not BACKUP_CHAT_ID or not os.path.exists(DB_FILE):
        return
    async with BACKUP_LOCK:
        # public-v20: khaali DB ka backup pin mat karo
        try:
            chk = sqlite3.connect(DB_FILE, timeout=30)
            tables = {r[0] for r in chk.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
            n = 0
            if "chats" in tables:
                n += chk.execute("SELECT COUNT(*) FROM chats").fetchone()[0]
            if "user_sessions" in tables:
                n += chk.execute(
                    "SELECT COUNT(*) FROM user_sessions").fetchone()[0]
            chk.close()
            if not tables or n == 0:
                logger.warning("backup skip: DB khaali hai")
                return
        except Exception as e:
            logger.warning("backup check fail: %s", e)
            return
        snap = DB_FILE + ".backup-snapshot"
        try:
            src = sqlite3.connect(DB_FILE, timeout=30)
            dst = sqlite3.connect(snap)
            with dst:
                src.backup(dst)
            dst.close(); src.close()
            sent = await bot.send_document(BACKUP_CHAT_ID, snap,
                                           caption="GROUP_MAKING_DB_BACKUP")
            # public-v16: bot history nahi padh sakta (BOT_METHOD_INVALID),
            # isliye latest backup pin karo — redeploy par pinned milega.
            try:
                await bot.pin_chat_message(BACKUP_CHAT_ID, sent.id,
                                           disable_notification=True)
                print("📌 Backup pin ho gaya (login + connected save).",
                      flush=True)
            except Exception as e:
                logger.warning("backup pin fail (bot ko backup chat me "
                               "admin + pin permission do): %s", e)
        except Exception as e:
            logger.warning("db backup fail: %s", e)
        finally:
            try:
                os.remove(snap)
            except Exception:
                pass


def schedule_backup():
    try:
        asyncio.create_task(backup_db())
    except Exception:
        pass


async def restore_db():
    """Redeploy par backup se connected chats wapas lao (merge).
    Jo chat tumne khud hataya hai wo local record ki wajah se wapas
    nahi aayega; jo sirf redeploy se gayab hua wo wapas aa jayega."""
    if not BACKUP_CHAT_ID:
        print("⚠️ BACKUP_CHAT_ID set nahi hai — redeploy par connected "
              "chats bachane ke liye ye env zaroor dalo.", flush=True)
        return
    tmp = DB_FILE + ".restore-tmp"
    try:
        chat = await bot.get_chat(BACKUP_CHAT_ID)
        msg = getattr(chat, "pinned_message", None)
        if not msg or not msg.document or (msg.caption or "") != "GROUP_MAKING_DB_BACKUP":
            print("⚠️ Backup chat me pinned backup nahi mila. Bot ko wahan "
                  "admin + pin permission do, phir ek baar My Chats kholo.",
                  flush=True)
            return
        downloaded = await bot.download_media(msg, file_name=tmp)
        # public-v21: download asal me jahan gaya, wahi file padho
        if downloaded and os.path.exists(str(downloaded)):
            tmp = str(downloaded)
        if not os.path.exists(tmp) or os.path.getsize(tmp) == 0:
            print("⚠️ Backup file download nahi hui.", flush=True)
            return
        db_init()
        old = sqlite3.connect(tmp); old.row_factory = sqlite3.Row
        old_tables = {r[0] for r in old.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        if "chats" not in old_tables:
            print("⚠️ Pinned backup khaali hai, ignore kiya. Login + "
                  "connect karne par naya sahi backup pin hoga.", flush=True)
            old.close()
            return
        conn = _db()
        # chats: backup wale jo local me nahi hain, wahi wapas lao.
        # Local active/inactive haal hi final hai (manual Hatao bacha rahe).
        old_cols = [r[1] for r in old.execute("PRAGMA table_info(chats)")]
        for row in old.execute("SELECT * FROM chats").fetchall():
            d = dict(row)
            conn.execute(
                "INSERT OR IGNORE INTO chats(chat_id,title,username,chat_type,"
                "source,added_by,active,created_at,creator_username) "
                "VALUES(?,?,?,?,?,?,?,?,?)",
                (d["chat_id"], d.get("title",""), d.get("username",""),
                 d.get("chat_type",""), d.get("source",""),
                 d.get("added_by",0), d.get("active",1),
                 d.get("created_at",0), d.get("creator_username","") or ""))
        for table in ("settings", "user_sessions", "creates",
                      "channel_broadcast_sent", "channel_forward_texts"):
            try:
                rows = old.execute(f"SELECT * FROM {table}").fetchall()
            except Exception:
                continue
            for row in rows:
                cols = list(dict(row).keys())
                conn.execute(
                    f"INSERT OR IGNORE INTO {table}({','.join(cols)}) "
                    f"VALUES({','.join('?'*len(cols))})",
                    [row[c] for c in cols])
        conn.commit(); conn.close(); old.close()
        logger.info("DB backup merge restore ho gaya")
        conn = _db()
        n_login = conn.execute(
            "SELECT COUNT(*) FROM user_sessions").fetchone()[0]
        conn.close()
        print(f"♻️ Login restore: {n_login}, "
              f"Connected restore: {len(chats_all())}", flush=True)
    except Exception as e:
        logger.warning("db restore fail: %s", e)
    finally:
        try:
            os.remove(tmp)
        except Exception:
            pass


# ---------------- copyright monitor (din me ek baar subah 9) ----------------
async def post_update(text, reply_markup=None):
    """Updates channel me post karo, owner ko bhi DM karo."""
    posted = False
    if UPDATES_CHANNEL_ID:
        try:
            await flood_retry(lambda: bot.send_message(
                UPDATES_CHANNEL_ID, text, reply_markup=reply_markup))
            posted = True
        except Exception as e:
            logger.warning("updates channel post fail: %s", e)
    if OWNER_ID:
        try:
            await bot.send_message(OWNER_ID, text, reply_markup=reply_markup)
        except Exception:
            pass
    return posted


def alert_state(chat_id):
    conn = _db()
    row = conn.execute("SELECT state FROM copyright_alerts WHERE chat_id=?",
                       (int(chat_id),)).fetchone()
    conn.close()
    return row["state"] if row else ""


def set_alert_state(chat_id, state):
    conn = _db()
    conn.execute("INSERT INTO copyright_alerts(chat_id,state,alerted_at) VALUES(?,?,?) "
                 "ON CONFLICT(chat_id) DO UPDATE SET state=excluded.state, "
                 "alerted_at=excluded.alerted_at",
                 (int(chat_id), state, int(time.time())))
    conn.commit()
    conn.close()


async def creator_label(c):
    """Creator ka username (numeric ID nahi). Save na ho to resolve karo."""
    uname = (c.get("creator_username") or "").lstrip("@")
    if uname:
        return f"@{uname}"
    try:
        user = await bot.get_chat(c["added_by"])
        if getattr(user, "username", None):
            return f"@{user.username}"
        name = getattr(user, "first_name", "") or "username nahi hai"
        return name
    except Exception:
        return "username nahi mila"


async def check_copyright_all():
    """Sab connected channels check karo. Copyright/restriction aaye to
    updates channel me ek baar update karo, roz repeat nahi."""
    found = 0
    for c in chats_all("channel"):
        state, detail = "ok", ""
        chat = None
        last_err = None
        creator = await get_user_client(c["added_by"])
        for client in ([creator] if creator is not None else []) + [bot]:
            try:
                chat = await flood_retry(lambda cl=client: cl.get_chat(c["chat_id"]))
                break
            except Exception as e:
                last_err = e
        if chat is None:
            state = "inaccessible"
            detail = str(last_err)
        else:
            reasons = []
            for r in getattr(chat, "restrictions", None) or []:
                reasons.append(" ".join(str(x) for x in (
                    getattr(r, "platform", ""), getattr(r, "reason", ""),
                    getattr(r, "text", "")) if x))
            joined = " | ".join(reasons)
            if getattr(chat, "is_banned", False):
                state, detail = "banned", joined or "channel banned hai"
            elif getattr(chat, "is_restricted", False) or reasons:
                if "copyright" in joined.lower() or "dmca" in joined.lower():
                    state = "copyright"
                else:
                    state = "restricted"
                detail = joined
        prev = alert_state(c["chat_id"])
        if state != "ok" and state != prev:
            found += 1
            link = f"https://t.me/{c['username']}" if c["username"] else str(c["chat_id"])
            label = {"copyright": "©️ COPYRIGHT aa gaya",
                     "restricted": "⚠️ Channel restricted ho gaya",
                     "banned": "🚫 Channel banned ho gaya",
                     "inaccessible": "❌ Channel access nahi ho raha (band/copyright ho sakta hai)"}[state]
            await post_update(
                f"{label}\n\n📢 {c['title']}\n🔗 {link}\n"
                f"👤 Creator: {await creator_label(c)}\n"
                f"📝 Detail: {detail[:300] if detail else state}\n"
                f"🕘 Check: {datetime.now(IST).strftime('%d-%m-%Y %H:%M')} IST",
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton("🗑 Remove Copyright (Channel Delete)",
                                         callback_data=f"delcr:{c['chat_id']}")]]))
            set_alert_state(c["chat_id"], state)
            schedule_backup()
        elif state == "ok" and prev and prev != "ok":
            link = f"https://t.me/{c['username']}" if c["username"] else str(c["chat_id"])
            await post_update(f"✅ Channel theek ho gaya\n\n📢 {c['title']}\n🔗 {link}\n"
                              f"👤 Creator: {await creator_label(c)}")
            set_alert_state(c["chat_id"], "ok")
            schedule_backup()
        await asyncio.sleep(1)
    setting_set("copyright_last_check", datetime.now(IST).strftime("%d-%m-%Y %H:%M"))
    return found


async def copyright_scheduler():
    while True:
        try:
            now = datetime.now(IST)
            slot_dt = now.replace(hour=9, minute=0, second=0, microsecond=0)
            if slot_dt <= now <= slot_dt + timedelta(hours=3):
                slot = f"copyright-{now.date().isoformat()}"
                conn = _db()
                row = conn.execute("SELECT slot FROM daily_log WHERE slot=?",
                                   (slot,)).fetchone()
                if not row:
                    conn.execute("INSERT INTO daily_log(slot,ts) VALUES(?,?)",
                                 (slot, int(time.time())))
                    conn.commit()
                    conn.close()
                    found = await check_copyright_all()
                    logger.info("COPYRIGHT check done, naye alert=%s", found)
                else:
                    conn.close()
        except Exception as e:
            logger.warning("copyright scheduler error: %s", e)
        await asyncio.sleep(60)



def copyright_channels():
    conn = _db()
    rows = conn.execute(
        "SELECT c.* FROM chats c JOIN copyright_alerts a ON a.chat_id=c.chat_id "
        "WHERE c.active=1 AND a.state IN ('copyright','restricted','banned','inaccessible') "
        "ORDER BY a.alerted_at").fetchall()
    conn.close()
    return [dict(r) for r in rows]


async def delete_copyright_channel(chat_id):
    """Copyright wala channel delete karo (creator account se).
    Returns (ok, error)."""
    conn = _db()
    row = conn.execute("SELECT added_by FROM chats WHERE chat_id=?",
                       (int(chat_id),)).fetchone()
    conn.close()
    creator = await get_user_client(row["added_by"]) if row else None
    if creator is None:
        return False, "channel banane wale user ka login nahi hai, wahi delete kar sakta hai"
    try:
        peer = await creator.resolve_peer(int(chat_id))
        await creator.invoke(raw.functions.channels.DeleteChannel(channel=peer))
    except Exception as e:
        return False, str(e)
    chat_deactivate(chat_id)
    set_alert_state(chat_id, "deleted")
    schedule_backup()
    return True, ""


# ---------------- YouTube live stream (LIVE-STREAM repo se) ----------------
def live_running():
    return LIVE["task"] is not None and not LIVE["task"].done()


async def live_download_videos(status_msg):
    """Google Drive folder se MP4 download karo (pehle se hon to skip)."""
    os.makedirs(VIDEO_DIR, exist_ok=True)
    try:
        import gdown
    except ImportError:
        raise RuntimeError("gdown install nahi hai (requirements check karo)")
    await status_msg.edit("🔴 **Live taiyaar ho raha hai**\n"
                          "Google Drive se videos check/download ho rahe hain "
                          "(naye video bhi aa jayenge)...")
    loop = asyncio.get_event_loop()
    await loop.run_in_executor(None, lambda: gdown.download_folder(
        id=DRIVE_FOLDER_ID, output=VIDEO_DIR, quiet=True,
        use_cookies=False, remaining_ok=True))
    videos = []
    for root, _dirs, files in os.walk(VIDEO_DIR):
        videos += [os.path.join(root, f) for f in files if f.lower().endswith(".mp4")]
    return sorted(videos)


async def live_runner(status_msg):
    """ffmpeg se YouTube live loop chalao, band ho to 10 sec me restart.
    Stream key kabhi log/message me nahi dikhegi."""
    try:
        videos = await live_download_videos(status_msg)
        if LIVE["stopping"]:
            return
        if not videos:
            await status_msg.edit("❌ Drive folder me koi MP4 video nahi mila. "
                                  "Live band hai.")
            return
        playlist = os.path.join(VIDEO_DIR, "playlist.txt")
        with open(playlist, "w", encoding="utf-8") as f:
            for v in videos:
                path = os.path.abspath(v).replace("\\", "\\\\").replace("'", "\\'")
                f.write(f"file '{path}'\n")
        LIVE["videos"] = len(videos)
        LIVE["started_at"] = datetime.now(IST).strftime("%d-%m-%Y %H:%M")
        command = ["ffmpeg", "-re", "-stream_loop", "-1", "-f", "concat",
                   "-safe", "0", "-i", playlist, "-c", "copy",
                   "-max_muxing_queue_size", "1024", "-f", "flv",
                   f"rtmp://a.rtmp.youtube.com/live2/{YOUTUBE_STREAM_KEY}"]
        await status_msg.edit(
            f"🔴 **YouTube LIVE chal gaya!**\n🎬 Videos loop me: `{len(videos)}`\n"
            f"🕘 Shuru: {LIVE['started_at']} IST\n"
            f"Band karne ke liye Owner Panel me ⏹ Live Band Karo dabao.")
        while not LIVE["stopping"]:
            proc = await asyncio.create_subprocess_exec(
                *command, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.STDOUT)
            LIVE["process"] = proc
            async for raw_line in proc.stdout:
                line = raw_line.decode(errors="ignore")
                if YOUTUBE_STREAM_KEY:
                    line = line.replace(YOUTUBE_STREAM_KEY, "***")
                if "error" in line.lower() or "failed" in line.lower():
                    logger.warning("ffmpeg: %s", line.strip()[:300])
            await proc.wait()
            LIVE["process"] = None
            if LIVE["stopping"]:
                break
            logger.warning("ffmpeg ruk gaya, 10 sec me restart")
            await asyncio.sleep(10)
    except asyncio.CancelledError:
        pass
    except Exception as e:
        logger.warning("live stream error: %s", e)
        try:
            await status_msg.edit(f"❌ Live band ho gaya: {e}")
        except Exception:
            pass
    finally:
        if LIVE["process"] is not None:
            try:
                LIVE["process"].terminate()
            except Exception:
                pass
        LIVE["process"] = None
        LIVE["task"] = None
        LIVE["stopping"] = False


async def live_start(message):
    if live_running():
        await message.reply(f"🔴 Live pehle se chal raha hai "
                            f"({LIVE['started_at']} IST se, {LIVE['videos']} videos loop me).")
        return
    if not DRIVE_FOLDER_ID or not YOUTUBE_STREAM_KEY:
        await message.reply("❌ Env missing hai: `DRIVE_FOLDER_ID` aur "
                            "`YOUTUBE_STREAM_KEY` dalo, phir live chalega.")
        return
    if not shutil.which("ffmpeg"):
        await message.reply("❌ Server par ffmpeg nahi hai. Dockerfile wala "
                            "deploy use karo, usme ffmpeg hai.")
        return
    status = await message.reply("🔴 **Live shuru ho raha hai...**")
    setting_set("live_was_running", "1")
    schedule_backup()
    LIVE["stopping"] = False
    LIVE["task"] = asyncio.create_task(live_runner(status))


async def live_stop(message):
    if not live_running():
        await message.reply("⏹ Live chal hi nahi raha hai.")
        return
    LIVE["stopping"] = True
    setting_set("live_was_running", "")
    schedule_backup()
    if LIVE["process"] is not None:
        try:
            LIVE["process"].terminate()
        except Exception:
            pass
    if LIVE["task"] is not None:
        LIVE["task"].cancel()
    await message.reply("⏹ **Live band kar diya.**")



# ---------------- login flow (har user apna account) ----------------
async def ask_login(message, uid):
    if has_login(uid):
        await message.reply("✅ Tum pehle se login ho. Channel tumhare hi "
                            "account se banenge. Logout karna ho to 🚪 Logout dabao.",
                            reply_markup=start_keyboard(uid))
        return
    STATES[uid] = "login_phone"
    await message.reply(
        "🔐 **Login karo**\n\n"
        "Apna mobile number bhejo country code ke sath, jaise `+919876543210`\n\n"
        "Channel tumhare hi account se banenge, tum hi owner rahoge. "
        "Session bot me encrypted save hogi, kabhi bhi /logout kar sakte ho.")


async def do_login_phone(message, uid):
    phone = re.sub(r"[^+0-9]", "", message.text or "")
    if not re.fullmatch(r"\+\d{10,15}", phone):
        await message.reply("❌ Number galat hai. Country code ke sath bhejo, "
                            "jaise `+919876543210`")
        return
    client = Client(f"login_{uid}", api_id=API_ID, api_hash=API_HASH,
                    in_memory=True)
    try:
        await client.connect()
        sent = await client.send_code(phone)
    except Exception as e:
        await message.reply(f"❌ OTP nahi gaya: {e}\nNumber check karke dobara bhejo.")
        try:
            await client.disconnect()
        except Exception:
            pass
        return
    LOGIN_TEMPS[uid] = {"client": client, "phone": phone,
                        "phone_code_hash": sent.phone_code_hash}
    STATES[uid] = "login_otp"
    await message.reply("📩 OTP aa gaya hoga Telegram par.\n"
                        "OTP **space dekar** bhejo, jaise `1 2 3 4 5`")


async def finish_login(message, uid, client):
    me = await client.get_me()
    sess = await client.export_session_string()
    session_save(uid, sess, me.username or "")
    USER_CLIENTS[int(uid)] = client
    LOGIN_TEMPS.pop(uid, None)
    STATES.pop(uid, None)
    schedule_backup()
    await message.reply(
        f"✅ **Login ho gaya!** @{me.username or me.first_name}\n"
        f"Ab **📢 10 Channel Banao** dabao, channel tumhare hi account se banenge.",
        reply_markup=start_keyboard(uid))
    # public-v11: Add Channel se login karaya tha to seedha list dikhao
    if int(uid) in ADD_AFTER_LOGIN:
        ADD_AFTER_LOGIN.discard(int(uid))
        await show_add_channels(message, uid)


async def do_login_otp(message, uid):
    temp = LOGIN_TEMPS.get(uid)
    if not temp:
        STATES.pop(uid, None)
        await ask_login(message, uid)
        return
    code = re.sub(r"\D", "", message.text or "")
    if not code:
        await message.reply("❌ OTP bhejo, space dekar jaise `1 2 3 4 5`")
        return
    from pyrogram.errors import SessionPasswordNeeded
    client = temp["client"]
    try:
        await client.sign_in(temp["phone"], temp["phone_code_hash"], code)
    except SessionPasswordNeeded:
        STATES[uid] = "login_password"
        await message.reply("🔑 Tumhare account par 2-step password hai. "
                            "Wo password bhejo.")
        return
    except Exception as e:
        await message.reply(f"❌ Login fail: {e}\nOTP check karke dobara bhejo, "
                            f"ya /cancel karke phir login karo.")
        return
    await finish_login(message, uid, client)


async def do_login_password(message, uid):
    temp = LOGIN_TEMPS.get(uid)
    if not temp:
        STATES.pop(uid, None)
        await ask_login(message, uid)
        return
    try:
        await temp["client"].check_password((message.text or "").strip())
    except Exception as e:
        await message.reply(f"❌ Password galat hai: {e}\nDobara bhejo.")
        return
    await finish_login(message, uid, temp["client"])


async def do_logout(message, uid):
    await drop_user_client(uid)
    session_delete(uid)
    schedule_backup()
    await message.reply("🚪 **Logout ho gaya.** Session bot se hata di gayi hai.",
                        reply_markup=start_keyboard(uid))

# ---------------- handlers ----------------
@bot.on_message(filters.command("start") & filters.private)
async def start_handler(client, message):
    uid = message.from_user.id
    STATES.pop(uid, None)
    # public-v11: Owner Panel/Broadcast sirf OWNER_ID wale ko dikhta hai.
    # Match na ho to console me saaf log, taaki env galti pakdi jaye.
    if is_owner(uid):
        print(f"👑 OWNER CHECK: uid={uid} OWNER_ID se match ho gaya, "
              f"Broadcast/Owner Panel dikhega.", flush=True)
    else:
        print(f"👤 OWNER CHECK: uid={uid} OWNER_ID se match NAHI hua, "
              f"isliye Broadcast/Owner Panel nahi dikhega. Agar tum hi "
              f"owner ho to Koyeb env OWNER_ID me yahi uid ({uid}) dalo "
              f"aur redeploy karo.", flush=True)
    await message.reply(
        "👋 **VILLAN PUBLIC BOT**\n\n"
        "📢 Ek naam se apne 10 public channel banao\n"
        "➕ Ya apne public channel bot se connect karo",
        reply_markup=start_keyboard(uid))


@bot.on_message(filters.command("help") & filters.private)
async def help_handler(client, message):
    await message.reply(HELP_TEXT, reply_markup=start_keyboard(message.from_user.id))


@bot.on_message(filters.command("cancel") & filters.private)
async def cancel_handler(client, message):
    STATES.pop(message.from_user.id, None)
    await message.reply("❌ Cancel ho gaya.",
                        reply_markup=start_keyboard(message.from_user.id))


@bot.on_message(filters.command("login") & filters.private)
async def login_cmd(client, message):
    await ask_login(message, message.from_user.id)


@bot.on_message(filters.command("logout") & filters.private)
async def logout_cmd(client, message):
    await do_logout(message, message.from_user.id)


@bot.on_message(filters.command("create") & filters.private)
async def create_cmd(client, message):
    await ask_create(message, message.from_user.id)


@bot.on_message(filters.command(["add", "addchannel"]) & filters.private)
async def add_cmd(client, message):
    # public-v11: /add par bhi apne public channel ki list apne aap
    await show_add_channels(message, message.from_user.id)


@bot.on_message(filters.command(["mychats", "mychannels"]) & filters.private)
async def mychats_cmd(client, message):
    await show_mychats(message, message.from_user.id)


async def show_mychats(message, uid):
    # public-v13: owner ko saare connected dikhenge, har ek ke saamne
    # ek-click Hatao button. Normal user ko sirf apne chats.
    rows = chats_all() if is_owner(uid) else chats_by_user(uid)
    if not rows:
        await message.reply("📋 Abhi tumhara koi channel/group connected nahi hai.")
        return
    text = "📋 **Connected chats — hatana ho to ek click Hatao dabao:**\n"
    buttons = []
    for c in rows:
        icon = "📢" if c["chat_type"] == "channel" else "👥"
        link = f"https://t.me/{c['username']}" if c["username"] else str(c["chat_id"])
        text += f"\n{icon} {c['title']} — {link}"
        buttons.append([InlineKeyboardButton(
            f"❌ Hatao: {c['title'][:30]}", callback_data=f"rm:{c['chat_id']}")])
    await message.reply(text, reply_markup=InlineKeyboardMarkup(buttons))


async def owner_panel(message):
    all_chats = chats_all()
    n_ch = sum(1 for c in all_chats if c["chat_type"] == "channel")
    n_gr = sum(1 for c in all_chats if c["chat_type"] == "group")
    daily = setting_get("daily_message")
    text = (f"👑 **Owner Panel**\n\n"
            f"📢 Connected channels: `{n_ch}`\n"
            f"👥 Connected groups: `{n_gr}`\n"
            f"📅 Daily broadcast: `{'set hai (9, 2, raat 7)' if daily else 'set nahi hai'}`\n"
            f"©️ Updates channel: `{'set hai' if UPDATES_CHANNEL_ID else 'env me UPDATES_CHANNEL_ID nahi hai'}`\n"
            f"©️ Copyright last check: `{setting_get('copyright_last_check') or 'abhi nahi hua'}`\n"
            f"🔴 YouTube Live: `{'CHAL RAHA hai ' + str(LIVE['started_at']) + ' IST se' if live_running() else 'band hai'}`"
            + ("\n⚠️ Creator account par channel bahut ho gaye hain, "
               "Telegram limit ke paas hai!" if n_ch >= 400 else ""))
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("📢 Broadcast", callback_data="broadcast"),
         InlineKeyboardButton("📌 Pin", callback_data="pin")],
        [InlineKeyboardButton("📅 Daily Set", callback_data="daily_set"),
         InlineKeyboardButton("📅 Daily Off", callback_data="daily_off")],
        [InlineKeyboardButton("📋 Sab Connected", callback_data="list_all")],
        [InlineKeyboardButton("©️ Copyright Check Abhi", callback_data="copyright_check"),
         InlineKeyboardButton("🗑 Remove Copyright", callback_data="remove_copyright")],
        [InlineKeyboardButton("🔴 Live Stream Chalao", callback_data="live_start"),
         InlineKeyboardButton("⏹ Live Band Karo", callback_data="live_stop")],
    ])
    await message.reply(text, reply_markup=kb)


@bot.on_message(filters.command(["panel", "broadcast", "pin", "daily"])
                & filters.private)
async def owner_cmds(client, message):
    uid = message.from_user.id
    if not is_owner(uid):
        await message.reply("❌ Ye sirf owner ke liye hai.")
        return
    cmd = message.command[0].lower()
    if cmd == "panel":
        await owner_panel(message)
    elif cmd == "broadcast":
        await ask_broadcast(message, uid)
    elif cmd == "pin":
        await ask_pin(message, uid)
    elif cmd == "daily":
        await ask_daily(message, uid)


async def ask_broadcast(message, uid):
    # public-v17: pehle poochho link wala kaam hai ya text wala,
    # taaki link galti se text ban kar sab jagah na chala jaye.
    STATES.pop(uid, None)
    kb = InlineKeyboardMarkup([
        [InlineKeyboardButton("🔗 Link dunga — andar ka content forward karo",
                              callback_data="broadcast_link")],
        [InlineKeyboardButton("✍️ Text / Message dunga — wahi bhejo",
                              callback_data="broadcast_text")],
        [InlineKeyboardButton("❌ Done / Band karo", callback_data="done_mode")],
    ])
    await message.reply(
        "📢 **Broadcast — kya karna hai?**\n\n"
        "🔗 **Link dunga** — public group/channel ka link doge, bot "
        "link nahi, uske **andar ka saara content** sab connected me "
        "forward karega.\n\n"
        "✍️ **Text / Message dunga** — jo text/photo/video/PDF doge, "
        "wahi ek message sab connected me jayega.\n\n"
        "Ek select karo 👇", reply_markup=kb)


async def ask_pin(message, uid):
    STATES[uid] = "pin"
    await message.reply("📌 **Pin mode**\nAb jo **single text** bhejoge, wahi sare "
                        "connected group + channel me jaakar **pin** ho jayega.\n"
                        "Video/PDF ke sath wala text pin nahi hoga, sirf single text.")


async def ask_daily(message, uid):
    STATES[uid] = "daily_set"
    await message.reply("📅 **Daily broadcast set karo**\nJo message bhejoge, wahi "
                        "roz subah 9, dopahar 2 aur raat 7 baje sare channels me "
                        "automatic jayega.")



@bot.on_callback_query()
async def callbacks(client, query):
    uid = query.from_user.id
    data = query.data
    await query.answer()
    msg = query.message
    if data == "login":
        await ask_login(msg, uid)
    elif data == "logout":
        await do_logout(msg, uid)
    elif data == "create":
        await ask_create(msg, uid)
    elif data == "add":
        # public-v11: apne public channel ki list apne aap
        await show_add_channels(msg, uid)
    elif data == "addmanual":
        # public-v11: purana @username wala tareeka backup ke liye
        STATES[uid] = "add"
        await msg.reply("➕ Pehle bot ko apne channel/group me **admin** banao "
                        "(Post + Pin ON), phir uska **@username** bhejo.")
    elif data == "addrefresh":
        await show_add_channels(msg, uid)
    elif data == "addnoop":
        pass
    elif data.startswith("addpage:"):
        await show_add_channels(msg, uid, page=int(data.split(":", 1)[1]),
                                refetch=False)
    elif data.startswith("addch:"):
        await select_add_channel(msg, uid, int(data.split(":", 1)[1]),
                                 query.from_user.username or "")
    elif data.startswith("makeadmin:"):
        await make_bot_admin(msg, uid, int(data.split(":", 1)[1]),
                             query.from_user.username or "")
    elif data == "addall":
        await add_all_channels(msg, uid, query.from_user.username or "")
    elif data == "mychats":
        await show_mychats(msg, uid)
    elif data.startswith("delcr:") or data.startswith("delcryes:"):
        async def reply_dm(text, reply_markup=None):
            # Updates channel me button dabe to jawab owner ke DM me jaye,
            # channel me sabke saamne nahi
            ctype = str(getattr(getattr(msg, "chat", None), "type", ""))
            if "private" in ctype.lower():
                await msg.reply(text, reply_markup=reply_markup)
            else:
                await bot.send_message(uid, text, reply_markup=reply_markup)
        if not is_owner(uid):
            await reply_dm("❌ Ye sirf owner ke liye hai.")
            return
        cid = int(data.split(":", 1)[1])
        conn = _db()
        row = conn.execute("SELECT * FROM chats WHERE chat_id=?", (cid,)).fetchone()
        conn.close()
        if not row:
            await reply_dm("❌ Channel list me nahi mila.")
            return
        c = dict(row)
        if data.startswith("delcr:"):
            kb = InlineKeyboardMarkup([
                [InlineKeyboardButton("✅ Ha, channel delete karo",
                                      callback_data=f"delcryes:{cid}")],
                [InlineKeyboardButton("❌ Cancel", callback_data="done_mode")]])
            await reply_dm(
                f"🗑 **Pakka delete karna hai?**\n\n📢 {c['title']}\n"
                f"🔗 https://t.me/{c['username'] if c['username'] else cid}\n"
                f"👤 Creator: {await creator_label(c)}\n\n"
                f"⚠️ Delete ke baad channel wapas nahi aayega.", reply_markup=kb)
            return
        ok, err = await delete_copyright_channel(cid)
        if ok:
            text = (f"🗑 Copyright wala channel delete kar diya\n\n"
                    f"📢 {c['title']}\n"
                    f"🔗 https://t.me/{c['username'] if c['username'] else cid}\n"
                    f"👤 Creator: {await creator_label(c)}")
            await reply_dm("✅ " + text)
            await post_update(text)
        else:
            await reply_dm(f"❌ Channel delete nahi hua: {err}\n"
                            f"Ye channel dusre account ka hai to wahi owner delete "
                            f"kar sakta hai. List se hatana hai to My Chats me "
                            f"❌ Hatao button dabao.")
    elif data == "broadcast_stop":
        if is_owner(uid):
            CHANNEL_BROADCAST["stop"] = True
            await msg.reply("⏹ Broadcast rokne ko bol diya hai. Jo gaya wo record hai, dobara link doge to wahi se aage badhega.")
        else:
            await msg.reply("❌ Ye sirf owner ke liye hai.")
    elif data.startswith("create_cancel:"):
        target = int(data.split(":", 1)[1])
        if uid == target or is_owner(uid):
            CREATE_CANCEL.add(target)
            await msg.reply("⏹ Create rokne ko bol diya hai. Jo channel ban gaye hain wo connected rahenge, baki nahi banenge.")
        else:
            await msg.reply("❌ Ye tumhara create nahi hai.")
    elif data.startswith("rm:"):
        cid = int(data.split(":", 1)[1])
        conn = _db()
        row = conn.execute("SELECT * FROM chats WHERE chat_id=?", (cid,)).fetchone()
        conn.close()
        if row and (is_owner(uid) or row["added_by"] == uid):
            chat_deactivate(cid)
            await backup_db()  # hataya hua redeploy par wapas na aaye
            await msg.reply(f"❌ Hata diya: {row['title']}")
            await show_mychats(msg, uid)
        else:
            await msg.reply("❌ Ye tumhara chat nahi hai.")
    elif data == "get_id":
        STATES[uid] = "get_id"
        await msg.reply(f"🆔 Tumhari ID: `{uid}`\n\n"
                        f"Channel/group ki ID chahiye to us channel ka koi "
                        f"message yahan **forward** karo, ID mil jayegi. "
                        f"(Backup/Updates channel ke liye yahi ID env me dalni hai)")
    elif data == "skip_create_forward":
        # public-v12: naye channelon me forward skip
        PENDING_CREATE_FORWARD.pop(uid, None)
        if STATES.get(uid) == "create_forward":
            STATES.pop(uid, None)
        await msg.reply("⏭ Thik hai, forward skip ho gaya. Naye channel "
                        "taiyaar hain.", reply_markup=start_keyboard(uid))
    elif data == "skip_desc":
        mode = STATES.get(uid)
        if isinstance(mode, tuple) and mode[0] == "create_desc":
            STATES[uid] = ("create_photo", mode[1], mode[2], "")
            kb = InlineKeyboardMarkup([[InlineKeyboardButton(
                "⏭ Photo Skip Karo", callback_data="skip_photo")]])
            await msg.reply("🖼 4️⃣ Channel ki **photo** bhejo (10 ke 10 par "
                            "yahi lagegi), ya Skip dabao.", reply_markup=kb)
    elif data == "skip_photo":
        mode = STATES.get(uid)
        if isinstance(mode, tuple) and mode[0] == "create_photo":
            STATES.pop(uid, None)
            await do_create10(msg, uid, mode[1], mode[2],
                              query.from_user.username or "", mode[3])
    elif data == "help":
        await msg.reply(HELP_TEXT)
    elif data == "done_mode":
        STATES.pop(uid, None)
        await msg.reply("✅ Mode band ho gaya.", reply_markup=start_keyboard(uid))
    elif data in ("broadcast_link", "broadcast_text"):
        if not is_owner(uid):
            await msg.reply("❌ Ye sirf owner ke liye hai.")
            return
        kb = InlineKeyboardMarkup([[InlineKeyboardButton(
            "❌ Done / Band karo", callback_data="done_mode")]])
        if data == "broadcast_link":
            STATES[uid] = "broadcast_link"
            await msg.reply(
                "🔗 **Link mode ON**\nPublic group/channel ka **link bhejo**, "
                "jaise `https://t.me/groupname`\nLink sab jagah nahi jayega — "
                "uske **andar ka content** sab connected me forward hoga.\n"
                "Bot source me **add + admin** hona chahiye.",
                reply_markup=kb)
        else:
            STATES[uid] = "broadcast_text"
            await msg.reply(
                "✍️ **Text/Message mode ON**\nJo text/photo/video/PDF bhejoge, "
                "wahi sab connected me jayega.", reply_markup=kb)
    elif data in ("broadcast", "pin", "daily_set", "daily_off", "panel",
                  "list_all", "copyright_check", "remove_copyright",
                  "live_start", "live_stop"):
        if not is_owner(uid):
            await msg.reply("❌ Ye sirf owner ke liye hai.")
            return
        if data == "broadcast":
            await ask_broadcast(msg, uid)
        elif data == "pin":
            await ask_pin(msg, uid)
        elif data == "daily_set":
            await ask_daily(msg, uid)
        elif data == "daily_off":
            setting_set("daily_message", "")
            await msg.reply("📅 Daily broadcast band ho gaya.")
        elif data == "panel":
            await owner_panel(msg)
        elif data == "live_start":
            await live_start(msg)
        elif data == "live_stop":
            await live_stop(msg)
        elif data == "remove_copyright":
            rows = copyright_channels()
            if not rows:
                await msg.reply("🗑 Abhi koi copyright wala channel nahi hai.")
            else:
                buttons = []
                text = "🗑 **Copyright wale channels — delete karne ke liye chuno:**\n"
                for c in rows:
                    text += (f"\n📢 {c['title']} — "
                             f"https://t.me/{c['username'] if c['username'] else c['chat_id']}")
                    buttons.append([InlineKeyboardButton(
                        f"🗑 Delete: {c['title'][:30]}",
                        callback_data=f"delcr:{c['chat_id']}")])
                await msg.reply(text, reply_markup=InlineKeyboardMarkup(buttons))
        elif data == "copyright_check":
            status = await msg.reply("©️ Sab channels check ho rahe hain...")
            found = await check_copyright_all()
            await status.edit(f"©️ Copyright check ho gaya. Naye alert: `{found}`")
        elif data == "list_all":
            rows = chats_all()
            if not rows:
                await msg.reply("📋 Abhi koi chat connected nahi hai.")
            else:
                text = f"📋 **Sab connected ({len(rows)}):**\n"
                for c in rows[:50]:
                    icon = "📢" if c["chat_type"] == "channel" else "👥"
                    link = f"@{c['username']}" if c["username"] else str(c["chat_id"])
                    text += f"\n{icon} {c['title']} — {link} ({c['source']})"
                await msg.reply(text)


@bot.on_message(filters.private & ~filters.command(
    ["start", "help", "cancel", "create", "add", "addchannel", "mychats",
     "mychannels", "panel", "broadcast", "pin", "daily", "login", "logout"]))
async def state_handler(client, message):
    uid = message.from_user.id
    mode = STATES.get(uid)
    if not mode:
        try:
            await message.reply("👇 Neeche button se kaam chuno.",
                                reply_markup=start_keyboard(uid))
        except Exception:
            pass  # user ne bot block kiya ho to chup raho
        return
    if mode == "login_phone":
        await do_login_phone(message, uid)
    elif mode == "login_otp":
        await do_login_otp(message, uid)
    elif mode == "login_password":
        await do_login_password(message, uid)
    elif mode == "get_id":
        STATES.pop(uid, None)
        origin = getattr(message, "forward_origin", None)
        chat = None
        if origin is not None:
            chat = getattr(origin, "chat", None) or getattr(origin, "sender_chat", None)
        if chat is not None and getattr(chat, "id", None):
            uname = getattr(chat, "username", None)
            await message.reply(
                f"🆔 **ID mil gayi!**\n"
                f"📢 {getattr(chat, 'title', '')}\n"
                f"ID: `{chat.id}`"
                + (f"\n🔗 https://t.me/{uname}" if uname else ""))
        else:
            await message.reply(f"🆔 Tumhari ID: `{uid}`\n"
                                f"Channel ki ID ke liye us channel ka message "
                                f"forward karo.")
    elif mode == "add":
        STATES.pop(uid, None)
        await do_add(client, message, uid)
    elif mode == "create_title":
        title = (message.text or "").strip()
        if not title or len(title) > 128:
            await message.reply("❌ Channel ka name bhejo (1-128 character).")
            return
        STATES[uid] = ("create_base", title)
        await message.reply(
            f"✅ Channel name: **{title}** (10 ke 10 ka yahi name)\n\n"
            f"2️⃣ Ab **base username** bhejo, jaise `villanupdates`\n"
            f"Usi se milte-julte alag-alag username par 10 public channel "
            f"banenge (jaise @{title[:0]}villanupdates4821, villanupdates7392...).")
    elif isinstance(mode, tuple) and mode[0] == "create_base":
        base = (message.text or "").strip().lstrip("@").lower()
        if not valid_username(base) or len(base) > 20:
            await message.reply("❌ Username galat hai. 5-20 character, pehla "
                                "letter, sirf a-z / 0-9 / _ rakho. Dobara bhejo.")
            return
        STATES[uid] = ("create_desc", mode[1], base)
        kb = InlineKeyboardMarkup([[InlineKeyboardButton(
            "⏭ Description Skip Karo", callback_data="skip_desc")]])
        await message.reply(
            f"✅ Base username: `@{base}`\n\n"
            f"3️⃣ Channel ki **description** bhejo (10 ke 10 par yahi "
            f"lagegi), ya Skip dabao.", reply_markup=kb)
    elif isinstance(mode, tuple) and mode[0] == "create_desc":
        desc = (message.text or "").strip()
        if not desc:
            await message.reply("❌ Description text bhejo, ya Skip dabao.")
            return
        STATES[uid] = ("create_photo", mode[1], mode[2], desc[:255])
        kb = InlineKeyboardMarkup([[InlineKeyboardButton(
            "⏭ Photo Skip Karo", callback_data="skip_photo")]])
        await message.reply("🖼 4️⃣ Channel ki **photo** bhejo (10 ke 10 par "
                            "yahi lagegi), ya Skip dabao.", reply_markup=kb)
    elif isinstance(mode, tuple) and mode[0] == "create_photo":
        if not message.photo:
            await message.reply("❌ Photo bhejo, ya Skip dabao.")
            return
        STATES.pop(uid, None)
        photo_path = await bot.download_media(message)
        try:
            await do_create10(message, uid, mode[1], mode[2],
                              message.from_user.username or "", mode[3],
                              photo_path)
        finally:
            if photo_path:
                try:
                    os.remove(photo_path)
                except Exception:
                    pass
    elif mode == "create_forward":
        # public-v12: naye bane channelon ke liye source channel ka link
        source_ref = parse_public_channel_link(message)
        if not source_ref:
            kb = InlineKeyboardMarkup([[InlineKeyboardButton(
                "⏭ Skip Karo, Forward Nahi Karna",
                callback_data="skip_create_forward")]])
            await message.reply(
                "❌ Public channel ka akela link bhejo, jaise "
                "`https://t.me/channelname`\nForward nahi karna to "
                "Skip dabao.", reply_markup=kb)
            return
        if CHANNEL_BROADCAST["running"]:
            await message.reply(
                "⏳ Ek broadcast/forward pehle se chal raha hai. Wo "
                "khatam ho jaye, phir yahi link dobara bhejo.")
            return
        pending = PENDING_CREATE_FORWARD.pop(uid, None)
        STATES.pop(uid, None)
        if not pending or not pending.get("dests"):
            await message.reply(
                "❌ Naye channel ki list nahi mili. Broadcast button se "
                "link bhejkar sab connected channelon me bhej sakte ho.",
                reply_markup=start_keyboard(uid))
            return
        CHANNEL_BROADCAST["running"] = True
        status = await message.reply(
            "📤 Source channel check ho raha hai...")
        asyncio.create_task(run_create_forward(
            status, uid, source_ref, pending["dests"]))
    elif mode == "pin" and is_owner(uid):
        if not message.text or message.media:
            await message.reply("❌ Sirf **single text** bhejo. Video/PDF ke sath "
                                "wala text pin nahi hoga.")
            return
        STATES.pop(uid, None)
        status = await message.reply("📌 Pin ho raha hai sab jagah...")
        ok, fail, fails = await send_text_pin_all(message.text, message.entities)
        text = f"📌 **Pin ho gaya!**\n✅ {ok} jagah pin • ❌ {fail} fail"
        if fails:
            text += "\nFail: " + ", ".join(fails[:10])
        await status.edit(text)
    elif mode == "daily_set" and is_owner(uid):
        payload = daily_payload_from_message(message)
        if not payload:
            await message.reply("❌ Ye message type daily me nahi chalega. "
                                "Text / photo / video / PDF bhejo.")
            return
        STATES.pop(uid, None)
        setting_set("daily_message", json.dumps(payload))
        mark_past_daily_slots()
        schedule_backup()
        await message.reply("✅ **Daily broadcast set ho gaya!**\n"
                            "Roz subah 9, dopahar 2 aur raat 7 baje sare "
                            "channels me yahi message automatic jayega.")
    elif mode in ("broadcast", "broadcast_link", "broadcast_text") and is_owner(uid):
        # public-v10: akela public channel link aaye to channel broadcast;
        # baaki har message par purana broadcast hi chalega.
        source_ref = parse_public_channel_link(message)
        if mode == "broadcast_link" and not source_ref:
            await message.reply(
                "❌ Link mode me sirf public group/channel ka **link** "
                "bhejo, jaise `https://t.me/groupname`\n"
                "Text sab jagah **nahi** bheja gaya.")
            return
        if mode == "broadcast_text":
            source_ref = None  # text select kiya hai, link bhi text jayega
        if not source_ref and mode != "broadcast_text" and looks_like_telegram_link(message):
            await message.reply(
                "❌ Ye public group/channel ka link nahi lag raha "
                "(invite/private link hoga). **Link aage forward nahi "
                "kiya gaya.** Public group/channel ka link bhejo, jaise "
                "`https://t.me/groupname`")
            return
        if source_ref:
            if CHANNEL_BROADCAST["running"]:
                await message.reply(
                    "⏳ Ek broadcast pehle se chal raha hai. "
                    "Wo khatam ho jaye, phir dusra link bhejo.")
                return
            CHANNEL_BROADCAST["running"] = True
            status = await message.reply(
                "📢 Public group/channel check ho raha hai, andar ka content jayega...")
            asyncio.create_task(run_channel_broadcast(status, source_ref, uid))
            return
        if CHANNEL_BROADCAST["running"]:
            await message.reply(
                "⏳ Channel broadcast chal raha hai. Khatam hone ke baad "
                "normal broadcast bhejo.")
            return
        status = await message.reply("📢 Bhej raha hoon sab jagah...")
        ok, fail, fails = await send_copy_to_all(message)
        text = (f"📢 **Broadcast ho gaya!**\n✅ {ok} jagah gaya • ❌ {fail} fail\n"
                f"Agla message bhejo, ya Done dabao.")
        if fails:
            text += "\nFail: " + ", ".join(fails[:10])
        kb = InlineKeyboardMarkup([[InlineKeyboardButton("❌ Done / Band karo",
                                                          callback_data="done_mode")]])
        await status.edit(text, reply_markup=kb)


# ---------------- health server + main ----------------
async def health_server():
    try:
        from aiohttp import web

        async def root(request):
            return web.Response(text=f"VILLAN PUBLIC BOT {VERSION} OK")

        app = web.Application()
        app.router.add_get("/", root)
        runner = web.AppRunner(app)
        await runner.setup()
        await web.TCPSite(runner, "0.0.0.0", PORT).start()
        logger.info("Health server port %s", PORT)
    except Exception as e:
        logger.warning("health server fail: %s", e)


async def main():
    global BOT_ID, BOT_USERNAME
    if not (API_ID and API_HASH and BOT_TOKEN and OWNER_ID):
        raise SystemExit("Env missing: API_ID, API_HASH, BOT_TOKEN, "
                         "OWNER_ID sab chahiye (.env.example dekho)")
    db_init()
    await bot.start()
    bme = await bot.get_me()
    BOT_ID, BOT_USERNAME = bme.id, bme.username
    try:
        await bot.set_bot_commands([
            BotCommand("start", "Bot shuru karo"),
            BotCommand("login", "Apne account se login karo"),
            BotCommand("logout", "Logout karo"),
            BotCommand("create", "10 public channel banao"),
            BotCommand("add", "Apne public channel auto connect karo"),  # public-v11
            BotCommand("mychats", "Mere connected chats"),
            BotCommand("help", "Help"),
            BotCommand("cancel", "Cancel"),
        ])
    except Exception:
        pass
    await restore_db()
    schedule_backup()
    await health_server()
    if setting_get("live_was_running") == "1" and DRIVE_FOLDER_ID \
            and YOUTUBE_STREAM_KEY and OWNER_ID:
        try:
            status = await bot.send_message(
                OWNER_ID, "🔴 Bot restart hua tha, live dobara shuru ho raha hai...")
            LIVE["stopping"] = False
            LIVE["task"] = asyncio.create_task(live_runner(status))
        except Exception as e:
            logger.warning("live auto-restart fail: %s", e)
    asyncio.create_task(daily_scheduler())
    asyncio.create_task(copyright_scheduler())
    print(f"👉 VERSION: {VERSION} | Bot: @{BOT_USERNAME} | "
          f"Create: 10 channel, har user apne login se banayega", flush=True)
    # public-v11: OWNER_ID env set hai ya nahi, console me saaf dikhe
    print(f"👑 OWNER_ID env: {'set hai' if OWNER_ID else 'SET NAHI HAI'} "
          f"| Broadcast/Owner Panel sirf OWNER_ID wale account ko dikhega.",
          flush=True)
    await idle()
    for client in list(USER_CLIENTS.values()):
        try:
            await client.stop()
        except Exception:
            pass
    await bot.stop()


if __name__ == "__main__":
    _loop.run_until_complete(main())
