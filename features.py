"""All bot logic: database, multi-message welcome delivery, admin panel."""
import html
import json
import logging
import os
import re
from typing import Optional
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import asyncpg
from dotenv import load_dotenv
from aiogram import Bot, F, Router
from aiogram.exceptions import TelegramAPIError
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.types import (CallbackQuery, InlineKeyboardButton,
                           InlineKeyboardMarkup, Message)

logger = logging.getLogger(__name__)

load_dotenv()   # must run before the settings below are read

# ==================== CONFIG ====================

def _clean(v: Optional[str]) -> str:
    return (v or "").strip().strip("'\"")


try:
    ADMIN_ID = int(_clean(os.getenv("ADMIN_ID")))
except ValueError:
    raise SystemExit("ADMIN_ID is missing or not a number in .env")

DEFAULT_TEXT = "👋 Welcome, {name}!"
MAX_CAPTION = 1024      # Telegram limit for media captions
MAX_TEXT = 4096         # Telegram limit for plain text messages
MAX_ROWS, MAX_PER_ROW, MAX_BTNS = 50, 4, 100   # Telegram allows 100 buttons per message
MAX_LIST = 90           # messages shown in the list (Telegram: 100 buttons per keyboard)

# media_type -> (Bot method, argument name)
SENDERS = {
    "photo": ("send_photo", "photo"),
    "video": ("send_video", "video"),
    "animation": ("send_animation", "animation"),
    "document": ("send_document", "document"),
    "audio": ("send_audio", "audio"),
    "voice": ("send_voice", "voice"),
}
MEDIA_ICONS = {"photo": "🖼 Photo", "video": "🎬 Video", "animation": "🎞 GIF",
               "document": "📄 File", "audio": "🎵 Audio", "voice": "🎙 Voice", None: "💬 Text only"}

router = Router()
admin_router = Router()

# ==================== DATABASE ====================

_pool: Optional[asyncpg.Pool] = None


def _dsn() -> tuple[str, Optional[str]]:
    raw = _clean(os.getenv("DATABASE_URL"))
    if not raw:
        raise SystemExit("DATABASE_URL is not set")
    p = urlsplit(raw)
    q = [(k, v) for k, v in parse_qsl(p.query) if k not in ("sslmode", "channel_binding")]
    ssl = "require" if ("sslmode=require" in raw or "neon.tech" in raw) else None
    return urlunsplit(p._replace(query=urlencode(q))), ssl


async def get_pool() -> asyncpg.Pool:
    global _pool
    if _pool is None:
        dsn, ssl = _dsn()
        _pool = await asyncpg.create_pool(
            dsn, ssl=ssl, min_size=1, max_size=5,
            statement_cache_size=0,                    # required behind Neon's pgbouncer pooler
            max_inactive_connection_lifetime=60,       # drop idle connections before Neon does
        )
    return _pool


async def init_db():
    pool = await get_pool()
    async with pool.acquire() as c:
        await c.execute("""
            CREATE TABLE IF NOT EXISTS messages (
                id         SERIAL PRIMARY KEY,
                media_type TEXT,
                file_id    TEXT,
                caption    TEXT,
                buttons    TEXT,
                is_default BOOLEAN NOT NULL DEFAULT FALSE,
                created_at TIMESTAMPTZ DEFAULT now(),
                updated_at TIMESTAMPTZ DEFAULT now()
            )""")
        # only ONE message can be the default
        await c.execute("""
            CREATE UNIQUE INDEX IF NOT EXISTS messages_one_default
            ON messages ((is_default)) WHERE is_default""")
        await c.execute("""
            CREATE TABLE IF NOT EXISTS users (
                user_id    BIGINT PRIMARY KEY,
                username   TEXT,
                first_name TEXT,
                starts     INT DEFAULT 0,
                first_seen TIMESTAMPTZ DEFAULT now(),
                last_seen  TIMESTAMPTZ DEFAULT now()
            )""")
        # ---- one-time migration from the old single-message table ----
        if await c.fetchval("SELECT to_regclass('public.welcome')") is not None \
                and await c.fetchval("SELECT count(*) FROM messages") == 0:
            old = await c.fetchrow("SELECT * FROM welcome WHERE id = 1")
            if old and (old["caption"] or old["file_id"]):
                await c.execute(
                    """INSERT INTO messages (media_type, file_id, caption, buttons, is_default)
                       VALUES ($1, $2, $3, $4, TRUE)""",
                    old["media_type"], old["file_id"], old["caption"], old["buttons"])
                logger.info("Migrated old welcome message into the new messages table")


async def list_messages():
    pool = await get_pool()
    return await pool.fetch(
        "SELECT id, media_type, caption, buttons, is_default FROM messages ORDER BY id LIMIT $1",
        MAX_LIST)


async def count_messages() -> int:
    pool = await get_pool()
    return await pool.fetchval("SELECT count(*) FROM messages")


async def get_message(mid: int):
    pool = await get_pool()
    return await pool.fetchrow("SELECT * FROM messages WHERE id = $1", mid)


async def get_default():
    pool = await get_pool()
    return await pool.fetchrow("SELECT * FROM messages WHERE is_default")


async def create_message(media_type, file_id, caption, buttons_json) -> int:
    """Insert a message. It becomes the default automatically if no default exists yet."""
    pool = await get_pool()
    return await pool.fetchval("""
        INSERT INTO messages (media_type, file_id, caption, buttons, is_default)
        VALUES ($1, $2, $3, $4, NOT EXISTS (SELECT 1 FROM messages WHERE is_default))
        RETURNING id""", media_type, file_id, caption, buttons_json)


async def update_message(mid: int, media_type, file_id, caption, buttons_json):
    pool = await get_pool()
    await pool.execute("""
        UPDATE messages SET media_type = $2, file_id = $3, caption = $4, buttons = $5,
                            updated_at = now()
        WHERE id = $1""", mid, media_type, file_id, caption, buttons_json)


async def set_default(mid: int) -> bool:
    pool = await get_pool()
    async with pool.acquire() as c:
        async with c.transaction():
            if not await c.fetchval("SELECT 1 FROM messages WHERE id = $1", mid):
                return False
            await c.execute("UPDATE messages SET is_default = FALSE WHERE is_default")
            await c.execute("UPDATE messages SET is_default = TRUE WHERE id = $1", mid)
    return True


async def delete_message(mid: int):
    pool = await get_pool()
    await pool.execute("DELETE FROM messages WHERE id = $1", mid)


async def upsert_user(user):
    pool = await get_pool()
    await pool.execute("""
        INSERT INTO users (user_id, username, first_name, starts) VALUES ($1, $2, $3, 1)
        ON CONFLICT (user_id) DO UPDATE
        SET username = $2, first_name = $3, starts = users.starts + 1, last_seen = now()""",
                       user.id, user.username, user.first_name)


# ==================== BUTTON PARSING ====================

def _norm_url(raw: str) -> Optional[str]:
    raw = raw.strip()
    if re.match(r"^(https?://|tg://)\S+$", raw, re.I):
        return raw
    if re.match(r"^@[A-Za-z][A-Za-z0-9_]{4,31}$", raw):
        return "https://t.me/" + raw[1:]
    if re.match(r"^(t\.me|telegram\.me)/\S+$", raw, re.I):
        return "https://" + raw
    if re.match(r"^[\w\-]+(\.[\w\-]+)+(/\S*)?$", raw):          # bare domain like example.com/x
        return "https://" + raw
    return None


def parse_buttons(text: str) -> tuple[list[list[dict]], list[str]]:
    """Bulk format. One line = one row. Buttons in a row are separated by '&&'.
    Each button: 'Text | link'. Returns (rows, errors)."""
    rows, errors, total = [], [], 0
    for ln, line in enumerate([l for l in text.splitlines() if l.strip()], 1):
        row = []
        for part in line.split("&&"):
            if "|" not in part:
                errors.append(f"Line {ln}: “{part.strip()[:30]}” needs the form  Text | link")
                continue
            label, _, link = part.partition("|")
            label, url = label.strip(), _norm_url(link)
            if not label:
                errors.append(f"Line {ln}: button text is empty")
            elif len(label) > 64:
                errors.append(f"Line {ln}: button text is longer than 64 characters")
            elif not url:
                errors.append(f"Line {ln}: “{link.strip()[:40]}” is not a valid link")
            else:
                row.append({"text": label, "url": url})
        if len(row) > MAX_PER_ROW:
            errors.append(f"Line {ln}: max {MAX_PER_ROW} buttons per row")
        elif row:
            rows.append(row)
            total += len(row)
    if len(rows) > MAX_ROWS:
        errors.append(f"Max {MAX_ROWS} rows allowed")
    if total > MAX_BTNS:
        errors.append(f"Max {MAX_BTNS} buttons allowed")
    return rows, errors


def rows_markup(rows: list[list[dict]]) -> Optional[InlineKeyboardMarkup]:
    kb_rows = [[InlineKeyboardButton(text=b["text"], url=b["url"]) for b in r] for r in rows if r]
    return InlineKeyboardMarkup(inline_keyboard=kb_rows) if kb_rows else None


def load_rows(buttons_json: Optional[str]) -> list[list[dict]]:
    if not buttons_json:
        return []
    try:
        rows = json.loads(buttons_json)
        return rows if isinstance(rows, list) else []
    except ValueError:
        return []


def buttons_count(buttons_json: Optional[str]) -> int:
    return sum(len(r) for r in load_rows(buttons_json))


# ==================== DELIVERY ====================

def fill(template: str, name: str) -> str:
    return (template or "").replace("{name}", html.escape(name or "there"))


def plain(caption: Optional[str]) -> str:
    """Strip Telegram-HTML formatting for display in lists/summaries."""
    return html.unescape(re.sub(r"<[^>]+>", "", caption or ""))


async def send_content(bot: Bot, chat_id: int, first_name: str, *, media_type, file_id,
                       caption, rows):
    """Send one message exactly as users see it. Raises TelegramAPIError on failure."""
    kb_ = rows_markup(rows)
    text = fill(caption, first_name)
    if media_type in SENDERS and file_id:
        method, arg = SENDERS[media_type]
        await getattr(bot, method)(chat_id=chat_id, **{arg: file_id},
                                   caption=text or None, reply_markup=kb_)
    else:
        await bot.send_message(chat_id, text or fill(DEFAULT_TEXT, first_name), reply_markup=kb_)


async def deliver_row(bot: Bot, chat_id: int, first_name: str, row):
    await send_content(bot, chat_id, first_name, media_type=row["media_type"],
                       file_id=row["file_id"], caption=row["caption"],
                       rows=load_rows(row["buttons"]))


async def deliver_default(bot: Bot, chat_id: int, first_name: str):
    """What a user gets on /start: the default message, or a plain welcome if none is set."""
    row = await get_default()
    if not row or (not row["caption"] and not row["file_id"]):
        await bot.send_message(chat_id, fill(DEFAULT_TEXT, first_name))
        return
    await deliver_row(bot, chat_id, first_name, row)


@router.message(CommandStart())
async def cmd_start(message: Message, bot: Bot, state: FSMContext):
    await state.clear()
    if message.from_user:
        try:
            await upsert_user(message.from_user)
        except Exception:
            logger.exception("could not save user")
    try:
        await deliver_default(bot, message.chat.id,
                              message.from_user.first_name if message.from_user else "")
    except TelegramAPIError as e:
        logger.warning("deliver failed for %s: %s", message.chat.id, e)


# ==================== ADMIN PANEL ====================

admin_router.message.filter(F.from_user.id == ADMIN_ID)
admin_router.callback_query.filter(F.from_user.id == ADMIN_ID)
router.include_router(admin_router)


class AdminStates(StatesGroup):
    waiting_caption = State()
    waiting_media = State()
    waiting_btn_name = State()
    waiting_btn_link = State()
    waiting_bulk = State()


def kb(rows: list[list[tuple[str, str]]]) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [InlineKeyboardButton(text=t, callback_data=d) for t, d in r] for r in rows])


BACK_TO_EDITOR_KB = kb([[("⬅️ Back to editor", "bld:back")]])


async def safe_edit(message: Message, text: str, markup: Optional[InlineKeyboardMarkup] = None):
    try:
        await message.edit_text(text, reply_markup=markup)
    except TelegramAPIError as e:
        if "not modified" in str(e).lower():
            return
        await message.answer(text, reply_markup=markup)


# ---------- home ----------

async def home_view() -> tuple[str, InlineKeyboardMarkup]:
    total = await count_messages()
    default = await get_default()
    if default:
        status = (f"⭐ Default: <b>#{default['id']}</b> · "
                  f"{MEDIA_ICONS.get(default['media_type'], '💬 Text only')}")
    elif total:
        status = "⚠️ No default set — users get a plain “Welcome” until you set one."
    else:
        status = "⚠️ No messages yet — users get a plain “Welcome” until you add one."
    text = ("🛠 <b>Admin panel</b>\n\n"
            f"📨 Saved messages: <b>{total}</b>\n{status}\n\n"
            "Whoever presses /start receives the <b>default</b> message.")
    markup = kb([
        [("✏️ Set / Change Message", "adm:list")],
        [("👁 Preview Default", "adm:prevdef"), ("📊 Stats", "adm:stats")],
    ])
    return text, markup


@admin_router.message(Command("admin"))
async def cmd_admin(message: Message, state: FSMContext):
    await state.clear()
    text, markup = await home_view()
    await message.answer(text, reply_markup=markup)


@admin_router.callback_query(F.data == "adm:home")
async def adm_home(cb: CallbackQuery, state: FSMContext):
    await state.clear()
    text, markup = await home_view()
    await safe_edit(cb.message, text, markup)
    await cb.answer()


# ---------- message list ----------

def short_label(row) -> str:
    icon = MEDIA_ICONS.get(row["media_type"], "💬").split()[0]
    snippet = plain(row["caption"]).replace("\n", " ").strip()[:22]
    star = "⭐ " if row["is_default"] else ""
    return f"{star}#{row['id']} {icon} {snippet}".strip()


async def list_view() -> tuple[str, InlineKeyboardMarkup]:
    rows = await list_messages()
    default = any(r["is_default"] for r in rows)
    if rows:
        text = ("✏️ <b>Your messages</b>\n\nTap a message to edit, preview, delete "
                "or set it as default (⭐ = sent to users on /start).")
        if not default:
            text += "\n\n⚠️ <b>No default set</b> — users currently get a plain “Welcome”."
    else:
        text = "✏️ <b>Your messages</b>\n\nNothing here yet. Tap <b>Add Message</b> to create one."
    buttons = [[("➕ Add Message", "adm:new")]]
    buttons += [[(short_label(r), f"adm:m:{r['id']}")] for r in rows]
    buttons.append([("⬅️ Back", "adm:home")])
    return text, kb(buttons)


@admin_router.callback_query(F.data == "adm:list")
async def adm_list(cb: CallbackQuery, state: FSMContext):
    await state.clear()
    text, markup = await list_view()
    await safe_edit(cb.message, text, markup)
    await cb.answer()


# ---------- single message view ----------

def msg_view(row) -> tuple[str, InlineKeyboardMarkup]:
    cap = plain(row["caption"]).strip()
    snippet = html.escape(cap[:150] + ("…" if len(cap) > 150 else "")) or "<i>(no caption)</i>"
    text = (f"📨 <b>Message #{row['id']}</b>" + (" · ⭐ <b>Default</b>" if row["is_default"] else "") + "\n\n"
            f"{MEDIA_ICONS.get(row['media_type'], '💬 Text only')} · "
            f"{len(cap)} caption characters · {buttons_count(row['buttons'])} button(s)\n\n"
            f"{snippet}")
    mid = row["id"]
    default_btn = ("⭐ Default ✓", f"adm:def:{mid}") if row["is_default"] else ("⭐ Set Default", f"adm:def:{mid}")
    markup = kb([
        [("✏️ Edit", f"adm:edit:{mid}"), ("👁 Preview", f"adm:prev:{mid}")],
        [default_btn, ("🗑 Delete", f"adm:del:{mid}")],
        [("⬅️ Back to list", "adm:list")],
    ])
    return text, markup


async def show_msg(cb: CallbackQuery, mid: int):
    row = await get_message(mid)
    if not row:
        await cb.answer("Message not found", show_alert=True)
        text, markup = await list_view()
        await safe_edit(cb.message, text, markup)
        return
    text, markup = msg_view(row)
    await safe_edit(cb.message, text, markup)


@admin_router.callback_query(F.data.startswith("adm:m:"))
async def adm_open(cb: CallbackQuery, state: FSMContext):
    await state.clear()
    await show_msg(cb, int(cb.data.split(":")[2]))
    await cb.answer()


@admin_router.callback_query(F.data.startswith("adm:prev:"))
async def adm_prev(cb: CallbackQuery, bot: Bot):
    await cb.answer()
    row = await get_message(int(cb.data.split(":")[2]))
    if not row:
        await cb.message.answer("Message not found.")
        return
    try:
        await deliver_row(bot, cb.message.chat.id, cb.from_user.first_name, row)
    except TelegramAPIError as e:
        await cb.message.answer(f"⚠️ Telegram rejected it: <code>{html.escape(str(e))}</code>")


@admin_router.callback_query(F.data == "adm:prevdef")
async def adm_prev_default(cb: CallbackQuery, bot: Bot):
    await cb.answer()
    try:
        await deliver_default(bot, cb.message.chat.id, cb.from_user.first_name)
    except TelegramAPIError as e:
        await cb.message.answer(f"⚠️ Telegram rejected it: <code>{html.escape(str(e))}</code>")


@admin_router.callback_query(F.data.startswith("adm:def:"))
async def adm_set_default(cb: CallbackQuery):
    mid = int(cb.data.split(":")[2])
    if not await set_default(mid):
        await cb.answer("Message not found", show_alert=True)
        return
    await cb.answer("⭐ Set as default")
    await show_msg(cb, mid)


@admin_router.callback_query(F.data.startswith("adm:del:"))
async def adm_delete(cb: CallbackQuery):
    mid = int(cb.data.split(":")[2])
    row = await get_message(mid)
    if not row:
        await cb.answer("Message not found", show_alert=True)
        return
    warn = ("\n\n⚠️ This is the <b>default</b> message. After deleting it, users get a plain "
            "“Welcome” until you set another default.") if row["is_default"] else ""
    await safe_edit(cb.message, f"🗑 Delete <b>message #{mid}</b>? This cannot be undone.{warn}",
                    kb([[("✅ Yes, delete", f"adm:delyes:{mid}"), ("⬅️ No", f"adm:m:{mid}")]]))
    await cb.answer()


@admin_router.callback_query(F.data.startswith("adm:delyes:"))
async def adm_delete_yes(cb: CallbackQuery):
    await delete_message(int(cb.data.split(":")[2]))
    text, markup = await list_view()
    await safe_edit(cb.message, text, markup)
    await cb.answer("Deleted")


# ---------- draft builder (add / edit) ----------
# The draft lives in FSM data under "draft":
# {"id": int|None, "media_type", "file_id", "caption", "rows": [[{"text","url"}]], "pending": {...}|None}

def new_draft() -> dict:
    return {"id": None, "media_type": None, "file_id": None, "caption": "", "rows": [], "pending": None}


def draft_from_row(row) -> dict:
    return {"id": row["id"], "media_type": row["media_type"], "file_id": row["file_id"],
            "caption": row["caption"] or "", "rows": load_rows(row["buttons"]), "pending": None}


async def get_draft(state: FSMContext) -> Optional[dict]:
    return (await state.get_data()).get("draft")


async def put_draft(state: FSMContext, d: dict):
    await state.update_data(draft=d)


def draft_view(d: dict) -> tuple[str, InlineKeyboardMarkup]:
    title = f"✏️ <b>Editing message #{d['id']}</b>" if d["id"] else "➕ <b>New message</b>"
    cap = plain(d["caption"]).strip()
    cap_line = (html.escape(cap[:120]) + ("…" if len(cap) > 120 else "")
                + f"  <i>({len(cap)} chars)</i>") if cap else "<i>— empty —</i>"
    btn_lines = []
    for r in d["rows"]:
        btn_lines.append("  " + "  |  ".join(html.escape(b["text"]) for b in r))
    n_btn = sum(len(r) for r in d["rows"])
    text = (f"{title}\n\n"
            f"🖼 <b>Media:</b> {MEDIA_ICONS.get(d['media_type'], '💬 Text only')}\n"
            f"📝 <b>Caption:</b> {cap_line}\n"
            f"🔘 <b>Buttons:</b> {n_btn}\n" + ("\n".join(btn_lines) + "\n" if btn_lines else "") +
            "\nUse the buttons below to build the message, then press <b>Save</b>.")
    rows = [
        [("📝 Caption", "bld:cap"), ("🖼 Media", "bld:media")],
        [("➕ Add Button", "bld:addbtn"), ("📋 Bulk Buttons", "bld:bulk")],
    ]
    extra = []
    if d["media_type"]:
        extra.append(("🗑 Remove Media", "bld:rmmedia"))
    if d["rows"]:
        extra.append(("↩️ Remove Last Button", "bld:undo"))
    if extra:
        rows.append(extra)
    if d["rows"]:
        rows.append([("🧹 Clear All Buttons", "bld:clear")])
    rows += [
        [("👁 Preview", "bld:prev"), ("💾 Save", "bld:save")],
        [("✖️ Cancel", "adm:list")],
    ]
    return text, kb(rows)


async def show_builder(target, state: FSMContext, d: dict):
    """target is a CallbackQuery (edit in place) or a Message (send new panel)."""
    await state.set_state(None)          # keep the draft data, leave the input step
    text, markup = draft_view(d)
    if isinstance(target, CallbackQuery):
        await safe_edit(target.message, text, markup)
    else:
        await target.answer(text, reply_markup=markup)


async def need_draft_cb(cb: CallbackQuery, state: FSMContext) -> Optional[dict]:
    d = await get_draft(state)
    if d is None:
        await cb.answer("Session expired — please start again.", show_alert=True)
        text, markup = await list_view()
        await safe_edit(cb.message, text, markup)
    return d


async def need_draft_msg(message: Message, state: FSMContext) -> Optional[dict]:
    d = await get_draft(state)
    if d is None:
        await state.clear()
        text, markup = await list_view()
        await message.answer("Session expired — please start again.\n\n" + text, reply_markup=markup)
    return d


@admin_router.callback_query(F.data == "adm:new")
async def adm_new(cb: CallbackQuery, state: FSMContext):
    await state.clear()
    d = new_draft()
    await put_draft(state, d)
    await show_builder(cb, state, d)
    await cb.answer()


@admin_router.callback_query(F.data.startswith("adm:edit:"))
async def adm_edit(cb: CallbackQuery, state: FSMContext):
    row = await get_message(int(cb.data.split(":")[2]))
    if not row:
        await cb.answer("Message not found", show_alert=True)
        return
    await state.clear()
    d = draft_from_row(row)
    await put_draft(state, d)
    await show_builder(cb, state, d)
    await cb.answer()


@admin_router.callback_query(F.data == "bld:back")
async def bld_back(cb: CallbackQuery, state: FSMContext):
    d = await need_draft_cb(cb, state)
    if d is None:
        return
    d["pending"] = None
    await put_draft(state, d)
    await show_builder(cb, state, d)
    await cb.answer()


# ---- caption ----

@admin_router.callback_query(F.data == "bld:cap")
async def bld_cap(cb: CallbackQuery, state: FSMContext):
    d = await need_draft_cb(cb, state)
    if d is None:
        return
    await state.set_state(AdminStates.waiting_caption)
    limit = MAX_CAPTION if d["media_type"] else MAX_TEXT
    await safe_edit(
        cb.message,
        "📝 <b>Send the caption / text now</b>\n\n"
        "• Formatting (bold, italic, links, spoilers, quotes) is kept.\n"
        "• Use <code>{name}</code> to insert the user's first name.\n"
        f"• Limit right now: {limit} characters "
        f"({'media caption' if d['media_type'] else 'text only'}).",
        BACK_TO_EDITOR_KB)
    await cb.answer()


@admin_router.message(AdminStates.waiting_caption)
async def bld_cap_in(message: Message, state: FSMContext):
    d = await need_draft_msg(message, state)
    if d is None:
        return
    if not message.text or message.text.startswith("/"):
        await message.answer("Please send the caption as plain text (or go back).",
                             reply_markup=BACK_TO_EDITOR_KB)
        return
    limit = MAX_CAPTION if d["media_type"] else MAX_TEXT
    if len(message.text) > limit:
        await message.answer(f"❌ Too long: {len(message.text)} characters, the limit is {limit}. "
                             "Shorten it and send again.", reply_markup=BACK_TO_EDITOR_KB)
        return
    d["caption"] = message.html_text
    await put_draft(state, d)
    await show_builder(message, state, d)


# ---- media ----

def extract_media(m: Message) -> tuple[Optional[str], Optional[str]]:
    if m.photo:
        return "photo", m.photo[-1].file_id
    if m.video:
        return "video", m.video.file_id
    if m.animation:
        return "animation", m.animation.file_id
    if m.document:
        return "document", m.document.file_id
    if m.audio:
        return "audio", m.audio.file_id
    if m.voice:
        return "voice", m.voice.file_id
    return None, None


@admin_router.callback_query(F.data == "bld:media")
async def bld_media(cb: CallbackQuery, state: FSMContext):
    d = await need_draft_cb(cb, state)
    if d is None:
        return
    await state.set_state(AdminStates.waiting_media)
    await safe_edit(
        cb.message,
        "🖼 <b>Send the media now</b>\n\n"
        "A <b>photo, video, GIF, file, audio or voice</b>.\n"
        "If you add a caption to it, that caption replaces the current one.\n"
        f"Media captions are limited to {MAX_CAPTION} characters.",
        BACK_TO_EDITOR_KB)
    await cb.answer()


@admin_router.message(AdminStates.waiting_media)
async def bld_media_in(message: Message, state: FSMContext):
    d = await need_draft_msg(message, state)
    if d is None:
        return
    mt, fid = extract_media(message)
    if not mt:
        await message.answer("❌ That isn't supported. Send a photo, video, GIF, file, audio or voice.",
                             reply_markup=BACK_TO_EDITOR_KB)
        return
    if message.caption and len(message.caption) > MAX_CAPTION:
        await message.answer(f"❌ Caption too long: {len(message.caption)} characters, "
                             f"the limit with media is {MAX_CAPTION}.", reply_markup=BACK_TO_EDITOR_KB)
        return
    d["media_type"], d["file_id"] = mt, fid
    if message.caption:
        d["caption"] = message.html_text
    await put_draft(state, d)
    await show_builder(message, state, d)


@admin_router.callback_query(F.data == "bld:rmmedia")
async def bld_rmmedia(cb: CallbackQuery, state: FSMContext):
    d = await need_draft_cb(cb, state)
    if d is None:
        return
    d["media_type"] = d["file_id"] = None
    await put_draft(state, d)
    await show_builder(cb, state, d)
    await cb.answer("Media removed")


# ---- buttons: one by one (name -> link) ----

@admin_router.callback_query(F.data == "bld:addbtn")
async def bld_addbtn(cb: CallbackQuery, state: FSMContext):
    d = await need_draft_cb(cb, state)
    if d is None:
        return
    if sum(len(r) for r in d["rows"]) >= MAX_BTNS:
        await cb.answer(f"Maximum {MAX_BTNS} buttons reached", show_alert=True)
        return
    await state.set_state(AdminStates.waiting_btn_name)
    await safe_edit(cb.message,
                    "🔘 <b>Button name</b>\n\nSend the text that will appear on the button "
                    "(max 64 characters).", BACK_TO_EDITOR_KB)
    await cb.answer()


@admin_router.message(AdminStates.waiting_btn_name)
async def bld_btn_name_in(message: Message, state: FSMContext):
    d = await need_draft_msg(message, state)
    if d is None:
        return
    name = (message.text or "").strip()
    if not name or name.startswith("/"):
        await message.answer("Please send the button name as text.", reply_markup=BACK_TO_EDITOR_KB)
        return
    if len(name) > 64:
        await message.answer("❌ Too long (max 64 characters). Send a shorter name.",
                             reply_markup=BACK_TO_EDITOR_KB)
        return
    d["pending"] = {"text": name, "url": None}
    await put_draft(state, d)
    await state.set_state(AdminStates.waiting_btn_link)
    await message.answer(
        f"🔗 <b>Button link</b> for “{html.escape(name)}”\n\n"
        "Send a link: <code>https://t.me/channel</code>, <code>@username</code>, "
        "<code>example.com</code> …", reply_markup=BACK_TO_EDITOR_KB)


async def _append_button(d: dict, same_row: bool):
    p = d["pending"]
    btn = {"text": p["text"], "url": p["url"]}
    if same_row and d["rows"]:
        d["rows"][-1].append(btn)
    else:
        d["rows"].append([btn])
    d["pending"] = None


@admin_router.message(AdminStates.waiting_btn_link)
async def bld_btn_link_in(message: Message, state: FSMContext):
    d = await need_draft_msg(message, state)
    if d is None:
        return
    if not d.get("pending"):
        await show_builder(message, state, d)
        return
    url = _norm_url(message.text or "")
    if not url:
        await message.answer("❌ That is not a valid link. Try again "
                             "(e.g. <code>https://t.me/channel</code> or <code>@username</code>).",
                             reply_markup=BACK_TO_EDITOR_KB)
        return
    d["pending"]["url"] = url
    can_same = bool(d["rows"]) and len(d["rows"][-1]) < MAX_PER_ROW
    can_new = len(d["rows"]) < MAX_ROWS
    if can_same and can_new:
        await put_draft(state, d)
        await state.set_state(None)
        await message.answer(
            "Where should this button go?",
            reply_markup=kb([[("⬇️ New row", "bld:rownew"), ("↔️ Same row as previous", "bld:rowsame")]]))
        return
    if not can_same and not can_new:
        d["pending"] = None
        await put_draft(state, d)
        await message.answer("❌ No room left for another button.")
        await show_builder(message, state, d)
        return
    await _append_button(d, same_row=can_same)
    await put_draft(state, d)
    await show_builder(message, state, d)


@admin_router.callback_query(F.data.in_({"bld:rownew", "bld:rowsame"}))
async def bld_row_choice(cb: CallbackQuery, state: FSMContext):
    d = await need_draft_cb(cb, state)
    if d is None:
        return
    if not d.get("pending") or not d["pending"].get("url"):
        await cb.answer("Nothing to add", show_alert=True)
        await show_builder(cb, state, d)
        return
    await _append_button(d, same_row=(cb.data == "bld:rowsame"))
    await put_draft(state, d)
    await show_builder(cb, state, d)
    await cb.answer("Button added")


@admin_router.callback_query(F.data == "bld:undo")
async def bld_undo(cb: CallbackQuery, state: FSMContext):
    d = await need_draft_cb(cb, state)
    if d is None:
        return
    if d["rows"]:
        d["rows"][-1].pop()
        if not d["rows"][-1]:
            d["rows"].pop()
    await put_draft(state, d)
    await show_builder(cb, state, d)
    await cb.answer("Removed")


@admin_router.callback_query(F.data == "bld:clear")
async def bld_clear(cb: CallbackQuery, state: FSMContext):
    d = await need_draft_cb(cb, state)
    if d is None:
        return
    d["rows"] = []
    await put_draft(state, d)
    await show_builder(cb, state, d)
    await cb.answer("Buttons cleared")


# ---- buttons: bulk (replaces all) ----

@admin_router.callback_query(F.data == "bld:bulk")
async def bld_bulk(cb: CallbackQuery, state: FSMContext):
    d = await need_draft_cb(cb, state)
    if d is None:
        return
    await state.set_state(AdminStates.waiting_bulk)
    await safe_edit(
        cb.message,
        "📋 <b>Bulk buttons</b>\n\n"
        "One line = one row. Format:  <code>Button text | link</code>\n"
        "Put several buttons in one row with <code>&&</code>.\n\n"
        "<b>Example</b>\n"
        "<code>Join Channel | https://t.me/yourchannel\n"
        "Website | example.com && Support | @yoursupport</code>\n\n"
        f"Max {MAX_PER_ROW} per row, {MAX_BTNS} total.\n"
        "⚠️ Sending this <b>replaces all</b> current buttons of this message.",
        BACK_TO_EDITOR_KB)
    await cb.answer()


@admin_router.message(AdminStates.waiting_bulk)
async def bld_bulk_in(message: Message, state: FSMContext):
    d = await need_draft_msg(message, state)
    if d is None:
        return
    if not message.text or message.text.startswith("/"):
        await message.answer("Please send the buttons as text.", reply_markup=BACK_TO_EDITOR_KB)
        return
    rows, errors = parse_buttons(message.text)
    if errors or not rows:
        err = "\n".join("• " + html.escape(e) for e in (errors or ["No buttons found."]))
        await message.answer(f"❌ <b>Couldn't read the buttons:</b>\n{err}\n\nFix and send again.",
                             reply_markup=BACK_TO_EDITOR_KB)
        return
    d["rows"] = rows
    await put_draft(state, d)
    await show_builder(message, state, d)


# ---- preview / save ----

def draft_problem(d: dict) -> Optional[str]:
    cap_len = len(plain(d["caption"]).strip())
    if not d["media_type"] and not cap_len:
        return "Add a caption or media first."
    limit = MAX_CAPTION if d["media_type"] else MAX_TEXT
    if cap_len > limit:
        return f"Caption is {cap_len} characters but the limit is {limit}. Shorten it."
    return None


@admin_router.callback_query(F.data == "bld:prev")
async def bld_prev(cb: CallbackQuery, state: FSMContext, bot: Bot):
    d = await need_draft_cb(cb, state)
    if d is None:
        return
    problem = draft_problem(d)
    if problem:
        await cb.answer(problem, show_alert=True)
        return
    await cb.answer()
    try:
        await send_content(bot, cb.message.chat.id, cb.from_user.first_name,
                           media_type=d["media_type"], file_id=d["file_id"],
                           caption=d["caption"], rows=d["rows"])
    except TelegramAPIError as e:
        await cb.message.answer(f"⚠️ Telegram rejected it: <code>{html.escape(str(e))}</code>")


@admin_router.callback_query(F.data == "bld:save")
async def bld_save(cb: CallbackQuery, state: FSMContext, bot: Bot):
    d = await need_draft_cb(cb, state)
    if d is None:
        return
    problem = draft_problem(d)
    if problem:
        await cb.answer(problem, show_alert=True)
        return
    buttons_json = json.dumps(d["rows"]) if d["rows"] else None
    if d["id"]:
        mid = d["id"]
        if not await get_message(mid):
            await cb.answer("This message was deleted meanwhile.", show_alert=True)
            await state.clear()
            text, markup = await list_view()
            await safe_edit(cb.message, text, markup)
            return
        await update_message(mid, d["media_type"], d["file_id"], d["caption"], buttons_json)
    else:
        mid = await create_message(d["media_type"], d["file_id"], d["caption"], buttons_json)
    await state.clear()
    await cb.answer("✅ Saved")
    row = await get_message(mid)
    text, markup = msg_view(row)
    await safe_edit(cb.message, "✅ <b>Saved.</b>\n\n" + text, markup)


# ---------- stats ----------

@admin_router.callback_query(F.data == "adm:stats")
async def adm_stats(cb: CallbackQuery):
    pool = await get_pool()
    r = await pool.fetchrow("""
        SELECT count(*) AS total,
               count(*) FILTER (WHERE first_seen >= date_trunc('day', now())) AS today,
               count(*) FILTER (WHERE first_seen >= now() - interval '7 days') AS week,
               coalesce(sum(starts), 0) AS starts
        FROM users""")
    text = ("📊 <b>Stats</b>\n\n"
            f"👥 Total users: <b>{r['total']}</b>\n"
            f"🆕 New today: <b>{r['today']}</b>\n"
            f"📅 New in 7 days: <b>{r['week']}</b>\n"
            f"▶️ Total /start presses: <b>{r['starts']}</b>")
    await safe_edit(cb.message, text, kb([[("⬅️ Back", "adm:home")]]))
    await cb.answer()
