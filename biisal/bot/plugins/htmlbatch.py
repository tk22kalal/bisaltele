"""
/hbatch plugin — converts HTML quiz files stored in a Telegram DB channel
into JSON files in a Cloudflare R2 bucket.

NOTE: The command is /hbatch (not /htmlbatch). The old name collided with
a catch-all handler in biisal/bot/plugins/stream.py that replied
"No valid subjects found". Both handlers run in group -100 so they run
before any stream.py handler.
"""
import re
import asyncio
import logging
from pyrogram import filters, Client
from pyrogram.types import Message
from biisal.bot import StreamBot
from biisal.vars import Var
from helper_func import get_message_id, get_messages
from biisal.utils.html_quiz_parser import parse_html, html_stem
from biisal.utils.r2_storage import (
    R2Storage,
    r2_config_missing,
    add_to_manifest,
    add_to_metadata,
    MANIFEST_KEY,
    METADATA_KEY,
)

COMMAND = 'hbatch'
HANDLER_GROUP = -100
_htmlbatch_sessions = {}  # user_id -> {'state': str, 'dest': str}


def _admin_ids():
    """Return ADMIN_IDS as a list of ints regardless of how it's stored in Var."""
    raw = getattr(Var, 'ADMIN_IDS', None)
    if raw is None:
        return []
    if isinstance(raw, (list, tuple, set)):
        items = list(raw)
    elif isinstance(raw, str):
        items = [x.strip() for x in raw.split(',') if x.strip()]
    else:
        items = [raw]
    out = []
    for x in items:
        try:
            out.append(int(x))
        except (TypeError, ValueError):
            pass
    return out


class _LinkMsg:
    def __init__(self, text):
        self.text = text
        self.forward_from_chat = None
        self.forward_sender_name = None


def _clean_dest(raw: str) -> str:
    parts = [p.strip() for p in raw.strip().replace("\\", "/").split("/")]
    return "/".join(p for p in parts if p)


def _parse_fl(text: str):
    first = last = None
    for line in text.splitlines():
        line = line.strip()
        m = re.match(r'^([FL])\s*[-:]\s*(\S+)', line, re.I)
        if m:
            if m.group(1).upper() == 'F':
                first = m.group(2)
            else:
                last = m.group(2)
    return first, last or first


def _is_hbatch_cmd(_, __, m):
    text = (m.text or '').strip()
    if not text.startswith('/'):
        return False
    head = text.split(None, 1)[0].lower()
    return head == f'/{COMMAND}' or head.startswith(f'/{COMMAND}@')


_in_session = filters.create(
    lambda _, __, m: bool(m.from_user) and m.from_user.id in _htmlbatch_sessions
)


@StreamBot.on_message(
    filters.private & filters.user(_admin_ids()) & filters.create(_is_hbatch_cmd),
    group=HANDLER_GROUP,
)
async def htmlbatch_command(client: Client, message: Message):
    missing = r2_config_missing()
    if missing:
        await message.reply_text("❌ Missing R2 settings: " + ", ".join(f"`{k}`" for k in missing))
        message.stop_propagation()
        return

    parts = (message.text or '').split(None, 1)
    arg = parts[1] if len(parts) > 1 else ""
    dest = _clean_dest(arg)

    if dest:
        _htmlbatch_sessions[message.from_user.id] = {'state': 'waiting_links', 'dest': dest}
        await _ask_links(message, dest)
    else:
        _htmlbatch_sessions[message.from_user.id] = {'state': 'waiting_dest'}
        await message.reply_text(
            "📁 Send the destination folder in the R2 bucket:\n\n"
            "Example: `Marrow/SS`\n\n"
            "Missing folders will be created automatically.\n"
            "Send /cancel to stop."
        )
    message.stop_propagation()


async def _ask_links(message: Message, dest: str):
    await message.reply_text(
        f"📂 Destination: `{dest}`\n\n"
        "Now send the first and last HTML links from the DB channel:\n\n"
        "F - https://t.me/c/2024354927/100\n"
        "L - https://t.me/c/2024354927/120"
    )


@StreamBot.on_message(
    filters.private & filters.user(_admin_ids()) & filters.text & _in_session,
    group=HANDLER_GROUP,
)
async def htmlbatch_conversation(client: Client, message: Message):
    user_id = message.from_user.id
    text = message.text.strip()

    if text.lower() in ('/cancel', 'cancel'):
        _htmlbatch_sessions.pop(user_id, None)
        await message.reply_text("❎ /hbatch cancelled.")
        message.stop_propagation()
        return

    if text.startswith('/'):
        _htmlbatch_sessions.pop(user_id, None)
        message.stop_propagation()
        return

    session = _htmlbatch_sessions[user_id]

    if session['state'] == 'waiting_dest':
        dest = _clean_dest(text)
        if not dest:
            await message.reply_text("❌ Invalid folder path. Example: `Marrow/SS`")
            message.stop_propagation()
            return
        _htmlbatch_sessions[user_id] = {'state': 'waiting_links', 'dest': dest}
        await _ask_links(message, dest)
        message.stop_propagation()

    elif session['state'] == 'waiting_links':
        first, last = _parse_fl(text)
        if not first:
            await message.reply_text(
                "❌ Send links as:\nF - https://t.me/c/.../100\nL - https://t.me/c/.../120"
            )
            message.stop_propagation()
            return
        _htmlbatch_sessions.pop(user_id, None)
        asyncio.create_task(_run_htmlbatch(client, message, session['dest'], first, last))
        message.stop_propagation()


async def _fetch_range(client: Client, start_id: int, end_id: int):
    for batch_start in range(start_id, end_id + 1, 50):
        ids = list(range(batch_start, min(batch_start + 49, end_id) + 1))
        try:
            msgs = await get_messages(client, ids)
        except Exception as e:
            logging.warning(f"hbatch get_messages failed for {ids[0]}-{ids[-1]}: {e}")
            continue
        for msg in msgs:
            yield msg


def _is_html_doc(msg) -> bool:
    doc = getattr(msg, 'document', None) if msg and not getattr(msg, 'empty', False) else None
    if not doc:
        return False
    name = (doc.file_name or '').lower()
    return name.endswith(('.html', '.htm')) or (doc.mime_type or '') == 'text/html'


async def _run_htmlbatch(client: Client, message: Message, dest: str, first: str, last: str):
    f_id = await get_message_id(client, _LinkMsg(first))
    l_id = await get_message_id(client, _LinkMsg(last))
    if not f_id or not l_id:
        await message.reply_text("❌ Links must be message links from the DB channel.")
        return

    start_id, end_id = min(f_id, l_id), max(f_id, l_id)
    status = await message.reply_text(f"🚀 Scanning messages {start_id} → {end_id}...\n📂 `{dest}`")

    try:
        r2 = R2Storage()
        manifest = await r2.get_json(MANIFEST_KEY, {"version": "1.0", "folders": {}})
        metadata = await r2.get_json(METADATA_KEY, None)
    except Exception as e:
        await message.reply_text(f"❌ Could not connect to R2: `{type(e).__name__}: {e}`")
        return

    html_done = html_failed = json_count = q_total = 0
    report = []

    async for msg in _fetch_range(client, start_id, end_id):
        if not _is_html_doc(msg):
            continue

        file_name = msg.document.file_name or f"file_{msg.id}.html"
        try:
            await status.edit_text(
                f"🔄 Converting `{file_name}`\n"
                f"✅ HTML: {html_done} | ❌ {html_failed} | 📄 JSON: {json_count}"
            )
        except Exception:
            pass

        try:
            mem = await client.download_media(msg, in_memory=True)
            html = mem.getvalue().decode('utf-8', errors='replace')
            items = await asyncio.to_thread(parse_html, html, html_stem(file_name))
            del html, mem

            if not items:
                raise ValueError("no questions found in this HTML")

            made = 0
            folders_used = set()
            for item in items:
                if not item['data']['questions']:
                    continue
                folder = "/".join([dest] + item['subpath'])
                saved = await r2.upload_unique(folder, item['name'], item['data'])
                n_q = len(item['data']['questions'])
                folders_used.add("/".join([dest] + item['subpath'][:1]))
                add_to_manifest(manifest, folder, saved)
                if metadata is not None:
                    add_to_metadata(metadata, folder, n_q)
                made += 1
                json_count += 1
                q_total += n_q
            html_done += 1
            report.append(f"✅ {file_name} → {made} JSON in {', '.join(sorted(folders_used)) or dest}")
        except Exception as e:
            html_failed += 1
            logging.exception(f"hbatch failed for {file_name}")
            report.append(f"❌ {file_name}: {type(e).__name__}: {e}")

    try:
        if json_count:
            await r2.put_json(MANIFEST_KEY, manifest)
            if metadata is not None:
                await r2.put_json(METADATA_KEY, metadata)
    except Exception as e:
        report.append(f"⚠️ Files uploaded but site index update failed: {type(e).__name__}: {e}")

    summary = (
        f"🏁 /hbatch finished\n"
        f"📂 Folder: `{dest}`\n"
        f"✅ HTML converted: {html_done} | ❌ failed: {html_failed}\n"
        f"📄 JSON files uploaded: {json_count}\n"
        f"❓ Questions: {q_total}"
    )
    try:
        await status.edit_text(summary)
    except Exception:
        await message.reply_text(summary)

    if not html_done and not html_failed:
        await message.reply_text("⚠️ No HTML files found between those links.")

    body = "\n".join(report)
    for i in range(0, len(body), 3500):
        await message.reply_text(body[i:i + 3500], disable_web_page_preview=True)
