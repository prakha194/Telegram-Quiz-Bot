import os
import re
import uuid
import difflib
import html
import math
import logging
import asyncio
import random
import threading
import time
import json
from collections import deque
from datetime import datetime
from flask import Flask, request, jsonify
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup, Poll
from telegram.error import BadRequest, ChatMigrated, RetryAfter
from telegram.ext import (
    Application,
    CommandHandler,
    CallbackQueryHandler,
    MessageHandler,
    PollAnswerHandler,
    ConversationHandler,
    TypeHandler,
    ChatMemberHandler,
    filters,
    ContextTypes
)
import aiohttp

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# --- ENVIRONMENT VARIABLES ---
BOT_TOKEN = os.getenv("BOT_TOKEN")
FREEMODEL_API_KEY = os.getenv("FREEMODEL_API_KEY")
RELAYPG_BASE_URL = os.getenv("RELAYPG_BASE_URL") or os.getenv("PG_BRIDGE_BASE_URL")
RELAYPG_TOKEN = os.getenv("RELAYPG_TOKEN") or os.getenv("PG_BRIDGE_TOKEN")

# --- ADMIN ID ---
ADMIN_ID = str(os.getenv("ADMIN_ID", "")).strip()

FREEMODEL_URL = "https://freemodel.in/v1/chat/completions"
FREEMODEL_MODEL = "deepseek-v4.1-flash-1017"

app = Flask(__name__)
active_polls = {}
group_tasks = {}
application = None
main_loop = None

# --- Conversation States ---
BROADCAST_MSG = 1
ALLOW_ID = 2
PRE_TEXT = 3
PRE_MODE = 4
QQ_QUESTION = 5
QQ_OPTIONS = 6
QQ_ANSWER = 7
QQ_FORWARD = 8
QQ_MODE = 9
BC_MODE = 10
BC_TARGETS = 11

# --- Settings ---
PAGE_SIZE = 10               # rows per page in /members and /groups
OWNER_ACTIVE_SECS = 600      # secretary stays quiet this long after YOU reply in a chat
MAX_SAMPLES = 40             # how many of your messages are kept to learn your style
DUP_WINDOW = 7 * 24 * 3600   # same quiz is never re-sent to a group within 1 week

# --- Secretary runtime state ---
sec_lock = None                 # asyncio.Lock, created in main()
sec_users = {}                  # uid(str) -> {"id": record_id, "active": bool}
sec_users_loaded = False
sec_profiles = {}               # owner uid(int) -> profile dict
business_conns = {}             # business_connection_id -> {"owner", "name", "can_reply", "enabled"}
chat_history = {}               # (owner, chat_id) -> deque[(role, text)]
last_owner_msg = {}             # (owner, chat_id) -> timestamp
chat_locks = {}                 # (owner, chat_id) -> asyncio.Lock
bot_sent = set()                # (chat_id, message_id) sent by the bot on your behalf
bg_tasks = set()

# --- Duplicate guard + queue quiz state ---
recent_quizzes = {}             # (chat_id, normalized question) -> (timestamp, question)
quiz_library = {}               # normalized question -> full quiz, re-usable from history
queue_lock = None               # asyncio.Lock, created in main()
group_lock = None               # asyncio.Lock, stops duplicate group records, created in main()

CONNECT_LINE = "Connect me: Settings → Account → Business / Automation, then add @Albert_QuizerBot."

SECRETARY_HELP = (
    "🗂 <b>Secretary Commands</b>\n"
    "/secretary - Status and how to connect\n"
    "/preanswer - Set an automatic first reply\n"
    "/stoppreanswer - Remove it and return to normal secretary mode\n"
)

# -------------------- RelayPG Database Helpers --------------------
async def pg_fetch_all(collection):
    url = f"{RELAYPG_BASE_URL}/collections/{collection}/records?limit=1000"
    headers = {"Authorization": f"Bearer {RELAYPG_TOKEN}"}
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url, headers=headers, timeout=10) as resp:
                if resp.status == 404: return [] 
                if resp.status != 200: return []
                data = await resp.json()
                return data.get("records", [])
    except Exception: return []

async def pg_create(collection, data):
    url = f"{RELAYPG_BASE_URL}/collections/{collection}/records"
    headers = {"Authorization": f"Bearer {RELAYPG_TOKEN}", "Content-Type": "application/json"}
    async with aiohttp.ClientSession() as session:
        async with session.post(url, headers=headers, json=data, timeout=15) as resp:
            if resp.status not in (200, 201):
                text = await resp.text()
                logger.error(f"RelayPG creation failed for {collection}: {resp.status} - {text}")
                return None
            res_data = await resp.json()
            return res_data.get("id") or res_data.get("record", {}).get("id")

async def pg_update(collection, record_id, data):
    url = f"{RELAYPG_BASE_URL}/collections/{collection}/records/{record_id}"
    headers = {"Authorization": f"Bearer {RELAYPG_TOKEN}", "Content-Type": "application/json"}
    async with aiohttp.ClientSession() as session:
        await session.patch(url, headers=headers, json=data)

# -------------------- Database Logic --------------------
async def log_user(user_id, username, first_name):
    users = await pg_fetch_all("users")
    existing = next((u for u in users if str(u.get("user_id", u.get("data", {}).get("user_id"))) == str(user_id)), None)
    if not existing:
        await pg_create("users", {"user_id": user_id, "username": username or "", "first_name": first_name or "", "join_date": datetime.now().isoformat()})
        return
    d = existing if 'user_id' in existing else existing.get("data", {})
    upd = {}
    if (d.get("username") or "") != (username or ""): upd["username"] = username or ""
    if (d.get("first_name") or "") != (first_name or ""): upd["first_name"] = first_name or ""
    if upd: await pg_update("users", existing.get("id"), upd)

async def add_group(chat_id, chat_title):
    async with group_lock:
        groups = await pg_fetch_all("groups")
        existing = next((g for g in groups if str(g.get("chat_id", g.get("data", {}).get("chat_id"))) == str(chat_id)), None)
        if existing:
            await pg_update("groups", existing.get("id"), {"chat_id": chat_id, "chat_title": chat_title, "is_active": True})
        else:
            await pg_create("groups", {"chat_id": chat_id, "chat_title": chat_title, "is_active": True, "last_quiz_at": 0})
            logger.info(f"✅ Group {chat_title} ({chat_id}) successfully saved to database.")

async def remove_group(chat_id):
    groups = await pg_fetch_all("groups")
    existing = next((g for g in groups if str(g.get("chat_id", g.get("data", {}).get("chat_id"))) == str(chat_id)), None)
    if existing: await pg_update("groups", existing.get("id"), {"is_active": False})

async def get_active_groups():
    groups = await pg_fetch_all("groups")
    return [g if 'chat_id' in g else g.get("data") for g in groups if (g.get("is_active") or g.get("data", {}).get("is_active")) is True]

async def save_quiz(chat_id, question, correct, options, poll_id, extra=None):
    data = {"chat_id": chat_id, "question": question, "correct_answer": correct, "options": json.dumps(options), "poll_id": str(poll_id), "sent_at": int(time.time())}
    if extra: data.update(extra)
    return await pg_create("quiz_history", data)

async def already_answered(chat_id, quiz_id, user_id):
    answers = await pg_fetch_all("quiz_answers")
    return any(str(a.get("chat_id", a.get("data", {}).get("chat_id"))) == str(chat_id) and str(a.get("quiz_id", a.get("data", {}).get("quiz_id"))) == str(quiz_id) and str(a.get("user_id", a.get("data", {}).get("user_id"))) == str(user_id) for a in answers)

async def mark_answered(chat_id, quiz_id, user_id):
    await pg_create("quiz_answers", {"chat_id": chat_id, "quiz_id": quiz_id, "user_id": user_id})

async def update_score(user_id, chat_id, username, first_name, is_correct):
    scores = await pg_fetch_all("user_scores")
    existing = next((s for s in scores if str(s.get("user_id", s.get("data", {}).get("user_id"))) == str(user_id) and str(s.get("chat_id", s.get("data", {}).get("chat_id"))) == str(chat_id)), None)
    if existing:
        d = existing if 'user_id' in existing else existing.get("data", {})
        d["correct_answers"] = d.get("correct_answers", 0) + (1 if is_correct else 0)
        d["wrong_answers"] = d.get("wrong_answers", 0) + (0 if is_correct else 1)
        d["total_attempts"] = d.get("total_attempts", 0) + 1
        d["username"] = username or ""
        d["first_name"] = first_name or ""
        await pg_update("user_scores", existing.get("id"), d)
    else:
        await pg_create("user_scores", {"user_id": user_id, "chat_id": chat_id, "username": username or "", "first_name": first_name or "", "correct_answers": 1 if is_correct else 0, "wrong_answers": 0 if is_correct else 1, "total_attempts": 1})

async def get_global_stats(user_id):
    scores = await pg_fetch_all("user_scores")
    user_scores = [s if 'user_id' in s else s.get("data", {}) for s in scores if str(s.get("user_id", s.get("data", {}).get("user_id"))) == str(user_id)]
    return {"correct": sum(s.get("correct_answers", 0) for s in user_scores), "wrong": sum(s.get("wrong_answers", 0) for s in user_scores), "total": sum(s.get("total_attempts", 0) for s in user_scores)}

async def get_global_rank(user_id):
    scores = await pg_fetch_all("user_scores")
    user_totals = {}
    for s in scores:
        d = s if 'user_id' in s else s.get("data", {})
        uid = str(d.get("user_id"))
        if uid: user_totals[uid] = user_totals.get(uid, 0) + d.get("correct_answers", 0)
    user_correct = user_totals.get(str(user_id), 0)
    return sum(1 for total in user_totals.values() if total > user_correct) + 1

async def get_top_members(chat_id, limit=5):
    scores = await pg_fetch_all("user_scores")
    chat_scores = [s if 'chat_id' in s else s.get("data", {}) for s in scores if str(s.get("chat_id", s.get("data", {}).get("chat_id"))) == str(chat_id) and s.get("total_attempts", s.get("data", {}).get("total_attempts", 0)) > 0]
    chat_scores.sort(key=lambda x: (x.get("correct_answers", 0), x.get("correct_answers", 0) * 100.0 / max(x.get("total_attempts", 1), 1)), reverse=True)
    return [{"first_name": s.get("first_name"), "correct_answers": s.get("correct_answers", 0), "wrong_answers": s.get("wrong_answers", 0), "total_attempts": s.get("total_attempts", 0), "acc": round(s.get("correct_answers", 0) * 100.0 / max(s.get("total_attempts", 1), 1), 1)} for s in chat_scores[:limit]]

async def get_group_global_rank(chat_id):
    scores = await pg_fetch_all("user_scores")
    group_totals = {}
    for s in scores:
        d = s if 'chat_id' in s else s.get("data", {})
        cid = str(d.get("chat_id"))
        if cid: group_totals[cid] = group_totals.get(cid, 0) + d.get("correct_answers", 0)
    sorted_groups = sorted(group_totals.items(), key=lambda x: x[1], reverse=True)
    for i, (cid, _) in enumerate(sorted_groups, 1):
        if cid == str(chat_id): return i
    return None

async def build_rank_data():
    """Returns (user_totals, group_totals): total correct answers per user / per group."""
    scores = await pg_fetch_all("user_scores")
    user_totals, group_totals = {}, {}
    for s in scores:
        d = s if 'user_id' in s else s.get("data", {})
        uid, cid = str(d.get("user_id")), str(d.get("chat_id"))
        correct = d.get("correct_answers", 0)
        if uid and uid != "None": user_totals[uid] = user_totals.get(uid, 0) + correct
        if cid and cid != "None": group_totals[cid] = group_totals.get(cid, 0) + correct
    return user_totals, group_totals

# -------------------- AI Generation (FreeModel) --------------------
async def generate_quiz():
    categories = [
        "Brainstorming", "News", "GK", "Riddle", "Science", "Tech", "World News", "Telegram", "History", "Geography", "Sports",
        "Mind-blowing facts", "Relatable everyday situations", "Personal & personality (light and fun)", "Scientific curiosities",
        "Social life & society", "Story-style scenario (a tiny story, then a question about it)", "Movies",
        "Songs & music (artists, albums, trivia - never quote lyrics)", "Riddle with a twist",
    ]
    cat = random.choice(categories)
    seed = f"{int(time.time())}_{random.randint(1, 999999)}"
    prompt = f"Generate a very short multiple choice quiz about {cat}. Seed {seed}.\nFormat exactly:\nQUESTION: (max 15 words)\nOPTIONS: A) ... | B) ... | C) ... | D) ...\nANSWER: A, B, C or D\nMake it fun and concise."

    headers = {"Authorization": f"Bearer {FREEMODEL_API_KEY}", "Content-Type": "application/json"}
    payload = {"model": FREEMODEL_MODEL, "messages": [{"role": "user", "content": prompt}], "temperature": 0.7}

    for attempt in range(3):
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(FREEMODEL_URL, headers=headers, json=payload, timeout=30) as resp:
                    data = await resp.json()
                    if 'choices' not in data or not data['choices']: 
                        await asyncio.sleep(2)
                        continue
                    text = data['choices'][0]['message']['content']
                    q, opts, ans = "", [], ""
                    for line in text.split('\n'):
                        line = line.strip()
                        if line.startswith("QUESTION:"): q = line.replace("QUESTION:", "").strip()
                        elif line.startswith("OPTIONS:"): opts = [o.strip() for o in line.replace("OPTIONS:", "").strip().split("|")]
                        elif line.startswith("ANSWER:"):
                            ans = line.replace("ANSWER:", "").strip().upper()
                            if ans and ans[0] in 'ABCD': ans = ans[0]
                    if q and len(opts) == 4 and ans in 'ABCD':
                        return {'question': q, 'options': opts, 'correct_letter': ans, 'correct_index': ord(ans) - 65}
        except Exception as e: logger.error(f"FreeModel exception (attempt {attempt+1}): {e}")
        await asyncio.sleep(2)
    raise Exception("FreeModel API failed after 3 attempts")

# -------------------- Duplicate quiz guard (1 week, per group) --------------------
# Everything here is local: no quiz history is ever sent to the AI API.
def norm_q(q):
    return re.sub(r"[^a-z0-9]+", " ", (q or "").lower()).strip()

def add_to_library(quiz):
    """Keep the quiz so it can be re-used later for groups that have not received it within a week."""
    n = norm_q(quiz['question'])
    if n and n not in quiz_library:
        quiz_library[n] = {'question': quiz['question'], 'options': list(quiz['options']),
                           'correct_letter': quiz['correct_letter'], 'correct_index': quiz['correct_index']}

def register_quiz(chat_id, question, quiz=None):
    now = time.time()
    recent_quizzes[(str(chat_id), norm_q(question))] = (now, question)
    if quiz: add_to_library(quiz)
    if len(recent_quizzes) > 20000:
        for k in [k for k, (ts, _) in recent_quizzes.items() if now - ts > DUP_WINDOW]:
            recent_quizzes.pop(k, None)

def is_recent_duplicate(chat_id, question):
    n = norm_q(question)
    cutoff = time.time() - DUP_WINDOW
    for (cid, nq), (ts, _) in list(recent_quizzes.items()):
        if cid != str(chat_id) or ts < cutoff: continue
        if nq == n or difflib.SequenceMatcher(None, nq, n).ratio() >= 0.85: return True
    return False

def pick_from_history(chat_id):
    """Re-use an old quiz (from any group) that THIS group has not received within the last week. No API call."""
    cutoff = time.time() - DUP_WINDOW
    recent_norms = {nq for (cid, nq), (ts, _) in recent_quizzes.items() if cid == str(chat_id) and ts >= cutoff}
    candidates = [q for n, q in quiz_library.items() if n not in recent_norms]
    random.shuffle(candidates)
    for q in candidates[:30]:
        if not is_recent_duplicate(chat_id, q['question']): return dict(q)
    return None

async def load_recent_quizzes():
    quizzes = await pg_fetch_all("quiz_history")
    cutoff = time.time() - DUP_WINDOW
    for q in quizzes:
        d = q if 'chat_id' in q else q.get("data", {})
        question = d.get("question")
        if not question: continue
        n = norm_q(question)
        ts = d.get("sent_at") or 0
        if isinstance(ts, (int, float)) and ts >= cutoff:
            key = (str(d.get("chat_id")), n)
            if key not in recent_quizzes or recent_quizzes[key][0] < ts:
                recent_quizzes[key] = (ts, question)
        if d.get("queue_id"): continue   # admin queue quizzes are not re-used as normal quizzes
        try: options = json.loads(d.get("options") or "[]")
        except Exception: options = []
        ans = d.get("correct_answer")
        if len(options) == 4 and ans in ("A", "B", "C", "D") and n not in quiz_library:
            quiz_library[n] = {'question': question, 'options': options, 'correct_letter': ans, 'correct_index': ord(ans) - 65}

async def generate_unique_quiz(chat_id):
    try:
        quiz = await generate_quiz()   # one normal API call; no history is sent
    except Exception as e:
        logger.error(f"AI generation failed ({e}) - trying history instead")
        old = pick_from_history(chat_id)
        if old: return old
        raise
    if not is_recent_duplicate(chat_id, quiz['question']): return quiz
    logger.info(f"Generated quiz already sent to {chat_id} this week - using history instead")
    add_to_library(quiz)           # still useful for other groups
    old = pick_from_history(chat_id)
    if old: return old
    raise Exception("Duplicate quiz and no unused quiz in history for this group")

async def ai_chat(messages, temperature=0.7, max_tokens=200):
    """Generic FreeModel chat call used by the secretary. Returns text or None."""
    headers = {"Authorization": f"Bearer {FREEMODEL_API_KEY}", "Content-Type": "application/json"}
    payload = {"model": FREEMODEL_MODEL, "messages": messages, "temperature": temperature, "max_tokens": max_tokens}
    for attempt in range(2):
        try:
            async with aiohttp.ClientSession() as session:
                async with session.post(FREEMODEL_URL, headers=headers, json=payload, timeout=aiohttp.ClientTimeout(total=25)) as resp:
                    data = await resp.json()
            if data.get("choices"):
                return (data["choices"][0]["message"]["content"] or "").strip()
        except Exception as e:
            logger.error(f"Secretary AI error (attempt {attempt+1}): {e}")
        await asyncio.sleep(1)
    return None

# -------------------- Test Command --------------------
async def test_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = await update.message.reply_text("🧪 Testing FreeModel API...")
    headers = {"Authorization": f"Bearer {FREEMODEL_API_KEY}", "Content-Type": "application/json"}
    payload = {"model": FREEMODEL_MODEL, "messages": [{"role": "user", "content": "Reply with exactly: OK"}], "max_tokens": 10}
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(FREEMODEL_URL, headers=headers, json=payload, timeout=30) as resp:
                status = resp.status
                data = await resp.json()
        if status != 200 or 'choices' not in data:
            err = data.get('error', {}).get('message') or str(data)
            await msg.edit_text(f"❌ FreeModel FAILED\n\nStatus: {status}\nError: {err}")
            return
        await msg.edit_text(f"✅ FreeModel OK\n\nReply: {data['choices'][0]['message']['content'].strip()}")
    except Exception as e: await msg.edit_text(f"❌ FreeModel EXCEPTION\n\nError: {e}")

# -------------------- Helpers --------------------
async def delete_later(bot, chat_id, msg_id, delay=30):
    await asyncio.sleep(delay)
    try: await bot.delete_message(chat_id, msg_id)
    except: pass

async def delete_many_later(bot, chat_id, msg_ids, delay=30):
    await asyncio.sleep(delay)
    for mid in msg_ids:
        try: await bot.delete_message(chat_id, mid)
        except: pass

def stats_markup(bot_username):
    """One button under group replies: opens the bot privately (normal /start with Add-to-group + My Global Stats)."""
    return InlineKeyboardMarkup([[InlineKeyboardButton("📊 Click to see your global stats", url=f"https://t.me/{bot_username}?start=stats")]])

def cleanup_command(bot, update, reply_msg, delay=30):
    """In groups: delete the user's command message together with the bot's reply."""
    chat = update.effective_chat
    if not chat or chat.type == "private" or reply_msg is None: return
    ids = [reply_msg.message_id]
    if update.effective_message: ids.append(update.effective_message.message_id)
    spawn(_safe(delete_many_later(bot, chat.id, ids, delay)))

def format_rank(rank): return {1: "🥇", 2: "🥈", 3: "🥉"}.get(rank, f"#{rank}")

def rank_badge(rank):
    """#1 🥇 / #2 🥈 / #3 🥉, then just #4, #5 ..."""
    return f"#{rank} {format_rank(rank)}" if rank in (1, 2, 3) else f"#{rank}"

def is_admin(user_id):
    return bool(ADMIN_ID) and str(user_id).strip() == ADMIN_ID

def spawn(coro):
    t = asyncio.create_task(coro)
    bg_tasks.add(t)
    t.add_done_callback(bg_tasks.discard)

async def _safe(coro):
    try: await coro
    except Exception as e: logger.error(f"Background task error: {e}")

# -------------------- Quiz Sender --------------------
async def send_quiz(chat_id, title, bot):
    quiz = await generate_unique_quiz(chat_id)
    sent = await bot.send_poll(chat_id=chat_id, question=quiz['question'], options=quiz['options'], type=Poll.QUIZ, correct_option_id=quiz['correct_index'], is_anonymous=False, explanation=f"Correct: {quiz['correct_letter']} - {quiz['options'][quiz['correct_index']]}", open_period=1800)
    qid = await save_quiz(chat_id, quiz['question'], quiz['correct_letter'], quiz['options'], sent.poll.id, {"chat_title": title})
    register_quiz(chat_id, quiz['question'], quiz)
    active_polls[chat_id] = {'msg_id': sent.message_id, 'poll_id': str(sent.poll.id), 'quiz_id': qid, 'correct': quiz['correct_index'], 'fwd': False}

# -------------------- Queue Quiz (admin) --------------------
async def claim_queued_quiz(chat_id):
    """Returns the oldest pending queued quiz this group has not received yet, and marks it as sent to this group."""
    async with queue_lock:
        recs = await pg_fetch_all("queue_quizzes")
        items = []
        for r in recs:
            d = r if 'question' in r else r.get("data", {})
            if d.get("status") != "pending": continue
            try: sent_to = json.loads(d.get("sent_to") or "[]")
            except Exception: sent_to = []
            if str(chat_id) in [str(x) for x in sent_to]: continue
            items.append((d.get("created_at", 0), r.get("id"), d, sent_to))
        if not items: return None
        items.sort(key=lambda x: x[0])
        _, rid, d, sent_to = items[0]
        sent_to.append(str(chat_id))
        await pg_update("queue_quizzes", rid, {"sent_to": json.dumps(sent_to)})
        try: options = json.loads(d.get("options") or "[]")
        except Exception: options = []
        any_answer = d.get("any_answer") is True
        return {"rid": rid, "qid": d.get("qid"), "question": d.get("question"), "options": options, "any": any_answer,
                "correct_index": None if any_answer else int(d.get("correct_index", 0)), "forward": d.get("forward") is True}

async def unclaim_queued_quiz(rid, chat_id):
    async with queue_lock:
        recs = await pg_fetch_all("queue_quizzes")
        r = next((r for r in recs if r.get("id") == rid), None)
        if not r: return
        d = r if 'question' in r else r.get("data", {})
        try: sent_to = [str(x) for x in json.loads(d.get("sent_to") or "[]")]
        except Exception: sent_to = []
        if str(chat_id) in sent_to:
            sent_to.remove(str(chat_id))
            await pg_update("queue_quizzes", rid, {"sent_to": json.dumps(sent_to)})

async def send_queued_quiz(chat_id, title, bot, item):
    if item.get('any'):
        # No fixed right answer: a normal (non-quiz) poll, users simply pick whatever they like
        sent = await bot.send_poll(chat_id=chat_id, question=item['question'], options=item['options'], type=Poll.REGULAR, is_anonymous=False, allows_multiple_answers=False, open_period=1800)
        qid = await save_quiz(chat_id, item['question'], "", item['options'], sent.poll.id, {"chat_title": title, "queue_id": item['qid'], "forward": item['forward'], "any_answer": True})
        register_quiz(chat_id, item['question'])
        active_polls[chat_id] = {'msg_id': sent.message_id, 'poll_id': str(sent.poll.id), 'quiz_id': qid, 'correct': None, 'any': True,
                                 'fwd': item['forward'], 'question': item['question'], 'options': item['options'], 'title': title}
        return
    letter = chr(65 + item['correct_index'])
    sent = await bot.send_poll(chat_id=chat_id, question=item['question'], options=item['options'], type=Poll.QUIZ, correct_option_id=item['correct_index'], is_anonymous=False, explanation=f"Correct: {letter} - {item['options'][item['correct_index']]}"[:200], open_period=1800)
    qid = await save_quiz(chat_id, item['question'], letter, item['options'], sent.poll.id, {"chat_title": title, "queue_id": item['qid'], "forward": item['forward']})
    register_quiz(chat_id, item['question'])
    active_polls[chat_id] = {'msg_id': sent.message_id, 'poll_id': str(sent.poll.id), 'quiz_id': qid, 'correct': item['correct_index'],
                             'fwd': item['forward'], 'question': item['question'], 'options': item['options'], 'title': title}

async def forward_answer_to_admin(bot, chat_id, title, question, options, correct_idx, pa, is_correct):
    if not ADMIN_ID: return
    try:
        u = pa.user
        chosen = pa.option_ids[0] if pa.option_ids else None
        def opt(i):
            if options and i is not None and 0 <= i < len(options): return f"{chr(65 + i)}) {html.escape(str(options[i]))}"
            return "?"
        uname = f"@{html.escape(u.username)}" if u.username else "—"
        text = (
            "📨 <b>Queue Quiz Answer</b>\n\n"
            f"👥 Group: <b>{html.escape(title or 'Group')}</b> (<code>{chat_id}</code>)\n"
            f"❓ Question: {html.escape(question or '')}\n"
            f"✅ Right answer: {opt(correct_idx) if correct_idx is not None else 'none — any answer accepted'}\n\n"
            f"🙋 User: {html.escape(u.first_name or 'Unknown')} ({uname})\n"
            f"🆔 ID: <code>{u.id}</code>\n"
            f"🗳 Their answer: {opt(chosen)}" + ("" if correct_idx is None else f" — {'✅ Correct' if is_correct else '❌ Wrong'}")
        )
        await bot.send_message(int(ADMIN_ID), text, parse_mode="HTML")
    except Exception as e:
        logger.error(f"Forward to admin failed: {e}")

async def quiz_loop(chat_id, chat_title):
    next_quiz = None
    failures = 0
    while True:
        try:
            groups = await pg_fetch_all("groups")
            group = next((g for g in groups if str(g.get("chat_id", g.get("data", {}).get("chat_id"))) == str(chat_id)), None)
            last_quiz_at, group_record_id = (0, None) if not group else (group.get("last_quiz_at", group.get("data", {}).get("last_quiz_at", 0)), group.get("id"))
            stored_msg_id = None if not group else group.get("last_msg_id", group.get("data", {}).get("last_msg_id"))

            elapsed = int(time.time()) - last_quiz_at
            if elapsed < 1800 and last_quiz_at > 0:
                await asyncio.sleep(1800 - elapsed)

            # Remember the previous quiz message(s) - they are deleted only AFTER the new quiz was sent,
            # so the group is never left without a quiz if sending fails
            prev_ids = []
            if chat_id in active_polls and 'msg_id' in active_polls[chat_id]: prev_ids.append(active_polls[chat_id]['msg_id'])
            if stored_msg_id and stored_msg_id not in prev_ids: prev_ids.append(stored_msg_id)

            if next_quiz and is_recent_duplicate(chat_id, next_quiz['question']):
                next_quiz = pick_from_history(chat_id)   # local only; None -> a fresh quiz is generated below

            # 1) A queued admin quiz (if this group has not received it yet) goes first, once per group
            queued = await claim_queued_quiz(chat_id)
            if queued:
                try:
                    await send_queued_quiz(chat_id, chat_title, application.bot, queued)
                except Exception:
                    await unclaim_queued_quiz(queued['rid'], chat_id)
                    raise
            # 2) Otherwise the pre-generated quiz, if it is not a duplicate from the last 7 days
            elif next_quiz and not is_recent_duplicate(chat_id, next_quiz['question']):
                sent = await application.bot.send_poll(chat_id=chat_id, question=next_quiz['question'], options=next_quiz['options'], type=Poll.QUIZ, correct_option_id=next_quiz['correct_index'], is_anonymous=False, explanation=f"Correct: {next_quiz['correct_letter']} - {next_quiz['options'][next_quiz['correct_index']]}", open_period=1800)
                qid = await save_quiz(chat_id, next_quiz['question'], next_quiz['correct_letter'], next_quiz['options'], sent.poll.id, {"chat_title": chat_title})
                register_quiz(chat_id, next_quiz['question'], next_quiz)
                active_polls[chat_id] = {'msg_id': sent.message_id, 'poll_id': str(sent.poll.id), 'quiz_id': qid, 'correct': next_quiz['correct_index'], 'fwd': False}
                next_quiz = None
            # 3) Otherwise generate a fresh, non-duplicate one
            else:
                next_quiz = None
                await send_quiz(chat_id, chat_title, application.bot)

            # The new quiz is out -> now delete the old one(s)
            new_msg = active_polls.get(chat_id, {}).get('msg_id')
            for mid in prev_ids:
                if mid == new_msg: continue
                try: await application.bot.delete_message(chat_id, mid)
                except Exception as e: logger.info(f"Could not delete old quiz {mid} in {chat_id}: {e}")

            if group_record_id:
                upd = {"last_quiz_at": int(time.time())}
                if new_msg: upd["last_msg_id"] = new_msg
                await pg_update("groups", group_record_id, upd)
            failures = 0

        except ChatMigrated as e:
            await migrate_group(chat_id, e.new_chat_id, chat_title)
            group_tasks.pop(chat_id, None)
            return
        except Exception as e:
            logger.error(f"Error in quiz loop for {chat_id}: {e}")
            if is_gone_error(str(e)):            # bot was removed from this group: stop its timer
                await remove_group(chat_id)
                group_tasks.pop(chat_id, None)
                return
            failures += 1
            if failures <= 5:                    # try again in 2 minutes instead of leaving the group quiet for 30
                await asyncio.sleep(120)
                continue
            failures = 0

        await asyncio.sleep(1800)

        try: next_quiz = await generate_unique_quiz(chat_id)
        except Exception: next_quiz = None

def schedule_group(chat_id, chat_title):
    if chat_id in group_tasks and not group_tasks[chat_id].done(): return
    group_tasks[chat_id] = asyncio.create_task(quiz_loop(chat_id, chat_title))

def unschedule_group(chat_id):
    if chat_id in group_tasks:
        group_tasks[chat_id].cancel()
        del group_tasks[chat_id]

async def migrate_group(old_id, new_id, title):
    """A basic group became a supergroup: its chat ID changed. Move over to the new ID."""
    await remove_group(old_id)
    await add_group(new_id, title)
    schedule_group(new_id, title)
    logger.info(f"Group migrated {old_id} -> {new_id}")

def _bot_is_member(member):
    return member.status in ("creator", "administrator", "member") or (member.status == "restricted" and getattr(member, "is_member", False))

async def reactivate_inactive_groups():
    """Groups wrongly marked inactive (bot is still inside) are switched back on and their quiz timer restarted."""
    groups = await pg_fetch_all("groups")
    for g in groups:
        d = g if 'chat_id' in g else g.get("data", {})
        cid = d.get("chat_id")
        if d.get("is_active") is True or not cid or str(cid) in ("0", "None"): continue
        try:
            member = await application.bot.get_chat_member(int(cid), application.bot.id)
        except Exception:
            continue   # bot really is gone (or chat deleted) -> stays inactive
        if _bot_is_member(member):
            await pg_update("groups", g.get("id"), {"is_active": True})
            schedule_group(int(cid), d.get("chat_title") or "Group")
            logger.info(f"Re-activated group {cid}")

async def group_watchdog():
    """Every 10 min: repair wrongly-inactive groups and restart any quiz timer that stopped."""
    await asyncio.sleep(60)
    while True:
        try:
            await reactivate_inactive_groups()
            for g in await get_active_groups():
                if g and g.get('chat_id'):
                    t = group_tasks.get(g['chat_id'])
                    if not t or t.done():
                        schedule_group(g['chat_id'], g.get('chat_title') or "Group")
                        logger.info(f"Watchdog restarted quiz timer for {g['chat_id']}")
        except Exception as e:
            logger.error(f"Watchdog error: {e}")
        await asyncio.sleep(600)

# -------------------- Poll Answer --------------------
async def handle_poll_answer(update: Update, context: ContextTypes.DEFAULT_TYPE):
    pa = update.poll_answer
    if not pa.option_ids: return
    
    for cid, data in list(active_polls.items()):
        if str(data.get('poll_id')) == str(pa.poll_id):
            if await already_answered(cid, data['quiz_id'], pa.user.id): return
            await mark_answered(cid, data['quiz_id'], pa.user.id)
            if data.get('any'):   # no right answer: nothing to score, only forward if asked
                if data.get('fwd'):
                    await forward_answer_to_admin(context.bot, cid, data.get('title'), data.get('question'), data.get('options'), None, pa, None)
                return
            is_correct = (len(pa.option_ids) == 1 and pa.option_ids[0] == data['correct'])
            await update_score(pa.user.id, cid, pa.user.username or pa.user.first_name, pa.user.first_name, is_correct)
            if data.get('fwd'):
                await forward_answer_to_admin(context.bot, cid, data.get('title'), data.get('question'), data.get('options'), data['correct'], pa, is_correct)
            return
            
    quizzes = await pg_fetch_all("quiz_history")
    for q in quizzes:
        d = q if 'chat_id' in q else q.get("data", {})
        if str(d.get("poll_id")) == str(pa.poll_id):
            cid, qid = d.get("chat_id"), q.get("id")
            if await already_answered(cid, qid, pa.user.id): return
            await mark_answered(cid, qid, pa.user.id)
            if d.get("any_answer") is True:   # no right answer: nothing to score, only forward if asked
                if d.get("forward") is True:
                    try: opts = json.loads(d.get("options") or "[]")
                    except Exception: opts = []
                    await forward_answer_to_admin(context.bot, cid, d.get("chat_title"), d.get("question"), opts, None, pa, None)
                return
            correct_ans = d.get("correct_answer", "A")
            correct_idx = ord(correct_ans) - 65 if correct_ans in "ABCD" else 0
            is_correct = (len(pa.option_ids) == 1 and pa.option_ids[0] == correct_idx)
            await update_score(pa.user.id, cid, pa.user.username or pa.user.first_name, pa.user.first_name, is_correct)
            if d.get("forward") is True:
                try: opts = json.loads(d.get("options") or "[]")
                except Exception: opts = []
                await forward_answer_to_admin(context.bot, cid, d.get("chat_title"), d.get("question"), opts, correct_idx, pa, is_correct)
            return

# -------------------- ADMIN BROADCAST LOGIC --------------------
async def broadcast_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if str(update.effective_user.id).strip() != ADMIN_ID: return ConversationHandler.END
    context.user_data['broadcast_target'] = 'users'
    context.user_data.pop('broadcast_chat_ids', None)
    await update.message.reply_text("📢 **Broadcast to Users**\n\nPlease send or forward the message you want to broadcast.\n\n*(Tip: If you type a message, it sends exactly as is. If you forward a message, it will ask you about adding a signature).*", parse_mode="Markdown")
    return BROADCAST_MSG

BC_PROMPT = ("📢 Please send or forward the message you want to broadcast.\n\n"
             "(Tip: If you type a message, it sends exactly as is. If you forward a message, it will ask you about adding a signature.)")

async def broadcast_groups_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if str(update.effective_user.id).strip() != ADMIN_ID: return ConversationHandler.END
    context.user_data['broadcast_target'] = 'groups'
    context.user_data.pop('broadcast_chat_ids', None)
    kb = [[InlineKeyboardButton("🌐 All groups", callback_data="bcmode_all")],
          [InlineKeyboardButton("🎯 One group", callback_data="bcmode_one")],
          [InlineKeyboardButton("📋 Chosen groups", callback_data="bcmode_many")]]
    await update.message.reply_text("📢 Broadcast to Groups\n\nWho should receive it?", reply_markup=InlineKeyboardMarkup(kb))
    return BC_MODE

async def broadcast_mode_cb(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    if not is_admin(q.from_user.id): return ConversationHandler.END
    mode = q.data.split("_")[1]
    context.user_data['broadcast_mode'] = mode
    if mode == "all":
        context.user_data['broadcast_chat_ids'] = None
        await q.edit_message_text("🌐 All groups selected.\n\n" + BC_PROMPT)
        return BROADCAST_MSG
    if mode == "one":
        await q.edit_message_text("🎯 Send the group's ID, username or link — any of these work:\n-1001234567890\n@mygroup\nt.me/mygroup\nt.me/c/1234567890/10\ntg://chat?id=1234567890\n\n/cancel to abort")
    else:
        await q.edit_message_text("📋 Send ALL the groups — IDs, usernames or links (you can mix them), one per line or separated by spaces/commas.\n\n/cancel to abort")
    return BC_TARGETS

def normalize_group_token(token):
    """Understands: -100123…, 123… (id) · t.me/c/123/45 (message/id link) · @name, name, t.me/name, https://t.me/name,
    tg://resolve?domain=name (username) · t.me/+xxxx, t.me/joinchat/xxxx (invite link - can't be resolved by bots)."""
    tok = token.strip().strip("()[]<>.,;\"'")
    m = re.match(r"^(?:https?://)?(?:www\.)?(?:t|telegram)\.me/c/(\d+)", tok, re.I)
    if m: return ("id", int(f"-100{m.group(1)}"))
    if re.match(r"^(?:https?://)?(?:www\.)?(?:t|telegram)\.me/(?:\+|joinchat/)", tok, re.I): return ("invite", tok)
    m = re.match(r"^(?:https?://)?(?:www\.)?(?:t|telegram)\.me/(?:s/)?([A-Za-z][A-Za-z0-9_]{3,})", tok, re.I)
    if m: return ("username", "@" + m.group(1))
    m = re.match(r"^tg://(?:chat\?id|openmessage\?chat_id)=(-?\d+)", tok, re.I)
    if m: return ("id", int(m.group(1)))
    if re.match(r"^tg://join\?invite=", tok, re.I): return ("invite", tok)
    m = re.match(r"^tg://resolve\?domain=([A-Za-z][A-Za-z0-9_]{3,})", tok, re.I)
    if m: return ("username", "@" + m.group(1))
    if re.fullmatch(r"-?\d+", tok): return ("id", int(tok))
    m = re.fullmatch(r"@?([A-Za-z][A-Za-z0-9_]{3,})", tok)
    if m: return ("username", "@" + m.group(1))
    return None

async def resolve_group(token, bot, groups_db):
    """Turn an ID / username / link into (chat_id, title). Returns (None, None) if not found."""
    kind = normalize_group_token(token)
    if not kind or kind[0] == "invite": return None, None
    known, by_username = {}, {}
    for g in groups_db:
        d = g if 'chat_id' in g else g.get("data", {})
        known[str(d.get("chat_id"))] = d.get("chat_title") or "Untitled"
        if d.get("chat_username"): by_username[str(d["chat_username"]).lower()] = (d.get("chat_id"), d.get("chat_title") or "Untitled")
    if kind[0] == "id":
        n = kind[1]
        candidates = [n] if n < 0 else [-n, int(f"-100{n}"), n]
        for c in candidates:
            if str(c) in known: return c, known[str(c)]
        for c in candidates:
            try:
                chat = await bot.get_chat(c)
                if chat.type in ("group", "supergroup"): return chat.id, chat.title or "Group"
            except Exception:
                continue
        return None, None
    uname = kind[1]
    hit = by_username.get(uname.lstrip("@").lower())
    if hit: return hit
    try:
        chat = await bot.get_chat(uname)
        if chat.type in ("group", "supergroup"): return chat.id, chat.title or uname
    except Exception:
        pass
    return None, None

async def broadcast_receive_targets(update: Update, context: ContextTypes.DEFAULT_TYPE):
    tokens = list(dict.fromkeys(t for t in re.split(r"[\s,;]+", update.message.text or "") if t))
    mode = context.user_data.get('broadcast_mode')
    if not tokens:
        await update.message.reply_text("❌ Send at least one group ID, username or link (or /cancel).")
        return BC_TARGETS
    if mode == "one" and len(tokens) > 1:
        await update.message.reply_text("❌ You chose ONE group — please send just one ID, username or link (or /cancel).")
        return BC_TARGETS
    groups_db = await pg_fetch_all("groups")
    found, missing, invites = [], [], []
    for tok in tokens:
        kind = normalize_group_token(tok)
        if kind is None: missing.append(tok); continue
        if kind[0] == "invite": invites.append(tok); continue
        cid, title = await resolve_group(tok, context.bot, groups_db)
        if cid is None: missing.append(tok)
        elif cid not in [c for c, _ in found]: found.append((cid, title))
    notes = ""
    if missing: notes += "\n\n⚠️ Not found: " + ", ".join(missing)
    if invites: notes += "\n\nℹ️ Invite links (t.me/+…) can't be read by bots. Send the group ID, its username, or a message link like t.me/c/123456789/10 instead:\n" + "\n".join(invites)
    if not found:
        await update.message.reply_text("❌ I couldn't use any of those (is the bot inside the group?). Send them again or /cancel." + notes)
        return BC_TARGETS
    context.user_data['broadcast_chat_ids'] = [c for c, _ in found]
    text = f"✅ Selected {len(found)} group(s):\n" + "\n".join(f"• {t} ({c})" for c, t in found)
    await update.message.reply_text(text + notes + "\n\n" + BC_PROMPT)
    return BROADCAST_MSG

async def receive_broadcast_msg(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.message
    context.user_data['broadcast_msg'] = msg
    
    is_forwarded = getattr(msg, 'forward_origin', None) is not None or getattr(msg, 'forward_from', None) is not None or getattr(msg, 'forward_from_chat', None) is not None
    
    if is_forwarded:
        kb = [
            [InlineKeyboardButton("Send WITH Signature", callback_data="bcast_sig_yes")],
            [InlineKeyboardButton("Send WITHOUT Signature", callback_data="bcast_sig_no")]
        ]
        await msg.reply_text("You forwarded a message. Do you want to add the '📢 Admin Broadcast:' signature?", reply_markup=InlineKeyboardMarkup(kb))
        return ConversationHandler.END
    else:
        await execute_broadcast(msg, context, has_sig=False)
        return ConversationHandler.END

async def handle_broadcast_signature(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    msg = context.user_data.get('broadcast_msg')
    has_sig = (query.data == "bcast_sig_yes")
    await query.message.delete()
    await execute_broadcast(msg, context, has_sig=has_sig)
    return ConversationHandler.END

def is_gone_error(err):
    e = (err or "").lower()
    return any(k in e for k in ("kicked", "not a member", "chat not found", "group chat was deleted", "bot was blocked"))

async def send_broadcast_to(bot, target, msg, has_sig, title="Group"):
    """Copies the message to one chat. Handles flood limits and group->supergroup upgrades. Returns (ok, error)."""
    for attempt in range(3):
        try:
            if has_sig:
                await bot.send_message(chat_id=target, text="📢 <b>Admin Broadcast:</b>", parse_mode="HTML")
            await bot.copy_message(chat_id=target, from_chat_id=msg.chat_id, message_id=msg.message_id)
            return True, ""
        except RetryAfter as e:
            ra = e.retry_after
            ra = ra.total_seconds() if hasattr(ra, "total_seconds") else float(ra)
            await asyncio.sleep(ra + 1)
        except ChatMigrated as e:
            await migrate_group(target, e.new_chat_id, title)
            target = e.new_chat_id
        except Exception as e:
            return False, str(e)
    return False, "Rate limited, try again later"

async def execute_broadcast(msg, context, has_sig):
    target_type = context.user_data.get('broadcast_target', 'users')
    chosen = context.user_data.get('broadcast_chat_ids')
    msg_sent = await context.bot.send_message(chat_id=msg.chat_id, text="⏳ Broadcasting...")

    titles = {}
    if target_type == 'users':
        users = await pg_fetch_all("users")
        targets = [u.get("user_id", u.get("data", {}).get("user_id")) for u in users if u.get("user_id", u.get("data", {}).get("user_id")) != 0]
    else:
        for g in await pg_fetch_all("groups"):
            d = g if 'chat_id' in g else g.get("data", {})
            titles[str(d.get("chat_id"))] = d.get("chat_title") or "Untitled"
        if chosen:
            targets = list(chosen)                 # one / chosen groups
        else:
            await reactivate_inactive_groups()     # make sure groups wrongly marked inactive are included
            targets = [g.get("chat_id") for g in await get_active_groups() if g]
    targets = list(dict.fromkeys(t for t in targets if t))

    sent, failed = 0, []
    for target in targets:
        ok, err = await send_broadcast_to(context.bot, target, msg, has_sig, titles.get(str(target), "Group"))
        if ok:
            sent += 1
        else:
            failed.append((target, err))
            if target_type == 'groups' and is_gone_error(err):   # bot really was removed from that group
                await remove_group(target)
                unschedule_group(target)
        await asyncio.sleep(0.1)

    report = f"✅ Broadcast sent to {sent}/{len(targets)} {target_type}."
    if failed:
        report += f"\n\n❌ Failed ({len(failed)}):"
        for target, err in failed[:15]:
            name = titles.get(str(target)) if target_type == 'groups' else None
            report += f"\n• {name + ' ' if name else ''}({target}) — {err[:70]}"
        if len(failed) > 15: report += f"\n…and {len(failed) - 15} more"
    await msg_sent.edit_text(report)
    for k in ('broadcast_target', 'broadcast_msg', 'broadcast_chat_ids', 'broadcast_mode'):
        context.user_data.pop(k, None)

async def cancel_broadcast(update: Update, context: ContextTypes.DEFAULT_TYPE):
    for k in ('broadcast_target', 'broadcast_msg', 'broadcast_chat_ids', 'broadcast_mode'):
        context.user_data.pop(k, None)
    await update.message.reply_text("❌ Broadcast cancelled.")
    return ConversationHandler.END

async def cancel_conv(update: Update, context: ContextTypes.DEFAULT_TYPE):
    context.user_data.pop('pre_text', None)
    context.user_data.pop('qq', None)
    await update.message.reply_text("❌ Cancelled.")
    return ConversationHandler.END

# -------------------- ADMIN: /members and /groups (paginated) --------------------
def nav_markup(prefix, page, pages):
    btns = []
    if page > 0: btns.append(InlineKeyboardButton("⬅️ Previous", callback_data=f"{prefix}_{page-1}"))
    btns.append(InlineKeyboardButton(f"{page+1}/{pages}", callback_data="noop"))
    if page < pages - 1: btns.append(InlineKeyboardButton("Next ➡️", callback_data=f"{prefix}_{page+1}"))
    return InlineKeyboardMarkup([btns])

async def refresh_user_info(d):
    """Ask Telegram for the user's current name / username, save any change to the DB. Returns (first_name, username)."""
    name, uname = d.get('first_name') or "", d.get('username') or ""
    try:
        chat = await application.bot.get_chat(int(d.get('user_id')))
        new_name, new_uname = chat.first_name or name, chat.username or ""
        upd = {}
        if new_name != name: upd['first_name'] = new_name
        if new_uname != uname: upd['username'] = new_uname
        if upd and d.get('_rid'): await pg_update("users", d['_rid'], upd)
        name, uname = new_name, new_uname
    except Exception:
        pass   # user blocked the bot / not reachable: keep what we have
    return name, uname

async def refresh_group_info(d):
    """Ask Telegram for the group's current name / username, save any change to the DB. Returns (title, link)."""
    cid = d.get('chat_id')
    title, username = d.get('chat_title') or "Untitled", d.get('chat_username') or ""
    try:
        chat = await application.bot.get_chat(int(cid))
        new_title, new_username = chat.title or title, chat.username or ""
        upd = {}
        if new_title != d.get('chat_title'): upd['chat_title'] = new_title
        if new_username != username: upd['chat_username'] = new_username
        if upd and d.get('_rid'): await pg_update("groups", d['_rid'], upd)
        title, username = new_title, new_username
    except Exception:
        pass   # bot can't see the group right now: keep what we have
    if username: link = f"https://t.me/{username}"                       # public group
    elif str(cid).startswith("-100"): link = f"https://t.me/c/{str(cid)[4:]}/1"   # private group (opens for members)
    else: link = None
    return title, link

async def build_members_page(page):
    users = await pg_fetch_all("users")
    rows = []
    for u in users:
        d = dict(u if 'user_id' in u else u.get('data', {}))
        if str(d.get('user_id')) in ("0", "None"): continue
        d["_rid"] = u.get("id")
        rows.append(d)
    rows.sort(key=lambda d: d.get("join_date") or "", reverse=True)  # newest first
    total = len(rows)
    pages = max(1, math.ceil(total / PAGE_SIZE))
    page = max(0, min(page, pages - 1))
    user_totals, _ = await build_rank_data()

    text = f"👥 <b>Total Users: {total}</b>\n<i>Newest first</i>\n\n"
    start = page * PAGE_SIZE
    page_rows = rows[start:start + PAGE_SIZE]
    infos = await asyncio.gather(*[refresh_user_info(d) for d in page_rows])   # names/usernames refreshed here
    for i, (d, (fname, uname_raw)) in enumerate(zip(page_rows, infos), start + 1):
        uid = str(d.get('user_id'))
        name = html.escape(fname or "Unknown")
        uname = f" (@{html.escape(uname_raw)})" if uname_raw else ""
        if uid in user_totals:
            mine = user_totals[uid]
            rank = sum(1 for v in user_totals.values() if v > mine) + 1
            title = f"🏆 Global Rank: {format_rank(rank)} · ✅ {mine} correct"
        else:
            title = "🏆 Global Rank: — (no quizzes yet)"
        text += f"{i}. <b>{name}</b>{uname}\n    <code>{uid}</code>\n    {title}\n\n"
    return text, nav_markup("mem", page, pages)

async def build_groups_page(page):
    groups = await pg_fetch_all("groups")
    rows = []
    for g in groups:
        d = dict(g if 'chat_id' in g else g.get('data', {}))
        if str(d.get('chat_id')) in ("0", "None"): continue
        d["_rid"] = g.get("id")
        rows.append(d)
    _, group_totals = await build_rank_data()
    rows.sort(key=lambda d: (-group_totals.get(str(d.get('chat_id')), 0), (d.get('chat_title') or "").lower()))
    total = len(rows)
    active = sum(1 for d in rows if d.get('is_active') is True)
    pages = max(1, math.ceil(total / PAGE_SIZE))
    page = max(0, min(page, pages - 1))

    text = f"📋 <b>Total Groups: {total}</b> (🟢 {active} active)\n<i>Ranked by global score</i>\n\n"
    start = page * PAGE_SIZE
    page_rows = rows[start:start + PAGE_SIZE]
    infos = await asyncio.gather(*[refresh_group_info(d) for d in page_rows])   # names/usernames refreshed here
    for (rank, d), (gtitle, link) in zip(enumerate(page_rows, start + 1), infos):
        cid = str(d.get('chat_id'))
        title = html.escape(gtitle or "Untitled")
        if link: title = f'<a href="{link}">{title}</a>'   # tap the name to open the group
        status = "🟢 Active" if d.get('is_active') is True else "🔴 Inactive"
        text += f"{format_rank(rank)} <b>{title}</b>\n    <code>{cid}</code>\n    🌍 Global Rank: {format_rank(rank)} · ✅ {group_totals.get(cid, 0)} correct · {status}\n\n"
    return text, nav_markup("grp", page, pages)

async def members_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if str(update.effective_user.id).strip() != ADMIN_ID: return await update.message.reply_text("❌ You are not the admin.")
    users = await pg_fetch_all("users")
    if not users: return await update.message.reply_text("No users yet.")
    text, kb = await build_members_page(0)
    await update.message.reply_text(text, parse_mode="HTML", reply_markup=kb)

async def groups_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if str(update.effective_user.id).strip() != ADMIN_ID: return
    await reactivate_inactive_groups()
    groups = await pg_fetch_all("groups")
    if not groups: return await update.message.reply_text("No groups in database yet.")
    text, kb = await build_groups_page(0)
    await update.message.reply_text(text, parse_mode="HTML", reply_markup=kb)

async def members_page_cb(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not is_admin(q.from_user.id): return await q.answer("Admin only.", show_alert=True)
    await q.answer()
    text, kb = await build_members_page(int(q.data.split("_")[1]))
    try: await q.edit_message_text(text, parse_mode="HTML", reply_markup=kb)
    except BadRequest: pass

async def groups_page_cb(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not is_admin(q.from_user.id): return await q.answer("Admin only.", show_alert=True)
    await q.answer()
    text, kb = await build_groups_page(int(q.data.split("_")[1]))
    try: await q.edit_message_text(text, parse_mode="HTML", reply_markup=kb)
    except BadRequest: pass

async def noop_cb(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.callback_query.answer()

# -------------------- ADMIN: /queuequiz and /cancelqueue --------------------
def parse_options(text):
    parts = text.split("|") if ("|" in text and "\n" not in text.strip()) else text.splitlines()
    opts = [re.sub(r"^\s*(?:[A-Da-d]|[1-4])\s*[\)\.\:\-]\s*", "", p).strip() for p in parts]
    return [o for o in opts if o]

async def queue_quiz_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update.effective_user.id) or update.effective_chat.type != "private": return ConversationHandler.END
    context.user_data['qq'] = {}
    await update.message.reply_text("📝 <b>Queue Quiz</b>\n\n<b>Step 1</b> — Send the question (max 300 characters).\n\n/cancel to abort", parse_mode="HTML")
    return QQ_QUESTION

async def queue_quiz_question(update: Update, context: ContextTypes.DEFAULT_TYPE):
    text = (update.message.text or "").strip()
    if not text or len(text) > 300:
        await update.message.reply_text("❌ Send the question as text, up to 300 characters.")
        return QQ_QUESTION
    context.user_data['qq']['question'] = text
    await update.message.reply_text("<b>Step 2</b> — Send the 4 options, one per line:\n\n<code>Option one\nOption two\nOption three\nOption four</code>\n\n(each up to 100 characters)", parse_mode="HTML")
    return QQ_OPTIONS

async def queue_quiz_options(update: Update, context: ContextTypes.DEFAULT_TYPE):
    opts = parse_options(update.message.text or "")
    if len(opts) != 4 or any(len(o) > 100 for o in opts) or len({o.lower() for o in opts}) != 4:
        await update.message.reply_text("❌ I need exactly 4 different options (one per line, max 100 characters each). Send them again.")
        return QQ_OPTIONS
    context.user_data['qq']['options'] = opts
    kb = [[InlineKeyboardButton("✅ Fixed correct answer", callback_data="qqmode_fixed")],
          [InlineKeyboardButton("🗳 Any answer (no right answer)", callback_data="qqmode_any")]]
    await update.message.reply_text(
        "<b>Step 3</b> — Should this question have a fixed correct answer?\n\n"
        "✅ <b>Fixed</b> — you pick the right option, it works as a quiz.\n"
        "🗳 <b>Any answer</b> — users can pick any option, nothing is right or wrong (just their opinion).",
        parse_mode="HTML", reply_markup=InlineKeyboardMarkup(kb))
    return QQ_MODE

async def queue_quiz_mode(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    qq = context.user_data.get('qq')
    if not qq or 'options' not in qq:
        await q.edit_message_text("⚠️ Something went wrong. Run /queuequiz again.")
        return ConversationHandler.END
    forward_kb = [[InlineKeyboardButton("✅ Yes, forward answers to me", callback_data="qqfwd_1")],
                  [InlineKeyboardButton("❌ No", callback_data="qqfwd_0")]]
    if q.data == "qqmode_any":
        qq['correct'] = None
        await q.edit_message_text(
            "🗳 Any answer — no fixed right answer.\n\n"
            "<b>Step 4</b> — Forward every user's answer (question, answer, user name and ID) to you?\n<i>Only for this queued question.</i>",
            parse_mode="HTML", reply_markup=InlineKeyboardMarkup(forward_kb))
        return QQ_FORWARD
    kb = [[InlineKeyboardButton(f"{chr(65+i)}) {o[:30]}", callback_data=f"qqans_{i}")] for i, o in enumerate(qq['options'])]
    await q.edit_message_text("<b>Step 4</b> — Which one is the right answer?", parse_mode="HTML", reply_markup=InlineKeyboardMarkup(kb))
    return QQ_ANSWER

async def queue_quiz_answer(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    qq = context.user_data.get('qq')
    if not qq or 'options' not in qq:
        await q.edit_message_text("⚠️ Something went wrong. Run /queuequiz again.")
        return ConversationHandler.END
    qq['correct'] = int(q.data.split("_")[1])
    kb = [[InlineKeyboardButton("✅ Yes, forward answers to me", callback_data="qqfwd_1")],
          [InlineKeyboardButton("❌ No", callback_data="qqfwd_0")]]
    await q.edit_message_text(
        f"✅ Right answer: {chr(65 + qq['correct'])}) {qq['options'][qq['correct']]}\n\n"
        "<b>Step 5</b> — Forward every user's answer (question, answer, user name and ID) to you?\n<i>Only for this queued quiz.</i>",
        parse_mode="HTML", reply_markup=InlineKeyboardMarkup(kb))
    return QQ_FORWARD

async def queue_quiz_forward(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    qq = context.user_data.pop('qq', None)
    if not qq or 'correct' not in qq:
        await q.edit_message_text("⚠️ Something went wrong. Run /queuequiz again.")
        return ConversationHandler.END
    forward = q.data == "qqfwd_1"
    any_answer = qq['correct'] is None
    qid = uuid.uuid4().hex[:8]
    try:
        rid = await pg_create("queue_quizzes", {"qid": qid, "question": qq['question'], "options": json.dumps(qq['options']), "correct_index": -1 if any_answer else qq['correct'], "any_answer": any_answer,
                                                "forward": forward, "status": "pending", "sent_to": "[]", "created_at": int(time.time()), "admin_id": str(q.from_user.id)})
    except Exception as e:
        logger.error(f"Queue quiz save failed: {e}")
        rid = None
    if not rid:
        await q.edit_message_text("❌ Couldn't save the queued quiz to the database. Try again.")
        return ConversationHandler.END
    groups = await get_active_groups()
    await q.edit_message_text(
        f"✅ <b>Quiz queued!</b>\n\n❓ {html.escape(qq['question'])}\n"
        + ("🗳 Any answer (no fixed right answer)\n" if any_answer else f"✅ Answer: {chr(65 + qq['correct'])}) {html.escape(qq['options'][qq['correct']])}\n") +
        f"📨 Forward answers to you: {'Yes' if forward else 'No'}\n\n"
        f"It will be sent once to each of the {len(groups)} active groups at that group's next quiz time.\n"
        "Use /cancelqueue to cancel.", parse_mode="HTML")
    return ConversationHandler.END

async def build_cancel_view():
    recs = await pg_fetch_all("queue_quizzes")
    items = []
    for r in recs:
        d = r if 'question' in r else r.get("data", {})
        if d.get("status") == "pending": items.append(d)
    items.sort(key=lambda d: d.get("created_at", 0))
    if not items: return "ℹ️ No queued quizzes.", None
    total_groups = len(await get_active_groups())
    text = "🗂 <b>Queued Quizzes</b>\n"
    kb = []
    for n, d in enumerate(items, 1):
        try: sent = len(json.loads(d.get("sent_to") or "[]"))
        except Exception: sent = 0
        text += f"\n{n}. {html.escape((d.get('question') or '')[:80])}\n    📤 Sent to {sent}/{total_groups} groups"
        kb.append([InlineKeyboardButton(f"🗑 Cancel #{n}", callback_data=f"qqc_{d.get('qid')}")])
    kb.append([InlineKeyboardButton("🗑 Cancel ALL", callback_data="qqc_all")])
    return text, InlineKeyboardMarkup(kb)

async def cancel_queue_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update.effective_user.id): return
    text, kb = await build_cancel_view()
    await update.message.reply_text(text, parse_mode="HTML", reply_markup=kb)

async def cancel_queue_cb(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not is_admin(q.from_user.id): return await q.answer("Admin only.", show_alert=True)
    target = q.data.split("_", 1)[1]
    async with queue_lock:
        recs = await pg_fetch_all("queue_quizzes")
        cancelled = 0
        for r in recs:
            d = r if 'question' in r else r.get("data", {})
            if d.get("status") == "pending" and (target == "all" or d.get("qid") == target):
                await pg_update("queue_quizzes", r.get("id"), {"status": "cancelled"})
                cancelled += 1
    await q.answer(f"Cancelled {cancelled} ✅" if cancelled else "Nothing to cancel")
    text, kb = await build_cancel_view()
    try: await q.edit_message_text(text, parse_mode="HTML", reply_markup=kb)
    except BadRequest: pass

# -------------------- SECRETARY: access list --------------------
async def load_secretary_users():
    global sec_users_loaded
    if sec_users_loaded: return
    recs = await pg_fetch_all("secretary_users")
    sec_users.clear()
    for r in recs:
        d = r if 'user_id' in r else r.get("data", {})
        uid = str(d.get("user_id"))
        if uid and uid != "None":
            sec_users[uid] = {"id": r.get("id"), "active": d.get("is_active", True) is True}
    sec_users_loaded = True

async def is_secretary_allowed(user_id):
    if is_admin(user_id): return True
    await load_secretary_users()
    u = sec_users.get(str(user_id))
    return bool(u and u["active"])

async def add_secretary_user(uid):
    await load_secretary_users()
    uid = str(uid)
    existing = sec_users.get(uid)
    if existing:
        if existing["active"]: return False
        await pg_update("secretary_users", existing["id"], {"is_active": True})
        existing["active"] = True
        return True
    rid = await pg_create("secretary_users", {"user_id": int(uid), "is_active": True, "added_at": datetime.now().isoformat()})
    sec_users[uid] = {"id": rid, "active": True}
    return True

async def remove_secretary_user(uid):
    await load_secretary_users()
    existing = sec_users.get(str(uid))
    if not existing or not existing["active"]: return False
    if existing["id"]: await pg_update("secretary_users", existing["id"], {"is_active": False})
    existing["active"] = False
    return True

async def build_secretary_list():
    await load_secretary_users()
    users = await pg_fetch_all("users")
    names = {}
    for u in users:
        d = u if 'user_id' in u else u.get("data", {})
        label = d.get("first_name") or "Unknown"
        if d.get("username"): label += f" (@{d.get('username')})"
        names[str(d.get("user_id"))] = label
    active = [uid for uid, v in sec_users.items() if v["active"]]
    text = "🗂 <b>Secretary Members</b>\n\n👑 Admin (you) — full access\n"
    kb = []
    if not active:
        text += "\n<i>No members added yet. Use /allowsecretary.</i>"
    for n, uid in enumerate(active, 1):
        label = names.get(uid, "Unknown")
        text += f"\n{n}. {html.escape(label)} — <code>{uid}</code>"
        kb.append([InlineKeyboardButton(f"❌ Remove {label[:24]}", callback_data=f"secrem_{uid}")])
    return text, (InlineKeyboardMarkup(kb) if kb else None)

async def allow_secretary_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update.effective_user.id): return ConversationHandler.END
    await update.message.reply_text("🆔 Send the Telegram user ID of the person you want to give secretary access.\n\n/cancel to abort")
    return ALLOW_ID

async def allow_secretary_receive(update: Update, context: ContextTypes.DEFAULT_TYPE):
    txt = (update.message.text or "").strip()
    if not txt.isdigit():
        await update.message.reply_text("❌ That's not a valid numeric ID. Send it again or /cancel.")
        return ALLOW_ID
    uid = int(txt)
    added = await add_secretary_user(uid)
    if not added:
        await update.message.reply_text(f"ℹ️ <code>{uid}</code> already has secretary access.", parse_mode="HTML")
        return ConversationHandler.END
    note = ""
    try:
        await context.bot.send_message(uid, "✅ <b>You now have Secretary access!</b>\n\n" + CONNECT_LINE + "\n\n" + SECRETARY_HELP, parse_mode="HTML")
    except Exception:
        note = "\n⚠️ I couldn't message them — they need to /start the bot first."
    await update.message.reply_text(f"✅ <code>{uid}</code> added to the secretary list.{note}", parse_mode="HTML")
    return ConversationHandler.END

async def secretary_list_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_admin(update.effective_user.id): return
    text, kb = await build_secretary_list()
    await update.message.reply_text(text, parse_mode="HTML", reply_markup=kb)

async def secretary_remove_cb(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    if not is_admin(q.from_user.id): return await q.answer("Admin only.", show_alert=True)
    uid = q.data.split("_")[1]
    removed = await remove_secretary_user(uid)
    await q.answer("Removed ✅" if removed else "Already removed")
    if removed:
        try: await context.bot.send_message(int(uid), "ℹ️ Your secretary access was removed by the admin.")
        except Exception: pass
    text, kb = await build_secretary_list()
    try: await q.edit_message_text(text, parse_mode="HTML", reply_markup=kb)
    except BadRequest: pass

# -------------------- SECRETARY: per-user profile (style + pre-answer) --------------------
async def get_profile(uid):
    uid = int(uid)
    if uid in sec_profiles: return sec_profiles[uid]
    async with sec_lock:
        if uid in sec_profiles: return sec_profiles[uid]
        recs = await pg_fetch_all("secretary_profiles")
        rec = next((r for r in recs if str((r if 'user_id' in r else r.get("data", {})).get("user_id")) == str(uid)), None)
        if rec:
            d = rec if 'user_id' in rec else rec.get("data", {})
            def _load(v):
                try: return json.loads(v) if isinstance(v, str) and v else (v if isinstance(v, list) else [])
                except Exception: return []
            p = {"record_id": rec.get("id"), "samples": _load(d.get("samples")), "preanswer_text": d.get("preanswer_text") or "",
                 "preanswer_mode": d.get("preanswer_mode") or "continue", "pre_sent": set(_load(d.get("pre_sent"))), "unsaved": 0}
        else:
            rid = await pg_create("secretary_profiles", {"user_id": uid, "samples": "[]", "preanswer_text": "", "preanswer_mode": "continue", "pre_sent": "[]"})
            p = {"record_id": rid, "samples": [], "preanswer_text": "", "preanswer_mode": "continue", "pre_sent": set(), "unsaved": 0}
        sec_profiles[uid] = p
        return p

async def save_profile(p):
    p["unsaved"] = 0
    if not p.get("record_id"): return
    await pg_update("secretary_profiles", p["record_id"], {
        "samples": json.dumps(p["samples"][-MAX_SAMPLES:]),
        "preanswer_text": p["preanswer_text"],
        "preanswer_mode": p["preanswer_mode"],
        "pre_sent": json.dumps(list(p["pre_sent"])[-3000:]),
    })

# -------------------- SECRETARY: commands --------------------
async def secretary_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type != "private": return
    if not await is_secretary_allowed(update.effective_user.id):
        return await update.message.reply_text("❌ You don't have secretary access. Ask the admin.")
    p = await get_profile(update.effective_user.id)
    if p["preanswer_text"]:
        mode = "send once, then stop" if p["preanswer_mode"] == "stop" else "send once, then keep replying"
        pre = f"✅ Active ({mode})"
    else:
        pre = "➖ Not set"
    await update.message.reply_text(
        "🗂 <b>Your Secretary</b>\n\n" + CONNECT_LINE + "\n\n" + (
        "I learn your writing style from the messages you send in connected chats.\n\n"
        f"📝 Pre-answer: {pre}\n"
        f"🧠 Learned messages: {len(p['samples'])}\n\n") + SECRETARY_HELP, parse_mode="HTML")

async def preanswer_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type != "private": return ConversationHandler.END
    if not await is_secretary_allowed(update.effective_user.id):
        await update.message.reply_text("❌ You don't have secretary access. Ask the admin.")
        return ConversationHandler.END
    await update.message.reply_text("✍️ Send (or forward) the text you want people to receive as your pre-answer.\n\n/cancel to abort")
    return PRE_TEXT

async def preanswer_receive_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    text = update.message.text or update.message.caption
    if not text:
        await update.message.reply_text("❌ I can only use text. Send the text again or /cancel.")
        return PRE_TEXT
    context.user_data['pre_text'] = text
    kb = [
        [InlineKeyboardButton("1️⃣ Send once, then stop", callback_data="premode_stop")],
        [InlineKeyboardButton("2️⃣ Send once, then keep replying", callback_data="premode_continue")],
    ]
    await update.message.reply_text(
        "Got it ✅\n\nFor each person, what should happen after they get this text?\n\n"
        "1️⃣ <b>Send once, then stop</b> — they get this text one time and I stay silent after that.\n"
        "2️⃣ <b>Send once, then keep replying</b> — they get this text first, then I answer their next messages as your normal secretary.",
        parse_mode="HTML", reply_markup=InlineKeyboardMarkup(kb))
    return PRE_MODE

async def preanswer_mode_cb(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer()
    text = context.user_data.pop('pre_text', None)
    if not text:
        await q.edit_message_text("⚠️ Something went wrong. Please run /preanswer again.")
        return ConversationHandler.END
    p = await get_profile(q.from_user.id)
    p["preanswer_text"] = text
    p["preanswer_mode"] = "stop" if q.data == "premode_stop" else "continue"
    p["pre_sent"] = set()   # new text goes to everyone again
    await save_profile(p)
    mode = "send once, then stop" if p["preanswer_mode"] == "stop" else "send once, then keep replying"
    await q.edit_message_text(f"✅ Pre-answer saved ({mode}).\n\nUse /stoppreanswer to remove it.")
    return ConversationHandler.END

async def stop_preanswer_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type != "private": return
    if not await is_secretary_allowed(update.effective_user.id):
        return await update.message.reply_text("❌ You don't have secretary access. Ask the admin.")
    p = await get_profile(update.effective_user.id)
    if not p["preanswer_text"]:
        return await update.message.reply_text("ℹ️ You don't have a pre-answer set.")
    p["preanswer_text"] = ""
    p["pre_sent"] = set()
    await save_profile(p)
    await update.message.reply_text("🗑 Pre-answer deleted. Back to normal secretary mode.")

# -------------------- SECRETARY: business connection + messages --------------------
async def get_connection_info(bot, conn_id):
    info = business_conns.get(conn_id)
    if info: return info
    try:
        bc = await bot.get_business_connection(conn_id)
    except Exception as e:
        logger.error(f"get_business_connection failed: {e}")
        return None
    info = {"owner": bc.user.id, "name": bc.user.first_name or "", "can_reply": getattr(bc, "can_reply", True) is not False, "enabled": bool(bc.is_enabled)}
    business_conns[conn_id] = info
    return info

async def handle_business_connection(update: Update, context: ContextTypes.DEFAULT_TYPE):
    bc = update.business_connection
    was_known = bc.id in business_conns
    business_conns[bc.id] = {"owner": bc.user.id, "name": bc.user.first_name or "", "can_reply": getattr(bc, "can_reply", True) is not False, "enabled": bool(bc.is_enabled)}
    chat = getattr(bc, "user_chat_id", None) or bc.user.id
    allowed = await is_secretary_allowed(bc.user.id)
    try:
        if not bc.is_enabled:
            business_conns.pop(bc.id, None)
            if was_known: await context.bot.send_message(chat, "🔌 Secretary disconnected.")
        elif not allowed:
            await context.bot.send_message(chat, "⛔ You're not on the secretary list yet. Ask the admin to give you access, then reconnect.")
        elif not was_known:
            await context.bot.send_message(chat, "✅ Secretary connected! I'll reply in your chats and learn your style from your own messages.\n\n" + SECRETARY_HELP, parse_mode="HTML")
    except Exception as e:
        logger.error(f"Business connection notice failed: {e}")

def _history(owner, chat_id):
    key = (owner, chat_id)
    if key not in chat_history: chat_history[key] = deque(maxlen=12)
    return chat_history[key]

async def learn_from_owner(owner, chat_id, text):
    last_owner_msg[(owner, chat_id)] = time.time()
    if not text: return
    _history(owner, chat_id).append(("me", text[:300]))
    if text.startswith("/") or len(text) > 300: return
    p = await get_profile(owner)
    p["samples"].append(text)
    p["samples"] = p["samples"][-MAX_SAMPLES:]
    p["unsaved"] += 1
    if p["unsaved"] >= 5: await save_profile(p)

async def ai_secretary_reply(owner_name, samples, history):
    name = owner_name or "the owner"
    system = (
        f"You are the personal secretary of {name}, replying inside {name}'s private Telegram chats on their behalf. "
        f"Write the way {name} writes: same language as the other person, same tone, length, slang and emoji habits as the samples. "
        "Keep replies short (1-3 sentences). Never invent facts, make promises, agree to payments, meetings or deals, or share private details; "
        f"if something needs a decision, say {name} will get back soon. "
        f"If someone sincerely asks whether they are talking to a bot or AI, say you are {name}'s assistant. "
        "Output only the reply text, nothing else."
    )
    sample_block = "\n".join(f"- {s}" for s in samples[-25:]) or "(no samples yet — use a neutral, friendly, short tone)"
    convo = "\n".join(f"{name if r == 'me' else 'Them'}: {t}" for r, t in history)
    user = f"How {name} usually writes:\n{sample_block}\n\nConversation so far:\n{convo}\n\nWrite {name}'s next reply."
    reply = await ai_chat([{"role": "system", "content": system}, {"role": "user", "content": user}], 0.7, 200)
    if not reply: return None
    if reply.lower().startswith(f"{name.lower()}:"): reply = reply[len(name) + 1:].strip()
    return reply.strip('"') or None

async def handle_business_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.business_message
    conn_id = msg.business_connection_id
    info = await get_connection_info(context.bot, conn_id)
    if not info or not info["enabled"]: return
    owner = info["owner"]
    if not await is_secretary_allowed(owner): return

    chat_id = msg.chat_id
    text = msg.text or msg.caption or ""
    sender = msg.from_user

    # --- Message written by YOU in a connected chat: learn from it ---
    if sender and sender.id == owner:
        if (chat_id, msg.message_id) in bot_sent: return
        await learn_from_owner(owner, chat_id, text)
        return

    if sender is None or sender.is_bot: return

    lock = chat_locks.setdefault((owner, chat_id), asyncio.Lock())
    async with lock:
        _history(owner, chat_id).append(("them", text[:300] if text else "[media]"))

        # You are chatting yourself right now: stay quiet
        if time.time() - last_owner_msg.get((owner, chat_id), 0) < OWNER_ACTIVE_SECS: return
        if not info["can_reply"]: return

        p = await get_profile(owner)
        reply = None

        if p["preanswer_text"]:
            if chat_id not in p["pre_sent"]:
                reply = p["preanswer_text"]
                p["pre_sent"].add(chat_id)
                await save_profile(p)
            elif p["preanswer_mode"] == "stop":
                return   # already sent once, stay silent

        if reply is None:
            if not text: return
            reply = await ai_secretary_reply(info["name"], p["samples"], list(_history(owner, chat_id)))
            if not reply: return

        try:
            await context.bot.send_chat_action(chat_id=chat_id, action="typing", business_connection_id=conn_id)
        except Exception: pass
        await asyncio.sleep(min(len(reply) * 0.03, 4))
        sent = await context.bot.send_message(chat_id=chat_id, text=reply, business_connection_id=conn_id)
        if len(bot_sent) > 5000: bot_sent.clear()
        bot_sent.add((chat_id, sent.message_id))
        _history(owner, chat_id).append(("me", reply))

async def business_updates(update: Update, context: ContextTypes.DEFAULT_TYPE):
    # Runs in the background so the webhook can answer Telegram immediately.
    if update.business_connection:
        spawn(_safe(handle_business_connection(update, context)))
    elif update.business_message:
        spawn(_safe(handle_business_message(update, context)))

# -------------------- General Commands --------------------
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type == "private":
        await log_user(update.effective_user.id, update.effective_user.username, update.effective_user.first_name)
        
        if str(update.effective_user.id).strip() == ADMIN_ID:
            admin_text = (
                "👑 <b>Admin Panel</b>\n\n"
                "<b>Available Commands:</b>\n"
                "/start - Show this panel\n"
                "/mystats - Your Global Stats\n"
                "/members - List all users\n"
                "/groups - List all groups\n"
                "/broadcast - Message all users\n"
                "/broadcast_groups - Message groups (all / one / chosen)\n"
                "/queuequiz - Queue your own quiz for every group\n"
                "/cancelqueue - Cancel queued quizzes\n"
                "/allowsecretary - Give someone secretary access\n"
                "/secretarylist - View / remove secretary members\n"
                "/secretary - Your secretary status\n"
                "/preanswer - Set an automatic first reply\n"
                "/stoppreanswer - Remove the pre-answer\n"
                "/test - Test FreeModel API\n"
            )
            await update.message.reply_text(admin_text, parse_mode="HTML")
        else:
            if not ADMIN_ID:
                await update.message.reply_text(f"⚠️ Admin ID is not set in Render.\nYour ID is: `{update.effective_user.id}`", parse_mode="Markdown")
                
            kb = [[InlineKeyboardButton("Add me to a group", url=f"https://t.me/{context.bot.username}?startgroup=true")], [InlineKeyboardButton("My Global Stats", callback_data="my_stats")]]
            welcome = "Hey! I'm Albert. I send short quizzes in groups.\n\nClick below to add me or check your stats."
            # Secretary members: their commands go in the same message, right under that line
            if await is_secretary_allowed(update.effective_user.id):
                welcome += "\n\n✅ You have Secretary access.\n" + CONNECT_LINE + "\n\n" + SECRETARY_HELP
            await update.message.reply_text(welcome, parse_mode="HTML", reply_markup=InlineKeyboardMarkup(kb))
    else:
        # --- FIX: FORCE SAVE GROUP WHEN /start IS USED IN GROUP ---
        cid, title = update.effective_chat.id, update.effective_chat.title or "Group"
        await add_group(cid, title)
        
        msg = await update.message.reply_text("Hey! I'll send short quizzes every 30 minutes.\nUse /stats and /leaderboard.", reply_markup=stats_markup(context.bot.username))
        cleanup_command(context.bot, update, msg, 30)
        schedule_group(cid, title)

async def get_group_user_stats(user_id, chat_id):
    """Stats of one user inside ONE group only (None if no answers there yet)."""
    scores = await pg_fetch_all("user_scores")
    rows = []
    for sc in scores:
        d = sc if 'user_id' in sc else sc.get("data", {})
        if str(d.get("chat_id")) == str(chat_id): rows.append(d)
    mine = next((d for d in rows if str(d.get("user_id")) == str(user_id)), None)
    if not mine or mine.get("total_attempts", 0) <= 0: return None
    correct = mine.get("correct_answers", 0)
    return {"correct": correct, "wrong": mine.get("wrong_answers", 0), "total": mine.get("total_attempts", 0),
            "rank": 1 + sum(1 for d in rows if d.get("correct_answers", 0) > correct)}

async def mystats_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    in_group = update.effective_chat.type != "private"
    if in_group:
        # In a group: only this group's data
        title = update.effective_chat.title or "this group"
        st = await get_group_user_stats(user.id, update.effective_chat.id)
        if st:
            acc = round(st['correct'] * 100.0 / st['total'], 1)
            text = f"🎯 Your Stats in {title}\n\n👤 Name: {user.first_name}\n✅ Correct: {st['correct']}\n❌ Wrong: {st['wrong']}\n🎮 Attempts: {st['total']}\n📊 Accuracy: {acc}%\n🏆 Group Rank: {format_rank(st['rank'])}"
        else:
            text = f"🎯 Your Stats in {title}\n\n👤 Name: {user.first_name}\nNo quizzes answered in this group yet. Answer a quiz! 🚀"
    else:
        # In private chat: global stats, all groups together
        stats = await get_global_stats(user.id)
        if stats and int(stats['total']) > 0:
            acc = round(stats['correct'] * 100.0 / stats['total'], 1)
            rank = await get_global_rank(user.id)
            text = f"🎯 Your Global Stats\n\n👤 Name: {user.first_name}\n✅ Correct: {stats['correct']}\n❌ Wrong: {stats['wrong']}\n🎮 Attempts: {stats['total']}\n📊 Accuracy: {acc}%\n🏆 Global Rank: {format_rank(rank)}"
        else:
            text = f"🎯 Your Global Stats\n\n👤 Name: {user.first_name}\nNo quizzes answered yet. Join a group and answer a quiz! 🚀"
    msg = await update.message.reply_text(text, reply_markup=stats_markup(context.bot.username) if in_group else None)
    cleanup_command(context.bot, update, msg, 30)

async def stats_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type == "private": return await update.message.reply_text("Use /stats inside a group where I am added.")
    cid = update.effective_chat.id
    scores, quizzes = await pg_fetch_all("user_scores"), await pg_fetch_all("quiz_history")
    participants = len(set(str(s.get("user_id", s.get("data", {}).get("user_id"))) for s in scores if str(s.get("chat_id", s.get("data", {}).get("chat_id"))) == str(cid)))
    q_count = len([q for q in quizzes if str(q.get("chat_id", q.get("data", {}).get("chat_id"))) == str(cid)])
    answers = sum(s.get("total_attempts", s.get("data", {}).get("total_attempts", 0)) for s in scores if str(s.get("chat_id", s.get("data", {}).get("chat_id"))) == str(cid))
    msg = await update.effective_message.reply_text(f"{update.effective_chat.title or 'This group'} Stats\nParticipants: {participants}\nQuizzes sent: {q_count}\nTotal answers: {answers}", reply_markup=stats_markup(context.bot.username))
    cleanup_command(context.bot, update, msg, 30)

async def leaderboard_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type == "private": return await update.message.reply_text("Use /leaderboard inside a group where I am added.")
    cid = update.effective_chat.id
    group_rank = await get_group_global_rank(cid)
    lines = [f"Leaderboard - {update.effective_chat.title or 'This group'}"]
    if group_rank: lines.append(f"Group global rank: {rank_badge(group_rank)}")
    lines.append("")
    members = await get_top_members(cid, 5)
    if members:
        lines.append("Top Members")
        for i, m in enumerate(members, 1): lines.append(f"{format_rank(i)} {m['first_name'] or 'Anonymous'}")
    else: lines.append("No answers yet. Answer a quiz to appear here!")
    msg = await update.effective_message.reply_text("\n".join(lines), reply_markup=stats_markup(context.bot.username))
    cleanup_command(context.bot, update, msg, 60)

async def my_stats_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    user, stats = query.from_user, await get_global_stats(query.from_user.id)
    if stats and int(stats['total']) > 0:
        acc, rank = round(stats['correct'] * 100.0 / stats['total'], 1), await get_global_rank(query.from_user.id)
        text = f"🎯 Your Global Stats\n\n👤 Name: {user.first_name}\n✅ Correct: {stats['correct']}\n❌ Wrong: {stats['wrong']}\n🎮 Attempts: {stats['total']}\n📊 Accuracy: {acc}%\n🏆 Global Rank: {format_rank(rank)}"
    else: text = f"🎯 Your Global Stats\n\n👤 Name: {user.first_name}\nNo quizzes answered yet. Join a group and answer a quiz! 🚀"
    await context.bot.send_message(chat_id=user.id, text=text)

async def group_add(update: Update, context: ContextTypes.DEFAULT_TYPE):
    for member in update.message.new_chat_members:
        if member.id == context.bot.id:
            cid, title = update.effective_chat.id, update.effective_chat.title or "Group"
            await add_group(cid, title)
            msg = await update.message.reply_text("I'm Albert! I'll send short quizzes every 30 minutes.\nUse /stats and /leaderboard.", reply_markup=stats_markup(context.bot.username))
            spawn(_safe(delete_later(context.bot, cid, msg.message_id, 30)))
            schedule_group(cid, title)
            break

async def group_leave(update: Update, context: ContextTypes.DEFAULT_TYPE):
    left = update.message.left_chat_member
    if not left or left.id != context.bot.id: return   # someone else left - the group stays active
    cid = update.effective_chat.id
    await remove_group(cid)
    active_polls.pop(cid, None)
    unschedule_group(cid)

async def my_chat_member_update(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Most reliable signal that the bot was added to / removed from a group."""
    cm = update.my_chat_member
    chat = cm.chat
    if chat.type not in ("group", "supergroup"): return
    status = cm.new_chat_member.status
    if status in ("member", "administrator") or (status == "restricted" and getattr(cm.new_chat_member, "is_member", False)):
        title = chat.title or "Group"
        await add_group(chat.id, title)
        schedule_group(chat.id, title)
    elif status in ("left", "kicked"):
        await remove_group(chat.id)
        active_polls.pop(chat.id, None)
        unschedule_group(chat.id)

async def group_migrate(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.message
    if not msg or not msg.migrate_to_chat_id: return
    old_id, new_id = msg.chat.id, msg.migrate_to_chat_id
    unschedule_group(old_id)
    active_polls.pop(old_id, None)
    await migrate_group(old_id, new_id, msg.chat.title or "Group")

async def group_title_changed(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.message
    if not msg or not msg.new_chat_title: return
    groups = await pg_fetch_all("groups")
    existing = next((g for g in groups if str(g.get("chat_id", g.get("data", {}).get("chat_id"))) == str(msg.chat.id)), None)
    if existing: await pg_update("groups", existing.get("id"), {"chat_title": msg.new_chat_title})

# -------------------- Flask Webhook --------------------
@app.route("/webhook", methods=["POST"])
def webhook():
    data = request.get_json(force=True)
    update = Update.de_json(data, application.bot)
    asyncio.run_coroutine_threadsafe(application.process_update(update), main_loop).result(timeout=30)
    return jsonify({"ok": True})

@app.route("/")
def index(): return "Bot running"

# -------------------- Main --------------------
async def main():
    global application, main_loop, sec_lock, queue_lock, group_lock
    main_loop = asyncio.get_running_loop()
    sec_lock = asyncio.Lock()
    queue_lock = asyncio.Lock()
    group_lock = asyncio.Lock()
    
    application = Application.builder().token(BOT_TOKEN).build()
    
    conv_handler = ConversationHandler(
        entry_points=[
            CommandHandler("broadcast", broadcast_start),
            CommandHandler("broadcast_groups", broadcast_groups_start)
        ],
        states={
            BC_MODE: [CallbackQueryHandler(broadcast_mode_cb, pattern=r"^bcmode_(all|one|many)$")],
            BC_TARGETS: [MessageHandler(filters.TEXT & ~filters.COMMAND, broadcast_receive_targets)],
            BROADCAST_MSG: [MessageHandler(filters.ALL & ~filters.COMMAND, receive_broadcast_msg)]
        },
        fallbacks=[CommandHandler("cancel", cancel_broadcast)]
    )

    allow_conv = ConversationHandler(
        entry_points=[CommandHandler("allowsecretary", allow_secretary_start)],
        states={ALLOW_ID: [MessageHandler(filters.TEXT & ~filters.COMMAND, allow_secretary_receive)]},
        fallbacks=[CommandHandler("cancel", cancel_conv)],
        allow_reentry=True
    )

    preanswer_conv = ConversationHandler(
        entry_points=[CommandHandler("preanswer", preanswer_start)],
        states={
            PRE_TEXT: [MessageHandler(filters.ChatType.PRIVATE & ~filters.COMMAND, preanswer_receive_text)],
            PRE_MODE: [CallbackQueryHandler(preanswer_mode_cb, pattern="^premode_")],
        },
        fallbacks=[CommandHandler("cancel", cancel_conv)],
        allow_reentry=True
    )

    queue_conv = ConversationHandler(
        entry_points=[CommandHandler(["queuequiz", "quequequiz"], queue_quiz_start)],
        states={
            QQ_QUESTION: [MessageHandler(filters.TEXT & ~filters.COMMAND, queue_quiz_question)],
            QQ_OPTIONS: [MessageHandler(filters.TEXT & ~filters.COMMAND, queue_quiz_options)],
            QQ_MODE: [CallbackQueryHandler(queue_quiz_mode, pattern=r"^qqmode_(fixed|any)$")],
            QQ_ANSWER: [CallbackQueryHandler(queue_quiz_answer, pattern=r"^qqans_[0-3]$")],
            QQ_FORWARD: [CallbackQueryHandler(queue_quiz_forward, pattern=r"^qqfwd_[01]$")],
        },
        fallbacks=[CommandHandler("cancel", cancel_conv)],
        allow_reentry=True
    )

    application.add_handler(conv_handler)
    application.add_handler(queue_conv)
    application.add_handler(allow_conv)
    application.add_handler(preanswer_conv)
    application.add_handler(CallbackQueryHandler(handle_broadcast_signature, pattern="^bcast_sig_"))
    
    application.add_handler(CommandHandler("start", start))
    application.add_handler(CommandHandler("mystats", mystats_cmd))
    application.add_handler(CommandHandler("test", test_cmd))
    application.add_handler(CommandHandler("groups", groups_cmd))
    application.add_handler(CommandHandler("stats", stats_cmd))
    application.add_handler(CommandHandler("leaderboard", leaderboard_cmd))
    application.add_handler(CommandHandler("members", members_cmd))
    application.add_handler(CommandHandler(["cancelqueue", "cancelqueque"], cancel_queue_cmd))
    application.add_handler(CallbackQueryHandler(cancel_queue_cb, pattern=r"^qqc_(all|[0-9a-f]{8})$"))
    application.add_handler(CommandHandler("secretarylist", secretary_list_cmd))
    application.add_handler(CommandHandler("secretary", secretary_cmd))
    application.add_handler(CommandHandler("stoppreanswer", stop_preanswer_cmd))
    application.add_handler(CallbackQueryHandler(my_stats_callback, pattern="^my_stats$"))
    application.add_handler(CallbackQueryHandler(members_page_cb, pattern=r"^mem_\d+$"))
    application.add_handler(CallbackQueryHandler(groups_page_cb, pattern=r"^grp_\d+$"))
    application.add_handler(CallbackQueryHandler(secretary_remove_cb, pattern=r"^secrem_\d+$"))
    application.add_handler(CallbackQueryHandler(noop_cb, pattern="^noop$"))
    application.add_handler(PollAnswerHandler(handle_poll_answer))
    application.add_handler(MessageHandler(filters.StatusUpdate.NEW_CHAT_MEMBERS, group_add))
    application.add_handler(MessageHandler(filters.StatusUpdate.LEFT_CHAT_MEMBER, group_leave))
    application.add_handler(MessageHandler(filters.StatusUpdate.MIGRATE, group_migrate))
    application.add_handler(MessageHandler(filters.StatusUpdate.NEW_CHAT_TITLE, group_title_changed))
    application.add_handler(ChatMemberHandler(my_chat_member_update, ChatMemberHandler.MY_CHAT_MEMBER))
    # Secretary (Telegram Business) updates — separate handler group so it never clashes with the rest
    application.add_handler(TypeHandler(Update, business_updates), group=2)
    
    await application.initialize()
    await application.start()

    await load_secretary_users()
    await load_recent_quizzes()

    groups = await get_active_groups()
    for _ in range(2):   # an empty list can be a temporary database hiccup - try again
        if groups: break
        await asyncio.sleep(3)
        groups = await get_active_groups()
    for g in groups:
        if g and g.get('chat_id'):
            schedule_group(g['chat_id'], g.get('chat_title') or "Group")
    spawn(_safe(group_watchdog()))
    
    render_url = os.getenv("RENDER_EXTERNAL_URL")
    if render_url:
        await application.bot.set_webhook(url=f"{render_url}/webhook", allowed_updates=Update.ALL_TYPES)
    else:
        raise Exception("RENDER_EXTERNAL_URL missing")

def run_flask():
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)), use_reloader=False)

if __name__ == "__main__":
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.run_until_complete(main())
    threading.Thread(target=run_flask, daemon=True).start()
    try:
        loop.run_forever()
    except KeyboardInterrupt:
        loop.run_until_complete(application.stop())