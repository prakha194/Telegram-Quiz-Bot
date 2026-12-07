import os
import logging
import asyncio
import random
import threading
import time
from flask import Flask, request, jsonify
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup, Poll
from telegram.ext import (
    Application,
    CommandHandler,
    CallbackQueryHandler,
    MessageHandler,
    PollAnswerHandler,
    filters,
    ContextTypes
)
import aiohttp

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# --- ENVIRONMENT VARIABLES (Accepting both names) ---
BOT_TOKEN = os.getenv("BOT_TOKEN")
FREEMODEL_API_KEY = os.getenv("FREEMODEL_API_KEY")

# Checks for RELAYPG_... first, falls back to PG_BRIDGE_...
RELAYPG_BASE_URL = os.getenv("RELAYPG_BASE_URL") or os.getenv("PG_BRIDGE_BASE_URL")
RELAYPG_TOKEN = os.getenv("RELAYPG_TOKEN") or os.getenv("PG_BRIDGE_TOKEN")

FREEMODEL_URL = "https://freemodel.in/v1/chat/completions"
FREEMODEL_MODEL = "deepseek-v4.1-flash-1017"

app = Flask(__name__)
active_polls = {}
group_tasks = {}
application = None
main_loop = None

# -------------------- RelayPG Database Helpers --------------------
async def pg_fetch_all(collection):
    url = f"{RELAYPG_BASE_URL}/collections/{collection}/records?limit=1000"
    headers = {"Authorization": f"Bearer {RELAYPG_TOKEN}"}
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(url, headers=headers, timeout=10) as resp:
                if resp.status == 404:
                    return [] 
                if resp.status != 200:
                    return []
                data = await resp.json()
                return data.get("records", [])
    except Exception:
        return []

async def pg_create(collection, data):
    """Exact logic from the RelayPG docs to trigger auto-creation."""
    url = f"{RELAYPG_BASE_URL}/collections/{collection}/records"
    headers = {"Authorization": f"Bearer {RELAYPG_TOKEN}", "Content-Type": "application/json"}
    async with aiohttp.ClientSession() as session:
        # Sending `json=data` exactly like the docs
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

# -------------------- AUTO-CREATE DATABASE (From Docs) --------------------
async def init_db():
    """Pings RelayPG with dummy data to force automatic table creation."""
    logger.info("Attempting to auto-create tables via RelayPG API...")
    
    # We send a single dummy record to each table. RelayPG will create them instantly.
    tables_to_create = [
        ("groups", {"chat_id": 0, "chat_title": "Dummy", "is_active": False, "last_quiz_at": 0}),
        ("quiz_history", {"chat_id": 0, "question": "Dummy", "correct_answer": "A", "options": ["A", "B", "C", "D"]}),
        ("user_scores", {"user_id": 0, "chat_id": 0, "username": "dummy", "first_name": "dummy", "correct_answers": 0, "wrong_answers": 0, "total_attempts": 0}),
        ("quiz_answers", {"chat_id": 0, "quiz_id": 0, "user_id": 0})
    ]
    
    for table, data in tables_to_create:
        res = await pg_create(table, data)
        if res:
            logger.info(f"✅ Auto-created table: {table}")
        else:
            logger.error(f"❌ Failed to auto-create table: {table}")
            
    logger.info("Database initialization check complete!")

# -------------------- Database Logic --------------------
async def add_group(chat_id, chat_title):
    groups = await pg_fetch_all("groups")
    # Filter out the dummy record if it exists
    existing = next((g for g in groups if str(g.get("chat_id")) == str(chat_id) or str(g.get("data", {}).get("chat_id")) == str(chat_id)), None)
    if existing:
        rec_id = existing.get("id")
        await pg_update("groups", rec_id, {"chat_id": chat_id, "chat_title": chat_title, "is_active": True})
    else:
        await pg_create("groups", {"chat_id": chat_id, "chat_title": chat_title, "is_active": True, "last_quiz_at": 0})

async def remove_group(chat_id):
    groups = await pg_fetch_all("groups")
    existing = next((g for g in groups if str(g.get("chat_id")) == str(chat_id) or str(g.get("data", {}).get("chat_id")) == str(chat_id)), None)
    if existing:
        await pg_update("groups", existing.get("id"), {"is_active": False})

async def get_active_groups():
    groups = await pg_fetch_all("groups")
    # Ignore dummy records (chat_id = 0) and only fetch active groups
    return [g if 'chat_id' in g else g.get("data") for g in groups if (g.get("is_active") or g.get("data", {}).get("is_active")) is True and str(g.get("chat_id", g.get("data", {}).get("chat_id"))) != "0"]

async def save_quiz(chat_id, question, correct, options):
    data = {"chat_id": chat_id, "question": question, "correct_answer": correct, "options": options}
    return await pg_create("quiz_history", data)

async def already_answered(chat_id, quiz_id, user_id):
    answers = await pg_fetch_all("quiz_answers")
    return any(
        str(a.get("chat_id", a.get("data", {}).get("chat_id"))) == str(chat_id) and 
        str(a.get("quiz_id", a.get("data", {}).get("quiz_id"))) == str(quiz_id) and 
        str(a.get("user_id", a.get("data", {}).get("user_id"))) == str(user_id) 
        for a in answers
    )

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
        d["username"] = username
        d["first_name"] = first_name
        await pg_update("user_scores", existing.get("id"), d)
    else:
        await pg_create("user_scores", {
            "user_id": user_id, "chat_id": chat_id, "username": username, "first_name": first_name,
            "correct_answers": 1 if is_correct else 0, "wrong_answers": 0 if is_correct else 1, "total_attempts": 1
        })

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
        if uid and uid != "0": user_totals[uid] = user_totals.get(uid, 0) + d.get("correct_answers", 0)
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
        if cid and cid != "0": group_totals[cid] = group_totals.get(cid, 0) + d.get("correct_answers", 0)
    sorted_groups = sorted(group_totals.items(), key=lambda x: x[1], reverse=True)
    for i, (cid, _) in enumerate(sorted_groups, 1):
        if cid == str(chat_id): return i
    return None

# -------------------- AI Generation (FreeModel) --------------------
async def generate_quiz():
    categories = ["Brainstorming", "News", "GK", "Riddle", "Science", "Tech", "World News", "Telegram", "History", "Geography", "Sports"]
    cat = random.choice(categories)
    seed = f"{int(time.time())}_{random.randint(1, 999999)}"
    prompt = f"Generate a very short multiple choice quiz about {cat}. Seed {seed}.\nFormat exactly:\nQUESTION: (max 15 words)\nOPTIONS: A) ... | B) ... | C) ... | D) ...\nANSWER: A, B, C or D\nMake it fun and concise."

    headers = {"Authorization": f"Bearer {FREEMODEL_API_KEY}", "Content-Type": "application/json"}
    payload = {"model": FREEMODEL_MODEL, "messages": [{"role": "user", "content": prompt}], "temperature": 0.7}

    for attempt in range(3):
        try:
            logger.info(f"Requesting quiz from FreeModel (Attempt {attempt+1})...")
            async with aiohttp.ClientSession() as session:
                async with session.post(FREEMODEL_URL, headers=headers, json=payload, timeout=30) as resp:
                    data = await resp.json()
                    if 'choices' not in data or not data['choices']:
                        logger.error(f"FreeModel Error: {data}")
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
                        logger.info(f"Successfully generated quiz: {q}")
                        return {'question': q, 'options': opts, 'correct_letter': ans, 'correct_index': ord(ans) - 65}
                    else:
                        logger.error(f"Failed to parse AI response: {text}")
        except Exception as e:
            logger.error(f"FreeModel exception (attempt {attempt+1}): {e}")
        await asyncio.sleep(2)
    raise Exception("FreeModel API failed after 3 attempts")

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
    except Exception as e:
        await msg.edit_text(f"❌ FreeModel EXCEPTION\n\nError: {e}")

# -------------------- Command Handlers --------------------
async def groups_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    groups = await pg_fetch_all("groups")
    if not groups: return await update.message.reply_text("No groups in database yet.")
    lines = ["📋 <b>Groups in database</b>\n"]
    for g in groups:
        d = g if 'chat_id' in g else g.get('data', {})
        if str(d.get('chat_id')) == "0": continue
        lines.append(f"{'✅' if d.get('is_active') else '❌'} <code>{d.get('chat_id')}</code> — {d.get('chat_title') or 'Untitled'}")
    await update.message.reply_text("\n".join(lines), parse_mode="HTML")

async def groupinfo_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args: return await update.message.reply_text("Usage: <code>/groupinfo &lt;chat_id or name&gt;</code>", parse_mode="HTML")
    await _show_group_info(update.effective_message, context.bot, " ".join(context.args), edit=False)

async def groupinfo_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    await _show_group_info(query.message, context.bot, query.data.split(":", 1)[1], edit=True)

async def _show_group_info(message, bot, query, edit=False):
    groups = await pg_fetch_all("groups")
    row = next((g for g in groups if query.lower() in str(g.get("chat_title", g.get("data", {}).get("chat_title", ""))).lower() or str(g.get("chat_id", g.get("data", {}).get("chat_id"))) == str(query)), None)
    if not row: return await (message.edit_text(f"❌ No group found matching: <code>{query}</code>", parse_mode="HTML") if edit else message.reply_text(f"❌ No group found matching: <code>{query}</code>", parse_mode="HTML"))
    d = row if 'chat_id' in row else row.get('data', {})
    lines = [f"📌 <b>{d.get('chat_title') or 'Untitled'}</b>", f"ID: <code>{d.get('chat_id')}</code>", f"Active: {'✅' if d.get('is_active') else '❌'}"]
    try:
        chat = await bot.get_chat(d.get('chat_id'))
        lines.append(f"\nType: {chat.type}")
        if chat.username: lines.append(f"Username: @{chat.username}")
        try: lines.append(f"Members: {await bot.get_chat_member_count(d.get('chat_id'))}")
        except: pass
    except Exception as e:
        lines.append(f"\n⚠️ Cannot reach chat: <code>{e}</code>")
        return await (message.edit_text("\n".join(lines), parse_mode="HTML") if edit else message.reply_text("\n".join(lines), parse_mode="HTML"))
    await (message.edit_text("\n".join(lines), parse_mode="HTML") if edit else message.reply_text("\n".join(lines), parse_mode="HTML"))

async def delete_later(bot, chat_id, msg_id, delay=30):
    await asyncio.sleep(delay)
    try: await bot.delete_message(chat_id, msg_id)
    except: pass

def format_rank(rank): return {1: "🥇", 2: "🥈", 3: "🥉"}.get(rank, f"#{rank}")

# -------------------- Quiz Sender --------------------
async def send_quiz(chat_id, title, bot):
    if chat_id in active_polls:
        try: await bot.delete_message(chat_id, active_polls[chat_id]['msg_id'])
        except: pass
        del active_polls[chat_id]

    logger.info(f"Starting quiz generation for group {chat_id}...")
    quiz = await generate_quiz()
    logger.info(f"Sending poll to Telegram group {chat_id}...")
    sent = await bot.send_poll(chat_id=chat_id, question=quiz['question'], options=quiz['options'], type=Poll.QUIZ, correct_option_id=quiz['correct_index'], is_anonymous=False, explanation=f"Correct: {quiz['correct_letter']} - {quiz['options'][quiz['correct_index']]}", open_period=1800)
    qid = await save_quiz(chat_id, quiz['question'], quiz['correct_letter'], quiz['options'])
    active_polls[chat_id] = {'msg_id': sent.message_id, 'poll_id': sent.poll.id, 'quiz_id': qid, 'correct': quiz['correct_index']}

async def quiz_loop(chat_id, chat_title):
    next_quiz = None
    while True:
        groups = await pg_fetch_all("groups")
        group = next((g for g in groups if str(g.get("chat_id", g.get("data", {}).get("chat_id"))) == str(chat_id)), None)
        last_quiz_at, group_record_id = (0, None) if not group else (group.get("last_quiz_at", group.get("data", {}).get("last_quiz_at", 0)), group.get("id"))
        
        elapsed = int(time.time()) - last_quiz_at
        if elapsed < 1800 and last_quiz_at > 0:
            wait_time = 1800 - elapsed
            logger.info(f"Waiting {wait_time}s before next quiz for {chat_id}")
            await asyncio.sleep(wait_time)

        try:
            if next_quiz:
                sent = await application.bot.send_poll(chat_id=chat_id, question=next_quiz['question'], options=next_quiz['options'], type=Poll.QUIZ, correct_option_id=next_quiz['correct_index'], is_anonymous=False, explanation=f"Correct: {next_quiz['correct_letter']} - {next_quiz['options'][next_quiz['correct_index']]}", open_period=1800)
                qid = await save_quiz(chat_id, next_quiz['question'], next_quiz['correct_letter'], next_quiz['options'])
                active_polls[chat_id] = {'msg_id': sent.message_id, 'poll_id': sent.poll.id, 'quiz_id': qid, 'correct': next_quiz['correct_index']}
                next_quiz = None
            else:
                await send_quiz(chat_id, chat_title, application.bot)
            if group_record_id: await pg_update("groups", group_record_id, {"last_quiz_at": int(time.time())})
        except Exception as e:
            logger.error(f"Failed to send quiz to {chat_id}: {e}")
            await asyncio.sleep(60)
            continue

        try: next_quiz = await generate_quiz()
        except Exception: next_quiz = None
        if chat_id in active_polls:
            try: await application.bot.delete_message(chat_id, active_polls[chat_id]['msg_id'])
            except: pass
            del active_polls[chat_id]

def schedule_group(chat_id, chat_title):
    if chat_id in group_tasks and not group_tasks[chat_id].done(): return
    group_tasks[chat_id] = asyncio.create_task(quiz_loop(chat_id, chat_title))

def unschedule_group(chat_id):
    if chat_id in group_tasks:
        group_tasks[chat_id].cancel()
        del group_tasks[chat_id]

# -------------------- Poll Answer --------------------
async def handle_poll_answer(update: Update, context: ContextTypes.DEFAULT_TYPE):
    pa = update.poll_answer
    if not pa.option_ids: return
    for cid, data in list(active_polls.items()):
        if data['poll_id'] == pa.poll_id:
            if await already_answered(cid, data['quiz_id'], pa.user.id): return
            await mark_answered(cid, data['quiz_id'], pa.user.id)
            await update_score(pa.user.id, cid, pa.user.username or pa.user.first_name, pa.user.first_name, (len(pa.option_ids) == 1 and pa.option_ids[0] == data['correct']))
            break

# -------------------- Command Handlers --------------------
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type == "private":
        kb = [[InlineKeyboardButton("Add me to a group", url=f"https://t.me/{context.bot.username}?startgroup=true")], [InlineKeyboardButton("My Global Stats", callback_data="my_stats")]]
        await update.message.reply_text("Hey! I'm Albert. I send short quizzes in groups.\n\nClick below to add me or check your stats.", reply_markup=InlineKeyboardMarkup(kb))
    else:
        msg = await update.message.reply_text("Hey! I'll send short quizzes every 30 minutes.\nUse /stats and /leaderboard.")
        asyncio.create_task(delete_later(context.bot, update.effective_chat.id, msg.message_id, 30))

async def stats_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type == "private": return await update.message.reply_text("Use /stats inside a group where I am added.")
    cid = update.effective_chat.id
    scores, quizzes = await pg_fetch_all("user_scores"), await pg_fetch_all("quiz_history")
    participants = len(set(str(s.get("user_id", s.get("data", {}).get("user_id"))) for s in scores if str(s.get("chat_id", s.get("data", {}).get("chat_id"))) == str(cid)))
    q_count = len([q for q in quizzes if str(q.get("chat_id", q.get("data", {}).get("chat_id"))) == str(cid)])
    answers = sum(s.get("total_attempts", s.get("data", {}).get("total_attempts", 0)) for s in scores if str(s.get("chat_id", s.get("data", {}).get("chat_id"))) == str(cid))
    msg = await update.effective_message.reply_text(f"{update.effective_chat.title or 'This group'} Stats\nParticipants: {participants}\nQuizzes sent: {q_count}\nTotal answers: {answers}")
    asyncio.create_task(delete_later(context.bot, cid, msg.message_id, 30))

async def leaderboard_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type == "private": return await update.message.reply_text("Use /leaderboard inside a group where I am added.")
    cid = update.effective_chat.id
    group_rank = await get_group_global_rank(cid)
    lines = [f"Leaderboard - {update.effective_chat.title or 'This group'}"]
    if group_rank: lines.append(f"Group global rank: #{group_rank}")
    lines.append("")
    members = await get_top_members(cid, 5)
    if members:
        lines.append("Top Members")
        for i, m in enumerate(members, 1): lines.append(f"#{i} {m['first_name'] or 'Anonymous'}")
    else: lines.append("No answers yet. Answer a quiz to appear here!")
    msg = await update.effective_message.reply_text("\n".join(lines))
    asyncio.create_task(delete_later(context.bot, cid, msg.message_id, 60))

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
            msg = await update.message.reply_text("I'm Albert! I'll send short quizzes every 30 minutes.\nUse /stats and /leaderboard.")
            asyncio.create_task(delete_later(context.bot, cid, msg.message_id, 30))
            schedule_group(cid, title)
            break

async def group_leave(update: Update, context: ContextTypes.DEFAULT_TYPE):
    cid = update.effective_chat.id
    await remove_group(cid)
    active_polls.pop(cid, None)
    unschedule_group(cid)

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
    global application, main_loop
    main_loop = asyncio.get_running_loop()
    
    # 1. Force database auto-creation FIRST (Using docs exactly)
    await init_db()
    
    # 2. Start the bot
    application = Application.builder().token(BOT_TOKEN).build()
    
    application.add_handler(CommandHandler("start", start))
    application.add_handler(CommandHandler("test", test_cmd))
    application.add_handler(CommandHandler("groups", groups_cmd))
    application.add_handler(CommandHandler("groupinfo", groupinfo_cmd))
    application.add_handler(CommandHandler("stats", stats_cmd))
    application.add_handler(CommandHandler("leaderboard", leaderboard_cmd))
    application.add_handler(CallbackQueryHandler(my_stats_callback, pattern="^my_stats$"))
    application.add_handler(CallbackQueryHandler(groupinfo_callback, pattern="^ginfo:"))
    application.add_handler(PollAnswerHandler(handle_poll_answer))
    application.add_handler(MessageHandler(filters.StatusUpdate.NEW_CHAT_MEMBERS, group_add))
    application.add_handler(MessageHandler(filters.StatusUpdate.LEFT_CHAT_MEMBER, group_leave))
    
    await application.initialize()
    await application.start()

    groups = await get_active_groups()
    for g in groups:
        if g and g.get('chat_id'):
            schedule_group(g['chat_id'], g.get('chat_title') or "Group")
    
    render_url = os.getenv("RENDER_EXTERNAL_URL")
    if render_url:
        await application.bot.set_webhook(url=f"{render_url}/webhook")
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