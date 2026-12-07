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

# --- ENVIRONMENT VARIABLES ---
BOT_TOKEN = os.getenv("BOT_TOKEN")
FREEMODEL_API_KEY = os.getenv("FREEMODEL_API_KEY")
RELAYPG_BASE_URL = os.getenv("RELAYPG_BASE_URL") 
RELAYPG_TOKEN = os.getenv("RELAYPG_TOKEN")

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
    url = f"{RELAYPG_BASE_URL}/collections/{collection}/records"
    headers = {"Authorization": f"Bearer {RELAYPG_TOKEN}", "Content-Type": "application/json"}
    async with aiohttp.ClientSession() as session:
        async with session.post(url, headers=headers, json=data) as resp:
            if resp.status == 404:
                return None 
            res_data = await resp.json()
            return res_data.get("id") or res_data.get("record", {}).get("id")

async def pg_update(collection, record_id, data):
    url = f"{RELAYPG_BASE_URL}/collections/{collection}/records/{record_id}"
    headers = {"Authorization": f"Bearer {RELAYPG_TOKEN}", "Content-Type": "application/json"}
    async with aiohttp.ClientSession() as session:
        await session.patch(url, headers=headers, json=data)

# -------------------- Database Logic --------------------
async def add_group(chat_id, chat_title):
    groups = await pg_fetch_all("groups")
    existing = next((g for g in groups if str(g.get("chat_id")) == str(chat_id) or str(g.get("data", {}).get("chat_id")) == str(chat_id)), None)
    if existing:
        rec_id = existing.get("id")
        await pg_update("groups", rec_id, {"chat_id": chat_id, "chat_title": chat_title, "is_active": True})
    else:
        # Set last_quiz_at to 0 to force an instant quiz on first add
        await pg_create("groups", {"chat_id": chat_id, "chat_title": chat_title, "is_active": True, "last_quiz_at": 0})

async def remove_group(chat_id):
    groups = await pg_fetch_all("groups")
    existing = next((g for g in groups if str(g.get("chat_id")) == str(chat_id) or str(g.get("data", {}).get("chat_id")) == str(chat_id)), None)
    if existing:
        await pg_update("groups", existing.get("id"), {"is_active": False})

async def get_active_groups():
    groups = await pg_fetch_all("groups")
    return [g if 'chat_id' in g else g.get("data") for g in groups if (g.get("is_active") or g.get("data", {}).get("is_active")) is True]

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
    return {
        "correct": sum(s.get("correct_answers", 0) for s in user_scores),
        "wrong": sum(s.get("wrong_answers", 0) for s in user_scores),
        "total": sum(s.get("total_attempts", 0) for s in user_scores)
    }

async def get_global_rank(user_id):
    scores = await pg_fetch_all("user_scores")
    user_totals = {}
    for s in scores:
        d = s if 'user_id' in s else s.get("data", {})
        uid = str(d.get("user_id"))
        if uid:
            user_totals[uid] = user_totals.get(uid, 0) + d.get("correct_answers", 0)
    
    user_correct = user_totals.get(str(user_id), 0)
    rank = 1
    for uid, total in user_totals.items():
        if total > user_correct:
            rank += 1
    return rank

async def get_top_members(chat_id, limit=5):
    scores = await pg_fetch_all("user_scores")
    chat_scores = [s if 'chat_id' in s else s.get("data", {}) for s in scores if str(s.get("chat_id", s.get("data", {}).get("chat_id"))) == str(chat_id) and s.get("total_attempts", s.get("data", {}).get("total_attempts", 0)) > 0]
    
    def sort_key(x):
        acc = (x.get("correct_answers", 0) * 100.0 / max(x.get("total_attempts", 1), 1))
        return (x.get("correct_answers", 0), acc)
        
    chat_scores.sort(key=sort_key, reverse=True)
    
    res = []
    for s in chat_scores[:limit]:
        res.append({
            "first_name": s.get("first_name"),
            "correct_answers": s.get("correct_answers", 0),
            "wrong_answers": s.get("wrong_answers", 0),
            "total_attempts": s.get("total_attempts", 0),
            "acc": round(s.get("correct_answers", 0) * 100.0 / max(s.get("total_attempts", 1), 1), 1)
        })
    return res

async def get_group_global_rank(chat_id):
    scores = await pg_fetch_all("user_scores")
    group_totals = {}
    for s in scores:
        d = s if 'chat_id' in s else s.get("data", {})
        cid = str(d.get("chat_id"))
        if cid:
            group_totals[cid] = group_totals.get(cid, 0) + d.get("correct_answers", 0)
    
    sorted_groups = sorted(group_totals.items(), key=lambda x: x[1], reverse=True)
    for i, (cid, _) in enumerate(sorted_groups, 1):
        if cid == str(chat_id):
            return i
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
        except Exception as e:
            logger.error(f"FreeModel exception (attempt {attempt+1}): {e}")
        await asyncio.sleep(2)
    raise Exception("FreeModel API failed after 3 attempts")

# -------------------- Test Command --------------------
async def test_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = await update.message.reply_text("🧪 Testing FreeModel API...")
    headers = {"Authorization": f"Bearer {FREEMODEL_API_KEY}", "Content-Type": "application/json"}
    payload = {"model": FREEMODEL_MODEL, "messages": [{"role": "user", "content": "Reply with exactly: OK"}], "max_tokens": 10}
    start = time.time()
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(FREEMODEL_URL, headers=headers, json=payload, timeout=30) as resp:
                elapsed = round((time.time() - start) * 1000)
                status = resp.status
                data = await resp.json()
        if status != 200 or 'choices' not in data:
            err = data.get('error', {}).get('message') or str(data)
            await msg.edit_text(f"❌ FreeModel FAILED\n\nStatus: {status}\nModel: `{FREEMODEL_MODEL}`\nError: {err}")
            return
        reply = data['choices'][0]['message']['content'].strip()
        usage = data.get('usage', {})
        await msg.edit_text(f"✅ FreeModel OK\n\nModel: `{FREEMODEL_MODEL}`\nLatency: {elapsed}ms\nReply: {reply}\nTokens: {usage.get('total_tokens', '?')}")
    except Exception as e:
        await msg.edit_text(f"❌ FreeModel EXCEPTION\n\nError: {e}")

# -------------------- Groups Commands --------------------
async def groups_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    groups = await pg_fetch_all("groups")
    if not groups:
        await update.message.reply_text("No groups in database yet.")
        return
    lines = ["📋 <b>Groups in database</b>\n"]
    keyboard = []
    for g in groups:
        d = g if 'chat_id' in g else g.get('data', {})
        status = "✅" if d.get('is_active') else "❌"
        title = d.get('chat_title') or "Untitled"
        lines.append(f"{status} <code>{d.get('chat_id')}</code> — {title}")
        keyboard.append([InlineKeyboardButton(f"{status} {title[:45]}", callback_data=f"ginfo:{d.get('chat_id')}")])
    lines.append("\nTap a group below or use <code>/groupinfo &lt;id or name&gt;</code>")
    await update.message.reply_text("\n".join(lines), parse_mode="HTML", reply_markup=InlineKeyboardMarkup(keyboard))

async def groupinfo_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not context.args:
        await update.message.reply_text("Usage: <code>/groupinfo &lt;chat_id or name&gt;</code>", parse_mode="HTML")
        return
    await _show_group_info(update.effective_message, context.bot, " ".join(context.args), edit=False)

async def groupinfo_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    cid = query.data.split(":", 1)[1]
    await _show_group_info(query.message, context.bot, cid, edit=True)

async def _show_group_info(message, bot, query, edit=False):
    groups = await pg_fetch_all("groups")
    row = None
    try:
        cid = int(query)
        row = next((g for g in groups if str(g.get("chat_id", g.get("data", {}).get("chat_id"))) == str(cid)), None)
    except ValueError:
        row = next((g for g in groups if query.lower() in str(g.get("chat_title", g.get("data", {}).get("chat_title", ""))).lower()), None)

    if not row:
        text = f"❌ No group found matching: <code>{query}</code>"
        return await (message.edit_text(text, parse_mode="HTML") if edit else message.reply_text(text, parse_mode="HTML"))

    d = row if 'chat_id' in row else row.get('data', {})
    cid = d.get('chat_id')
    lines = [f"📌 <b>{d.get('chat_title') or 'Untitled'}</b>", f"ID: <code>{cid}</code>", f"Active: {'✅' if d.get('is_active') else '❌'}"]

    try:
        chat = await bot.get_chat(cid)
        lines.append(f"\nType: {chat.type}")
        if chat.username: lines.append(f"Username: @{chat.username}")
        try: count = await bot.get_chat_member_count(cid); lines.append(f"Members: {count}")
        except: pass
    except Exception as e:
        lines.append(f"\n⚠️ Cannot reach chat: <code>{e}</code>")
        return await (message.edit_text("\n".join(lines), parse_mode="HTML") if edit else message.reply_text("\n".join(lines), parse_mode="HTML"))

    try:
        me = await bot.get_chat_member(cid, bot.id)
        lines.append(f"\n🤖 <b>Bot status:</b> {me.status}")
        if me.status == 'administrator': access = "✅ Full access (admin)"
        elif me.status == 'member': access = "⚠️ Limited (privacy mode)"
        elif me.status == 'left': access = "❌ Bot is not in this chat"
        elif me.status == 'kicked': access = "❌ Bot is banned"
        else: access = f"❓ {me.status}"
        lines.append(f"Message access: {access}")
    except Exception as e:
        lines.append(f"\n⚠️ Cannot check permissions: <code>{e}</code>")

    await (message.edit_text("\n".join(lines), parse_mode="HTML") if edit else message.reply_text("\n".join(lines), parse_mode="HTML"))

# -------------------- Helpers --------------------
async def delete_later(bot, chat_id, msg_id, delay=30):
    await asyncio.sleep(delay)
    try: await bot.delete_message(chat_id, msg_id)
    except: pass

def format_rank(rank):
    return {1: "🥇", 2: "🥈", 3: "🥉"}.get(rank, f"#{rank}")

# -------------------- Quiz Sender --------------------
async def send_quiz(chat_id, title, bot):
    if chat_id in active_polls:
        try: await bot.delete_message(chat_id, active_polls[chat_id]['msg_id'])
        except: pass
        del active_polls[chat_id]

    quiz = await generate_quiz()
    sent = await bot.send_poll(chat_id=chat_id, question=quiz['question'], options=quiz['options'], type=Poll.QUIZ, correct_option_id=quiz['correct_index'], is_anonymous=False, explanation=f"Correct: {quiz['correct_letter']} - {quiz['options'][quiz['correct_index']]}", open_period=1800)
    qid = await save_quiz(chat_id, quiz['question'], quiz['correct_letter'], quiz['options'])
    active_polls[chat_id] = {'msg_id': sent.message_id, 'poll_id': sent.poll.id, 'quiz_id': qid, 'correct': quiz['correct_index']}

async def quiz_loop(chat_id, chat_title):
    next_quiz = None
    while True:
        # Check DB to see when the last quiz was sent
        groups = await pg_fetch_all("groups")
        group = next((g for g in groups if str(g.get("chat_id", g.get("data", {}).get("chat_id"))) == str(chat_id)), None)
        
        last_quiz_at = 0
        group_record_id = None
        if group:
            group_record_id = group.get("id")
            d = group if 'chat_id' in group else group.get("data", {})
            last_quiz_at = d.get("last_quiz_at") or 0

        now = int(time.time())
        elapsed = now - last_quiz_at
        
        # If less than 30 mins passed AND a quiz was already sent, wait the remaining time
        if elapsed < 1800 and last_quiz_at > 0:
            wait_time = 1800 - elapsed
            logger.info(f"Waiting {wait_time}s before next quiz for {chat_id}")
            await asyncio.sleep(wait_time)

        # Send quiz
        try:
            if next_quiz:
                sent = await application.bot.send_poll(chat_id=chat_id, question=next_quiz['question'], options=next_quiz['options'], type=Poll.QUIZ, correct_option_id=next_quiz['correct_index'], is_anonymous=False, explanation=f"Correct: {next_quiz['correct_letter']} - {next_quiz['options'][next_quiz['correct_index']]}", open_period=1800)
                qid = await save_quiz(chat_id, next_quiz['question'], next_quiz['correct_letter'], next_quiz['options'])
                active_polls[chat_id] = {'msg_id': sent.message_id, 'poll_id': sent.poll.id, 'quiz_id': qid, 'correct': next_quiz['correct_index']}
                next_quiz = None
            else:
                await send_quiz(chat_id, chat_title, application.bot)
            
            # Update the timestamp in the database so the timer is accurate
            if group_record_id:
                await pg_update("groups", group_record_id, {"last_quiz_at": int(time.time())})
                
        except Exception as e:
            logger.error(f"Failed to send quiz to {chat_id}: {e}")
            await asyncio.sleep(60)
            continue

        # Pre-generate next quiz while waiting 30 minutes
        try:
            next_quiz = await generate_quiz()
        except Exception as e:
            next_quiz = None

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
            is_correct = (len(pa.option_ids) == 1 and pa.option_ids[0] == data['correct'])
            await update_score(pa.user.id, cid, pa.user.username or pa.user.first_name, pa.user.first_name, is_correct)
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
    if update.effective_chat.type == "private":
        await update.message.reply_text("Use /stats inside a group where I am added.")
        return
    cid = update.effective_chat.id
    scores = await pg_fetch_all("user_scores")
    quizzes = await pg_fetch_all("quiz_history")
    
    participants = len(set(str(s.get("user_id", s.get("data", {}).get("user_id"))) for s in scores if str(s.get("chat_id", s.get("data", {}).get("chat_id"))) == str(cid)))
    q_count = len([q for q in quizzes if str(q.get("chat_id", q.get("data", {}).get("chat_id"))) == str(cid)])
    answers = sum(s.get("total_attempts", s.get("data", {}).get("total_attempts", 0)) for s in scores if str(s.get("chat_id", s.get("data", {}).get("chat_id"))) == str(cid))

    text = f"{update.effective_chat.title or 'This group'} Stats\nParticipants: {participants}\nQuizzes sent: {q_count}\nTotal answers: {answers}"
    msg = await update.effective_message.reply_text(text)
    asyncio.create_task(delete_later(context.bot, cid, msg.message_id, 30))
    asyncio.create_task(delete_later(context.bot, cid, update.effective_message.message_id, 30))

async def leaderboard_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type == "private":
        await update.message.reply_text("Use /leaderboard inside a group where I am added.")
        return
    cid = update.effective_chat.id
    group_rank = await get_group_global_rank(cid)
    lines = [f"Leaderboard - {update.effective_chat.title or 'This group'}"]
    if group_rank: lines.append(f"Group global rank: #{group_rank}")
    lines.append("")
    
    members = await get_top_members(cid, 5)
    if members:
        lines.append("Top Members")
        for i, m in enumerate(members, 1):
            lines.append(f"#{i} {m['first_name'] or 'Anonymous'}")
    else:
        lines.append("No answers yet. Answer a quiz to appear here!")

    msg = await update.effective_message.reply_text("\n".join(lines))
    asyncio.create_task(delete_later(context.bot, cid, msg.message_id, 60))
    asyncio.create_task(delete_later(context.bot, cid, update.effective_message.message_id, 60))

async def my_stats_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    user = query.from_user
    stats = await get_global_stats(user.id)
    if stats and int(stats['total']) > 0:
        acc = round(stats['correct'] * 100.0 / stats['total'], 1)
        rank = await get_global_rank(user.id)
        text = f"🎯 Your Global Stats\n\n👤 Name: {user.first_name}\n✅ Correct: {stats['correct']}\n❌ Wrong: {stats['wrong']}\n🎮 Attempts: {stats['total']}\n📊 Accuracy: {acc}%\n🏆 Global Rank: {format_rank(rank)}"
    else:
        text = f"🎯 Your Global Stats\n\n👤 Name: {user.first_name}\nNo quizzes answered yet. Join a group and answer a quiz! 🚀"
    await context.bot.send_message(chat_id=user.id, text=text)

async def group_add(update: Update, context: ContextTypes.DEFAULT_TYPE):
    for member in update.message.new_chat_members:
        if member.id == context.bot.id:
            cid = update.effective_chat.id
            title = update.effective_chat.title or "Group"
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