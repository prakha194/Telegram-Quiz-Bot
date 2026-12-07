import os
import logging
import asyncio
import random
import threading
import time
import json
from datetime import datetime
from flask import Flask, request, jsonify
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup, Poll
from telegram.ext import (
    Application,
    CommandHandler,
    CallbackQueryHandler,
    MessageHandler,
    PollAnswerHandler,
    ConversationHandler,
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
ALLOW_SEC_ID = 2
REMOVE_SEC_ID = 3
PRE_ANSWER_TEXT = 4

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

async def pg_delete(collection, record_id):
    url = f"{RELAYPG_BASE_URL}/collections/{collection}/records/{record_id}"
    headers = {"Authorization": f"Bearer {RELAYPG_TOKEN}"}
    async with aiohttp.ClientSession() as session:
        await session.delete(url, headers=headers)

# -------------------- Database Logic --------------------
async def log_user(user_id, username, first_name):
    users = await pg_fetch_all("users")
    existing = next((u for u in users if str(u.get("user_id", u.get("data", {}).get("user_id"))) == str(user_id)), None)
    if not existing:
        await pg_create("users", {"user_id": user_id, "username": username or "", "first_name": first_name or "", "join_date": datetime.now().isoformat()})

# --- Secretary DB Functions ---
async def add_secretary(user_id):
    secs = await pg_fetch_all("secretaries")
    if not any(str(s.get("user_id", s.get("data", {}).get("user_id"))) == str(user_id) for s in secs):
        await pg_create("secretaries", {"user_id": user_id})

async def remove_secretary(user_id):
    secs = await pg_fetch_all("secretaries")
    existing = next((s for s in secs if str(s.get("user_id", s.get("data", {}).get("user_id"))) == str(user_id)), None)
    if existing: await pg_delete("secretaries", existing.get("id"))

async def get_secretaries():
    secs = await pg_fetch_all("secretaries")
    return [s if 'user_id' in s else s.get("data", {}) for s in secs]

async def is_secretary(user_id):
    if str(user_id) == ADMIN_ID: return True
    secs = await get_secretaries()
    return any(str(s.get("user_id")) == str(user_id) for s in secs)

# --- Pre-Answer DB Functions ---
async def set_pre_answer(user_id, text):
    pas = await pg_fetch_all("pre_answers")
    existing = next((p for p in pas if str(p.get("user_id", p.get("data", {}).get("user_id"))) == str(user_id)), None)
    if existing: await pg_update("pre_answers", existing.get("id"), {"text": text})
    else: await pg_create("pre_answers", {"user_id": user_id, "text": text})

async def get_pre_answer(user_id):
    pas = await pg_fetch_all("pre_answers")
    existing = next((p for p in pas if str(p.get("user_id", p.get("data", {}).get("user_id"))) == str(user_id)), None)
    return (existing if 'text' in existing else existing.get("data", {})).get("text") if existing else None

async def clear_pre_answer(user_id):
    pas = await pg_fetch_all("pre_answers")
    existing = next((p for p in pas if str(p.get("user_id", p.get("data", {}).get("user_id"))) == str(user_id)), None)
    if existing: await pg_delete("pre_answers", existing.get("id"))

# --- Group & Quiz DB Functions ---
async def add_group(chat_id, chat_title):
    groups = await pg_fetch_all("groups")
    existing = next((g for g in groups if str(g.get("chat_id", g.get("data", {}).get("chat_id"))) == str(chat_id)), None)
    if existing: await pg_update("groups", existing.get("id"), {"chat_id": chat_id, "chat_title": chat_title, "is_active": True})
    else: await pg_create("groups", {"chat_id": chat_id, "chat_title": chat_title, "is_active": True, "last_quiz_at": 0})

async def remove_group(chat_id):
    groups = await pg_fetch_all("groups")
    existing = next((g for g in groups if str(g.get("chat_id", g.get("data", {}).get("chat_id"))) == str(chat_id)), None)
    if existing: await pg_update("groups", existing.get("id"), {"is_active": False})

async def get_active_groups():
    groups = await pg_fetch_all("groups")
    return [g if 'chat_id' in g else g.get("data") for g in groups if (g.get("is_active") or g.get("data", {}).get("is_active")) is True]

async def save_quiz(chat_id, question, correct, options, poll_id):
    data = {"chat_id": chat_id, "question": question, "correct_answer": correct, "options": json.dumps(options), "poll_id": str(poll_id)}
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
        except Exception as e: logger.error(f"FreeModel exception (attempt {attempt+1}): {e}")
        await asyncio.sleep(2)
    raise Exception("FreeModel API failed after 3 attempts")

async def generate_secretary_reply(original_msg, user_name):
    headers = {"Authorization": f"Bearer {FREEMODEL_API_KEY}", "Content-Type": "application/json"}
    prompt = f"You are acting as the personal secretary for {user_name}. Someone just said: '{original_msg}'. Reply to them naturally, politely, and concisely on behalf of {user_name}. Do not mention you are an AI."
    payload = {"model": FREEMODEL_MODEL, "messages": [{"role": "user", "content": prompt}], "temperature": 0.7}
    try:
        async with aiohttp.ClientSession() as session:
            async with session.post(FREEMODEL_URL, headers=headers, json=payload, timeout=30) as resp:
                data = await resp.json()
                if 'choices' in data and data['choices']:
                    return data['choices'][0]['message']['content'].strip()
    except Exception as e:
        logger.error(f"Secretary AI exception: {e}")
    return "I am currently away, but I will get back to you soon."

# -------------------- Quiz Sender & Loop --------------------
async def send_quiz(chat_id, title, bot):
    quiz = await generate_quiz()
    sent = await bot.send_poll(chat_id=chat_id, question=quiz['question'], options=quiz['options'], type=Poll.QUIZ, correct_option_id=quiz['correct_index'], is_anonymous=False, explanation=f"Correct: {quiz['correct_letter']} - {quiz['options'][quiz['correct_index']]}", open_period=1800)
    qid = await save_quiz(chat_id, quiz['question'], quiz['correct_letter'], quiz['options'], sent.poll.id)
    active_polls[chat_id] = {'msg_id': sent.message_id, 'poll_id': str(sent.poll.id), 'quiz_id': qid, 'correct': quiz['correct_index']}

async def quiz_loop(chat_id, chat_title):
    next_quiz = None
    while True:
        try:
            groups = await pg_fetch_all("groups")
            group = next((g for g in groups if str(g.get("chat_id", g.get("data", {}).get("chat_id"))) == str(chat_id)), None)
            last_quiz_at, group_record_id = (0, None) if not group else (group.get("last_quiz_at", group.get("data", {}).get("last_quiz_at", 0)), group.get("id"))
            
            elapsed = int(time.time()) - last_quiz_at
            if elapsed < 1800 and last_quiz_at > 0: await asyncio.sleep(1800 - elapsed)
            
            if chat_id in active_polls and 'msg_id' in active_polls[chat_id]:
                try: await application.bot.delete_message(chat_id, active_polls[chat_id]['msg_id'])
                except: pass
                del active_polls[chat_id]

            if next_quiz:
                sent = await application.bot.send_poll(chat_id=chat_id, question=next_quiz['question'], options=next_quiz['options'], type=Poll.QUIZ, correct_option_id=next_quiz['correct_index'], is_anonymous=False, explanation=f"Correct: {next_quiz['correct_letter']} - {next_quiz['options'][next_quiz['correct_index']]}", open_period=1800)
                qid = await save_quiz(chat_id, next_quiz['question'], next_quiz['correct_letter'], next_quiz['options'], sent.poll.id)
                active_polls[chat_id] = {'msg_id': sent.message_id, 'poll_id': str(sent.poll.id), 'quiz_id': qid, 'correct': next_quiz['correct_index']}
                next_quiz = None
            else: await send_quiz(chat_id, chat_title, application.bot)
            
            if group_record_id: await pg_update("groups", group_record_id, {"last_quiz_at": int(time.time())})
        except Exception as e: logger.error(f"Error in quiz loop: {e}")
        await asyncio.sleep(1800)
        try: next_quiz = await generate_quiz()
        except Exception: next_quiz = None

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
        if str(data.get('poll_id')) == str(pa.poll_id):
            if await already_answered(cid, data['quiz_id'], pa.user.id): return
            await mark_answered(cid, data['quiz_id'], pa.user.id)
            is_correct = (len(pa.option_ids) == 1 and pa.option_ids[0] == data['correct'])
            await update_score(pa.user.id, cid, pa.user.username or pa.user.first_name, pa.user.first_name, is_correct)
            return

# -------------------- Secretary Logic --------------------
async def handle_secretary_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.message
    if not msg or not msg.text: return
    
    user_id = msg.from_user.id
    is_priv = update.effective_chat.type == "private"
    
    # Check if this user is a secretary or admin
    if not await is_secretary(user_id): return

    # Check if pre-answer mode is active
    pre_ans = await get_pre_answer(user_id)
    if pre_ans:
        await msg.reply_text(pre_ans)
        return

    # If in a group, only reply if they are mentioned or replied to
    if not is_priv:
        bot_username = context.bot.username
        is_reply_to_me = msg.reply_to_message and msg.reply_to_message.from_user.id == context.bot.id
        is_mentioned = msg.text and f"@{bot_username}" in msg.text
        if not is_reply_to_me and not is_mentioned: return

    # Generate AI reply
    reply = await generate_secretary_reply(msg.text, msg.from_user.first_name)
    await msg.reply_text(reply)

# -------------------- Command Handlers --------------------
async def start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    chat = update.effective_chat
    
    if chat.type == "private":
        await log_user(user.id, user.username, user.first_name)
        
        # Handle Inline Stats Link
        if context.args and context.args[0] == "stats":
            stats = await get_global_stats(user.id)
            acc = round(stats['correct'] * 100.0 / max(stats['total'], 1), 1)
            rank = await get_global_rank(user.id)
            text = f"🎯 Your Global Stats\n\n👤 Name: {user.first_name}\n✅ Correct: {stats['correct']}\n❌ Wrong: {stats['wrong']}\n🎮 Attempts: {stats['total']}\n📊 Accuracy: {acc}%\n🏆 Global Rank: {format_rank(rank)}"
            return await update.message.reply_text(text)

        # Secretary Menu
        if await is_secretary(user.id):
            kb = [
                [InlineKeyboardButton("Add me to a group", url=f"https://t.me/{context.bot.username}?startgroup=true")],
                [InlineKeyboardButton("My Global Stats", callback_data="my_stats")],
                [InlineKeyboardButton("Pre-Answer Mode", callback_data="pre_ans_mode")],
                [InlineKeyboardButton("Stop Pre-Answer Mode", callback_data="stop_pre_ans")]
            ]
            await update.message.reply_text(f"👑 Welcome back, Secretary {user.first_name}!\n\nYou have full access to Secretary Mode. Use the buttons below or type commands.", reply_markup=InlineKeyboardMarkup(kb))
            return
            
        # Admin Panel
        if str(user.id) == ADMIN_ID:
            admin_text = (
                "👑 <b>Admin Panel</b>\n\n"
                "/start - Show this panel\n"
                "/mystats - Your Global Stats\n"
                "/members - List all users\n"
                "/groups - List all groups\n"
                "/broadcast - Message all users\n"
                "/broadcast_groups - Message all groups\n"
                "/allow_secretary - Grant someone Secretary rights\n"
                "/remove_secretary - Remove someone's rights\n"
                "/secretary_list - Show all secretaries\n"
                "/test - Test FreeModel API\n"
            )
            await update.message.reply_text(admin_text, parse_mode="HTML")
            return

        kb = [[InlineKeyboardButton("Add me to a group", url=f"https://t.me/{context.bot.username}?startgroup=true")], [InlineKeyboardButton("My Global Stats", callback_data="my_stats")]]
        await update.message.reply_text("Hey! I'm Albert. I send short quizzes in groups.\n\nClick below to add me or check your stats.", reply_markup=InlineKeyboardMarkup(kb))
    
    else:
        # Group Start Command
        try: await update.message.delete() # Delete user command
        except: pass
        cid, title = chat.id, chat.title or "Group"
        await add_group(cid, title)
        
        inline_link = f"<a href='https://t.me/{context.bot.username}?start=stats'>Click here to check your personal Global Stats</a>"
        msg = await update.message.reply_text(f"Hey! I'll send short quizzes every 30 minutes.\nUse /stats and /leaderboard.\n\n{inline_link}", parse_mode="HTML")
        asyncio.create_task(delete_later(context.bot, cid, msg.message_id, 60))
        schedule_group(cid, title)

async def stats_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type == "private": return await update.message.reply_text("Use /stats inside a group where I am added.")
    try: await update.message.delete()
    except: pass
    
    cid = update.effective_chat.id
    scores, quizzes = await pg_fetch_all("user_scores"), await pg_fetch_all("quiz_history")
    participants = len(set(str(s.get("user_id", s.get("data", {}).get("user_id"))) for s in scores if str(s.get("chat_id", s.get("data", {}).get("chat_id"))) == str(cid)))
    q_count = len([q for q in quizzes if str(q.get("chat_id", q.get("data", {}).get("chat_id"))) == str(cid)])
    answers = sum(s.get("total_attempts", s.get("data", {}).get("total_attempts", 0)) for s in scores if str(s.get("chat_id", s.get("data", {}).get("chat_id"))) == str(cid))
    
    inline_link = f"\n\n<a href='https://t.me/{context.bot.username}?start=stats'>Click here to check your personal Global Stats</a>"
    msg = await update.effective_message.reply_text(f"{update.effective_chat.title or 'This group'} Stats\nParticipants: {participants}\nQuizzes sent: {q_count}\nTotal answers: {answers}{inline_link}", parse_mode="HTML")
    asyncio.create_task(delete_later(context.bot, cid, msg.message_id, 60))

async def leaderboard_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if update.effective_chat.type == "private": return await update.message.reply_text("Use /leaderboard inside a group where I am added.")
    try: await update.message.delete()
    except: pass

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
    
    inline_link = f"\n\n<a href='https://t.me/{context.bot.username}?start=stats'>Click here to check your personal Global Stats</a>"
    msg = await update.effective_message.reply_text("\n".join(lines) + inline_link, parse_mode="HTML")
    asyncio.create_task(delete_later(context.bot, cid, msg.message_id, 60))

async def mystats_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = update.effective_user
    stats = await get_global_stats(user.id)
    if stats and int(stats['total']) > 0:
        acc = round(stats['correct'] * 100.0 / stats['total'], 1)
        rank = await get_global_rank(user.id)
        text = f"🎯 Your Global Stats\n\n👤 Name: {user.first_name}\n✅ Correct: {stats['correct']}\n❌ Wrong: {stats['wrong']}\n🎮 Attempts: {stats['total']}\n📊 Accuracy: {acc}%\n🏆 Global Rank: {format_rank(rank)}"
    else: text = f"🎯 Your Global Stats\n\n👤 Name: {user.first_name}\nNo quizzes answered yet. Join a group and answer a quiz! 🚀"
    await update.message.reply_text(text)

async def my_stats_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    user, stats = query.from_user, await get_global_stats(query.from_user.id)
    if stats and int(stats['total']) > 0:
        acc, rank = round(stats['correct'] * 100.0 / stats['total'], 1), await get_global_rank(query.from_user.id)
        text = f"🎯 Your Global Stats\n\n👤 Name: {user.first_name}\n✅ Correct: {stats['correct']}\n❌ Wrong: {stats['wrong']}\n🎮 Attempts: {stats['total']}\n📊 Accuracy: {acc}%\n🏆 Global Rank: {format_rank(rank)}"
    else: text = f"🎯 Your Global Stats\n\n👤 Name: {user.first_name}\nNo quizzes answered yet. Join a group and answer a quiz! 🚀"
    await context.bot.send_message(chat_id=user.id, text=text)

# --- Admin & Secretary Specific Commands ---
async def allow_secretary_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if str(update.effective_user.id) != ADMIN_ID: return
    await update.message.reply_text("Send me the User ID of the person you want to make a Secretary.")
    return ALLOW_SEC_ID

async def receive_allow_sec(update: Update, context: ContextTypes.DEFAULT_TYPE):
    try:
        uid = int(update.message.text.strip())
        await add_secretary(uid)
        await update.message.reply_text(f"✅ User {uid} is now a Secretary.")
    except ValueError:
        await update.message.reply_text("❌ Invalid ID. Cancelled.")
    return ConversationHandler.END

async def remove_secretary_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if str(update.effective_user.id) != ADMIN_ID: return
    await update.message.reply_text("Send me the User ID of the person you want to REMOVE.")
    return REMOVE_SEC_ID

async def receive_remove_sec(update: Update, context: ContextTypes.DEFAULT_TYPE):
    try:
        uid = int(update.message.text.strip())
        await remove_secretary(uid)
        await update.message.reply_text(f"✅ User {uid} removed from Secretary list.")
    except ValueError:
        await update.message.reply_text("❌ Invalid ID. Cancelled.")
    return ConversationHandler.END

async def secretary_list_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if str(update.effective_user.id) != ADMIN_ID: return
    secs = await get_secretaries()
    if not secs: return await update.message.reply_text("No secretaries added yet.")
    text = "📋 <b>Secretary List:</b>\n" + "\n".join([f"• <code>{s.get('user_id')}</code>" for s in secs])
    await update.message.reply_text(text, parse_mode="HTML")

# --- Pre-Answer Setup ---
async def pre_ans_mode_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_secretary(update.effective_user.id): return
    await update.message.reply_text("Send me the exact text you want the bot to reply with automatically. (Send /cancel to abort).")
    return PRE_ANSWER_TEXT

async def receive_pre_ans(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await set_pre_answer(update.effective_user.id, update.message.text)
    await update.message.reply_text("✅ Pre-answer mode activated! The bot will now reply with this text.")
    return ConversationHandler.END

async def stop_pre_ans_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await is_secretary(update.effective_user.id): return
    await clear_pre_answer(update.effective_user.id)
    await update.message.reply_text("✅ Pre-answer mode stopped. Bot is back to AI Secretary mode.")

# --- Inline Buttons for Pre-Answer ---
async def pre_ans_button(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    if query.data == "pre_ans_mode":
        await query.message.reply_text("Send me the exact text you want the bot to reply with automatically. (Send /cancel to abort).")
        # Note: Callback queries can't set ConversationHandler state easily without extra work, so we'll just use the command for now.
    elif query.data == "stop_pre_ans":
        await clear_pre_answer(query.from_user.id)
        await query.message.reply_text("✅ Pre-answer mode stopped. Bot is back to AI Secretary mode.")

# -------------------- Broadcast System --------------------
async def broadcast_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if str(update.effective_user.id).strip() != ADMIN_ID: return ConversationHandler.END
    context.user_data['broadcast_target'] = 'users'
    await update.message.reply_text("📢 **Broadcast to Users**\n\nPlease send or forward the message you want to broadcast.")
    return BROADCAST_MSG

async def broadcast_groups_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if str(update.effective_user.id).strip() != ADMIN_ID: return ConversationHandler.END
    context.user_data['broadcast_target'] = 'groups'
    await update.message.reply_text("📢 **Broadcast to Groups**\n\nPlease send or forward the message you want to broadcast.")
    return BROADCAST_MSG

async def receive_broadcast_msg(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.message
    context.user_data['broadcast_msg'] = msg
    is_forwarded = getattr(msg, 'forward_origin', None) is not None or getattr(msg, 'forward_from', None) is not None
    if is_forwarded:
        kb = [[InlineKeyboardButton("Send WITH Signature", callback_data="bcast_sig_yes")], [InlineKeyboardButton("Send WITHOUT Signature", callback_data="bcast_sig_no")]]
        await msg.reply_text("Do you want to add the '📢 Admin Broadcast:' signature?", reply_markup=InlineKeyboardMarkup(kb))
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

async def execute_broadcast(msg, context, has_sig):
    target_type = context.user_data.get('broadcast_target', 'users')
    msg_sent = await context.bot.send_message(chat_id=msg.chat_id, text="⏳ Broadcasting...")
    targets = []
    if target_type == 'users':
        users = await pg_fetch_all("users")
        targets = [u.get("user_id", u.get("data", {}).get("user_id")) for u in users if u.get("user_id", u.get("data", {}).get("user_id")) != 0]
    else:
        groups = await pg_fetch_all("groups")
        targets = [g.get("chat_id", g.get("data", {}).get("chat_id")) for g in groups if g.get("chat_id", g.get("data", {}).get("chat_id")) != 0 and g.get("is_active", g.get("data", {}).get("is_active"))]

    sent = 0
    for target in targets:
        if not target: continue
        try:
            if has_sig: await context.bot.send_message(chat_id=target, text="📢 <b>Admin Broadcast:</b>", parse_mode="HTML")
            await context.bot.copy_message(chat_id=target, from_chat_id=msg.chat_id, message_id=msg.message_id)
            sent += 1
            await asyncio.sleep(0.05)
        except Exception: pass
    await msg_sent.edit_text(f"✅ Broadcast sent to {sent} {target_type}.")

async def cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.message.reply_text("❌ Cancelled.")
    return ConversationHandler.END

# -------------------- Admin Commands --------------------
async def members_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if str(update.effective_user.id).strip() != ADMIN_ID: return await update.message.reply_text("❌ You are not the admin.")
    users = await pg_fetch_all("users")
    if not users: return await update.message.reply_text("No users yet.")
    text = f"👥 <b>Total Users: {len(users)}</b>\n\n"
    for i, u in enumerate(users[:30]):
        d = u if 'user_id' in u else u.get('data', {})
        if str(d.get('user_id')) == "0": continue
        text += f"{i+1}. {d.get('first_name')} (@{d.get('username')}) - <code>{d.get('user_id')}</code>\n"
    await update.message.reply_text(text, parse_mode="HTML")

async def groups_cmd(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if str(update.effective_user.id).strip() != ADMIN_ID: return
    groups = await pg_fetch_all("groups")
    if not groups: return await update.message.reply_text("No groups in database yet.")
    lines = ["📋 <b>Groups in database</b>\n"]
    for g in groups:
        d = g if 'chat_id' in g else g.get('data', {})
        if str(d.get('chat_id')) == "0": continue
        lines.append(f"{'✅' if d.get('is_active') else '❌'} <code>{d.get('chat_id')}</code> — {d.get('chat_title') or 'Untitled'}")
    await update.message.reply_text("\n".join(lines), parse_mode="HTML")

# --- Group Add/Leave ---
async def group_add(update: Update, context: ContextTypes.DEFAULT_TYPE):
    for member in update.message.new_chat_members:
        if member.id == context.bot.id:
            cid, title = update.effective_chat.id, update.effective_chat.title or "Group"
            await add_group(cid, title)
            inline_link = f"<a href='https://t.me/{context.bot.username}?start=stats'>Click here to check your personal Global Stats</a>"
            msg = await update.message.reply_text(f"I'm Albert! I'll send quizzes every 30 mins.\n\n{inline_link}", parse_mode="HTML")
            asyncio.create_task(delete_later(context.bot, cid, msg.message_id, 60))
            schedule_group(cid, title)
            break

async def group_leave(update: Update, context: ContextTypes.DEFAULT_TYPE):
    cid = update.effective_chat.id
    await remove_group(cid)
    active_polls.pop(cid, None)
    unschedule_group(cid)

# -------------------- Helpers --------------------
async def delete_later(bot, chat_id, msg_id, delay=30):
    await asyncio.sleep(delay)
    try: await bot.delete_message(chat_id, msg_id)
    except: pass

def format_rank(rank): return {1: "🥇", 2: "🥈", 3: "🥉"}.get(rank, f"#{rank}")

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
    
    # Conversation Handlers
    conv_broadcast = ConversationHandler(
        entry_points=[CommandHandler("broadcast", broadcast_start), CommandHandler("broadcast_groups", broadcast_groups_start)],
        states={BROADCAST_MSG: [MessageHandler(filters.ALL & ~filters.COMMAND, receive_broadcast_msg)]},
        fallbacks=[CommandHandler("cancel", cancel)]
    )
    conv_allow_sec = ConversationHandler(
        entry_points=[CommandHandler("allow_secretary", allow_secretary_cmd)],
        states={ALLOW_SEC_ID: [MessageHandler(filters.TEXT & ~filters.COMMAND, receive_allow_sec)]},
        fallbacks=[CommandHandler("cancel", cancel)]
    )
    conv_remove_sec = ConversationHandler(
        entry_points=[CommandHandler("remove_secretary", remove_secretary_cmd)],
        states={REMOVE_SEC_ID: [MessageHandler(filters.TEXT & ~filters.COMMAND, receive_remove_sec)]},
        fallbacks=[CommandHandler("cancel", cancel)]
    )
    conv_pre_ans = ConversationHandler(
        entry_points=[CommandHandler("pre_answer", pre_ans_mode_cmd)],
        states={PRE_ANSWER_TEXT: [MessageHandler(filters.TEXT & ~filters.COMMAND, receive_pre_ans)]},
        fallbacks=[CommandHandler("cancel", cancel)]
    )

    application.add_handler(conv_broadcast)
    application.add_handler(conv_allow_sec)
    application.add_handler(conv_remove_sec)
    application.add_handler(conv_pre_ans)
    
    application.add_handler(CallbackQueryHandler(handle_broadcast_signature, pattern="^bcast_sig_"))
    application.add_handler(CallbackQueryHandler(pre_ans_button, pattern="^(pre_ans_mode|stop_pre_ans)$"))
    
    # Commands
    application.add_handler(CommandHandler("start", start))
    application.add_handler(CommandHandler("mystats", mystats_cmd))
    application.add_handler(CommandHandler("groups", groups_cmd))
    application.add_handler(CommandHandler("stats", stats_cmd))
    application.add_handler(CommandHandler("leaderboard", leaderboard_cmd))
    application.add_handler(CommandHandler("members", members_cmd))
    application.add_handler(CommandHandler("secretary_list", secretary_list_cmd))
    application.add_handler(CommandHandler("stop_pre_answer", stop_pre_ans_cmd))
    
    # Callback & Polls
    application.add_handler(CallbackQueryHandler(my_stats_callback, pattern="^my_stats$"))
    application.add_handler(PollAnswerHandler(handle_poll_answer))
    
    # Group Add/Leave
    application.add_handler(MessageHandler(filters.StatusUpdate.NEW_CHAT_MEMBERS, group_add))
    application.add_handler(MessageHandler(filters.StatusUpdate.LEFT_CHAT_MEMBER, group_leave))
    
    # Secretary Handler (Must be added LAST so it doesn't block commands)
    application.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, handle_secretary_message))
    
    await application.initialize()
    await application.start()

    groups = await get_active_groups()
    for g in groups:
        if g and g.get('chat_id'): schedule_group(g['chat_id'], g.get('chat_title') or "Group")
    
    render_url = os.getenv("RENDER_EXTERNAL_URL")
    if render_url: await application.bot.set_webhook(url=f"{render_url}/webhook")
    else: raise Exception("RENDER_EXTERNAL_URL missing")

def run_flask():
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)), use_reloader=False)

if __name__ == "__main__":
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    loop.run_until_complete(main())
    threading.Thread(target=run_flask, daemon=True).start()
    try:
        loop.forever()
    except KeyboardInterrupt:
        loop.run_until_complete(application.stop())