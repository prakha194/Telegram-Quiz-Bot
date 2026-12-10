<div align="center">

<img src="albert_icon.png" width="120" alt="Albert icon"/>

# 💡 Albert Quiz Bot

**A fun Telegram bot that drops a fresh quiz in your group every 30 minutes** 🎯

`Python` · `python-telegram-bot` · `Flask` · `Render`

</div>

---

## ✨ What it does

- 🧠 **Auto quizzes** — a new quiz every 30 minutes, in every group, each on its own timer
- 🎲 **Fresh topics** — GK, science, tech, history, movies, songs, riddles, mind-blowing facts, relatable moments, stories & more
- 🚫 **No repeats** — a group never gets the same quiz twice within **1 week** (checked locally, no extra API use)
- 🧹 **Clean chat** — old quiz is deleted before the next one; commands and replies auto-delete in groups
- 🏆 **Scores & ranks** — group leaderboard + global rank, with 🥇🥈🥉 for the top 3
- 📊 **Stats button** — every group reply has a button that opens the bot to show your global stats

---

## 🎮 Everyone

| Command | What it does |
|---|---|
| `/start` | Start the bot, add it to a group, see your stats |
| `/mystats` | Group stats in a group · global stats in private chat |
| `/stats` | This group's numbers (group only) |
| `/leaderboard` | This group's top members + group rank (group only) |

---

## 👑 Admin

| Command | What it does |
|---|---|
| `/members` | Total users + newest first, with global rank (10 per page) |
| `/groups` | Total groups ranked by score, tap a name to open it |
| `/broadcast` | Message all users |
| `/broadcast_groups` | Message groups — choose **all**, **one** (username/ID) or **chosen** (a list), then send your message |
| `/queuequiz` | Queue your own question for every group — fixed answer or any answer, optional answer forwarding |
| `/cancelqueue` | Cancel queued quizzes |
| `/allowsecretary` · `/secretarylist` | Give / view / remove secretary access |
| `/test` | Check the AI connection |

---

## 🗂 Secretary mode

Let the bot reply to your private chats for you, using Telegram Business. 🤖💬

- ✍️ Learns your writing style from the messages you send
- 📝 `/preanswer` — set a first reply, then choose: **send once & stop** or **send once, then keep replying**
- 🛑 `/stoppreanswer` — remove it and go back to normal mode
- ℹ️ `/secretary` — status and how to connect
- 🔌 Connect: **Settings → Account → Business / Automation → add @Albert_QuizerBot**
- 🤫 Stays quiet for 10 minutes after you reply yourself

> ⚠️ Works in private chats only, and the connecting account needs Telegram Premium.

---

## ⚙️ Setup

**1. Install** (Python 3.10+)

```bash
pip install "python-telegram-bot==21.10" flask aiohttp
```

**2. Environment variables** 🔑

| Variable | Purpose |
|---|---|
| `BOT_TOKEN` | Token from @BotFather |
| `ADMIN_ID` | Your Telegram user ID |
| `FREEMODEL_API_KEY` | AI key for quiz generation |
| `RELAYPG_BASE_URL` · `RELAYPG_TOKEN` | Database access |
| `RENDER_EXTERNAL_URL` | Public URL (the webhook is set automatically) |

**3. Run** 🚀

```bash
python bot.py
```

---

## 🗄 Database collections

`users` · `groups` · `quiz_history` · `quiz_answers` · `user_scores` · `queue_quizzes` · `secretary_users` · `secretary_profiles`

---

## 📌 Good to know

- 🛡️ Give the bot **Delete messages** admin rights in groups so auto-clean works fully
- 🔁 Quiz polls stay open for 30 minutes, then the next one replaces them
- 🩺 A background check every 10 minutes restarts any stopped quiz timer and re-activates groups the bot is still in
- 📅 Quizzes can be re-used from history only for groups that haven't had them in the last week

<div align="center">

Made with 💜 by **Prashant**

</div>