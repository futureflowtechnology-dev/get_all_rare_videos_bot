# Welcome Message Bot

aiogram 3 + asyncpg (Neon/PostgreSQL). The admin sets ONE message (media + caption + buttons);
the bot sends it to everyone who presses /start.

## Setup
1. Create the bot in @BotFather. Copy `.env.example` to `.env` and fill BOT_TOKEN, ADMIN_ID, DATABASE_URL.
2. `pip install -r requirements.txt` then `python main.py`
3. In the bot send `/admin` -> **Set / Change Message**, then **Edit Buttons**.

## Admin panel (/admin, only ADMIN_ID)
- Set / change message: text, photo, video, GIF, file, audio or voice + caption (formatting kept; `{name}` = user's first name)
- Edit / remove buttons: one line = one row, `Text | link`, join buttons in a row with `&&`
- Preview exactly what users get, stats (users, new today / 7 days, /start count), reset

## Deploy (Railway)
Upload the repo, set the same 3 variables in Environment Variables. Start command: `python main.py` (Procfile included).

## Files
- `main.py` - static engine (bot, dispatcher, polling)
- `features.py` - database, delivery, admin panel
