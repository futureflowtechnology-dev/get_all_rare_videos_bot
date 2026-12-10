import asyncio
import logging
import os
import sys

from dotenv import load_dotenv

try:                       # optional speed-up (Linux/macOS)
    import uvloop
    uvloop.install()
except ImportError:
    pass

from aiogram import Bot, Dispatcher
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode

from features import router, init_db

load_dotenv()
BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip().strip("'\"")


async def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(levelname)s - %(name)s - %(message)s",
        stream=sys.stdout,
    )
    if not BOT_TOKEN:
        logging.error("BOT_TOKEN is not set! Exiting...")
        return

    bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    dp = Dispatcher()

    await init_db()
    dp.include_router(router)

    logging.info("Bot starting polling...")
    try:
        await bot.delete_webhook(drop_pending_updates=False)
        await dp.start_polling(bot)
    finally:
        await bot.session.close()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        logging.info("Bot stopped.")
