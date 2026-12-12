"""Трекер новых лотов коллекционных подарков Telegram.

Читает лоты через MTProto с помощью Telethon и публикует их от имени
Telegram-бота в темах супергруппы по ценовым диапазонам.

Установка:
    python3 -m pip install -r requirements.txt

Обязательные настройки в .env:
    API_ID, API_HASH       — учётные данные приложения с my.telegram.org
    BOT_TOKEN              — токен основного бота
    ADMIN_USER_ID          — числовой ID администратора бота
    ADMIN_USERNAME         — username администратора
    CHAT_ID                — ID супергруппы с включёнными темами

Основные команды:
    python main.py login-session      — авторизация MTProto-сессии
    python main.py setup              — создание тем с ценовыми диапазонами
    python main.py setup-black-topic  — создание темы для подарков с чёрным фоном
    python main.py setup-referral     — создание темы для реферальных сообщений
    python main.py run                — запуск бота и трекера
    python main.py retry-failed       — возврат неотправленных записей в очередь

Дополнительные настройки и порядок первого запуска описаны в README.md.
"""

import asyncio
import inspect
import json
import logging
import math
import os
import re
import secrets
import sqlite3
import sys
import time
from datetime import datetime, timedelta, timezone
from html import escape
from logging.handlers import RotatingFileHandler
from urllib.parse import quote
from urllib.request import Request, urlopen

from aiogram import Bot, Dispatcher, Router, F
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.exceptions import TelegramBadRequest, TelegramRetryAfter
from aiogram.filters import Command
from aiogram.types import CallbackQuery, InputRichMessage, InlineKeyboardButton, InlineKeyboardMarkup, Message
from telethon import TelegramClient, functions, types, utils
from telethon.errors import AuthKeyDuplicatedError, FloodWaitError, UnauthorizedError


def load_dotenv(path: str = ".env") -> None:
    """Load simple KEY=VALUE settings without overriding shell environment."""
    try:
        with open(path, encoding="utf-8-sig") as env_file:
            lines = env_file.readlines()
    except FileNotFoundError:
        return

    for raw_line in lines:
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export "):].lstrip()
        key, separator, value = line.partition("=")
        if not separator:
            continue
        key = key.strip()
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
            value = value[1:-1]
        if key:
            os.environ.setdefault(key, value)


def required_setting(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"Заполни {name} в .env или задай в окружении")
    return value


load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    handlers=[
        logging.StreamHandler(),
        RotatingFileHandler("bot.log", maxBytes=5_000_000, backupCount=3, encoding="utf-8"),
    ],
)
log = logging.getLogger("gift_tracker")
MTPROTO_RECONNECT_LOCK = asyncio.Lock()


class MTProtoSessionUnauthorizedError(RuntimeError):
    pass


class FailoverMTProtoClient:
    """Use one authorized MTProto session at a time and advance on revocation."""

    AUTH_ERRORS = (UnauthorizedError, AuthKeyDuplicatedError)

    def __init__(self, clients: list[TelegramClient]):
        self.clients = clients
        self.active_index: int | None = None
        self.next_index = 0
        self.switch_lock = asyncio.Lock()

    def _active(self) -> TelegramClient:
        if self.active_index is None:
            raise MTProtoSessionUnauthorizedError("Нет активной авторизованной MTProto-сессии")
        return self.clients[self.active_index]

    def __getattr__(self, name):
        if name.startswith("_"):
            raise AttributeError(name)
        attribute = getattr(self._active(), name)
        if inspect.iscoroutinefunction(attribute):
            async def invoke(*args, **kwargs):
                return await self._invoke(
                    lambda client: getattr(client, name)(*args, **kwargs)
                )
            return invoke
        return attribute

    async def __call__(self, *args, **kwargs):
        return await self._invoke(lambda client: client(*args, **kwargs))

    async def initialize(self) -> None:
        async with self.switch_lock:
            await self._activate_from(self.next_index)

    async def ensure_connected(self) -> None:
        async with self.switch_lock:
            if self.active_index is not None:
                index = self.active_index
                client = self.clients[index]
                try:
                    if not client.is_connected():
                        await client.connect()
                    if await client.is_user_authorized():
                        return
                    log.warning("MTProto-сессия %s/%s больше не авторизована", index + 1, len(self.clients))
                except self.AUTH_ERRORS as error:
                    log.warning(
                        "MTProto-сессия %s/%s отозвана (%s)",
                        index + 1,
                        len(self.clients),
                        type(error).__name__,
                    )
                self.active_index = None
                self.next_index = max(self.next_index, index + 1)
                await self._disconnect(client)

            if self.next_index >= len(self.clients):
                # A manual start from the control panel retries the configured pool.
                self.next_index = 0
            await self._activate_from(self.next_index)

    async def _invoke(self, operation):
        while True:
            if self.active_index is None:
                await self.ensure_connected()
            client = self._active()
            try:
                return await operation(client)
            except self.AUTH_ERRORS as error:
                await self._advance_after_revocation(client, error)

    async def _advance_after_revocation(self, failed_client, error) -> None:
        async with self.switch_lock:
            if self.active_index is None or self._active() is not failed_client:
                return
            failed_index = self.active_index
            log.warning(
                "MTProto-сессия %s/%s отозвана (%s); пробую следующую",
                failed_index + 1,
                len(self.clients),
                type(error).__name__,
            )
            self.active_index = None
            self.next_index = max(self.next_index, failed_index + 1)
            await self._disconnect(failed_client)
            OWNER_ENTITY_CACHE.clear()
            await self._activate_from(self.next_index)

    async def _activate_from(self, start_index: int) -> None:
        for index in range(start_index, len(self.clients)):
            client = self.clients[index]
            try:
                if not client.is_connected():
                    await client.connect()
                if await client.is_user_authorized():
                    self.active_index = index
                    self.next_index = index + 1
                    if index == start_index:
                        log.info("MTProto-сессия %s/%s активна", index + 1, len(self.clients))
                    else:
                        log.warning("Переключился на резервную MTProto-сессию %s/%s", index + 1, len(self.clients))
                    return
                log.warning("MTProto-сессия %s/%s не авторизована; пробую следующую", index + 1, len(self.clients))
            except self.AUTH_ERRORS as error:
                log.warning(
                    "MTProto-сессия %s/%s отозвана (%s); пробую следующую",
                    index + 1,
                    len(self.clients),
                    type(error).__name__,
                )
            except (ConnectionError, OSError, asyncio.TimeoutError):
                self.active_index = None
                self.next_index = index
                await self._disconnect(client)
                raise
            except Exception as error:
                log.warning(
                    "Не удалось проверить MTProto-сессию %s/%s (%s); пробую следующую",
                    index + 1,
                    len(self.clients),
                    type(error).__name__,
                )
            await self._disconnect(client)

        self.active_index = None
        self.next_index = len(self.clients)
        raise MTProtoSessionUnauthorizedError(
            f"Все {len(self.clients)} MTProto-сессий отозваны или не авторизованы"
        )

    @staticmethod
    async def _disconnect(client: TelegramClient) -> None:
        if client.is_connected():
            try:
                await client.disconnect()
            except Exception:
                log.debug("Ошибка при отключении резервной MTProto-сессии", exc_info=True)

API_ID = int(required_setting("API_ID"))
API_HASH = required_setting("API_HASH")
BOT_TOKEN = required_setting("BOT_TOKEN")
BOT2_TOKEN = (
    os.environ.get("BOT2_TOKEN")
    or os.environ.get("BOT_TOKEN_2")
    or ""
).strip()
CHAT_ID = int(required_setting("CHAT_ID"))
SEE_TG_API_TOKEN = os.environ.get("SEE_TG_API_TOKEN", "").strip()
SESSION_PATH = os.environ.get("SESSION_PATH", "tracker")
SESSION_PATH_2 = os.environ.get("SESSION_PATH_2", "").strip()
SESSION_PATHS = list(dict.fromkeys(
    path.strip()
    for path in [SESSION_PATH, SESSION_PATH_2, *os.environ.get("SESSION_PATHS", "").split(",")]
    if path.strip()
))

TOPICS_FILE = "topics.json"
REFERRAL_TOPIC_FILE = "referral_topic.json"
DB_FILE = "seen.db"

# Диапазоны цены в звёздах: (название топика, от, до)
TIERS = [
    ("До 500 звёзд", 0, 500),
    ("500 – 2 000 звёзд", 500, 2_000),
    ("2 000 – 10 000 звёзд", 2_000, 10_000),
    ("10 000+ звёзд", 10_000, float("inf")),
]
BLACK_BACKDROP_TOPIC_NAME = "Чёрный фон"
BLACK_BACKDROP_TOPIC_INDEX = len(TIERS)
TOPIC_NAMES = [name for name, _, _ in TIERS] + [BLACK_BACKDROP_TOPIC_NAME]
# Резервный курс используется только если Telegram или источник курса недоступны,
# а сохранённого в БД курса ещё нет.
STARS_PER_GRAM_FALLBACK = float(os.environ.get(
    "STARS_PER_GRAM_FALLBACK",
    os.environ.get("STARS_PER_TON_FALLBACK", "150"),
))
# Keep the old internal name so existing price/cache code and .env files keep working.
STARS_PER_TON_FALLBACK = STARS_PER_GRAM_FALLBACK
LEGACY_STARS_PER_TON = 150  # курс старой версии: нужен для переноса дедупликации из seen
if not math.isfinite(STARS_PER_GRAM_FALLBACK) or STARS_PER_GRAM_FALLBACK <= 0:
    raise ValueError("STARS_PER_GRAM_FALLBACK должен быть положительным числом")

PAGE_LIMIT = 20            # размер страницы; новые страницы читаются по next_offset
SELLER_LOOKUP_MAX_PAGES = 3  # ограничиваем восстановление старой очереди
PAGE_DELAY = 0.1           # пауза между страницами одной коллекции
PER_GIFT_DELAY = 0.6       # пауза между запросами коллекций (защита от FloodWait)
GIFTS_REFRESH_SEC = 3600   # как часто обновлять список коллекций
RATE_REFRESH_SEC = 3600    # как часто обновлять GRAM/USD и курс Telegram Stars
SEND_DELAY = 3.2           # ~18 сообщений в минуту в одну группу
SELLER_COOLDOWN_HOURS = float(os.environ.get("SELLER_COOLDOWN_HOURS", "0"))
if not math.isfinite(SELLER_COOLDOWN_HOURS) or SELLER_COOLDOWN_HOURS < 0:
    raise ValueError("SELLER_COOLDOWN_HOURS должен быть неотрицательным числом")
MAX_SELLER_COLLECTIBLES = 5  # предел подсчёта для карточки: показываем «6+»
MAX_CONSECUTIVE_PER_COLLECTION = 3  # после трёх карточек переключаемся на другую коллекцию
REFERRAL_REWARD = "0.1 TON"
SELLER_PROFILE_TTL_HOURS = 24
SELLER_PROFILE_ERROR_TTL_HOURS = 6
SELLER_PAID_STATUS_TTL_MINUTES = 10
SEE_TG_API_BASE = "https://kartoshka.free/v1"
SEE_TG_FREE_REMAINING: int | None = None
SEE_TG_FREE_RESET_AT: float | None = None
SEE_TG_API_DISABLED = False
SEE_TG_API_LOCK = asyncio.Lock()
SEE_TG_LAST_REQUEST_AT = 0.0
OWNER_INFO_MARKER = "Продавец:"
ADMIN_USER_ID = int(required_setting("ADMIN_USER_ID"))
ADMIN_USERNAME = required_setting("ADMIN_USERNAME").strip().lstrip("@")
ADMIN_CONTACT = "@" + ADMIN_USERNAME
ADMIN_CONTACT_URL = f"https://t.me/{ADMIN_USERNAME}"
# Paid access is granted to the tracker group by default. Set ACCESS_CHAT_ID in
# .env if the private group for customers is different from CHAT_ID.
ACCESS_CHAT_ID = int(os.environ.get("ACCESS_CHAT_ID", str(CHAT_ID)))
ACCESS_PRICE_GRAM = os.environ.get("ACCESS_PRICE_GRAM", "0.5").strip()
ACCESS_PRICE_STARS = os.environ.get("ACCESS_PRICE_STARS", "60").strip()
ACCESS_PRICE_USDT = os.environ.get("ACCESS_PRICE_USDT", "0.70").strip()
ACCESS_PRICE_RUB = os.environ.get("ACCESS_PRICE_RUB", "60").strip()
PREMIUM_EMOJI_PACK = "BirthdayCollection"
EMOJI_SLOT_FALLBACKS = {
    "title": "🎁",
    "accent": "✨",
    "price": "💰",
    "stars": "⭐️",
    "seller": "👑",
    "collection": "🎁",
    "premium": "⭐️",
    "messages": "💌",
    "price_suffix": "💸",
    "ton": "",
    "usdt": "",
    "rub": "",
    "tracker_on": "",
    "tracker_off": "",
    "topic_500": "",
    "topic_2000": "",
    "topic_10000": "",
    "topic_10000_plus": "",
    "topic_black": "",
    "button_start": "",
    "button_stop": "",
    "button_open": "",
}
EMOJI_SLOT_LABELS = {
    "title": "заголовок подарка",
    "accent": "значок рядом с заголовком",
    "price": "значок цены",
    "stars": "звезда в цене",
    "seller": "значок продавца",
    "collection": "число NFT в профиле",
    "premium": "статус Telegram Premium",
    "messages": "сообщения владельцу",
    "price_suffix": "значок после цены",
    "ton": "значок единицы GRAM после суммы",
    "usdt": "значок валюты USDT в цене доступа",
    "rub": "значок валюты рублей в цене доступа",
    "tracker_on": "статус работающего трекера",
    "tracker_off": "статус выключенного трекера",
    "topic_500": "значок топика до 500 звёзд",
    "topic_2000": "значок топика от 500 до 2 000 звёзд",
    "topic_10000": "значок топика от 2 000 до 10 000 звёзд",
    "topic_10000_plus": "значок топика от 10 000 звёзд",
    "topic_black": "значок топика с чёрным фоном",
    "button_start": "значок кнопки запуска",
    "button_stop": "значок кнопки остановки",
    "button_open": "значок кнопки открытия лота",
}
EMOJI_SLOT_ALIASES = {"gram": "ton", "usd": "usdt", "rur": "rub"}
TIER_EMOJI_SLOTS = ("topic_500", "topic_2000", "topic_10000", "topic_10000_plus")
TOPIC_EMOJI_SLOTS = TIER_EMOJI_SLOTS + ("topic_black",)
ADMIN_EMOJI_SLOTS: dict[str, tuple[str, str]] = {}
PENDING_EMOJI_SLOT_ADMIN: dict[int, str] = {}
OWNER_PROFILE_LOCKS: dict[str, asyncio.Lock] = {}
OWNER_ENTITY_CACHE: dict[int, object] = {}
PREMIUM_EMOJIS: list[tuple[str, str, str]] = []  # (document id, fallback emoji, stickerset)


# ---------- БД: дедупликация ----------

db = sqlite3.connect(DB_FILE)
db.execute("PRAGMA journal_mode=WAL")
db.execute("PRAGMA busy_timeout=5000")
db.execute(
    "CREATE TABLE IF NOT EXISTS seen ("
    "gift_id INTEGER, unique_id INTEGER, price INTEGER, "
    "PRIMARY KEY (gift_id, unique_id, price))"
)
db.execute("CREATE TABLE IF NOT EXISTS warmed (gift_id INTEGER PRIMARY KEY)")
db.execute(
    "CREATE TABLE IF NOT EXISTS outbox ("
    "id INTEGER PRIMARY KEY AUTOINCREMENT, "
    "gift_id INTEGER NOT NULL, unique_id INTEGER NOT NULL, price_key TEXT NOT NULL, price INTEGER NOT NULL, "
    "tier INTEGER NOT NULL, text TEXT NOT NULL, url TEXT, seller_key TEXT, "
    "status TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0, "
    "last_error TEXT, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, "
    "sent_at TEXT, UNIQUE (gift_id, unique_id, price_key))"
)
outbox_columns = {row[1] for row in db.execute("PRAGMA table_info(outbox)")}
if "seller_key" not in outbox_columns:
    db.execute("ALTER TABLE outbox ADD COLUMN seller_key TEXT")
db.execute(
    "CREATE TABLE IF NOT EXISTS seller_posts ("
    "seller_key TEXT PRIMARY KEY, posted_at TEXT NOT NULL)"
)
db.execute(
    "CREATE TABLE IF NOT EXISTS seller_profiles ("
    "seller_key TEXT PRIMARY KEY, user_id INTEGER, display_name TEXT, username TEXT, profile_url TEXT, "
    "is_premium INTEGER, premium_only INTEGER, paid_messages_stars INTEGER, collectible_count INTEGER, "
    "lookup_error TEXT, checked_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, collectible_ids TEXT, "
    "paid_messages_checked_at TEXT)"
)
seller_profile_columns = {row[1] for row in db.execute("PRAGMA table_info(seller_profiles)")}
if "collectible_ids" not in seller_profile_columns:
    db.execute("ALTER TABLE seller_profiles ADD COLUMN collectible_ids TEXT")
if "paid_messages_checked_at" not in seller_profile_columns:
    db.execute("ALTER TABLE seller_profiles ADD COLUMN paid_messages_checked_at TEXT")
db.execute("CREATE INDEX IF NOT EXISTS outbox_seller_status ON outbox (seller_key, status)")
db.execute(
    "CREATE TABLE IF NOT EXISTS seen_prices ("
    "gift_id INTEGER NOT NULL, unique_id INTEGER NOT NULL, price_key TEXT NOT NULL, "
    "PRIMARY KEY (gift_id, unique_id, price_key))"
)
db.execute(
    "CREATE TABLE IF NOT EXISTS rate_cache ("
    "name TEXT PRIMARY KEY, value REAL NOT NULL, updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)"
)
db.execute(
    "CREATE TABLE IF NOT EXISTS admin_emoji_slots ("
    "slot TEXT PRIMARY KEY, emoji_alt TEXT NOT NULL, document_id TEXT NOT NULL, "
    "updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)"
)
db.execute(
    "CREATE TABLE IF NOT EXISTS access_grants ("
    "user_id INTEGER PRIMARY KEY, status TEXT NOT NULL DEFAULT 'active', "
    "source TEXT NOT NULL, granted_by INTEGER NOT NULL, "
    "invite_link TEXT, expires_at TEXT, updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)"
)
access_grant_columns = {row[1] for row in db.execute("PRAGMA table_info(access_grants)")}
if "expires_at" not in access_grant_columns:
    db.execute("ALTER TABLE access_grants ADD COLUMN expires_at TEXT")
db.execute(
    "CREATE TABLE IF NOT EXISTS access_invite_messages ("
    "user_id INTEGER NOT NULL, message_id INTEGER NOT NULL, "
    "PRIMARY KEY (user_id, message_id))"
)
db.execute(
    "CREATE TABLE IF NOT EXISTS referral_codes ("
    "referrer_id INTEGER PRIMARY KEY, code TEXT NOT NULL UNIQUE, "
    "created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)"
)
db.execute(
    "CREATE TABLE IF NOT EXISTS referrals ("
    "referred_user_id INTEGER PRIMARY KEY, referrer_id INTEGER NOT NULL, "
    "status TEXT NOT NULL DEFAULT 'pending', created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP, "
    "converted_at TEXT, paid_at TEXT)"
)
ADMIN_EMOJI_SLOTS.update({
    slot: (document_id, alt)
    for slot, alt, document_id in db.execute(
        "SELECT slot, emoji_alt, document_id FROM admin_emoji_slots"
    )
})
db.commit()


def access_expiration_datetime(expires_at: str) -> datetime:
    """Parse a UTC access expiry stored in SQLite's YYYY-MM-DD HH:MM:SS format."""
    return datetime.strptime(expires_at, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc)


def access_expiration_passed(expires_at: str | None) -> bool:
    if not expires_at:
        return False
    return expires_at <= datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def format_day_count(days: int) -> str:
    if 11 <= days % 100 <= 14:
        word = "дней"
    elif days % 10 == 1:
        word = "день"
    elif 2 <= days % 10 <= 4:
        word = "дня"
    else:
        word = "дней"
    return f"{days} {word}"


async def expire_access_grants(bot: Bot) -> None:
    """Remove group members whose time-limited access has ended."""
    while True:
        now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        rows = db.execute(
            "SELECT user_id, invite_link FROM access_grants "
            "WHERE status = 'active' AND expires_at IS NOT NULL AND expires_at <= ?",
            (now,),
        ).fetchall()
        for user_id, invite_link in rows:
            try:
                if invite_link:
                    try:
                        await bot.revoke_chat_invite_link(ACCESS_CHAT_ID, invite_link)
                    except Exception as error:
                        log.info("Не удалось отозвать истёкшую ссылку для %s: %s", user_id, error)

                current = db.execute(
                    "SELECT status, expires_at FROM access_grants WHERE user_id = ?", (user_id,)
                ).fetchone()
                if not current or current[0] != "active" or not access_expiration_passed(current[1]):
                    continue

                await bot.ban_chat_member(ACCESS_CHAT_ID, user_id)
                await bot.unban_chat_member(ACCESS_CHAT_ID, user_id, only_if_banned=True)
                db.execute(
                    "UPDATE access_grants SET status='expired', invite_link=NULL, "
                    "updated_at=CURRENT_TIMESTAMP WHERE user_id=? AND status='active' "
                    "AND expires_at IS NOT NULL AND expires_at <= ?",
                    (user_id, datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")),
                )
                db.commit()
                try:
                    await bot.send_message(user_id, "Срок доступа к группе с лотами закончился.")
                except Exception:
                    pass
            except Exception:
                log.exception("Не удалось завершить доступ пользователя %s", user_id)
        await asyncio.sleep(60)


def seen_price_keys(gift_id: int, unique_ids: list[int]) -> set[tuple[int, str]]:
    if not unique_ids:
        return set()
    placeholders = ",".join("?" for _ in unique_ids)
    rows = db.execute(
        f"SELECT unique_id, price_key FROM seen_prices WHERE gift_id = ? AND unique_id IN ({placeholders})",
        (gift_id, *unique_ids),
    ).fetchall()
    return {(row[0], row[1]) for row in rows}


def legacy_seen_pairs(gift_id: int, unique_ids: list[int]) -> set[tuple[int, int]]:
    if not unique_ids:
        return set()
    placeholders = ",".join("?" for _ in unique_ids)
    rows = db.execute(
        f"SELECT unique_id, price FROM seen WHERE gift_id = ? AND unique_id IN ({placeholders})",
        (gift_id, *unique_ids),
    ).fetchall()
    return {(row[0], row[1]) for row in rows}


def listing_seller_key(unique) -> str | None:
    """Return the most stable seller identity exposed by Telegram for a listing."""
    owner = getattr(unique, "owner_id", None)
    if owner is not None:
        for field in ("user_id", "channel_id", "chat_id"):
            owner_id = getattr(owner, field, None)
            if owner_id is not None:
                return f"{field.removesuffix('_id')}:{owner_id}"
        if isinstance(owner, int):
            return f"peer:{owner}"

    address = getattr(unique, "owner_address", None)
    if address:
        return f"address:{address.strip().casefold()}"

    # Telegram may expose only a display name. This fallback is less unique than
    # owner_id, but still prevents repeated visible names within the cooldown.
    name = getattr(unique, "owner_name", None)
    if name:
        normalized_name = " ".join(name.casefold().split())
        return f"name:{normalized_name}"
    return None


def previous_gift_sellers(gift_id: int, unique_id: int) -> list[str]:
    """Return sellers recorded for this exact collectible in earlier listings."""
    rows = db.execute(
        "SELECT seller_key FROM outbox "
        "WHERE gift_id = ? AND unique_id = ? AND seller_key IS NOT NULL "
        "ORDER BY COALESCE(sent_at, created_at) DESC, id DESC LIMIT 10",
        (gift_id, unique_id),
    ).fetchall()
    result = []
    for (seller_key,) in rows:
        if seller_key.startswith("user:") and seller_key not in result:
            result.append(seller_key)
    return result


def cached_seller_profile(seller_key: str) -> dict | None:
    row = db.execute(
        "SELECT user_id, display_name, username, profile_url, is_premium, premium_only, "
        "paid_messages_stars, collectible_count, lookup_error, checked_at, collectible_ids, "
        "paid_messages_checked_at "
        "FROM seller_profiles WHERE seller_key = ?",
        (seller_key,),
    ).fetchone()
    if not row:
        return None
    error_ttl = SELLER_PROFILE_ERROR_TTL_HOURS if row[8] else SELLER_PROFILE_TTL_HOURS
    fresh = db.execute(
        "SELECT 1 FROM seller_profiles WHERE seller_key = ? "
        "AND checked_at >= datetime('now', ?) "
        "AND (collectible_ids IS NOT NULL OR lookup_error IS NOT NULL) LIMIT 1",
        (seller_key, f"-{error_ttl} hours"),
    ).fetchone()
    if not fresh:
        return None
    try:
        collectible_ids = json.loads(row[10])
        if not isinstance(collectible_ids, list):
            collectible_ids = None
    except (TypeError, json.JSONDecodeError):
        collectible_ids = None
    paid_status_fresh = db.execute(
        "SELECT 1 FROM seller_profiles WHERE seller_key = ? AND paid_messages_checked_at "
        ">= datetime('now', ?) LIMIT 1",
        (seller_key, f"-{SELLER_PAID_STATUS_TTL_MINUTES} minutes"),
    ).fetchone() is not None
    return {
        "user_id": row[0],
        "display_name": row[1],
        "username": row[2],
        "profile_url": row[3],
        "is_premium": None if row[4] is None else bool(row[4]),
        "premium_only": None if row[5] is None else bool(row[5]),
        "paid_messages_stars": row[6],
        "collectible_count": row[7],
        "lookup_error": row[8],
        "collectible_ids": collectible_ids,
        "paid_status_fresh": paid_status_fresh,
    }


def save_seller_profile(seller_key: str, profile: dict) -> None:
    with db:
        db.execute(
            "INSERT INTO seller_profiles (seller_key, user_id, display_name, username, profile_url, "
            "is_premium, premium_only, paid_messages_stars, collectible_count, lookup_error, checked_at, "
            "collectible_ids, paid_messages_checked_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, ?, CURRENT_TIMESTAMP) "
            "ON CONFLICT(seller_key) DO UPDATE SET user_id = excluded.user_id, "
            "display_name = excluded.display_name, username = excluded.username, "
            "profile_url = excluded.profile_url, is_premium = excluded.is_premium, "
            "premium_only = excluded.premium_only, paid_messages_stars = excluded.paid_messages_stars, "
            "collectible_count = excluded.collectible_count, lookup_error = excluded.lookup_error, "
            "collectible_ids = excluded.collectible_ids, "
            "paid_messages_checked_at = CURRENT_TIMESTAMP, "
            "checked_at = CURRENT_TIMESTAMP",
            (
                seller_key,
                profile.get("user_id"),
                profile.get("display_name"),
                profile.get("username"),
                profile.get("profile_url"),
                None if profile.get("is_premium") is None else int(profile["is_premium"]),
                None if profile.get("premium_only") is None else int(profile["premium_only"]),
                profile.get("paid_messages_stars"),
                profile.get("collectible_count"),
                profile.get("lookup_error"),
                None if profile.get("collectible_ids") is None else json.dumps(profile["collectible_ids"]),
            ),
        )


def save_seller_paid_status(seller_key: str, profile: dict) -> None:
    with db:
        db.execute(
            "UPDATE seller_profiles SET premium_only = ?, paid_messages_stars = ?, "
            "paid_messages_checked_at = CURRENT_TIMESTAMP WHERE seller_key = ?",
            (
                None if profile.get("premium_only") is None else int(profile["premium_only"]),
                profile.get("paid_messages_stars"),
                seller_key,
            ),
        )


async def ensure_mtproto_connected(client: TelegramClient) -> None:
    if isinstance(client, FailoverMTProtoClient):
        await client.ensure_connected()
        return
    if client.is_connected():
        return
    async with MTPROTO_RECONNECT_LOCK:
        if client.is_connected():
            return
        log.warning("MTProto-сессия отключена; переподключаю Telethon")
        await client.connect()
        if not await client.is_user_authorized():
            await client.disconnect()
            raise MTProtoSessionUnauthorizedError(
                "MTProto-сессия не авторизована; требуется повторный вход"
            )
        log.info("MTProto-сессия восстановлена")


async def telegram_call(client: TelegramClient, request):
    reconnect_delay = 2
    while True:
        try:
            return await client(request)
        except FloodWaitError as e:
            log.warning("FloodWait %s c при MTProto-запросе", e.seconds)
            await asyncio.sleep(e.seconds + 1)
        except MTProtoSessionUnauthorizedError:
            raise
        except (ConnectionError, OSError, asyncio.TimeoutError):
            log.warning("Потеряно соединение MTProto; пробую восстановить", exc_info=True)
            try:
                await ensure_mtproto_connected(client)
            except MTProtoSessionUnauthorizedError:
                raise
            except Exception:
                log.exception("Не удалось восстановить MTProto-сессию; повтор через %s с", reconnect_delay)
                await asyncio.sleep(reconnect_delay)
                reconnect_delay = min(reconnect_delay * 2, 60)
            else:
                reconnect_delay = 2
                await asyncio.sleep(0.5)


async def refresh_cached_paid_status(
    client: TelegramClient,
    seller_key: str,
    profile: dict,
    owner_peer=None,
    owner_entity=None,
) -> dict:
    """Refresh only the contact fee so a recent profile cache cannot hide it."""
    profile = dict(profile)
    profile["paid_messages_stars"] = None
    profile["premium_only"] = None
    try:
        user_id = profile.get("user_id") or getattr(owner_peer, "user_id", None)
        entity = owner_entity or (OWNER_ENTITY_CACHE.get(user_id) if user_id else None)
        if entity is None:
            username = str(profile.get("username") or "").strip().removeprefix("@")
            if username:
                try:
                    entity = await client.get_entity(username)
                except MTProtoSessionUnauthorizedError:
                    raise
                except Exception:
                    entity = None
            if entity is None:
                if user_id is None:
                    raise ValueError("в профиле нет ID пользователя")
                entity = await client.get_entity(types.PeerUser(user_id=user_id))
        if user_id is not None:
            OWNER_ENTITY_CACHE[user_id] = entity
        requirements = await telegram_call(
            client,
            functions.users.GetRequirementsToContactRequest(
                id=[utils.get_input_user(entity)]
            ),
        )
        requirement = next(iter(requirements or []), None)
        requirement_type = type(requirement).__name__
        if requirement_type == "RequirementToContactPaidMessages":
            profile["paid_messages_stars"] = getattr(requirement, "stars_amount", None)
            profile["premium_only"] = False
        elif requirement_type == "RequirementToContactEmpty":
            profile["paid_messages_stars"] = 0
            profile["premium_only"] = False
        elif requirement_type == "RequirementToContactPremium":
            profile["premium_only"] = True
        else:
            raise ValueError("Telegram не вернул условие связи")
    except MTProtoSessionUnauthorizedError:
        raise
    except Exception as error:
        log.warning(
            "Не удалось обновить условие платных сообщений для %s (%s)",
            seller_key,
            type(error).__name__,
        )
    profile["paid_status_fresh"] = True
    save_seller_paid_status(seller_key, profile)
    return profile


async def get_seller_profile(
    client: TelegramClient,
    seller_key: str | None,
    owner_peer=None,
    owner_entity=None,
) -> dict | None:
    """Read public owner details and count visible collectible gifts; cache per seller."""
    if not seller_key:
        return None
    cached = cached_seller_profile(seller_key)
    if cached is not None and cached.get("paid_status_fresh"):
        return cached

    lock = OWNER_PROFILE_LOCKS.setdefault(seller_key, asyncio.Lock())
    async with lock:
        cached = cached_seller_profile(seller_key)
        if cached is not None:
            if cached.get("paid_status_fresh"):
                return cached
            return await refresh_cached_paid_status(
                client, seller_key, cached, owner_peer, owner_entity
            )

        user_id = getattr(owner_peer, "user_id", None)
        if user_id is None and seller_key.startswith("user:"):
            try:
                user_id = int(seller_key.split(":", 1)[1])
            except ValueError:
                user_id = None
        if user_id is None:
            return None

        profile = {
            "user_id": user_id,
            "display_name": None,
            "username": None,
            "profile_url": f"tg://user?id={user_id}",
            "is_premium": None,
            "premium_only": None,
            "paid_messages_stars": None,
            "collectible_count": None,
            "collectible_ids": None,
            "lookup_error": None,
        }
        entity = owner_entity or OWNER_ENTITY_CACHE.get(user_id)
        errors = []
        try:
            if entity is None:
                peer = owner_peer or types.PeerUser(user_id=user_id)
                entity = await client.get_entity(peer)
            OWNER_ENTITY_CACHE[user_id] = entity
        except MTProtoSessionUnauthorizedError:
            raise
        except Exception as e:
            errors.append(f"entity:{type(e).__name__}")

        if entity is not None:
            input_user = utils.get_input_user(entity)
            try:
                requirements = await telegram_call(
                    client,
                    functions.users.GetRequirementsToContactRequest(id=[input_user]),
                )
                requirement = next(iter(requirements or []), None)
                requirement_type = type(requirement).__name__
                if requirement_type == "RequirementToContactPaidMessages":
                    profile["paid_messages_stars"] = getattr(requirement, "stars_amount", None)
                elif requirement_type == "RequirementToContactEmpty":
                    profile["paid_messages_stars"] = 0
                elif requirement_type == "RequirementToContactPremium":
                    profile["premium_only"] = True
                else:
                    raise ValueError("Telegram не вернул условие связи")
            except MTProtoSessionUnauthorizedError:
                raise
            except Exception as e:
                errors.append(f"contact:{type(e).__name__}")

            try:
                full_result = await telegram_call(
                    client, functions.users.GetFullUserRequest(id=input_user)
                )
                full_user = getattr(full_result, "full_user", None)
                users = getattr(full_result, "users", None) or []
                basic_user = next((u for u in users if getattr(u, "id", None) == user_id), entity)
                first_name = getattr(basic_user, "first_name", None) or ""
                last_name = getattr(basic_user, "last_name", None) or ""
                profile["display_name"] = " ".join(part for part in (first_name, last_name) if part).strip() or None
                profile["username"] = getattr(basic_user, "username", None)
                if profile["username"]:
                    profile["profile_url"] = f"https://t.me/{profile['username']}"
                profile["is_premium"] = getattr(basic_user, "premium", None)
                premium_only = getattr(basic_user, "contact_require_premium", None)
                if premium_only is None and full_user is not None:
                    premium_only = getattr(full_user, "contact_require_premium", None)
                if premium_only is not None:
                    profile["premium_only"] = premium_only
                paid_stars = getattr(basic_user, "send_paid_messages_stars", None)
                if isinstance(paid_stars, (int, float)) and paid_stars > 0:
                    profile["paid_messages_stars"] = paid_stars
                elif profile.get("paid_messages_stars") is None and full_user is not None:
                    full_paid_stars = getattr(full_user, "send_paid_messages_stars", None)
                    if isinstance(full_paid_stars, (int, float)) and full_paid_stars > 0:
                        profile["paid_messages_stars"] = full_paid_stars
            except MTProtoSessionUnauthorizedError:
                raise
            except Exception as e:
                errors.append(f"full:{type(e).__name__}")

            # These two filters exclude the regular gifts that can/cannot be
            # upgraded, leaving collectible StarGiftUnique items to count.
            try:
                input_peer = utils.get_input_peer(entity)
                offset = ""
                used_offsets = {offset}
                count = 0
                collectible_ids = []
                while True:
                    saved = await telegram_call(
                        client,
                        functions.payments.GetSavedStarGiftsRequest(
                            peer=input_peer,
                            offset=offset,
                            limit=100,
                            exclude_upgradable=True,
                            exclude_unupgradable=True,
                        ),
                    )
                    for owned in getattr(saved, "gifts", None) or []:
                        if type(getattr(owned, "gift", None)).__name__ == "StarGiftUnique":
                            count += 1
                            unique_id = getattr(owned.gift, "id", None)
                            if unique_id is not None:
                                collectible_ids.append(unique_id)
                            if count > MAX_SELLER_COLLECTIBLES:
                                break
                    if count > MAX_SELLER_COLLECTIBLES:
                        break
                    next_offset = getattr(saved, "next_offset", None)
                    if not next_offset or next_offset in used_offsets:
                        break
                    used_offsets.add(next_offset)
                    offset = next_offset
                    await asyncio.sleep(PAGE_DELAY)
                profile["collectible_count"] = count
                profile["collectible_ids"] = collectible_ids
            except MTProtoSessionUnauthorizedError:
                raise
            except Exception as e:
                errors.append(f"gifts:{type(e).__name__}")

        profile["lookup_error"] = ",".join(errors) or None
        if errors:
            log.debug("Не удалось полностью проверить владельца %s: %s", seller_key, profile["lookup_error"])
        save_seller_profile(seller_key, profile)
        return profile


def _see_tg_get(path: str):
    request = Request(
        f"{SEE_TG_API_BASE}{path}",
        headers={
            "Authorization": f"Bearer {SEE_TG_API_TOKEN}",
            "Accept": "application/json",
            "User-Agent": "TelegramGiftTracker/1.0",
        },
    )
    with urlopen(request, timeout=12) as response:
        return json.load(response), response.headers.get("X-Free-Remaining")


async def lookup_see_tg_owner(client, unique) -> tuple[str, dict] | None:
    """Resolve a missing Telegram owner through see.tg, then verify in Telegram."""
    global SEE_TG_FREE_REMAINING, SEE_TG_FREE_RESET_AT, SEE_TG_API_DISABLED
    global SEE_TG_LAST_REQUEST_AT
    slug = str(getattr(unique, "slug", "") or "").strip()
    if not SEE_TG_API_TOKEN or not slug or SEE_TG_API_DISABLED:
        return None

    async with SEE_TG_API_LOCK:
        reset_due = SEE_TG_FREE_RESET_AT is not None and time.time() >= SEE_TG_FREE_RESET_AT
        if SEE_TG_FREE_REMAINING == 0 and not reset_due:
            return None
        if SEE_TG_FREE_REMAINING is None or reset_due:
            try:
                me, _ = await asyncio.to_thread(_see_tg_get, "/me")
                billing = me.get("result", {}).get("billing", {})
                SEE_TG_FREE_REMAINING = int(billing.get("freeRemainingToday", 0))
                reset_at = billing.get("freeResetsAt")
                SEE_TG_FREE_RESET_AT = (
                    datetime.fromisoformat(reset_at.replace("Z", "+00:00")).timestamp()
                    if isinstance(reset_at, str) else None
                )
                log.info("see.tg API доступен; бесплатных запросов сегодня: %s", SEE_TG_FREE_REMAINING)
            except Exception as error:
                log.warning("Не удалось проверить квоту see.tg API (%s)", type(error).__name__)
                return None
        if SEE_TG_FREE_REMAINING <= 0:
            return None

        delay = 1.05 - (time.monotonic() - SEE_TG_LAST_REQUEST_AT)
        if delay > 0:
            await asyncio.sleep(delay)
        try:
            payload, remaining = await asyncio.to_thread(
                _see_tg_get, f"/gift/{quote(slug, safe='')}"
            )
            SEE_TG_LAST_REQUEST_AT = time.monotonic()
            if remaining is not None:
                SEE_TG_FREE_REMAINING = max(0, int(remaining))
            elif SEE_TG_FREE_REMAINING is not None:
                SEE_TG_FREE_REMAINING = max(0, SEE_TG_FREE_REMAINING - 1)
        except Exception as error:
            code = getattr(error, "code", None)
            if code in {401, 403}:
                SEE_TG_API_DISABLED = True
                SEE_TG_FREE_REMAINING = 0
            elif code == 402:
                SEE_TG_FREE_REMAINING = 0
                now = datetime.now(timezone.utc)
                SEE_TG_FREE_RESET_AT = now.replace(
                    hour=0, minute=0, second=0, microsecond=0
                ).timestamp() + 86400
            elif code == 429:
                SEE_TG_FREE_REMAINING = 0
                SEE_TG_FREE_RESET_AT = time.time() + 60
            log.warning("Ошибка запроса владельца %s через see.tg (%s)", slug, code or type(error).__name__)
            return None

    gift = (payload.get("result") or {}).get("gift") or {}
    owner = gift.get("owner") or {}
    username = str(owner.get("username") or "").strip().removeprefix("@")
    raw_user_id = owner.get("telegramId")
    try:
        user_id = int(raw_user_id)
    except (TypeError, ValueError):
        user_id = None
    if (
        not payload.get("ok")
        or gift.get("slug", "").casefold() != slug.casefold()
        or owner.get("seeType") != "public"
        or owner.get("telegramType") != "user"
        or user_id is None
        or not re.fullmatch(r"[A-Za-z0-9_]{5,32}", username)
    ):
        log.info("see.tg не вернул публичный Telegram-профиль для лота %s", slug)
        return None

    try:
        entity = await client.get_entity(username)
        if not isinstance(entity, types.User) or entity.id != user_id:
            log.info("Username из see.tg не совпал с Telegram ID для лота %s", slug)
            return None
        saved = await telegram_call(
            client,
            functions.payments.GetSavedStarGiftsRequest(
                peer=entity,
                offset="",
                limit=100,
                exclude_upgradable=True,
                exclude_unupgradable=True,
                exclude_hosted=True,
            ),
        )
        for item in getattr(saved, "gifts", None) or []:
            owned = getattr(item, "gift", None)
            if (
                getattr(owned, "id", None) == getattr(unique, "id", None)
                and str(getattr(owned, "slug", "")).casefold() == slug.casefold()
            ):
                OWNER_ENTITY_CACHE[user_id] = entity
                profile = await get_seller_profile(
                    client,
                    f"user:{user_id}",
                    owner_peer=types.PeerUser(user_id=user_id),
                    owner_entity=entity,
                )
                if profile:
                    profile = dict(profile)
                    profile["data_source"] = "see.tg"
                    log.info("Владелец лота %s найден через see.tg и подтверждён Telegram", slug)
                    return f"user:{user_id}", profile
                return None
        log.info("Подарок %s не найден в первых 100 публичных подарках кандидата see.tg", slug)
    except Exception as error:
        log.debug("Не удалось подтвердить владельца %s из see.tg (%s)", slug, type(error).__name__)
    return None


def seller_has_paid_messages(profile: dict | None) -> bool:
    if not profile:
        return False
    paid_stars = profile.get("paid_messages_stars")
    return isinstance(paid_stars, (int, float)) and paid_stars > 0


def premium_emoji(fallback: str, use_custom: bool = False) -> str:
    """Use a matching custom emoji from the selected pack when available."""
    if not use_custom:
        return fallback
    for emoji_id, alt, pack_name in PREMIUM_EMOJIS:
        if pack_name == PREMIUM_EMOJI_PACK and alt == fallback:
            return f'<tg-emoji emoji-id="{emoji_id}">{escape(alt)}</tg-emoji>'
    return ""


def card_emoji(slot: str, fallback: str | None = None) -> str:
    """Return the custom emoji assigned to one fixed card position."""
    fallback = fallback or EMOJI_SLOT_FALLBACKS[slot]
    assigned = ADMIN_EMOJI_SLOTS.get(slot)
    if assigned is not None:
        emoji_id, alt = assigned
        if not emoji_id:
            return ""
        return f'<tg-emoji emoji-id="{emoji_id}">{escape(alt)}</tg-emoji>'
    return premium_emoji(fallback, use_custom=True)


def slot_custom_emoji_id(slot: str) -> str | None:
    assigned = ADMIN_EMOJI_SLOTS.get(slot)
    return assigned[0] if assigned and assigned[0] else None


def seller_public_contact_url(profile: dict | None) -> str | None:
    """Require a public username for listings visible to other Telegram users."""
    username = str((profile or {}).get("username") or "").strip().removeprefix("@")
    if re.fullmatch(r"[A-Za-z0-9_]{5,32}", username):
        return f"https://t.me/{username}"
    return None


def seller_contact_url(profile: dict | None, seller_key: str | None) -> str | None:
    """Build a contact link from a public username, falling back to the user ID."""
    public_url = seller_public_contact_url(profile)
    if public_url:
        return public_url

    user_id = (profile or {}).get("user_id")
    if user_id is None and seller_key and seller_key.startswith("user:"):
        try:
            user_id = int(seller_key.split(":", 1)[1])
        except ValueError:
            user_id = None
    if isinstance(user_id, int) and user_id > 0:
        return f"tg://user?id={user_id}"
    return None


def seller_collectible_count(profile: dict | None, listing_unique_id: int | None) -> int | None:
    if not profile:
        return None
    count = profile.get("collectible_count")
    if count is None or listing_unique_id is None:
        return count
    ids = profile.get("collectible_ids")
    if ids is not None:
        return count if listing_unique_id in ids else count + 1
    # The active marketplace lot is known to be a collectible. If the profile
    # lookup failed, avoid displaying zero, but don't guess above a positive count.
    return max(count, 1)


def seller_info_html(profile: dict | None, seller_key: str | None, seed: int,
                     fallback_name: str | None = None, owner_peer=None,
                     listing_unique_id: int | None = None) -> str:
    user_id = getattr(owner_peer, "user_id", None)
    if user_id is None and seller_key and seller_key.startswith("user:"):
        try:
            user_id = int(seller_key.split(":", 1)[1])
        except ValueError:
            user_id = None

    if profile:
        name = profile.get("display_name") or profile.get("username") or fallback_name or "Профиль владельца"
        url = profile.get("profile_url") or (f"tg://user?id={user_id}" if user_id else None)
        nft_count = seller_collectible_count(profile, listing_unique_id)
        if nft_count is None:
            nft_text = "не удалось проверить"
        elif nft_count > MAX_SELLER_COLLECTIBLES:
            nft_text = f"{MAX_SELLER_COLLECTIBLES + 1}+"
        else:
            nft_text = str(nft_count)
        premium = profile.get("is_premium")
        premium_text = "есть" if premium is True else "нет" if premium is False else "не удалось проверить"
        premium_only = profile.get("premium_only")
        paid_stars = profile.get("paid_messages_stars")
        if premium_only:
            message_text = "только для пользователей Premium"
            if paid_stars and paid_stars > 0:
                message_text += f"; платные сообщения: {paid_stars} звёзд"
        elif paid_stars and paid_stars > 0:
            message_text = f"платные: {paid_stars} звёзд за сообщение"
        elif paid_stars == 0:
            message_text = "бесплатные"
        else:
            message_text = "не удалось проверить"
    else:
        name = fallback_name or "не удалось определить"
        url = f"tg://user?id={user_id}" if user_id else None
        nft_text = "не удалось проверить"
        premium_text = "не удалось проверить"
        message_text = "не удалось проверить"

    safe_name = escape(name)
    if url:
        owner_html = f'<a href="{escape(url, quote=True)}">{safe_name}</a>'
    else:
        owner_html = safe_name
    if profile is None and user_id is None:
        return (
            f"\n\n👤 <b>{OWNER_INFO_MARKER}</b> {owner_html}"
            "\nℹ️ Проверка владельца: Telegram не передал ID профиля; NFT, Premium "
            "и личные сообщения недоступны"
        )
    return (
        f"\n\n👤 <b>{OWNER_INFO_MARKER}</b> {owner_html}"
        f"\n📦 Коллекционные NFT у владельца (включая этот лот): <b>{escape(nft_text)}</b>"
        f"\n⭐ Telegram Premium: <b>{escape(premium_text)}</b>"
        f"\n💬 Сообщения владельцу: <b>{escape(message_text)}</b>"
    )


def strip_custom_emoji_tags(text: str) -> str:
    return re.sub(
        r'<tg-emoji\s+emoji-id="\d+">(.*?)</tg-emoji>',
        r"\1",
        text,
        flags=re.DOTALL,
    )


def extract_custom_emoji_entities(message: Message) -> list[tuple[str, str]]:
    """Return (custom emoji id, exact fallback text) from a Telegram message."""
    source_text = message.text or message.caption or ""
    entities = message.entities if message.text is not None else message.caption_entities
    if not source_text or not entities:
        return []

    encoded_text = source_text.encode("utf-16-le")
    found: list[tuple[str, str]] = []
    for entity in entities:
        entity_type = getattr(entity, "type", None)
        entity_type = getattr(entity_type, "value", entity_type)
        emoji_id = getattr(entity, "custom_emoji_id", None)
        if entity_type != "custom_emoji" or not emoji_id:
            continue
        start = entity.offset * 2
        end = (entity.offset + entity.length) * 2
        try:
            alt = encoded_text[start:end].decode("utf-16-le")
        except UnicodeDecodeError:
            continue
        if alt:
            found.append((str(emoji_id), alt))
    return found


def normalize_message_emoji_layout(text: str) -> str:
    """Apply the selected pack consistently, including to queued posts."""
    lines = [
        line for line in strip_custom_emoji_tags(text).splitlines()
        if not re.search(r"(?:^|\s)(?:Модель|Фон|Символ):", line)
        and "Проверяйте условия связи в Telegram перед обращением" not in line
    ]
    if lines:
        title = re.search(r"<b>.*?</b>", lines[0])
        if title:
            gift = card_emoji("title")
            sparkle = card_emoji("accent")
            lines[0] = f"{gift} {title.group(0)} {sparkle}"

    for index in range(1, len(lines)):
        line = lines[index]
        if "Продавец:" in line:
            marker_end = line.find("</b>", line.find("Продавец:"))
            suffix = line[marker_end + 4:].strip() if marker_end >= 0 else ""
            seller_emoji = card_emoji("seller")
            lines[index] = f"<b>Продавец:</b> {suffix} {seller_emoji}".rstrip()
        elif (
            "Коллекционные NFT в профиле:" in line
            or "Коллекционные NFT у владельца (включая этот лот):" in line
        ):
            field = line[line.find("Коллекционные NFT"):].strip()
            lines[index] = f"{card_emoji('collection')} {field}"
        elif "Telegram Premium:" in line:
            field = line[line.find("Telegram Premium:"):].strip()
            field = field.replace("✅", "").strip()
            lines[index] = f"{card_emoji('premium')} {field}"
        elif "Сообщения владельцу:" in line:
            field = line[line.find("Сообщения владельцу:"):].strip()
            field = re.sub(r"⭐\ufe0f?", "звёзд", field)
            lines[index] = f"{card_emoji('messages')} {field}"
        else:
            price = re.search(r"<b>.*?</b>", line)
            if price:
                price_html = re.sub(
                    r"⭐\ufe0f?",
                    lambda _: card_emoji("stars"),
                    price.group(0),
                )
                price_html = re.sub(
                    r"\b(?:TON|GRAM)\b",
                    lambda _: f"GRAM{card_emoji('ton')}",
                    price_html,
                    flags=re.IGNORECASE,
                )
                money = card_emoji("price")
                suffix = card_emoji("price_suffix")
                lines[index] = f"{money} {price_html} {suffix}".strip()
    return "\n".join(lines)


def rich_listing_message(text: str) -> str:
    """Turn the queued legacy HTML card into a structured Rich Message."""
    lines = text.splitlines()
    title_line = next((line for line in lines if line.strip()), "")
    title = title_line.strip()
    if "<b>" not in title:
        title = escape(re.sub(r"<[^>]+>", "", title_line).strip() or "Новый лот")

    attributes: list[tuple[str, str]] = []
    seller_rows: list[tuple[str, str]] = []
    price_html = ""
    extra_lines: list[str] = []
    for line in lines:
        line = line.strip()
        if not line or line == title_line.strip():
            continue
        attribute_prefix = r'(?P<icon><tg-emoji emoji-id="\d+">.*?</tg-emoji>|🧩|🌈|💫)'
        attribute = re.match(
            rf"{attribute_prefix}\s*(?P<label>Модель|Фон|Символ):\s*(?P<value>.*)",
            line,
        )
        if attribute:
            attributes.append((
                f"{attribute.group('icon')} {attribute.group('label')}",
                attribute.group("value"),
            ))
            continue
        price_prefix = re.match(
            r'(?:(?:<tg-emoji emoji-id="\d+">.*?</tg-emoji>|💰)\s*)?<b>\s*(?:≈\s*)?\d',
            line,
        )
        if price_prefix or "💸" in line:
            price_html = line
            continue
        if "Продавец:" in line:
            match = re.search(r"<b>Продавец:</b>\s*(.*)", line)
            if match:
                icon_match = re.match(r'(<tg-emoji emoji-id="\d+">.*?</tg-emoji>|👤)\s*', line)
                icon = icon_match.group(1) if icon_match else ""
                seller_rows.append((f"{icon} Владелец".strip(), match.group(1)))
            continue
        profile_check = re.search(r"Проверка владельца:\s*(.*)", line)
        if profile_check:
            icon_match = re.match(r'(<tg-emoji emoji-id="\d+">.*?</tg-emoji>|ℹ️)\s*', line)
            icon = icon_match.group(1) if icon_match else ""
            seller_rows.append((f"{icon} Проверка владельца".strip(), profile_check.group(1)))
            continue
        profile_row = re.search(
            r"(?P<label>Коллекционные NFT в профиле|"
            r"Коллекционные NFT у владельца \(включая этот лот\)|"
            r"Telegram Premium|Сообщения владельцу):\s*(?P<value><b>.*?</b>)",
            line,
        )
        if profile_row:
            labels = {
                "Коллекционные NFT в профиле": "Коллекционные NFT",
                "Коллекционные NFT у владельца (включая этот лот)": "NFT владельца (с лотом)",
                "Telegram Premium": "Premium",
                "Сообщения владельцу": "Личные сообщения",
            }
            icon_match = re.match(r'(<tg-emoji emoji-id="\d+">.*?</tg-emoji>|🎁|⭐️?|💬)\s*', line)
            icon = icon_match.group(1) if icon_match else ""
            seller_rows.append((
                f"{icon} {labels[profile_row.group('label')]}".strip(),
                profile_row.group("value"),
            ))
            continue
        extra_lines.append(line)

    rows = attributes + seller_rows
    table_html = ""
    if rows:
        table_rows = ["<tr><th>Параметр</th><th>Значение</th></tr>"]
        table_rows.extend(f"<tr><td>{label}</td><td>{value}</td></tr>" for label, value in rows)
        table_html = "<h3>Детали лота</h3><table bordered striped compact>" + "".join(table_rows) + "</table>"

    extra_html = "".join(f"<p>{line}</p>" for line in extra_lines)
    price_block = f"<p>{price_html}</p>" if price_html else ""
    return f"<h2>{title}</h2>{price_block}{table_html}{extra_html}"


async def load_premium_emoji_packs(client: TelegramClient) -> int:
    """Load custom emoji from the one selected public Telegram pack."""
    global PREMIUM_EMOJIS
    PREMIUM_EMOJIS = []
    try:
        me = await client.get_me()
    except MTProtoSessionUnauthorizedError:
        raise
    except Exception:
        log.warning("Не удалось определить Premium MTProto-сессии; проверю доступность наборов эмодзи")
        me = None
    session_premium = bool(getattr(me, "premium", False))

    try:
        result = await telegram_call(
            client,
            functions.messages.GetStickerSetRequest(
                stickerset=types.InputStickerSetShortName(short_name=PREMIUM_EMOJI_PACK), hash=0
            ),
        )
    except MTProtoSessionUnauthorizedError:
        raise
    except Exception as e:
        log.warning("Не удалось загрузить тематические custom emoji: %s", type(e).__name__)
        return 0

    for document in getattr(result, "documents", None) or []:
        for attribute in getattr(document, "attributes", None) or []:
            if type(attribute).__name__ != "DocumentAttributeCustomEmoji":
                continue
            if getattr(attribute, "free", False):
                continue
            alt = getattr(attribute, "alt", None)
            document_id = getattr(document, "id", None)
            if alt and document_id:
                PREMIUM_EMOJIS.append((str(document_id), alt, PREMIUM_EMOJI_PACK))

    log.info(
        "Загружено %s premium custom emoji из набора %s; Premium MTProto-сессии: %s",
        len(PREMIUM_EMOJIS),
        PREMIUM_EMOJI_PACK,
        "есть" if session_premium else "нет",
    )
    return len(PREMIUM_EMOJIS)


def seller_suppressed(seller_key: str) -> bool:
    cooldown = f"-{SELLER_COOLDOWN_HOURS:g} hours"
    if SELLER_COOLDOWN_HOURS <= 0:
        return False
    recent_post = db.execute(
        "SELECT 1 FROM seller_posts WHERE seller_key = ? AND posted_at >= datetime('now', ?) LIMIT 1",
        (seller_key, cooldown),
    ).fetchone()
    if recent_post:
        return True
    recent_or_pending = db.execute(
        "SELECT 1 FROM outbox WHERE seller_key = ? AND "
        "(status = 'pending' OR (status = 'sent' AND sent_at >= datetime('now', ?))) LIMIT 1",
        (seller_key, cooldown),
    ).fetchone()
    return recent_or_pending is not None


def persist_listings(
    gift_id: int,
    listings: list[tuple[int, int, str, int, int, str, str | None, str | None]],
    notify: bool,
) -> int:
    """Сохраняет дедупликацию и outbox одной транзакцией, чтобы не терять новые лоты."""
    inserted = 0
    with db:
        for unique_id, legacy_price, price_key, price, tier, text, url, seller_key in listings:
            cur = db.execute(
                "INSERT OR IGNORE INTO seen_prices VALUES (?, ?, ?)",
                (gift_id, unique_id, price_key),
            )
            if cur.rowcount != 1:
                continue
            inserted += 1
            # Оставляем совместимость с таблицей seen старой версии и используем
            # её для бесшумного переноса уже увиденных до обновления GRAM-лотов.
            db.execute(
                "INSERT OR IGNORE INTO seen VALUES (?, ?, ?)",
                (gift_id, unique_id, legacy_price),
            )
            if notify:
                # Without an identity we cannot enforce the no-repeat rule.
                if not seller_key:
                    continue
                if seller_suppressed(seller_key):
                    continue
                db.execute(
                    "INSERT OR IGNORE INTO outbox "
                    "(gift_id, unique_id, price_key, price, tier, text, url, seller_key) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (gift_id, unique_id, price_key, price, tier, text, url, seller_key),
                )
    return inserted


def migrated_seen_price_keys(
    gift_id: int,
    listings: list[tuple[int, int, str, int, int, str, str | None, str | None]],
) -> set[tuple[int, str]]:
    """Переносит в новую дедупликацию уже виденные лоты старой версии."""
    unique_ids = list({record[0] for record in listings})
    current = seen_price_keys(gift_id, unique_ids)
    legacy = legacy_seen_pairs(gift_id, unique_ids)
    migrated = [
        record
        for record in listings
        if (record[0], record[2]) not in current and (record[0], record[1]) in legacy
    ]
    if migrated:
        persist_listings(gift_id, migrated, notify=False)
        current.update((record[0], record[2]) for record in migrated)
    return current


def is_warmed(gift_id: int) -> bool:
    return db.execute("SELECT 1 FROM warmed WHERE gift_id = ?", (gift_id,)).fetchone() is not None


def set_warmed(gift_id: int) -> None:
    db.execute("INSERT OR IGNORE INTO warmed VALUES (?)", (gift_id,))
    db.commit()


def cached_stars_per_ton() -> float | None:
    row = db.execute("SELECT value FROM rate_cache WHERE name = 'stars_per_ton'").fetchone()
    return float(row[0]) if row else None


def save_stars_per_ton(value: float) -> None:
    with db:
        db.execute(
            "INSERT INTO rate_cache (name, value, updated_at) VALUES ('stars_per_ton', ?, CURRENT_TIMESTAMP) "
            "ON CONFLICT(name) DO UPDATE SET value = excluded.value, updated_at = CURRENT_TIMESTAMP",
            (value,),
        )


def next_outbox_item(last_gift_id: int | None = None, consecutive: int = 0):
    base_query = (
        "SELECT id, gift_id, unique_id, tier, text, url, seller_key FROM outbox "
        "WHERE status = 'pending' AND seller_key IS NOT NULL"
    )
    if last_gift_id is not None:
        if consecutive < MAX_CONSECUTIVE_PER_COLLECTION:
            row = db.execute(
                base_query + " AND gift_id = ? ORDER BY id DESC LIMIT 1",
                (last_gift_id,),
            ).fetchone()
        else:
            row = db.execute(
                base_query + " AND gift_id != ? ORDER BY id DESC LIMIT 1",
                (last_gift_id,),
            ).fetchone()
        if row is not None:
            return row
        # После лимита ждём следующую коллекцию или завершение полного обхода.
        # На границе обхода поллер сбросит серию, чтобы очередь не зависла,
        # если новых подходящих лотов пока есть только в одной коллекции.
        if consecutive >= MAX_CONSECUTIVE_PER_COLLECTION:
            return None
    # Fresh listings are time-sensitive; serve the newest enqueued items first.
    return db.execute(base_query + " ORDER BY id DESC LIMIT 1").fetchone()


def mark_outbox_sent(outbox_id: int) -> float:
    with db:
        row = db.execute(
            "SELECT seller_key, MAX(0, (julianday('now') - julianday(created_at)) * 86400) "
            "FROM outbox WHERE id = ?",
            (outbox_id,),
        ).fetchone()
        db.execute(
            "UPDATE outbox SET status = 'sent', sent_at = CURRENT_TIMESTAMP, last_error = NULL "
            "WHERE id = ?",
            (outbox_id,),
        )
        if row and row[0]:
            db.execute(
                "INSERT INTO seller_posts (seller_key, posted_at) VALUES (?, CURRENT_TIMESTAMP) "
                "ON CONFLICT(seller_key) DO UPDATE SET posted_at = excluded.posted_at",
                (row[0],),
            )
        return float(row[1] or 0) if row else 0.0


async def enrich_outbox_sellers(client: TelegramClient) -> tuple[int, int]:
    """Find seller identities for queued/recently sent legacy rows via resale listings."""
    cutoff = f"-{SELLER_COOLDOWN_HOURS:g} hours"
    rows = db.execute(
        "SELECT gift_id, unique_id FROM outbox WHERE seller_key IS NULL AND "
        "(status = 'pending' OR (status = 'sent' AND sent_at >= datetime('now', ?)))",
        (cutoff,),
    ).fetchall()
    targets: dict[int, set[int]] = {}
    for gift_id, unique_id in rows:
        targets.setdefault(gift_id, set()).add(unique_id)

    resolved = 0
    unresolved = 0
    for gift_id, remaining in targets.items():
        offset = ""
        used_offsets = {offset}
        pages_scanned = 0
        while remaining and pages_scanned < SELLER_LOOKUP_MAX_PAGES:
            try:
                res = await telegram_call(
                    client,
                    functions.payments.GetResaleStarGiftsRequest(
                        gift_id=gift_id, offset=offset, limit=PAGE_LIMIT
                    ),
                )
            except FloodWaitError as e:
                log.warning("FloodWait %s c при поиске продавцов для очереди", e.seconds)
                await asyncio.sleep(e.seconds + 1)
                continue
            pages_scanned += 1

            matches = []
            for unique in getattr(res, "gifts", None) or []:
                uid = getattr(unique, "id", None)
                seller_key = listing_seller_key(unique)
                if uid in remaining and seller_key:
                    matches.append((seller_key, gift_id, uid))
                    remaining.remove(uid)
            if matches:
                with db:
                    db.executemany(
                        "UPDATE outbox SET seller_key = ? WHERE gift_id = ? AND unique_id = ? "
                        "AND seller_key IS NULL",
                        matches,
                    )
                resolved += len(matches)

            next_offset = getattr(res, "next_offset", None)
            if (
                not remaining
                or not next_offset
                or next_offset in used_offsets
                or pages_scanned >= SELLER_LOOKUP_MAX_PAGES
            ):
                break
            used_offsets.add(next_offset)
            offset = next_offset
            await asyncio.sleep(PAGE_DELAY)
        unresolved += len(remaining)
        await asyncio.sleep(PER_GIFT_DELAY)

    # Rebuild the cooldown index from any recently sent legacy rows now enriched.
    recent_sent = db.execute(
        "SELECT seller_key, MAX(sent_at) FROM outbox WHERE seller_key IS NOT NULL "
        "AND status = 'sent' AND sent_at >= datetime('now', ?) GROUP BY seller_key",
        (cutoff,),
    ).fetchall()
    with db:
        db.executemany(
            "INSERT INTO seller_posts (seller_key, posted_at) VALUES (?, ?) "
            "ON CONFLICT(seller_key) DO UPDATE SET posted_at = "
            "CASE WHEN excluded.posted_at > seller_posts.posted_at "
            "THEN excluded.posted_at ELSE seller_posts.posted_at END",
            recent_sent,
        )
    return resolved, unresolved


def deduplicate_pending_sellers() -> tuple[int, int]:
    """Keep at most one queued listing per seller, honoring recent sent posts."""
    if SELLER_COOLDOWN_HOURS <= 0:
        return 0, 0
    cutoff = f"-{SELLER_COOLDOWN_HOURS:g} hours"
    blocked = {
        row[0]
        for row in db.execute(
            "SELECT seller_key FROM seller_posts WHERE posted_at >= datetime('now', ?)",
            (cutoff,),
        )
    }
    pending = db.execute(
        "SELECT id, seller_key FROM outbox WHERE status = 'pending' ORDER BY id"
    ).fetchall()
    skipped = 0
    unknown = 0
    with db:
        for outbox_id, seller_key in pending:
            if not seller_key:
                reason = "Продавец не найден в Telegram; пропущено для защиты от повторов"
                unknown += 1
            elif seller_key in blocked:
                reason = "Уже есть пост этого продавца в пределах интервала дедупликации"
            else:
                blocked.add(seller_key)
                continue
            db.execute(
                "UPDATE outbox SET status = 'skipped', last_error = ? WHERE id = ?",
                (reason, outbox_id),
            )
            skipped += 1
    return skipped, unknown


def mark_outbox_attempt(outbox_id: int, error: str) -> int:
    with db:
        db.execute(
            "UPDATE outbox SET attempts = attempts + 1, last_error = ? WHERE id = ?",
            (error[:1000], outbox_id),
        )
        row = db.execute("SELECT attempts FROM outbox WHERE id = ?", (outbox_id,)).fetchone()
    return int(row[0]) if row else 1


def mark_outbox_failed(outbox_id: int, error: str) -> None:
    with db:
        db.execute(
            "UPDATE outbox SET status = 'failed', attempts = attempts + 1, last_error = ? WHERE id = ?",
            (error[:1000], outbox_id),
        )


def update_outbox_text(outbox_id: int, text: str) -> None:
    with db:
        db.execute("UPDATE outbox SET text = ? WHERE id = ?", (text, outbox_id))


def mark_outbox_skipped(outbox_id: int, reason: str) -> None:
    with db:
        db.execute(
            "UPDATE outbox SET status = 'skipped', last_error = ? WHERE id = ?",
            (reason[:1000], outbox_id),
        )


def has_pending_outbox() -> bool:
    return db.execute("SELECT 1 FROM outbox WHERE status = 'pending' LIMIT 1").fetchone() is not None


def failed_outbox_count() -> int:
    row = db.execute("SELECT COUNT(*) FROM outbox WHERE status = 'failed'").fetchone()
    return int(row[0])


def retry_failed_outbox() -> int:
    with db:
        cur = db.execute(
            "UPDATE outbox SET status = 'pending', last_error = NULL WHERE status = 'failed'"
        )
    return cur.rowcount


# ---------- Разбор лота ----------

def parse_price_stars(unique, stars_per_ton: float) -> int | None:
    """Достаём цену в звёздах или оцениваем GRAM-цену по актуальному курсу."""
    amounts = getattr(unique, "resell_amount", None)
    if not amounts:
        return None
    stars = None
    ton = None
    for a in amounts:
        name = type(a).__name__
        if name == "StarsTonAmount":
            ton = a.amount / 1_000_000_000
        elif name == "StarsAmount":
            stars = a.amount
    if stars is not None:
        return int(stars)
    if ton is not None:
        return int(ton * stars_per_ton)
    return None


def parse_price_ton(unique) -> float | None:
    for a in getattr(unique, "resell_amount", None) or []:
        if type(a).__name__ == "StarsTonAmount":
            return a.amount / 1_000_000_000
    return None


def listing_price_key(unique) -> str | None:
    """Стабильный ключ цены в исходной валюте; не зависит от курса GRAM."""
    amounts = getattr(unique, "resell_amount", None) or []
    for amount in amounts:
        if type(amount).__name__ == "StarsAmount":
            return f"stars:{float(amount.amount)!r}"
    for amount in amounts:
        if type(amount).__name__ == "StarsTonAmount":
            return f"ton:{int(amount.amount)}"
    return None


def attr_name(unique, kind: str) -> str | None:
    for a in getattr(unique, "attributes", None) or []:
        if type(a).__name__ == f"StarGiftAttribute{kind}":
            return getattr(a, "name", None)
    return None


def tier_index(price_stars: int) -> int:
    for i, (_, lo, hi) in enumerate(TIERS):
        if lo <= price_stars < hi:
            return i
    return len(TIERS) - 1


def has_black_backdrop(unique) -> bool:
    for attribute in getattr(unique, "attributes", None) or []:
        if type(attribute).__name__ != "StarGiftAttributeBackdrop":
            continue
        name = (getattr(attribute, "name", "") or "").casefold().replace("ё", "е")
        return "black" in name or "черн" in name
    return False


def listing_topic_index(unique, price_stars: int) -> int:
    if has_black_backdrop(unique):
        return BLACK_BACKDROP_TOPIC_INDEX
    return tier_index(price_stars)


def build_message(
    unique,
    price_stars: int,
    seller_key: str | None = None,
    owner_profile: dict | None = None,
) -> tuple[str, str | None]:
    title = escape(getattr(unique, "title", None) or "Gift")
    num = getattr(unique, "num", "?")
    slug = getattr(unique, "slug", None)
    ton = parse_price_ton(unique)
    seed = getattr(unique, "id", 0) or getattr(unique, "num", 0) or 0
    gift_emoji = premium_emoji("🎁", use_custom=True)

    lines = [f"{gift_emoji} <b>{title} #{num}</b> ✨"]
    price = f"{price_stars:,} ⭐".replace(",", " ")
    has_star_price = any(
        type(amount).__name__ == "StarsAmount"
        for amount in getattr(unique, "resell_amount", None) or []
    )
    if ton and not has_star_price:
        price = f"≈ {price} ({ton:g} GRAM)"
    elif ton:
        price += f" (≈ {ton:g} GRAM)"
    lines.append(f"\n💰 <b>{price}</b> 💸")

    owner_peer = getattr(unique, "owner_id", None)
    owner_name = getattr(unique, "owner_name", None)
    lines.append(seller_info_html(
        owner_profile,
        seller_key,
        seed,
        owner_name,
        owner_peer,
        getattr(unique, "id", None),
    ))
    if owner_profile and owner_profile.get("data_source") == "see.tg":
        lines.append('Источник данных о владельце: <a href="https://see.tg">see.tg</a>')
    elif owner_profile and owner_profile.get("data_source") == "previous_listing":
        lines.append("Владелец указан в предыдущем объявлении; проверьте, что он ещё актуален.")

    url = f"https://t.me/nft/{slug}" if slug else None
    return "\n".join(lines), url


def tl_json_to_python(value):
    """Преобразует JSONValue из Telegram app config в обычные типы Python."""
    if isinstance(value, dict):
        return {key: tl_json_to_python(item) for key, item in value.items()}
    if isinstance(value, list):
        return [tl_json_to_python(item) for item in value]

    kind = type(value).__name__.lower()
    if kind == "jsonobject":
        return {item.key: tl_json_to_python(item.value) for item in value.value}
    if kind == "jsonarray":
        return [tl_json_to_python(item) for item in value.value]
    if kind in {"jsonstring", "jsonnumber", "jsonbool"}:
        return value.value
    if kind == "jsonnull":
        return None
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    raise TypeError(f"Неизвестный тип Telegram JSONValue: {type(value).__name__}")


def fetch_ton_usd() -> float:
    request = Request(
        "https://api.coinpaprika.com/v1/tickers/toncoin-the-open-network",
        headers={"User-Agent": "gift-tracker/1.0"},
    )
    with urlopen(request, timeout=10) as response:
        payload = json.loads(response.read())
    ton_data = payload["quotes"]["USD"]
    price = float(ton_data["price"])
    if not math.isfinite(price) or price <= 0:
        raise ValueError("Источник вернул некорректную цену GRAM")
    updated_at = datetime.fromisoformat(payload["last_updated"].replace("Z", "+00:00")).timestamp()
    if time.time() - updated_at > RATE_REFRESH_SEC * 3:
        raise ValueError("Источник вернул устаревшую цену GRAM")
    return price


async def refresh_stars_per_ton(client: TelegramClient) -> float:
    """Курс-приближение по стоимости покупки Stars и текущей цене GRAM в USD."""
    try:
        response = await telegram_call(client, functions.help.GetAppConfigRequest(hash=0))
        config = tl_json_to_python(response.config)
        stars_usd_per_1000 = float(config["stars_usd_sell_rate_x1000"])
        ton_usd = await asyncio.to_thread(fetch_ton_usd)
        if not math.isfinite(stars_usd_per_1000) or stars_usd_per_1000 <= 0:
            raise ValueError("Telegram вернул некорректный курс Stars/USD")
        rate = ton_usd * 1000 / stars_usd_per_1000
        if not math.isfinite(rate) or rate <= 0:
            raise ValueError("Не удалось вычислить курс Stars/GRAM")
        save_stars_per_ton(rate)
        log.info("Обновлён ориентировочный курс: %.2f звёзд/GRAM", rate)
        return rate
    except MTProtoSessionUnauthorizedError:
        raise
    except Exception:
        cached = cached_stars_per_ton()
        if cached and math.isfinite(cached) and cached > 0:
            log.warning("Не удалось обновить курс; использую сохранённый %.2f звёзд/GRAM", cached, exc_info=True)
            return cached
        log.warning(
            "Не удалось получить курс; использую STARS_PER_GRAM_FALLBACK=%.2f",
            STARS_PER_GRAM_FALLBACK,
            exc_info=True,
        )
        return STARS_PER_TON_FALLBACK


# ---------- Отправка (очередь + троттлинг) ----------

async def sender(
    bots: list[Bot],
    client: TelegramClient,
    wakeup: asyncio.Event,
    collection_round_done: asyncio.Event,
    topics: list[int],
    tracker_enabled: asyncio.Event,
):
    last_gift_id: int | None = None
    consecutive_from_collection = 0
    next_bot_index = 0
    while True:
        await tracker_enabled.wait()
        # Clear before querying so an enqueue between the query and wait cannot
        # be lost. The poller also signals at the end of each full collection pass.
        wakeup.clear()
        row = next_outbox_item(last_gift_id, consecutive_from_collection)
        if row is None:
            if (
                last_gift_id is not None
                and consecutive_from_collection >= MAX_CONSECUTIVE_PER_COLLECTION
            ):
                if collection_round_done.is_set():
                    collection_round_done.clear()
                    last_gift_id = None
                    consecutive_from_collection = 0
                    continue
                wake_task = asyncio.create_task(wakeup.wait())
                round_task = asyncio.create_task(collection_round_done.wait())
                _, pending = await asyncio.wait(
                    (wake_task, round_task), return_when=asyncio.FIRST_COMPLETED
                )
                for task in pending:
                    task.cancel()
                await asyncio.gather(*pending, return_exceptions=True)
                if collection_round_done.is_set():
                    collection_round_done.clear()
                    last_gift_id = None
                    consecutive_from_collection = 0
            else:
                await wakeup.wait()
            continue

        outbox_id, gift_id, unique_id, tier, text, url, seller_key = row
        bot = bots[next_bot_index]
        try:
            seller_profile = await get_seller_profile(client, seller_key)
        except MTProtoSessionUnauthorizedError as error:
            tracker_enabled.clear()
            wakeup.set()
            log.critical("Очередь поставлена на паузу: резервные MTProto-сессии закончились (%s)", error)
            continue
        if not tracker_enabled.is_set():
            continue
        if not seller_public_contact_url(seller_profile):
            mark_outbox_skipped(outbox_id, "У продавца нет публичного username для связи")
            log.info("Лот %s пропущен: нет публичного username продавца", outbox_id)
            continue
        if seller_has_paid_messages(seller_profile):
            mark_outbox_skipped(outbox_id, "У продавца включены платные личные сообщения")
            log.info("Лот %s пропущен: у продавца платные личные сообщения", outbox_id)
            continue
        collectible_count = seller_collectible_count(seller_profile, unique_id)
        if OWNER_INFO_MARKER not in text:
            text += seller_info_html(
                seller_profile,
                seller_key,
                outbox_id,
                listing_unique_id=unique_id,
            )
        elif collectible_count is not None:
            nft_text = (
                f"{MAX_SELLER_COLLECTIBLES + 1}+"
                if collectible_count > MAX_SELLER_COLLECTIBLES
                else str(collectible_count)
            )
            text, label_replacements = re.subn(
                r"Коллекционные NFT(?: в профиле)?(?: у владельца)?"
                r"(?: \(включая этот лот\))?: <b>[^<]*</b>",
                "Коллекционные NFT у владельца (включая этот лот): "
                f"<b>{escape(nft_text)}</b>",
                text,
                count=1,
            )
            if not label_replacements:
                # Repair cards queued by versions that had already stripped
                # the NFT label during formatting; this row sits between owner
                # and Premium details.
                lines = text.splitlines()
                for index in range(1, len(lines) - 1):
                    if (
                        re.fullmatch(r"\s*<b>(?:\d+\+?|не удалось проверить)</b>\s*", lines[index])
                        and "Продавец:" in lines[index - 1]
                        and "Telegram Premium:" in lines[index + 1]
                    ):
                        lines[index] = (
                            "📦 Коллекционные NFT у владельца (включая этот лот): "
                            f"<b>{escape(nft_text)}</b>"
                        )
                        text = "\n".join(lines)
                        break
        text = normalize_message_emoji_layout(text)
        update_outbox_text(outbox_id, text)
        listing_buttons = []
        if url:
            listing_buttons.append(
                InlineKeyboardButton(
                    text="Открыть лот",
                    url=url,
                    icon_custom_emoji_id=slot_custom_emoji_id("button_open"),
                )
            )
        listing_keyboard = (
            InlineKeyboardMarkup(inline_keyboard=[listing_buttons]) if listing_buttons else None
        )
        buttons = list(listing_buttons)
        contact_url = seller_contact_url(seller_profile, seller_key)
        if contact_url:
            buttons.append(InlineKeyboardButton(
                text="Написать владельцу",
                url=contact_url,
                icon_custom_emoji_id=slot_custom_emoji_id("seller"),
            ))
        keyboard = InlineKeyboardMarkup(inline_keyboard=[buttons]) if buttons else None

        async def send_card(reply_markup):
            try:
                await bot.send_rich_message(
                    CHAT_ID,
                    rich_message=InputRichMessage(html=rich_listing_message(text)),
                    message_thread_id=topics[tier],
                    reply_markup=reply_markup,
                )
            except TelegramBadRequest as rich_error:
                log.warning(
                    "Rich Message для лота %s отклонён Telegram (%s); отправлю обычное HTML-сообщение",
                    outbox_id,
                    rich_error,
                )
                try:
                    await bot.send_message(
                        CHAT_ID,
                        text,
                        message_thread_id=topics[tier],
                        reply_markup=reply_markup,
                        disable_web_page_preview=True,
                    )
                except TelegramBadRequest:
                    if "<tg-emoji " not in text:
                        raise
                    log.warning(
                        "Telegram отклонил custom emoji в лоте %s; обычный текст без них не отправляю",
                        outbox_id,
                    )
                    raise

        try:
            try:
                await send_card(keyboard)
            except TelegramBadRequest as error:
                if (
                    contact_url
                    and contact_url.startswith("tg://user?id=")
                    and "BUTTON_USER_INVALID" in str(error)
                ):
                    log.info(
                        "Лот %s: Telegram запретил кнопку профиля по ID; отправлю карточку без неё",
                        outbox_id,
                    )
                    await send_card(listing_keyboard)
                else:
                    raise
        except TelegramRetryAfter as e:
            mark_outbox_attempt(outbox_id, f"RetryAfter: {e.retry_after}")
            log.warning("Flood control, жду %s c; лот %s остаётся в очереди", e.retry_after, outbox_id)
            await asyncio.sleep(e.retry_after + 1)
        except TelegramBadRequest as e:
            mark_outbox_failed(outbox_id, str(e))
            log.error("Telegram отклонил лот %s; запись оставлена в outbox со статусом failed: %s", outbox_id, e)
        except Exception as e:
            attempt = mark_outbox_attempt(outbox_id, repr(e))
            delay = min(2 ** min(attempt, 6), 60)
            log.exception("Не удалось отправить лот %s; повтор через %s c", outbox_id, delay)
            await asyncio.sleep(delay)
        else:
            update_outbox_text(outbox_id, text)
            queue_wait_seconds = mark_outbox_sent(outbox_id)
            log.info(
                "Запись outbox %s опубликована ботом %s в топик %s; ожидание очереди %.1f с",
                outbox_id,
                next_bot_index + 1,
                topics[tier],
                queue_wait_seconds,
            )
            next_bot_index = (next_bot_index + 1) % len(bots)
            if gift_id == last_gift_id:
                consecutive_from_collection += 1
            else:
                if last_gift_id is not None:
                    log.info("Переключение коллекции %s -> %s", last_gift_id, gift_id)
                last_gift_id = gift_id
                consecutive_from_collection = 1
            await asyncio.sleep(SEND_DELAY / len(bots))


# ---------- Поллер ----------

async def load_gift_ids(client: TelegramClient) -> list[int]:
    res = await telegram_call(client, functions.payments.GetStarGiftsRequest(hash=0))
    gifts = getattr(res, "gifts", None) or []
    ids = []
    for g in gifts:
        # коллекции, которые можно улучшить до NFT (у них бывают ресейл-лоты)
        if getattr(g, "upgrade_stars", None) or getattr(g, "limited", False):
            ids.append(g.id)
    log.info("Коллекций для опроса: %s", len(ids))
    return ids


async def poll_gift(
    client: TelegramClient,
    gift_id: int,
    wakeup: asyncio.Event,
    stars_per_ton: float,
    tracker_enabled: asyncio.Event,
):
    warm = is_warmed(gift_id)
    offset = ""
    used_offsets = {offset}
    new_listings: list[tuple[int, int, str, int, int, str, str | None, str | None]] = []
    staged_keys: set[tuple[int, str]] = set()

    while True:
        if not tracker_enabled.is_set():
            return
        res = await telegram_call(
            client,
            functions.payments.GetResaleStarGiftsRequest(
                gift_id=gift_id,
                offset=offset,
                limit=PAGE_LIMIT,
            )
        )
        if not tracker_enabled.is_set():
            return
        for user in getattr(res, "users", None) or []:
            user_id = getattr(user, "id", None)
            if user_id is not None:
                OWNER_ENTITY_CACHE[user_id] = user
        gifts = list(getattr(res, "gifts", None) or [])
        page_records: list[tuple[int, int, str, int, int, str, str | None, str | None]] = []
        page_entities = {}
        for unique in gifts:
            price = parse_price_stars(unique, stars_per_ton)
            legacy_price = parse_price_stars(unique, LEGACY_STARS_PER_TON)
            price_key = listing_price_key(unique)
            uid = getattr(unique, "id", None)
            if price is None or legacy_price is None or price_key is None or uid is None:
                continue
            seller_key = listing_seller_key(unique)
            text, url = build_message(unique, price, seller_key)
            page_records.append(
                (uid, legacy_price, price_key, price, listing_topic_index(unique, price), text, url, seller_key)
            )
            page_entities[uid] = unique

        if not warm:
            # Для начальной отметки достаточно свежей страницы: API отдаёт
            # последние изменения первыми, а дальше храним границу в seen_prices.
            persist_listings(gift_id, page_records, notify=False)
            set_warmed(gift_id)
            log.info(
                "Начальная отметка коллекции %s: %s лотов на свежей странице",
                gift_id,
                len(page_records),
            )
            break
        elif page_records:
            known = migrated_seen_price_keys(gift_id, page_records)
            page_new = []
            reached_known = False
            for record in page_records:
                key = (record[0], record[2])
                if key in known or key in staged_keys:
                    reached_known = True
                    break
                page_new.append(record)
                staged_keys.add(key)
            if page_new:
                excluded_paid = []
                excluded_no_contact = []
                for record in page_new:
                    if not tracker_enabled.is_set():
                        return
                    unique = page_entities.get(record[0])
                    if unique is None:
                        continue
                    if getattr(unique, "owner_id", None) is None:
                        resolved = await lookup_see_tg_owner(client, unique)
                        if resolved:
                            record = (*record[:7], resolved[0])
                            owner_profile = resolved[1]
                        else:
                            owner_profile = None
                            for old_seller_key in previous_gift_sellers(gift_id, record[0]):
                                # Previous outbox entries were created only after a seller
                                # profile lookup. Reuse that local cache instead of making
                                # another MTProto request for each historical candidate.
                                old_profile = cached_seller_profile(old_seller_key)
                                if seller_public_contact_url(old_profile):
                                    if seller_has_paid_messages(old_profile):
                                        log.debug(
                                            "Прежний продавец %s для подарка #%s принимает платные сообщения; проверяю следующего",
                                            old_seller_key,
                                            getattr(unique, "num", "?"),
                                        )
                                        continue
                                    old_profile["data_source"] = "previous_listing"
                                    record = (*record[:7], old_seller_key)
                                    owner_profile = old_profile
                                    log.info(
                                        "Коллекция %s: для подарка #%s найден прежний продавец %s",
                                        gift_id,
                                        getattr(unique, "num", "?"),
                                        old_seller_key,
                                    )
                                    break
                            if owner_profile is None:
                                owner_profile = await get_seller_profile(client, record[7])
                    else:
                        owner_profile = await get_seller_profile(
                            client,
                            record[7],
                            owner_peer=getattr(unique, "owner_id", None),
                            owner_entity=OWNER_ENTITY_CACHE.get(
                                getattr(getattr(unique, "owner_id", None), "user_id", None)
                            ),
                        )
                    if not tracker_enabled.is_set():
                        return
                    if not seller_public_contact_url(owner_profile):
                        excluded_no_contact.append(record)
                        continue
                    if seller_has_paid_messages(owner_profile):
                        excluded_paid.append(record)
                        continue
                    text, url = build_message(unique, record[3], record[7], owner_profile)
                    new_listings.append((*record[:5], text, url, record[7]))
                if excluded_no_contact:
                    if (
                        SEE_TG_API_TOKEN
                        and SEE_TG_FREE_REMAINING == 0
                        and not SEE_TG_API_DISABLED
                    ):
                        log.info(
                            "Коллекция %s: отложена проверка %s лотов до восстановления квоты see.tg",
                            gift_id,
                            len(excluded_no_contact),
                        )
                    else:
                        persist_listings(gift_id, excluded_no_contact, notify=False)
                        log.info(
                            "Коллекция %s: отфильтровано продавцов без публичного username: %s",
                            gift_id,
                            len(excluded_no_contact),
                        )
                if excluded_paid:
                    persist_listings(gift_id, excluded_paid, notify=False)
                    log.info(
                        "Коллекция %s: отфильтровано продавцов с платными сообщениями: %s",
                        gift_id,
                        len(excluded_paid),
                    )
            if reached_known or not page_new:
                # Лоты идут от свежих к старым. Остановились на первом уже
                # виденном лоте, поэтому старую часть истории не скачиваем.
                break

        next_offset = getattr(res, "next_offset", None)
        if not next_offset:
            break
        if next_offset in used_offsets:
            raise RuntimeError(f"Telegram повторил offset при чтении коллекции {gift_id}")
        used_offsets.add(next_offset)
        offset = next_offset
        await asyncio.sleep(PAGE_DELAY)

    if tracker_enabled.is_set() and warm and new_listings:
        # API отдаёт сначала самые свежие; в outbox сохраняем от старых к новым.
        inserted = persist_listings(gift_id, list(reversed(new_listings)), notify=True)
        if inserted:
            wakeup.set()


async def poller(
    client: TelegramClient,
    wakeup: asyncio.Event,
    collection_round_done: asyncio.Event,
    tracker_enabled: asyncio.Event,
):
    polling_clients = [client]
    gift_ids: list[int] | None = None
    last_refresh = 0.0
    last_rate_refresh = 0.0
    cached_rate = cached_stars_per_ton()
    stars_per_ton = (
        cached_rate
        if cached_rate is not None and math.isfinite(cached_rate) and cached_rate > 0
        else STARS_PER_TON_FALLBACK
    )
    loop = asyncio.get_event_loop()
    while True:
        await tracker_enabled.wait()
        try:
            if loop.time() - last_rate_refresh >= RATE_REFRESH_SEC:
                stars_per_ton = await refresh_stars_per_ton(client)
                last_rate_refresh = loop.time()
            if gift_ids is None or loop.time() - last_refresh > GIFTS_REFRESH_SEC:
                gift_ids = await load_gift_ids(client)
                last_refresh = loop.time()
            if not tracker_enabled.is_set():
                continue
            if not gift_ids:
                await asyncio.sleep(min(60, GIFTS_REFRESH_SEC))
                continue
            collection_round_done.clear()
            round_started = loop.time()

            async def scan_shard(
                shard_client: TelegramClient,
                shard_gifts: list[int],
            ) -> tuple[int, int | None, float]:
                processed = 0
                slowest_id = None
                slowest_seconds = 0.0
                for gid in shard_gifts:
                    if not tracker_enabled.is_set():
                        break
                    collection_started = loop.time()
                    try:
                        await poll_gift(
                            shard_client,
                            gid,
                            wakeup,
                            stars_per_ton,
                            tracker_enabled,
                        )
                    except FloodWaitError as e:
                        log.warning("FloodWait %s c на коллекции %s", e.seconds, gid)
                        await asyncio.sleep(e.seconds + 1)
                    except MTProtoSessionUnauthorizedError:
                        raise
                    except Exception:
                        log.exception("Ошибка опроса коллекции %s", gid)
                    finally:
                        collection_seconds = loop.time() - collection_started
                        processed += 1
                        if collection_seconds > slowest_seconds:
                            slowest_id = gid
                            slowest_seconds = collection_seconds
                    await asyncio.sleep(PER_GIFT_DELAY)
                return processed, slowest_id, slowest_seconds

            shards = [gift_ids[index::len(polling_clients)] for index in range(len(polling_clients))]
            shard_stats = await asyncio.gather(*(
                scan_shard(shard_client, shard_gifts)
                for shard_client, shard_gifts in zip(polling_clients, shards)
            ))
            if tracker_enabled.is_set():
                processed_collections = sum(item[0] for item in shard_stats)
                slowest = max(shard_stats, key=lambda item: item[2], default=(0, None, 0.0))
                log.info(
                    "Полный обход завершён: %s/%s коллекций на %s сессиях за %.1f с; самая долгая %s — %.1f с",
                    processed_collections,
                    len(gift_ids),
                    len(polling_clients),
                    loop.time() - round_started,
                    slowest[1],
                    slowest[2],
                )
                collection_round_done.set()
                wakeup.set()
        except MTProtoSessionUnauthorizedError as e:
            tracker_enabled.clear()
            wakeup.set()
            log.critical("Трекер остановлен: %s. Обнови MTProto-сессию и запусти снова.", e)
        except FloodWaitError as e:
            await asyncio.sleep(e.seconds + 1)
        except Exception:
            log.exception("Ошибка в цикле поллера")
            await asyncio.sleep(10)


# ---------- Команды ----------

def new_bot(token: str = BOT_TOKEN) -> Bot:
    return Bot(token, default=DefaultBotProperties(parse_mode=ParseMode.HTML))


class TrackerControl:
    """Runtime switch for the collector and outbox sender; starts disabled."""

    def __init__(self, client: TelegramClient, enabled: asyncio.Event, wakeup: asyncio.Event):
        self.client = client
        self.enabled = enabled
        self.wakeup = wakeup
        self.lock = asyncio.Lock()

    async def start(self) -> None:
        async with self.lock:
            if self.enabled.is_set():
                return
            await ensure_mtproto_connected(self.client)
            await load_premium_emoji_packs(self.client)
            resolved, unresolved = await enrich_outbox_sellers(self.client)
            skipped, unknown = deduplicate_pending_sellers()
            if resolved or unresolved:
                log.info("Продавцы старой очереди: найдено %s, не найдено %s", resolved, unresolved)
            if skipped:
                log.info("Защита от повторов: снято с отправки %s объявлений (без продавца: %s)", skipped, unknown)
            failed = failed_outbox_count()
            if failed:
                log.warning("В outbox есть %s отправок со статусом failed", failed)
            if has_pending_outbox():
                self.wakeup.set()
            self.enabled.set()
            log.info("Трекер запущен администратором %s", ADMIN_USER_ID)

    async def stop(self) -> None:
        self.enabled.clear()
        log.info("Трекер остановлен администратором %s", ADMIN_USER_ID)

    def panel_text(self) -> str:
        if self.enabled.is_set():
            status = f"{card_emoji('tracker_on')} работает".strip()
        else:
            status = f"{card_emoji('tracker_off')} выключен".strip()
        return (
            f"<b>Управление трекером</b>\nСтатус: {status}\n\n"
            "Остановка завершит уже начатую отправку. После перезапуска трекер снова будет выключен."
        )

    def keyboard(self, use_custom_icons: bool = True) -> InlineKeyboardMarkup:
        start_icon = slot_custom_emoji_id("button_start") if use_custom_icons else None
        stop_icon = slot_custom_emoji_id("button_stop") if use_custom_icons else None
        return InlineKeyboardMarkup(
            inline_keyboard=[
                [InlineKeyboardButton(
                    text="Запустить трекер",
                    callback_data="tracker:on",
                    icon_custom_emoji_id=start_icon,
                )],
                [InlineKeyboardButton(
                    text="Остановить трекер",
                    callback_data="tracker:off",
                    icon_custom_emoji_id=stop_icon,
                )],
            ]
        )


async def send_control_panel(bot: Bot, tracker: TrackerControl) -> None:
    try:
        await bot.send_message(ADMIN_USER_ID, tracker.panel_text(), reply_markup=tracker.keyboard())
    except TelegramBadRequest as error:
        if not (ADMIN_EMOJI_SLOTS.get("button_start") or ADMIN_EMOJI_SLOTS.get("button_stop")):
            raise
        log.warning("Telegram не принял custom emoji у кнопок панели; отправлю кнопки без значков: %s", error)
        await bot.send_message(
            ADMIN_USER_ID,
            tracker.panel_text(),
            reply_markup=tracker.keyboard(use_custom_icons=False),
        )


async def update_topic_icon(bot: Bot, slot: str, emoji_id: str | None) -> None:
    if slot not in TOPIC_EMOJI_SLOTS or not os.path.exists(TOPICS_FILE):
        return
    with open(TOPICS_FILE, encoding="utf-8") as topics_file:
        topic_ids = json.load(topics_file)
    index = TOPIC_EMOJI_SLOTS.index(slot)
    topic_id = topic_ids[index]
    await bot.edit_forum_topic(
        chat_id=CHAT_ID,
        message_thread_id=topic_id,
        name=TOPIC_NAMES[index],
        icon_custom_emoji_id=emoji_id or "",
    )


async def sync_forum_topics(bot: Bot, topic_ids: list[int]) -> None:
    """Keep topic names free of regular emoji and apply the admin's fixed icons."""
    for index, name in enumerate(TOPIC_NAMES):
        slot = TOPIC_EMOJI_SLOTS[index] if index < len(TOPIC_EMOJI_SLOTS) else None
        assigned = ADMIN_EMOJI_SLOTS.get(slot) if slot else None
        icon_options = {"icon_custom_emoji_id": assigned[0]} if assigned is not None else {}
        try:
            await bot.edit_forum_topic(
                chat_id=CHAT_ID,
                message_thread_id=topic_ids[index],
                name=name,
                **icon_options,
            )
        except TelegramBadRequest as error:
            if "TOPIC_NOT_MODIFIED" in str(error):
                continue
            if "PREMIUM_ACCOUNT_REQUIRED" in str(error):
                log.warning(
                    "Не удалось применить Premium custom emoji к топику «%s»: аккаунту бота нужен Premium",
                    name,
                )
                try:
                    await bot.edit_forum_topic(
                        chat_id=CHAT_ID,
                        message_thread_id=topic_ids[index],
                        name=name,
                    )
                except TelegramBadRequest as title_error:
                    if "TOPIC_NOT_MODIFIED" not in str(title_error):
                        log.warning("Не удалось обновить название топика «%s»: %s", name, title_error)
                continue
            if not (assigned and assigned[0]):
                log.warning("Не удалось обновить топик %s: %s", name, error)
                continue
            log.warning("Telegram не принял custom emoji для топика «%s»: %s", name, error)
            try:
                await bot.edit_forum_topic(
                    chat_id=CHAT_ID,
                    message_thread_id=topic_ids[index],
                    name=name,
                    icon_custom_emoji_id="",
                )
            except TelegramBadRequest as fallback_error:
                log.warning("Не удалось обновить название топика «%s»: %s", name, fallback_error)


def build_dispatcher(tracker: TrackerControl) -> Dispatcher:
    dispatcher = Dispatcher()
    router = Router()

    async def create_access_invite(bot: Bot, user_id: int) -> str:
        existing = db.execute(
            "SELECT invite_link, expires_at FROM access_grants WHERE user_id = ? AND status = 'active'",
            (user_id,),
        ).fetchone()
        if existing and existing[0]:
            return existing[0]
        chat = await bot.get_chat(ACCESS_CHAT_ID)
        if getattr(chat, "username", None):
            raise RuntimeError("Группа доступа публичная; сделайте её закрытой, чтобы ограничить вход")
        invite_args = {
            "chat_id": ACCESS_CHAT_ID,
            "creates_join_request": True,
            "name": f"Access {user_id}",
        }
        expires_at = existing[1] if existing else None
        if expires_at:
            expiry = access_expiration_datetime(expires_at)
            # Telegram only accepts invite-link expiries within the next 366 days.
            if expiry <= datetime.now(timezone.utc) + timedelta(days=366):
                invite_args["expire_date"] = expiry
        invite = await bot.create_chat_invite_link(**invite_args)
        db.execute(
            "UPDATE access_grants SET invite_link = ?, updated_at = CURRENT_TIMESTAMP WHERE user_id = ?",
            (invite.invite_link, user_id),
        )
        db.commit()
        return invite.invite_link

    async def send_access_invite(bot: Bot, user_id: int, invite_link: str) -> None:
        row = db.execute(
            "SELECT expires_at FROM access_grants WHERE user_id = ? AND status = 'active'",
            (user_id,),
        ).fetchone()
        expiry_note = (
            f"\nДоступ действует до <code>{escape(row[0])} UTC</code>."
            if row and row[0]
            else ""
        )
        sent = await bot.send_message(
            user_id,
            "Администратор выдал вам доступ. Ссылка на вступление в группу:\n" + invite_link +
            expiry_note +
            "\nЗапрос одобряется только для вашего Telegram ID.",
        )
        db.execute(
            "INSERT OR IGNORE INTO access_invite_messages (user_id, message_id) VALUES (?, ?)",
            (user_id, sent.message_id),
        )
        db.commit()

    async def delete_access_invite_messages(bot: Bot, user_id: int) -> None:
        rows = db.execute(
            "SELECT message_id FROM access_invite_messages WHERE user_id = ?",
            (user_id,),
        ).fetchall()
        for (message_id,) in rows:
            try:
                await bot.delete_message(chat_id=user_id, message_id=message_id)
            except Exception as error:
                log.info("Не удалось удалить сообщение со ссылкой у %s: %s", user_id, error)
        db.execute("DELETE FROM access_invite_messages WHERE user_id = ?", (user_id,))
        db.commit()

    async def send_access_request(message: Message) -> None:
        user = message.from_user
        if not user:
            return
        gram_emoji = card_emoji("ton")
        stars_emoji = card_emoji("stars")
        usdt_emoji = card_emoji("usdt")
        rub_emoji = card_emoji("rub")
        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="Написать админу", url=ADMIN_CONTACT_URL)],
            [InlineKeyboardButton(text="Отправить заявку админу", callback_data="access:contact")],
            [InlineKeyboardButton(text="Привести друга · 0.1 TON", callback_data="referral:link")],
        ])
        await message.answer(
            f"{card_emoji('title')} <b>NFT-ТРЕКЕР · ДОСТУП</b>\n"
            "━━━━━━━━━━━━━━━━\n"
            f"{ACCESS_PRICE_GRAM} GRAM{' ' + gram_emoji if gram_emoji else ''} · "
            f"{ACCESS_PRICE_STARS}{' ' + stars_emoji if stars_emoji else ''} звёзд\n"
            f"{ACCESS_PRICE_USDT} USDT{' ' + usdt_emoji if usdt_emoji else ''} · "
            f"{ACCESS_PRICE_RUB} RUB{' ' + rub_emoji if rub_emoji else ''}\n\n"
            f"Оплата у <a href=\"{ADMIN_CONTACT_URL}\">{ADMIN_CONTACT}</a> {card_emoji('seller')}\n"
            f"Ваш ID: <code>{user.id}</code>",
            reply_markup=keyboard,
        )

    async def get_referral_link(bot: Bot, user_id: int) -> str:
        row = db.execute(
            "SELECT code FROM referral_codes WHERE referrer_id = ?", (user_id,)
        ).fetchone()
        if row:
            code = row[0]
        else:
            while True:
                code = secrets.token_urlsafe(9)
                try:
                    db.execute(
                        "INSERT INTO referral_codes (referrer_id, code) VALUES (?, ?)",
                        (user_id, code),
                    )
                    db.commit()
                    break
                except sqlite3.IntegrityError:
                    db.rollback()
                    continue
        me = await bot.get_me()
        return f"https://t.me/{me.username}?start=ref_{code}"

    async def send_referral_link(bot: Bot, user_id: int, target_message: Message | None = None) -> None:
        link = await get_referral_link(bot, user_id)
        text = (
            f"{card_emoji('stars')} <b>РЕФЕРАЛЬНАЯ ПРОГРАММА</b>\n"
            "━━━━━━━━━━━━━━━━━━\n"
            "Приглашай друзей в трекер и получай бонус за каждого, кто купит доступ:\n\n"
            f"{card_emoji('stars')} 1 оплаченный друг — {card_emoji('ton')} <b>0.1 TON</b>\n"
            f"{card_emoji('stars')} 10 оплаченных друзей — {card_emoji('ton')} <b>1 TON</b>\n"
            f"{card_emoji('stars')} 100 оплаченных друзей — {card_emoji('ton')} <b>10 TON</b>\n\n"
            "<b>Как получить бонус</b>\n"
            "Друг открывает бота по твоей ссылке и оплачивает доступ. После проверки администратор "
            f"подтверждает покупку; затем напиши <a href=\"{ADMIN_CONTACT_URL}\">{ADMIN_CONTACT}</a> "
            "и укажи ID друга, чтобы забрать выплату. Один аккаунт учитывается один раз; "
            "самоприглашения и ранее выданный доступ не засчитываются.\n\n"
            f"{card_emoji('stars')} <b>Твоя персональная ссылка</b>\n<code>{escape(link)}</code>"
        )
        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="Поделиться ссылкой", url=f"https://t.me/share/url?url={quote(link, safe='')}")],
            [InlineKeyboardButton(text="Написать админу за бонусом", url=ADMIN_CONTACT_URL)],
        ])
        if target_message:
            await target_message.answer(text, reply_markup=keyboard, disable_web_page_preview=True)
        else:
            await bot.send_message(user_id, text, reply_markup=keyboard, disable_web_page_preview=True)

    async def register_referral_start(message: Message) -> bool:
        user = message.from_user
        if not user or message.chat.type != "private":
            return False
        parts = (message.text or "").split(maxsplit=1)
        payload = parts[1].strip() if len(parts) > 1 else ""
        if payload == "referral":
            await send_referral_link(message.bot, user.id, message)
            return True
        if not payload.startswith("ref_"):
            return False
        code = payload[4:]
        if not code or len(code) > 60:
            return False
        inviter = db.execute(
            "SELECT referrer_id FROM referral_codes WHERE code = ?", (code,)
        ).fetchone()
        if not inviter or inviter[0] == user.id:
            return False
        existing_access = db.execute(
            "SELECT 1 FROM access_grants WHERE user_id = ?", (user.id,)
        ).fetchone()
        if existing_access:
            await message.answer("Этот аккаунт уже получал доступ, поэтому переход не может стать новым приглашением.")
            return True
        cursor = db.execute(
            "INSERT OR IGNORE INTO referrals (referred_user_id, referrer_id) VALUES (?, ?)",
            (user.id, inviter[0]),
        )
        db.commit()
        if cursor.rowcount:
            referrer_id = inviter[0]
            referrer_link = f'<a href="tg://user?id={referrer_id}">{referrer_id}</a>'
            referred_link = f'<a href="tg://user?id={user.id}">{escape(user.full_name)}</a>'
            try:
                await message.bot.send_message(
                    ADMIN_USER_ID,
                    f"{card_emoji('stars')} <b>НОВОЕ РЕФЕРАЛЬНОЕ ПРИГЛАШЕНИЕ</b>\n"
                    "━━━━━━━━━━━━━━━━━━\n"
                    f"{card_emoji('stars')} <b>Пригласил:</b> {referrer_link}\n"
                    f"{card_emoji('stars')} <b>Перешёл:</b> {referred_link} · <code>{user.id}</code>\n\n"
                    f"{card_emoji('stars')} <b>Статус:</b> ожидает оплаты и подтверждения через <code>/grant</code>\n"
                    f"{card_emoji('ton')} <b>Бонус за покупку:</b> +0.1 TON\n\n"
                    "<b>Шкала бонусов</b>\n"
                    f"{card_emoji('stars')} 1 друг → {card_emoji('ton')} 0.1 TON\n"
                    f"{card_emoji('stars')} 10 друзей → {card_emoji('ton')} 1 TON\n"
                    f"{card_emoji('stars')} 100 друзей → {card_emoji('ton')} 10 TON",
                )
            except Exception:
                log.exception(
                    "Не удалось отправить администратору уведомление о реферальном переходе (%s -> %s)",
                    referrer_id,
                    user.id,
                )
            await message.answer(
                f"{card_emoji('stars')} Ссылка приглашения учтена. Бонус будет засчитан после покупки доступа "
                "и подтверждения оплаты администратором."
            )
        else:
            await message.answer("Приглашение для твоего аккаунта уже учтено.")
        return True

    async def settle_referral(bot: Bot, referred_user_id: int) -> int | None:
        row = db.execute(
            "SELECT referrer_id FROM referrals WHERE referred_user_id = ? AND status = 'pending'",
            (referred_user_id,),
        ).fetchone()
        if not row:
            return None
        referrer_id = row[0]
        db.execute(
            "UPDATE referrals SET status='converted', converted_at=CURRENT_TIMESTAMP "
            "WHERE referred_user_id = ? AND status = 'pending'",
            (referred_user_id,),
        )
        db.commit()
        try:
            await bot.send_message(
                referrer_id,
                f"{card_emoji('stars')} <b>Друг купил доступ — бонус 0.1 TON начислен!</b>\n"
                "━━━━━━━━━━━━━━━━━━\n"
                f"{card_emoji('stars')} Приглашённый: <code>{referred_user_id}</code>\n"
                f"{card_emoji('ton')} Начислено к получению: <b>0.1 TON</b>\n\n"
                f"Напиши <a href=\"{ADMIN_CONTACT_URL}\">{ADMIN_CONTACT}</a> и укажи ID приглашённого, "
                f"чтобы забрать выплату: <code>{referred_user_id}</code>.",
            )
        except Exception:
            log.info("Не удалось отправить рефереру %s уведомление о конверсии", referrer_id)
        try:
            await bot.send_message(
                ADMIN_USER_ID,
                f"{card_emoji('stars')} <b>РЕФЕРАЛЬНАЯ ПОКУПКА ПОДТВЕРЖДЕНА</b>\n"
                "━━━━━━━━━━━━━━━━━━\n"
                f"{card_emoji('stars')} Реферер: <code>{referrer_id}</code>\n"
                f"{card_emoji('stars')} Покупатель: <code>{referred_user_id}</code>\n"
                f"{card_emoji('ton')} К выплате: <b>{REFERRAL_REWARD}</b>\n\n"
                f"После ручной выплаты отметь: <code>/refpaid {referred_user_id}</code>.",
            )
        except Exception:
            log.info("Не удалось уведомить администратора о реферальной конверсии")
        return referrer_id

    async def show_control_panel(message: Message) -> None:
        if not message.from_user:
            return
        await register_referral_start(message)
        if (message.text or "").split(maxsplit=1)[-1:] == ["referral"]:
            return
        if message.from_user.id != ADMIN_USER_ID:
            if message.chat.type == "private":
                grant = db.execute(
                    "SELECT status, expires_at FROM access_grants WHERE user_id = ?",
                    (message.from_user.id,),
                ).fetchone()
                if grant and grant[0] == "active" and not access_expiration_passed(grant[1]):
                    try:
                        member = await message.bot.get_chat_member(ACCESS_CHAT_ID, message.from_user.id)
                        status = getattr(member.status, "value", str(member.status))
                        if status in {"member", "administrator", "creator"} or (
                            status == "restricted" and getattr(member, "is_member", False)
                        ):
                            await message.answer("Ваш доступ активен, вы уже состоите в группе с лотами.")
                            return
                        invite_link = await create_access_invite(message.bot, message.from_user.id)
                    except Exception:
                        log.exception("Не удалось создать ссылку доступа для %s", message.from_user.id)
                        await message.answer(
                            "Доступ подтверждён, но ссылку сейчас создать не удалось. "
                            f"Напишите администратору {ADMIN_CONTACT} {card_emoji('seller')}."
                        )
                        return
                    await send_access_invite(message.bot, message.from_user.id, invite_link)
                else:
                    await send_access_request(message)
            return
        try:
            await send_control_panel(message.bot, tracker)
        except Exception:
            log.exception("Не удалось открыть панель в личке администратора; пусть он отправит боту /start")

    router.message.register(show_control_panel, Command("start"))
    router.message.register(show_control_panel, Command("tracker"))

    @router.message(Command("referral"))
    async def referral_command(message: Message) -> None:
        if not message.from_user or message.chat.type != "private":
            return
        await send_referral_link(message.bot, message.from_user.id, message)

    @router.callback_query(F.data == "referral:link")
    async def referral_link_button(query: CallbackQuery) -> None:
        if not query.message or query.message.chat.type != "private":
            await query.answer("Открой бота в личных сообщениях", show_alert=True)
            return
        await query.answer()
        await send_referral_link(query.bot, query.from_user.id, query.message)

    @router.chat_join_request()
    async def review_access_join_request(request) -> None:
        if request.chat.id != ACCESS_CHAT_ID:
            return
        user_id = request.from_user.id
        grant = db.execute(
            "SELECT status, invite_link, expires_at FROM access_grants WHERE user_id = ?",
            (user_id,),
        ).fetchone()
        request_link = getattr(request, "invite_link", None)
        request_link_url = getattr(request_link, "invite_link", None)
        if (
            grant and grant[0] == "active" and not access_expiration_passed(grant[2])
            and grant[1] and grant[1] == request_link_url
        ):
            await request.bot.approve_chat_join_request(ACCESS_CHAT_ID, user_id)
            if grant[1]:
                try:
                    await request.bot.revoke_chat_invite_link(ACCESS_CHAT_ID, grant[1])
                except TelegramBadRequest:
                    pass
            db.execute(
                "UPDATE access_grants SET invite_link=NULL, updated_at=CURRENT_TIMESTAMP WHERE user_id=?",
                (user_id,),
            )
            db.commit()
            await delete_access_invite_messages(request.bot, user_id)
            try:
                await request.bot.send_message(user_id, "Заявка одобрена. Добро пожаловать в группу с лотами.")
            except Exception:
                pass
        else:
            await request.bot.decline_chat_join_request(ACCESS_CHAT_ID, user_id)

    @router.callback_query(F.data == "access:contact")
    async def notify_admin_access_request(query: CallbackQuery) -> None:
        user = query.from_user
        if not query.message or query.message.chat.type != "private":
            await query.answer("Откройте бота в личных сообщениях", show_alert=True)
            return
        username = f"@{escape(user.username)}" if user.username else "без username"
        display_name = escape(user.full_name)
        try:
            await query.bot.send_message(
                ADMIN_USER_ID,
                "Запрос на платный доступ\n"
                f"Пользователь: <a href=\"tg://user?id={user.id}\">{display_name}</a> ({username}) "
                f"{card_emoji('seller')}\n"
                f"ID: <code>{user.id}</code>\n"
                f"После ручной проверки используйте <code>/grant {user.id}</code>.",
            )
            await query.message.answer(
                "Админу отправлено уведомление. Напишите ему напрямую: "
                f"<a href=\"{ADMIN_CONTACT_URL}\">{ADMIN_CONTACT}</a> {card_emoji('seller')}."
            )
            await query.answer("Уведомление отправлено")
        except Exception:
            log.exception("Не удалось переслать заявку на доступ администратору")
            await query.answer(
                f"Не удалось уведомить админа; напишите {ADMIN_CONTACT} {card_emoji('seller')}",
                show_alert=True,
            )

    @router.message(Command("grant"))
    async def grant_access_command(message: Message) -> None:
        admin = message.from_user
        if not admin or admin.id != ADMIN_USER_ID or message.chat.type != "private":
            return
        args = (message.text or "").split()
        if (
            len(args) not in {2, 3}
            or not args[1].isdigit()
            or int(args[1]) <= 0
            or (len(args) == 3 and (not args[2].isdigit() or not 1 <= int(args[2]) <= 365000))
        ):
            await message.answer(
                "Формат: <code>/grant Telegram_ID [дни]</code>\n"
                "Например, <code>/grant 123456789 1</code> выдаст доступ на сутки. "
                "Без числа дней доступ будет бессрочным."
            )
            return
        user_id = int(args[1])
        days = int(args[2]) if len(args) == 3 else None
        expires_at = (
            (datetime.now(timezone.utc).replace(microsecond=0) + timedelta(days=days))
            .strftime("%Y-%m-%d %H:%M:%S")
            if days is not None
            else None
        )

        previous = db.execute(
            "SELECT invite_link FROM access_grants WHERE user_id = ?", (user_id,)
        ).fetchone()
        if previous and previous[0]:
            try:
                await message.bot.revoke_chat_invite_link(ACCESS_CHAT_ID, previous[0])
            except Exception as error:
                log.info("Не удалось заменить старую ссылку доступа для %s: %s", user_id, error)
        await delete_access_invite_messages(message.bot, user_id)
        db.execute(
            "INSERT INTO access_grants "
            "(user_id, status, source, granted_by, invite_link, expires_at) "
            "VALUES (?, 'active', 'admin', ?, NULL, ?) "
            "ON CONFLICT(user_id) DO UPDATE SET status='active', source='admin', granted_by=excluded.granted_by, "
            "invite_link=NULL, expires_at=excluded.expires_at, updated_at=CURRENT_TIMESTAMP",
            (user_id, admin.id, expires_at),
        )
        db.commit()
        referral_referrer_id = await settle_referral(message.bot, user_id)
        try:
            invite_link = await create_access_invite(message.bot, user_id)
        except Exception as error:
            log.exception("Не удалось выдать ссылку в группу пользователю %s", user_id)
            await message.answer(
                f"Доступ для <code>{user_id}</code> записан, но ссылку создать не удалось: "
                f"{escape(str(error))}"
            )
            return
        try:
            await send_access_invite(message.bot, user_id, invite_link)
            delivery = "Ссылка отправлена пользователю в личку."
        except Exception:
            delivery = "Пользователю нужно открыть бота и отправить /start; ссылка придёт ему туда."
        await message.answer(
            f"Доступ выдан для <code>{user_id}</code>"
            + (f" на {format_day_count(days)} (до <code>{escape(expires_at)} UTC</code>). " if days is not None else " бессрочно. ")
            + delivery
            + (f" Реферальная покупка засчитана рефереру <code>{referral_referrer_id}</code>." if referral_referrer_id else "")
        )

    @router.message(Command("referrals"))
    async def list_referrals_command(message: Message) -> None:
        admin = message.from_user
        if not admin or admin.id != ADMIN_USER_ID or message.chat.type != "private":
            return
        rows = db.execute(
            "SELECT referred_user_id, referrer_id, status, created_at, converted_at "
            "FROM referrals ORDER BY created_at DESC LIMIT 50"
        ).fetchall()
        if not rows:
            await message.answer("Пока рефералов нет.")
            return
        labels = {"pending": "ожидает покупки", "converted": "начислен, ждёт выплаты", "paid": "выплачен"}
        lines = [
            f"• покупатель <code>{buyer}</code> ← реферер <code>{referrer}</code>: "
            f"{labels.get(status, escape(status))}"
            for buyer, referrer, status, _created, _converted in rows
        ]
        await message.answer("<b>Реферальные начисления</b>\n" + "\n".join(lines))

    @router.message(Command("refpaid"))
    async def mark_referral_paid_command(message: Message) -> None:
        admin = message.from_user
        if not admin or admin.id != ADMIN_USER_ID or message.chat.type != "private":
            return
        args = (message.text or "").split()
        if len(args) != 2 or not args[1].isdigit():
            await message.answer("Формат: <code>/refpaid Telegram_ID_покупателя</code>")
            return
        buyer_id = int(args[1])
        row = db.execute(
            "SELECT referrer_id FROM referrals WHERE referred_user_id = ? AND status = 'converted'",
            (buyer_id,),
        ).fetchone()
        if not row:
            await message.answer("Для этого покупателя нет невыплаченного начисления.")
            return
        db.execute(
            "UPDATE referrals SET status='paid', paid_at=CURRENT_TIMESTAMP "
            "WHERE referred_user_id = ? AND status = 'converted'",
            (buyer_id,),
        )
        db.commit()
        try:
            await message.bot.send_message(
                row[0],
                f"{card_emoji('stars')} Администратор отметил выплату бонуса "
                f"{card_emoji('ton')} <b>0.1 TON</b> за приглашение <code>{buyer_id}</code>."
            )
        except Exception:
            log.info("Не удалось отправить рефереру %s уведомление о выплате", row[0])
        await message.answer(f"Выплата по покупателю <code>{buyer_id}</code> отмечена.")

    @router.message(Command("revoke"))
    async def revoke_access_command(message: Message) -> None:
        admin = message.from_user
        if not admin or admin.id != ADMIN_USER_ID or message.chat.type != "private":
            return
        args = (message.text or "").split()
        if len(args) != 2 or not args[1].isdigit() or int(args[1]) <= 0:
            await message.answer("Формат: <code>/revoke Telegram_ID</code>")
            return
        user_id = int(args[1])
        row = db.execute(
            "SELECT invite_link FROM access_grants WHERE user_id = ?",
            (user_id,),
        ).fetchone()
        if not row:
            await message.answer(f"Для <code>{user_id}</code> доступа нет.")
            return
        if row[0]:
            try:
                await message.bot.revoke_chat_invite_link(ACCESS_CHAT_ID, row[0])
            except Exception:
                log.exception("Не удалось отозвать ссылку доступа пользователя %s", user_id)
        await delete_access_invite_messages(message.bot, user_id)
        db.execute(
            "UPDATE access_grants SET status='revoked', invite_link=NULL, updated_at=CURRENT_TIMESTAMP "
            "WHERE user_id = ?",
            (user_id,),
        )
        db.commit()
        removed_from_group = True
        try:
            await message.bot.ban_chat_member(ACCESS_CHAT_ID, user_id)
            await message.bot.unban_chat_member(ACCESS_CHAT_ID, user_id, only_if_banned=True)
        except Exception:
            removed_from_group = False
            log.exception("Не удалось удалить пользователя %s из группы доступа", user_id)
        result = f"Доступ для <code>{user_id}</code> отозван."
        if not removed_from_group:
            result += " Бот не смог удалить его из группы; проверь права администратора."
        await message.answer(result)

    @router.message(Command("access"))
    async def inspect_access_command(message: Message) -> None:
        admin = message.from_user
        if not admin or admin.id != ADMIN_USER_ID or message.chat.type != "private":
            return
        args = (message.text or "").split()
        if len(args) != 2 or not args[1].isdigit():
            await message.answer("Формат: <code>/access Telegram_ID</code>")
            return
        row = db.execute(
            "SELECT status, source, updated_at, expires_at FROM access_grants WHERE user_id = ?",
            (int(args[1]),),
        ).fetchone()
        if not row:
            await message.answer(f"У <code>{args[1]}</code> доступа нет.")
            return
        status = "expired" if row[0] == "active" and access_expiration_passed(row[3]) else row[0]
        expiry = f"; истекает <code>{escape(row[3])} UTC</code>" if row[3] else "; бессрочно"
        await message.answer(
            f"ID <code>{args[1]}</code>: {escape(status)}{expiry}; "
            f"выдано через {escape(row[1])}; дата {escape(row[2])}."
        )

    @router.message(Command("test"))
    async def send_test_card(message: Message) -> None:
        admin = message.from_user
        if not admin or admin.id != ADMIN_USER_ID:
            return

        gift_emoji = premium_emoji("🎁", use_custom=True)
        demo_text = (
            f"{gift_emoji} <b>Пример подарка #1284</b> ✨\n"
            "\n"
            "💰 <b>2 450 ⭐ (≈ 16.3 GRAM)</b> 💸\n\n"
            f"👤 <b>Продавец:</b> <a href=\"tg://user?id={admin.id}\">@{escape(admin.username or 'admin')}</a>\n"
            "📦 Коллекционные NFT у владельца (включая этот лот): <b>3</b>\n"
            "⭐ Telegram Premium: <b>есть</b>\n"
            "💬 Сообщения владельцу: <b>бесплатные</b>\n"
        )
        demo_text = normalize_message_emoji_layout(demo_text)
        keyboard = InlineKeyboardMarkup(
            inline_keyboard=[[
                InlineKeyboardButton(
                    text="Открыть лот",
                    url="https://t.me/nft",
                    icon_custom_emoji_id=slot_custom_emoji_id("button_open"),
                ),
                InlineKeyboardButton(
                    text="Написать владельцу",
                    url=seller_contact_url(
                        {"user_id": admin.id, "username": admin.username},
                        f"user:{admin.id}",
                    ),
                    icon_custom_emoji_id=slot_custom_emoji_id("seller"),
                ),
            ]]
        )
        try:
            await message.bot.send_rich_message(
                admin.id,
                rich_message=InputRichMessage(html=rich_listing_message(demo_text)),
                reply_markup=keyboard,
            )
        except TelegramBadRequest as error:
            log.warning("Не удалось отправить rich-пример в личку администратору: %s", error)
            try:
                await message.bot.send_message(
                    admin.id,
                    demo_text,
                    reply_markup=keyboard,
                    disable_web_page_preview=True,
                )
            except Exception:
                log.exception("Не удалось отправить HTML-пример в личку администратору")

    async def save_emoji_slot(message: Message, slot: str, emoji_id: str, alt: str) -> None:
        db.execute(
            "INSERT INTO admin_emoji_slots (slot, emoji_alt, document_id) VALUES (?, ?, ?) "
            "ON CONFLICT(slot) DO UPDATE SET emoji_alt=excluded.emoji_alt, "
            "document_id=excluded.document_id, updated_at=CURRENT_TIMESTAMP",
            (slot, alt, emoji_id),
        )
        db.commit()
        ADMIN_EMOJI_SLOTS[slot] = (emoji_id, alt)
        PENDING_EMOJI_SLOT_ADMIN.pop(ADMIN_USER_ID, None)
        if slot in TOPIC_EMOJI_SLOTS:
            try:
                await update_topic_icon(message.bot, slot, emoji_id)
            except TelegramBadRequest as error:
                log.warning("Telegram не принял custom emoji для топика %s: %s", slot, error)
                if "PREMIUM_ACCOUNT_REQUIRED" in str(error):
                    await message.answer(
                        f"Эмодзи сохранено для «{EMOJI_SLOT_LABELS[slot]}», но Telegram требует Premium у владельца бота. "
                        "Назначь значок вручную с Premium-аккаунта в настройках топика."
                    )
                    return
                try:
                    await update_topic_icon(message.bot, slot, None)
                except TelegramBadRequest as fallback_error:
                    log.warning("Не удалось убрать обычный значок из топика %s: %s", slot, fallback_error)
                await message.answer(
                    f"Эмодзи сохранено для «{EMOJI_SLOT_LABELS[slot]}», "
                    "но Telegram не применил его как значок топика. Проверь Premium у владельца бота."
                )
                return
        elif slot in {"button_start", "button_stop"}:
            try:
                await send_control_panel(message.bot, tracker)
            except TelegramBadRequest as error:
                log.warning("Не удалось обновить кнопки панели с custom emoji: %s", error)
        await message.answer(
            f"Закрепил {card_emoji(slot)} для места «{EMOJI_SLOT_LABELS[slot]}». "
            "Другие места карточки не меняются."
        )

    @router.message(Command("emoji"))
    async def configure_emoji(message: Message) -> None:
        admin = message.from_user
        if not admin or admin.id != ADMIN_USER_ID or message.chat.type != "private":
            return

        args = (message.text or "").split(maxsplit=1)
        if len(args) == 1:
            slots = []
            for slot, label in EMOJI_SLOT_LABELS.items():
                assigned = ADMIN_EMOJI_SLOTS.get(slot)
                if assigned is not None and not assigned[0]:
                    current = "не отображается"
                    state = "слот очищен"
                elif assigned is not None:
                    current = card_emoji(slot) or "не задано"
                    state = "назначено администратором"
                else:
                    current = card_emoji(slot) or "не задано"
                    state = f"набор {PREMIUM_EMOJI_PACK}" if current != "не задано" else "можно назначить"
                command_slot = "gram" if slot == "ton" else slot
                slots.append(f"• <code>{command_slot}</code> — {label}: {current} ({state})")
            await message.answer(
                "Чтобы поставить эмодзи в конкретное место, отправь «/emoji title», "
                "затем следующим сообщением пришли ровно один custom emoji. "
                "Можно и сразу: «/emoji title [эмодзи]».\n\n"
                "Слоты:\n" + "\n".join(slots) +
                "\n\nСлоты включают карточки лотов, валюты доступа, статусы трекера, кнопки и значки топиков."
            )
            return

        parts = args[1].split(maxsplit=1)
        slot_input = parts[0].lower()
        slot = EMOJI_SLOT_ALIASES.get(slot_input, slot_input)
        if slot == "reset":
            target_input = parts[1].strip().lower() if len(parts) > 1 else ""
            target = EMOJI_SLOT_ALIASES.get(target_input, target_input)
            if target:
                if target not in EMOJI_SLOT_FALLBACKS:
                    await message.answer("Неизвестный слот. Отправь /emoji, чтобы увидеть список.")
                    return
                db.execute(
                    "INSERT INTO admin_emoji_slots (slot, emoji_alt, document_id) VALUES (?, '', '') "
                    "ON CONFLICT(slot) DO UPDATE SET emoji_alt='', document_id='', updated_at=CURRENT_TIMESTAMP",
                    (target,),
                )
                ADMIN_EMOJI_SLOTS[target] = ("", "")
                message_text = f"Убрал эмодзи из слота {target}."
                if target in TOPIC_EMOJI_SLOTS:
                    try:
                        await update_topic_icon(message.bot, target, None)
                    except TelegramBadRequest as error:
                        log.warning("Не удалось сбросить значок топика %s: %s", target, error)
                elif target in {"button_start", "button_stop"}:
                    await send_control_panel(message.bot, tracker)
            else:
                db.execute("DELETE FROM admin_emoji_slots")
                ADMIN_EMOJI_SLOTS.clear()
                for target in EMOJI_SLOT_LABELS:
                    db.execute(
                        "INSERT INTO admin_emoji_slots (slot, emoji_alt, document_id) VALUES (?, '', '')",
                        (target,),
                    )
                    ADMIN_EMOJI_SLOTS[target] = ("", "")
                message_text = "Убрал эмодзи из всех мест."
                for topic_slot in TOPIC_EMOJI_SLOTS:
                    try:
                        await update_topic_icon(message.bot, topic_slot, None)
                    except TelegramBadRequest as error:
                        log.warning("Не удалось сбросить значок топика %s: %s", topic_slot, error)
                try:
                    await send_control_panel(message.bot, tracker)
                except TelegramBadRequest as error:
                    log.warning("Не удалось обновить кнопки панели: %s", error)
            db.commit()
            PENDING_EMOJI_SLOT_ADMIN.pop(ADMIN_USER_ID, None)
            await message.answer(message_text)
            return

        if slot == "default":
            target_input = parts[1].strip().lower() if len(parts) > 1 else ""
            target = EMOJI_SLOT_ALIASES.get(target_input, target_input)
            if target and target not in EMOJI_SLOT_FALLBACKS:
                await message.answer("Неизвестный слот. Отправь /emoji, чтобы увидеть список.")
                return
            if target:
                db.execute("DELETE FROM admin_emoji_slots WHERE slot = ?", (target,))
                ADMIN_EMOJI_SLOTS.pop(target, None)
                if target in TOPIC_EMOJI_SLOTS:
                    try:
                        await update_topic_icon(message.bot, target, None)
                    except TelegramBadRequest as error:
                        log.warning("Не удалось обновить значок топика %s: %s", target, error)
                elif target in {"button_start", "button_stop"}:
                    await send_control_panel(message.bot, tracker)
                message_text = f"Вернул значение набора по умолчанию для слота {target}."
            else:
                db.execute("DELETE FROM admin_emoji_slots")
                ADMIN_EMOJI_SLOTS.clear()
                for topic_slot in TOPIC_EMOJI_SLOTS:
                    try:
                        await update_topic_icon(message.bot, topic_slot, None)
                    except TelegramBadRequest as error:
                        log.warning("Не удалось обновить значок топика %s: %s", topic_slot, error)
                try:
                    await send_control_panel(message.bot, tracker)
                except TelegramBadRequest as error:
                    log.warning("Не удалось обновить кнопки панели: %s", error)
                message_text = "Вернул значения набора по умолчанию там, где они есть."
            db.commit()
            PENDING_EMOJI_SLOT_ADMIN.pop(ADMIN_USER_ID, None)
            await message.answer(message_text)
            return

        if slot not in EMOJI_SLOT_FALLBACKS:
            await message.answer("Неизвестный слот. Отправь /emoji, чтобы увидеть список.")
            return

        supplied = extract_custom_emoji_entities(message)
        if supplied:
            if len(supplied) != 1:
                await message.answer("Для одного слота пришли ровно один custom emoji.")
                return
            emoji_id, alt = supplied[0]
            await save_emoji_slot(message, slot, emoji_id, alt)
            return

        PENDING_EMOJI_SLOT_ADMIN[ADMIN_USER_ID] = slot
        await message.answer(
            f"Теперь пришли одним сообщением ровно один custom emoji для места «{EMOJI_SLOT_LABELS[slot]}»."
        )

    @router.message()
    async def receive_pending_slot_emoji(message: Message) -> None:
        admin = message.from_user
        if not admin or admin.id != ADMIN_USER_ID or message.chat.type != "private":
            return
        slot = PENDING_EMOJI_SLOT_ADMIN.get(ADMIN_USER_ID)
        if not slot:
            return
        supplied = extract_custom_emoji_entities(message)
        if len(supplied) != 1:
            await message.answer("Для выбранного места пришли ровно один custom emoji; назначение пока не изменено.")
            return
        emoji_id, alt = supplied[0]
        await save_emoji_slot(message, slot, emoji_id, alt)

    @router.callback_query(F.data.in_({"tracker:on", "tracker:off"}))
    async def toggle_tracker(query: CallbackQuery) -> None:
        callback_message = query.message
        if (
            query.from_user.id != ADMIN_USER_ID
            or not callback_message
            or callback_message.chat.id != ADMIN_USER_ID
            or callback_message.chat.type != "private"
        ):
            await query.answer("Нет доступа", show_alert=True)
            return

        should_start = query.data == "tracker:on"
        if should_start == tracker.enabled.is_set():
            await query.answer("Трекер уже запущен" if should_start else "Трекер уже остановлен")
            return
        await query.answer("Запускаю трекер…" if should_start else "Останавливаю трекер…")
        try:
            if should_start:
                await tracker.start()
            else:
                await tracker.stop()
            try:
                await callback_message.edit_text(tracker.panel_text(), reply_markup=tracker.keyboard())
            except TelegramBadRequest as error:
                if "message is not modified" not in str(error).lower():
                    raise
        except Exception as error:
            log.exception("Не удалось изменить состояние трекера")
            try:
                await callback_message.edit_text(tracker.panel_text(), reply_markup=tracker.keyboard())
            except TelegramBadRequest as edit_error:
                if "message is not modified" not in str(edit_error).lower():
                    log.warning("Не удалось обновить панель трекера: %s", edit_error)
            except Exception:
                log.exception("Не удалось обновить панель управления после ошибки")
            if isinstance(error, MTProtoSessionUnauthorizedError):
                message = "MTProto-сессия не авторизована. Обнови Telethon-сессию и нажми «Запустить трекер» снова."
            else:
                message = "Не удалось изменить состояние. Подробности записаны в лог."
            try:
                await callback_message.answer(message)
            except Exception:
                log.exception("Не удалось показать администратору причину ошибки")

    dispatcher.include_router(router)
    return dispatcher


async def setup():
    if os.path.exists(TOPICS_FILE):
        log.error("%s уже существует — удали его вручную, если хочешь пересоздать топики", TOPICS_FILE)
        return
    bot = new_bot()
    ids = []
    try:
        for index, name in enumerate(TOPIC_NAMES):
            slot = TOPIC_EMOJI_SLOTS[index] if index < len(TOPIC_EMOJI_SLOTS) else None
            assigned = ADMIN_EMOJI_SLOTS.get(slot) if slot else None
            topic_options = {"icon_custom_emoji_id": assigned[0]} if assigned and assigned[0] else {}
            topic = await bot.create_forum_topic(CHAT_ID, name, **topic_options)
            ids.append(topic.message_thread_id)
            log.info("Топик «%s» -> %s", name, topic.message_thread_id)
            await asyncio.sleep(1.5)
    finally:
        await bot.session.close()
    with open(TOPICS_FILE, "w") as f:
        json.dump(ids, f)
    log.info("Готово, сохранено в %s", TOPICS_FILE)


async def setup_black_topic():
    """Create and save the dedicated black-backdrop topic if it is missing."""
    if not os.path.exists(TOPICS_FILE):
        log.error("Нет %s — сначала запусти: python main.py setup", TOPICS_FILE)
        return
    with open(TOPICS_FILE, encoding="utf-8") as topics_file:
        ids = json.load(topics_file)
    if len(ids) == len(TOPIC_NAMES):
        log.info("Топик «%s» уже добавлен", BLACK_BACKDROP_TOPIC_NAME)
        return
    if len(ids) != len(TIERS):
        log.error("Неожиданное число топиков в %s: %s", TOPICS_FILE, len(ids))
        return

    bot = new_bot()
    try:
        assigned = ADMIN_EMOJI_SLOTS.get("topic_black")
        topic_options = {"icon_custom_emoji_id": assigned[0]} if assigned and assigned[0] else {}
        topic = await bot.create_forum_topic(CHAT_ID, BLACK_BACKDROP_TOPIC_NAME, **topic_options)
    finally:
        await bot.session.close()
    ids.append(topic.message_thread_id)
    with open(TOPICS_FILE, "w", encoding="utf-8") as topics_file:
        json.dump(ids, topics_file, ensure_ascii=False)
    log.info("Топик «%s» -> %s; сохранено в %s", BLACK_BACKDROP_TOPIC_NAME, topic.message_thread_id, TOPICS_FILE)


async def setup_referral_topic():
    """Create or update the dedicated referral topic and its campaign post."""
    bot = new_bot()
    try:
        me = await bot.get_me()
        bot_url = f"https://t.me/{me.username}?start=referral"
        topic_data = {}
        if os.path.exists(REFERRAL_TOPIC_FILE):
            try:
                with open(REFERRAL_TOPIC_FILE, encoding="utf-8") as file:
                    topic_data = json.load(file)
            except (OSError, json.JSONDecodeError):
                log.warning("Не удалось прочитать %s; создаю новую тему", REFERRAL_TOPIC_FILE)
                topic_data = {}

        thread_id = topic_data.get("thread_id") if isinstance(topic_data, dict) else None
        message_id = topic_data.get("message_id") if isinstance(topic_data, dict) else None
        if not isinstance(thread_id, int) or thread_id <= 0:
            topic = await bot.create_forum_topic(CHAT_ID, "ПРИВЕДИ ДРУГА · 0.1 TON")
            thread_id = topic.message_thread_id
            topic_data = {"thread_id": thread_id, "message_id": None}
            with open(REFERRAL_TOPIC_FILE, "w", encoding="utf-8") as file:
                json.dump(topic_data, file, ensure_ascii=False, indent=2)
            log.info("Создана реферальная тема: thread_id=%s", thread_id)

        campaign_text = (
            f"{card_emoji('stars')} <b>ПРИВОДИ ДРУЗЕЙ · ЗАРАБАТЫВАЙ TON</b>\n"
            "━━━━━━━━━━━━━━━━━━\n\n"
            "Получай <b>0.1 TON за каждого приглашённого</b>, который откроет твою ссылку и купит доступ.\n\n"
            f"{card_emoji('stars')} 1 оплаченный друг — {card_emoji('ton')} <b>0.1 TON</b>\n"
            f"{card_emoji('stars')} 10 оплаченных друзей — {card_emoji('ton')} <b>1 TON</b>\n"
            f"{card_emoji('stars')} 100 оплаченных друзей — {card_emoji('ton')} <b>10 TON</b>\n\n"
            "<b>Как это работает</b>\n"
            "1. Нажми кнопку и получи свою ссылку.\n"
            "2. Отправь её другу — он должен открыть бота именно по этой ссылке.\n"
            "3. Друг оплачивает доступ администратору. После проверки админ выдаёт доступ командой "
            "<code>/grant ID</code>, и приглашение засчитывается.\n"
            f"4. После подтверждения покупки напиши <a href=\"{ADMIN_CONTACT_URL}\">{ADMIN_CONTACT}</a> "
            "и сообщи ID приглашённого, чтобы забрать бонус.\n\n"
            "Учитывается только первый переход нового пользователя; один пользователь — одно приглашение. "
            "Самоприглашения и уже выданный ранее доступ не засчитываются. Выплата производится вручную администратором."
        )
        keyboard = InlineKeyboardMarkup(inline_keyboard=[
            [InlineKeyboardButton(text="Получить свою реферальную ссылку", url=bot_url)],
            [InlineKeyboardButton(text="Написать админу", url=ADMIN_CONTACT_URL)],
        ])
        if isinstance(message_id, int) and message_id > 0:
            try:
                await bot.edit_message_text(
                    campaign_text,
                    chat_id=CHAT_ID,
                    message_id=message_id,
                    reply_markup=keyboard,
                    disable_web_page_preview=True,
                )
            except TelegramBadRequest as error:
                if "message is not modified" not in str(error).lower():
                    log.warning("Не удалось обновить реферальное объявление; отправляю новое: %s", error)
                    sent = await bot.send_message(
                        CHAT_ID,
                        campaign_text,
                        message_thread_id=thread_id,
                        reply_markup=keyboard,
                        disable_web_page_preview=True,
                    )
                    message_id = sent.message_id
        else:
            sent = await bot.send_message(
                CHAT_ID,
                campaign_text,
                message_thread_id=thread_id,
                reply_markup=keyboard,
                disable_web_page_preview=True,
            )
            message_id = sent.message_id

        topic_data = {"thread_id": thread_id, "message_id": message_id}
        with open(REFERRAL_TOPIC_FILE, "w", encoding="utf-8") as file:
            json.dump(topic_data, file, ensure_ascii=False, indent=2)
        log.info("Реферальное объявление опубликовано: topic=%s, message=%s", thread_id, message_id)
    finally:
        await bot.session.close()


async def login_session():
    """Authorize the MTProto account interactively from a local terminal."""
    client = TelegramClient(SESSION_PATH, API_ID, API_HASH)
    try:
        await client.start()
        account = await client.get_me()
        log.info("Telethon-сессия авторизована; account_id=%s", getattr(account, "id", "unknown"))
    finally:
        if client.is_connected():
            await client.disconnect()


async def run():
    if not os.path.exists(TOPICS_FILE):
        log.error("Нет %s — сначала запусти: python main.py setup", TOPICS_FILE)
        return
    with open(TOPICS_FILE) as f:
        topics = json.load(f)
    if len(topics) != len(TOPIC_NAMES):
        log.error("Число топиков в %s не совпадает с TOPIC_NAMES", TOPICS_FILE)
        return

    bot = new_bot()
    bot_clients = [bot]
    publishing_bots = [bot]
    mtproto_clients = []
    for session_path in SESSION_PATHS:
        if os.path.exists(session_path):
            mtproto_clients.append(TelegramClient(session_path, API_ID, API_HASH))
        else:
            log.warning("Резервная Telethon-сессия не найдена: %s", session_path)
    client = FailoverMTProtoClient(mtproto_clients)

    try:
        if BOT2_TOKEN:
            second_bot = new_bot(BOT2_TOKEN)
            bot_clients.append(second_bot)
            try:
                bot_identity = await second_bot.get_me()
                member = await second_bot.get_chat_member(CHAT_ID, bot_identity.id)
                member_status = getattr(member, "status", "")
                can_send = getattr(member, "can_send_messages", None)
                if member_status in {"left", "kicked"} or (
                    member_status == "restricted" and not can_send
                ) or (member_status == "administrator" and can_send is False):
                    log.warning(
                        "Второй бот авторизован, но не может писать в целевую группу; отправляет только основной"
                    )
                else:
                    publishing_bots.append(second_bot)
                    log.info("Второй бот подключён к публикации лотов")
            except Exception as error:
                log.warning(
                    "Второй бот пока не подключён к публикации (%s); отправляет только основной",
                    type(error).__name__,
                )
        else:
            log.warning("BOT2_TOKEN не задан; отправляет только основной бот")

        try:
            await sync_forum_topics(bot, topics)
        except Exception as error:
            log.warning("Не удалось синхронизировать значки и названия топиков: %s", error)

        log.info(
            "Подготовлен пул из %s MTProto-сессий; одновременно используется одна, при отзыве будет выбрана следующая",
            len(mtproto_clients),
        )

        wakeup = asyncio.Event()
        collection_round_done = asyncio.Event()
        tracker_enabled = asyncio.Event()
        if os.environ.get("TRACKER_START_ENABLED", "").strip().casefold() in {"1", "true", "yes", "on"}:
            tracker_enabled.set()
        tracker = TrackerControl(client, tracker_enabled, wakeup)
        dispatcher = build_dispatcher(tracker)
        try:
            await client.initialize()
            await load_premium_emoji_packs(client)
        except MTProtoSessionUnauthorizedError as error:
            tracker_enabled.clear()
            log.critical("Нет доступных MTProto-сессий: %s", error)
        except Exception:
            tracker_enabled.clear()
            log.exception("Не удалось подготовить резервный пул MTProto-сессий")

        try:
            await send_control_panel(bot, tracker)
        except Exception as error:
            log.warning("Не удалось прислать панель в личку (%s); администратору нужно отправить боту /start", error)
        await asyncio.gather(
            sender(publishing_bots, client, wakeup, collection_round_done, topics, tracker_enabled),
            poller(client, wakeup, collection_round_done, tracker_enabled),
            expire_access_grants(bot),
            dispatcher.start_polling(
                bot,
                allowed_updates=dispatcher.resolve_used_update_types(),
                close_bot_session=False,
            ),
        )
    finally:
        for bot_client in bot_clients:
            await bot_client.session.close()
        for mtproto_client in mtproto_clients:
            if mtproto_client.is_connected():
                await mtproto_client.disconnect()


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "run"
    if cmd == "setup":
        asyncio.run(setup())
    elif cmd == "setup-black-topic":
        asyncio.run(setup_black_topic())
    elif cmd == "setup-referral":
        asyncio.run(setup_referral_topic())
    elif cmd == "run":
        asyncio.run(run())
    elif cmd == "login-session":
        asyncio.run(login_session())
    elif cmd == "retry-failed":
        print(f"Возвращено в очередь: {retry_failed_outbox()}")
    else:
        print("Использование: python main.py [setup|setup-black-topic|setup-referral|run|login-session|retry-failed]")
