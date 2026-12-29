# Импорты
import asyncio
import json
import logging
import os
import threading
import time
import uuid
import calendar
import database
from game_dates import parse_date, stored_game_date, display_game_date, game_choice_label, match_game_label
from user_identity import PLATFORM_MANUAL, detect_platform_by_user_id
from game_editing import (
    GAME_TYPES,
    format_schedule_change,
    game_cancellation_recipients,
    normalize_game_time,
    schedule_change_recipients,
)
from announcement_formatting import format_announcement
from reminder_formatting import format_reminder_game_date, game_week_phrase
from player_of_month import PLAYER_TITLES, clamp_page, decorate_player_of_month
from game_hosting import add_host_label, order_with_host_first, participant_number
from club_members import format_club_member_label
from birthday_formatting import (
    birthday_day_month,
    birthday_reminder_due,
    birthday_year_is_known,
    display_birth_date,
    parse_vk_birth_date,
)

from aiogram import Bot, Dispatcher, types, F
from aiogram.filters import Command
from aiogram.fsm.context import FSMContext
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.fsm.storage.redis import RedisStorage
from redis.asyncio import Redis
from aiogram.fsm.state import State, StatesGroup
from aiogram.utils.keyboard import ReplyKeyboardBuilder, InlineKeyboardBuilder
from aiogram_calendar import SimpleCalendar, SimpleCalendarCallback
from aiogram_calendar.schemas import SimpleCalAct
import datetime
from zoneinfo import ZoneInfo
import vk_api
from vk_api.bot_longpoll import VkBotLongPoll, VkBotEventType
from vk_api.keyboard import VkKeyboard, VkKeyboardColor

# Настройка логирования
logging.basicConfig(level=logging.INFO)

API_TOKEN = (
    os.environ.get("TELEGRAM_BOT_TOKEN")
    or os.environ.get("BOT_TOKEN")
    or os.environ.get("TELEGRAM_TOKEN")
)
VK_BOT_TOKEN_ENV = os.environ.get("VK_BOT_TOKEN")
VK_TOKEN_ENV = os.environ.get("VK_TOKEN")
VK_TOKEN = VK_BOT_TOKEN_ENV or VK_TOKEN_ENV
VK_GROUP_ID = os.environ.get("VK_GROUP_ID")
DISABLE_TELEGRAM_POLLING = os.environ.get("DISABLE_TELEGRAM_POLLING", "").strip().lower() in {"1", "true", "yes", "on"}
ADMIN_ID = 2127578673
SECOND_ADMIN_ID = 703800719
ADMIN_IDS = {ADMIN_ID, SECOND_ADMIN_ID}
VK_ADMIN_ID = int(os.environ.get("VK_ADMIN_ID") or ADMIN_ID)
REDIS_URL = os.environ.get("REDIS_URL")
PLATFORM_TELEGRAM = "telegram"
PLATFORM_VK = "vk"
VK_MAX_BUTTONS_ON_LINE = 5
VK_MAX_LINES = 10
VK_REMINDER_USERS_PAGE_SIZE = 8
CLUB_MEMBERS_PAGE_SIZE = 10
PLAYER_OF_MONTH_PAGE_SIZE = 10
VK_LONGPOLL_RECONNECT_DELAY_SECONDS = 5
BIRTHDAY_NOTIFICATION_RECIPIENTS = (703800719, 441286301, 1027500373, 2127578673)
BIRTHDAY_NOTIFICATION_HOUR = 10
ADMIN_PARTICIPANTS_FORMAT_NAME = "name_only"
ADMIN_PARTICIPANTS_FORMAT_NAME_NICK = "name_nick"
ADMIN_PARTICIPANTS_FORMAT_FULL = "name_nick_link"
ADMIN_PARTICIPANTS_FORMAT_LABELS = {
    ADMIN_PARTICIPANTS_FORMAT_NAME: "• имя фамилия",
    ADMIN_PARTICIPANTS_FORMAT_NAME_NICK: "• имя фамилия и ник",
    ADMIN_PARTICIPANTS_FORMAT_FULL: "• имя фамилия ник и ссылка на профиль",
}

# Проверка наличия токена
if not API_TOKEN:
    raise ValueError("❌ Не задан токен бота. Укажи TELEGRAM_BOT_TOKEN (или BOT_TOKEN / TELEGRAM_TOKEN)")

# Инициализация бота и диспетчера
bot = Bot(token=API_TOKEN)
redis = None
vk_session = None
vk_api_client = None
vk_longpoll = None
vk_states = {}


def mask_secret(secret: str) -> str:
    if not secret:
        return "missing"
    if len(secret) <= 8:
        return "*" * len(secret)
    return f"{secret[:4]}...{secret[-4:]}"


if REDIS_URL:
    try:
        redis = Redis.from_url(REDIS_URL, socket_connect_timeout=1, socket_timeout=1)
        storage = RedisStorage(redis=redis)
        logging.info("Используется RedisStorage")
    except Exception as e:
        redis = None
        storage = MemoryStorage()
        logging.warning(f"Не удалось настроить RedisStorage, переключаемся на MemoryStorage: {e}")
else:
    storage = MemoryStorage()
    logging.warning("REDIS_URL не задан. Используется MemoryStorage (FSM-состояние не сохраняется между перезапусками)")

dp = Dispatcher(storage=storage)

# Инициализация БД
LEGACY_GAME_YEAR = database.init_db()

def execute_query(query, params=(), fetch=False, fetchone=False):
    conn = database.get_connection()
    cursor = conn.cursor()
    try:
        cursor.execute(query, params)
        result = cursor.fetchall() if fetch else cursor.fetchone() if fetchone else None
        conn.commit()
        return result
    except Exception as e:
        logging.error(f"Database error: {e}")
        conn.rollback()
        raise e
    finally:
        cursor.close()
        conn.close()


def seconds_until_monthly_player_cleanup():
    now = datetime.datetime.now(ZoneInfo("Europe/Moscow"))
    target = now.replace(day=1, hour=0, minute=5, second=0, microsecond=0)
    if now >= target:
        if now.day == 1:
            return 0
        target = target.replace(year=target.year + (target.month == 12), month=(target.month % 12) + 1)
    return max(0, (target - now).total_seconds())


async def monthly_player_cleanup():
    while True:
        await asyncio.sleep(seconds_until_monthly_player_cleanup())
        try:
            deleted = await asyncio.to_thread(database.delete_inactive_players)
            if deleted:
                names = "\n".join(f"• {p[2] or ''} {p[3] or ''} ({p[4] or 'ник не указан'}) · ID {p[1]}" for p in deleted)
                await notify_admin(f"🧹 Ежемесячно удалены неактивные игроки:\n{names}")
            logging.info("Ежемесячная очистка игроков: удалено %s", len(deleted))
        except Exception:
            logging.exception("Не удалось выполнить ежемесячную очистку игроков")


def seconds_until_birthday_notification(now=None):
    now = now or datetime.datetime.now(ZoneInfo("Europe/Moscow"))
    target = now.replace(
        hour=BIRTHDAY_NOTIFICATION_HOUR,
        minute=0,
        second=0,
        microsecond=0,
    )
    if now >= target:
        target += datetime.timedelta(days=1)
    return max(0, (target - now).total_seconds())


async def send_due_birthday_notifications(today=None):
    today = today or datetime.datetime.now(ZoneInfo("Europe/Moscow")).date()
    birthday_users = execute_query(
        """
        SELECT user_id, platform, platform_user_id, first_name, last_name,
               mafia_nick, telegram_username, vk_username, birth_date
        FROM users
        WHERE birth_date IS NOT NULL
        """,
        fetch=True,
    ) or []

    for user in birthday_users:
        user_id, platform, platform_user_id, first_name, last_name, mafia_nick, tg_username, vk_username, birth_date = user
        if platform == PLATFORM_MANUAL:
            continue
        birthday_today = birthday_reminder_due(birth_date, today, 0)
        birthday_in_three_days = birthday_reminder_due(birth_date, today, 3)
        if not birthday_today and not birthday_in_three_days:
            continue

        occurrence = birthday_today or birthday_in_three_days
        notification_type = "birthday" if birthday_today else "three_days"
        birthday_display = birthday_day_month(birth_date)
        player_nick = (mafia_nick or first_name or last_name or f"ID {user_id}").strip()
        profile_link = build_profile_link(platform, platform_user_id or get_platform_user_id(user_id), tg_username, vk_username)
        notification_text = (
            f"Привет! Напоминаю, что {birthday_display} у {player_nick} день рождения! "
            f"Не забудьте поздравить!\n\nПрофиль: {profile_link}"
        )

        for recipient_user_id in BIRTHDAY_NOTIFICATION_RECIPIENTS:
            claim = execute_query(
                """
                INSERT INTO birthday_notification_deliveries
                    (birthday_user_id, recipient_user_id, birthday_occurrence, notification_type)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT (birthday_user_id, recipient_user_id, birthday_occurrence, notification_type)
                DO UPDATE SET claimed_at = clock_timestamp()
                WHERE birthday_notification_deliveries.sent_at IS NULL
                  AND birthday_notification_deliveries.claimed_at < clock_timestamp() - INTERVAL '10 minutes'
                RETURNING 1
                """,
                (user_id, recipient_user_id, occurrence, notification_type),
                fetchone=True,
            )
            if not claim:
                continue

            delivered = False
            for attempt in range(3):
                try:
                    await send_text_to_user(recipient_user_id, notification_text)
                    delivered = True
                    break
                except Exception:
                    logging.exception(
                        "Не удалось отправить напоминание о ДР участника %s администратору %s",
                        user_id,
                        recipient_user_id,
                    )
                    if attempt < 2:
                        await asyncio.sleep(5)

            if delivered:
                execute_query(
                    """
                    UPDATE birthday_notification_deliveries
                    SET sent_at = clock_timestamp()
                    WHERE birthday_user_id = %s AND recipient_user_id = %s
                      AND birthday_occurrence = %s AND notification_type = %s
                    """,
                    (user_id, recipient_user_id, occurrence, notification_type),
                )
            else:
                execute_query(
                    """
                    DELETE FROM birthday_notification_deliveries
                    WHERE birthday_user_id = %s AND recipient_user_id = %s
                      AND birthday_occurrence = %s AND notification_type = %s
                    """,
                    (user_id, recipient_user_id, occurrence, notification_type),
                )


async def birthday_notification_scheduler():
    while True:
        now = datetime.datetime.now(ZoneInfo("Europe/Moscow"))
        if now.hour >= BIRTHDAY_NOTIFICATION_HOUR:
            try:
                await send_due_birthday_notifications(now.date())
            except Exception:
                logging.exception("Не удалось проверить дни рождения")
        await asyncio.sleep(seconds_until_birthday_notification(now))


def make_internal_user_id(platform: str, platform_user_id: int) -> int:
    numeric_user_id = int(platform_user_id)
    if platform == PLATFORM_VK:
        return -abs(numeric_user_id)
    return abs(numeric_user_id)


def get_platform_user_id(user_id: int) -> int:
    return abs(int(user_id))


def telegram_internal_user_id(user: types.User) -> int:
    return make_internal_user_id(PLATFORM_TELEGRAM, user.id)


def get_user_record(user_id: int):
    return execute_query(
        """
        SELECT user_id, platform, platform_user_id, first_name, last_name, mafia_nick,
               telegram_username, vk_username
        FROM users
        WHERE user_id = %s
        """,
        (user_id,),
        fetchone=True
    )


def get_display_username(user_row) -> str:
    if not user_row:
        return "username не указан"

    telegram_username = user_row[6] if len(user_row) > 6 else None
    vk_username = user_row[7] if len(user_row) > 7 else None
    platform = user_row[1] if len(user_row) > 1 else detect_platform_by_user_id(user_row[0])
    platform_user_id = user_row[2] if len(user_row) > 2 else get_platform_user_id(user_row[0])

    if telegram_username:
        return f"@{telegram_username}"
    if vk_username:
        return f"vk.com/{vk_username}"
    if platform == PLATFORM_VK:
        return f"vk id{platform_user_id}"
    return "username не указан"


def build_profile_link(platform: str, platform_user_id: int, telegram_username: str = None, vk_username: str = None) -> str:
    if platform == PLATFORM_MANUAL:
        return "Добавлен вручную, аккаунт не привязан"
    if telegram_username:
        return f"https://t.me/{telegram_username}"
    if platform == PLATFORM_TELEGRAM:
        return f"tg://user?id={platform_user_id}"
    if vk_username:
        return f"https://vk.com/{vk_username}"
    return f"https://vk.com/id{platform_user_id}"


def fetch_club_members():
    return execute_query(
        """
        SELECT user_id, platform, platform_user_id, first_name, last_name, mafia_nick,
               age, telegram_username, vk_username, birth_date, birth_year_known
        FROM users
        ORDER BY mafia_nick NULLS LAST, first_name NULLS LAST, last_name NULLS LAST, user_id
        """,
        fetch=True,
    )


def get_player_of_month_id(game_id: int = None):
    try:
        rows = execute_query(
            """
            SELECT key, value FROM settings
            WHERE key IN ('player_of_month', 'player_title_month', 'player_title_mvp',
                          'player_title_sheriff', 'player_title_don', 'player_title_red',
                          'player_title_black')
               OR (%s IS NOT NULL AND key = %s)
            """,
            (f"player_title_table_savior_game_{game_id}" if game_id is not None else None,
             f"player_title_table_savior_game_{game_id}" if game_id is not None else None), fetch=True,
        )
    except Exception:
        # Award badges are optional; a settings lookup must not hide participant lists.
        logging.exception("Не удалось загрузить титулы игроков")
        return {}
    holders = {}
    for key, value in rows or []:
        title_key = "month" if key == "player_of_month" else key.removeprefix("player_title_")
        if title_key.startswith("table_savior_game_"):
            title_key = "table_savior"
        if title_key not in PLAYER_TITLES or not value:
            continue
        try:
            holders[title_key] = int(value)
        except (TypeError, ValueError):
            logging.warning("Некорректный титул игрока %s в settings: %r", key, value)
    try:
        today = datetime.datetime.now(ZoneInfo("Europe/Moscow")).date()
        birthday_rows = execute_query(
            "SELECT user_id, birth_date FROM users WHERE birth_date IS NOT NULL",
            fetch=True,
        ) or []
        birthday_holders = {
            int(user_id)
            for user_id, birth_date in birthday_rows
            if any(birthday_reminder_due(birth_date, today, days) for days in range(4))
        }
        if birthday_holders:
            holders["birthday"] = birthday_holders
    except Exception:
        logging.exception("Не удалось определить именинников")
    return holders


def set_player_of_month(user_id: int, title_key: str = "month", game_id: int = None):
    if title_key == "table_savior":
        if game_id is None:
            raise ValueError("Для титула спасителя стола нужна игра")
        setting_key = f"player_title_table_savior_game_{game_id}"
    else:
        setting_key = "player_of_month" if title_key == "month" else f"player_title_{title_key}"
    execute_query(
        """
        INSERT INTO settings (key, value) VALUES (%s, %s)
        ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value
        """,
        (setting_key, str(user_id)),
    )


def player_of_month_page_title(users, page: int) -> str:
    current_page, total_pages = clamp_page(len(users), page, PLAYER_OF_MONTH_PAGE_SIZE)
    return f"Выберите игрока месяца (страница {current_page + 1}/{total_pages}):"


def telegram_player_of_month_keyboard(users, page: int):
    current_page, total_pages = clamp_page(len(users), page, PLAYER_OF_MONTH_PAGE_SIZE)
    start = current_page * PLAYER_OF_MONTH_PAGE_SIZE
    builder = InlineKeyboardBuilder()
    for user in users[start:start + PLAYER_OF_MONTH_PAGE_SIZE]:
        builder.button(text=club_member_nick(user), callback_data=f"player_month_select_{user[0]}")
    if current_page > 0:
        builder.button(text="⬅️", callback_data=f"player_month_page_{current_page - 1}")
    if current_page + 1 < total_pages:
        builder.button(text="➡️", callback_data=f"player_month_page_{current_page + 1}")
    builder.button(text="🔙 Назад", callback_data="player_month_back")
    builder.adjust(1)
    return builder.as_markup()


def format_club_member_info(user_row) -> str:
    user_id, platform, platform_user_id, first_name, last_name, mafia_nick, age, tg_username, vk_username, *extra = user_row
    birth_date = extra[0] if extra else None
    birth_year_known = extra[1] if len(extra) > 1 else True
    resolved_platform = platform or detect_platform_by_user_id(user_id)
    resolved_platform_user_id = platform_user_id or get_platform_user_id(user_id)
    profile_link = build_profile_link(resolved_platform, resolved_platform_user_id, tg_username, vk_username)
    return (
        "👤 Информация об участнике клуба:\n"
        f"Имя: {first_name or 'не указано'}\n"
        f"Фамилия: {last_name or 'не указана'}\n"
        f"Ник: {mafia_nick or 'не указан'}\n"
        f"Возраст: {age if age is not None else 'не указан'}\n"
        f"Дата рождения: {display_birth_date(birth_date, birth_year_known)}\n"
        f"Профиль: {profile_link}"
    )


def club_member_nick(user_row) -> str:
    return (user_row[5] or f"ID {user_row[0]}").strip()


def upsert_user(
    platform: str,
    platform_user_id: int,
    first_name: str,
    last_name: str,
    mafia_nick: str,
    age: int,
    telegram_username: str = None,
    vk_username: str = None,
    birth_date=None,
    birth_year_known=None,
):
    internal_user_id = make_internal_user_id(platform, platform_user_id)
    execute_query(
        """
        INSERT INTO users (
            user_id, platform, platform_user_id, first_name, last_name,
            mafia_nick, age, telegram_username, vk_username, birth_date, birth_year_known
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT(user_id) DO UPDATE SET
            platform = EXCLUDED.platform,
            platform_user_id = EXCLUDED.platform_user_id,
            first_name = EXCLUDED.first_name,
            last_name = EXCLUDED.last_name,
            mafia_nick = EXCLUDED.mafia_nick,
            age = EXCLUDED.age,
            telegram_username = EXCLUDED.telegram_username,
            vk_username = EXCLUDED.vk_username,
            birth_date = COALESCE(EXCLUDED.birth_date, users.birth_date),
            birth_year_known = CASE WHEN EXCLUDED.birth_date IS NOT NULL
                                    THEN EXCLUDED.birth_year_known ELSE users.birth_year_known END
        """,
        (
            internal_user_id,
            platform,
            int(platform_user_id),
            first_name,
            last_name,
            mafia_nick,
            age,
            telegram_username,
            vk_username,
            birth_date,
            True if birth_year_known is None else bool(birth_year_known),
        ),
    )
    return internal_user_id


async def send_text_to_user(user_id: int, text: str, parse_mode: str = None, reply_markup=None):
    platform = detect_platform_by_user_id(user_id)
    if platform == PLATFORM_MANUAL:
        raise ValueError("У игрока, добавленного вручную, нет аккаунта для уведомлений")
    platform_user_id = get_platform_user_id(user_id)

    if platform == PLATFORM_TELEGRAM:
        await bot.send_message(
            platform_user_id,
            text,
            parse_mode=parse_mode,
            reply_markup=reply_markup
        )
        return

    if not vk_api_client:
        logging.warning("VK API client не инициализирован, сообщение не отправлено пользователю %s", user_id)
        return

    vk_api_client.messages.send(
        user_id=platform_user_id,
        random_id=uuid.uuid4().int & 0x7FFFFFFF,
        message=text.replace("<b>", "").replace("</b>", "") if parse_mode == "HTML" else text,
        keyboard=reply_markup
    )


async def notify_admin(text: str):
    for admin_id in ADMIN_IDS:
        await bot.send_message(admin_id, text)


def build_new_user_notification_text(
    platform: str,
    platform_user_id: int,
    first_name: str,
    last_name: str,
    mafia_nick: str,
    age: int,
    telegram_username: str = None,
    vk_username: str = None,
) -> str:
    platform_label = "Telegram" if platform == PLATFORM_TELEGRAM else "VK"
    username = telegram_username or vk_username
    username_line = f"@{username}" if telegram_username else (f"vk.com/{username}" if vk_username else "не указан")
    profile_link = build_profile_link(platform, platform_user_id, telegram_username, vk_username)

    return (
        "👤 Новый пользователь зарегистрировался в боте\n"
        f"Платформа: {platform_label}\n"
        f"Имя: {first_name} {last_name}\n"
        f"Ник в мафии: {mafia_nick}\n"
        f"Возраст: {age}\n"
        f"Username: {username_line}\n"
        f"Профиль: {profile_link}"
    )


async def notify_admin_about_new_user(
    platform: str,
    platform_user_id: int,
    first_name: str,
    last_name: str,
    mafia_nick: str,
    age: int,
    telegram_username: str = None,
    vk_username: str = None,
):
    try:
        await notify_admin(
            build_new_user_notification_text(
                platform=platform,
                platform_user_id=platform_user_id,
                first_name=first_name,
                last_name=last_name,
                mafia_nick=mafia_nick,
                age=age,
                telegram_username=telegram_username,
                vk_username=vk_username,
            )
        )
    except Exception as e:
        logging.warning(f"Не удалось отправить админу уведомление о новом пользователе: {e}")


def is_telegram_admin(user_id: int) -> bool:
    return user_id in ADMIN_IDS


def build_game_title(game_name: str, game_date: str) -> str:
    return f"{display_game_date(game_date)} {game_name}"


def find_game_by_label(text, deleted=False, upcoming=False):
    games = execute_query(
        "SELECT game_id, game_name, game_date FROM games WHERE is_deleted = %s",
        (deleted,), fetch=True,
    )
    if upcoming:
        games = filter_upcoming_games(games)
    return match_game_label(games, text)


def fetch_active_games(include_deleted: bool = False):
    if include_deleted:
        return sort_games_by_date(
            execute_query("SELECT game_id, game_name, game_date, is_deleted FROM games", fetch=True)
        )
    return sort_games_by_date(
        execute_query("SELECT game_id, game_name, game_date FROM games WHERE is_deleted = FALSE", fetch=True)
    )


def fetch_upcoming_games():
    return sort_games_by_date(filter_upcoming_games(fetch_active_games()))

def fetch_admin_games():
    """All upcoming games plus the most recent past game, if any."""
    games = fetch_active_games()
    upcoming = filter_upcoming_games(games)
    past = [game for game in games if not is_upcoming_game(game[2])]
    return sort_games_by_date(([past[-1]] if past else []) + upcoming)

def limit_registration_games(games, is_admin: bool = False):
    return games[:5]


def get_game_host_id(game_id: int):
    row = execute_query(
        """
        SELECT gh.user_id
        FROM game_hosts gh
        JOIN registrations r ON r.game_id = gh.game_id AND r.user_id = gh.user_id
        WHERE gh.game_id = %s AND r.status = 'registered'
        """,
        (game_id,),
        fetchone=True,
    )
    return row[0] if row else None


def set_game_host(game_id: int, user_id: int):
    execute_query(
        """
        INSERT INTO game_hosts (game_id, user_id) VALUES (%s, %s)
        ON CONFLICT (game_id) DO UPDATE SET user_id = EXCLUDED.user_id
        """,
        (game_id, user_id),
    )


async def format_user_participants_async(game_id: int, title: str) -> str:
    participants = execute_query(
        """
        SELECT u.user_id, u.mafia_nick
        FROM registrations r
        JOIN users u ON r.user_id = u.user_id
        WHERE r.game_id = %s AND r.status = %s
        ORDER BY r.registered_at, r.user_id
        """,
        (game_id, 'registered'),
        fetch=True
    )
    thinking_users = set(await get_thinking(game_id))
    late_users = set(await get_late_players(game_id))
    player_of_month_id = get_player_of_month_id(game_id)
    host_user_id = get_game_host_id(game_id)

    if not participants and not thinking_users:
        return f"На игру {title} пока никто не записался."

    response = f"Список участников на игру {title}:\n"
    participant_ids = {uid for uid, _ in participants}
    participants = order_with_host_first(participants, host_user_id, late_users)
    host_participants = [p for p in participants if p[0] == host_user_id]
    regular_participants = [p for p in participants if p[0] != host_user_id]

    idx = 1
    for uid, nick in host_participants + regular_participants:
        mark = " (думает)" if uid in thinking_users else ""
        late_mark = " (опоздает)" if uid in late_users else ""
        nick = decorate_player_of_month(nick, uid, player_of_month_id)
        nick = add_host_label(nick, uid, host_user_id)
        response += f"{participant_number(idx, uid, host_user_id)}. {nick}{mark}{late_mark}\n"
        if uid != host_user_id:
            idx += 1

    for uid in thinking_users:
        if uid not in participant_ids:
            ud = execute_query("SELECT mafia_nick FROM users WHERE user_id=%s", (uid,), fetchone=True)
            if ud:
                nick = decorate_player_of_month(ud[0], uid, player_of_month_id)
                response += f"- {nick} (думает)\n"
    return response.strip()


def build_admin_participant_display(
    first_name: str,
    last_name: str,
    nick: str,
    platform: str,
    platform_user_id: int,
    tg_username: str = None,
    vk_username: str = None,
    participants_format: str = ADMIN_PARTICIPANTS_FORMAT_FULL,
) -> str:
    if participants_format == ADMIN_PARTICIPANTS_FORMAT_NAME:
        return f"{first_name} {last_name}"
    if participants_format == ADMIN_PARTICIPANTS_FORMAT_NAME_NICK:
        return f"{first_name} {last_name} ({nick})"
    profile_link = build_profile_link(platform, platform_user_id, tg_username, vk_username)
    return f"{first_name} {last_name} ({nick}, {profile_link})"


async def format_admin_participants_with_format(game_id: int, title: str, participants_format: str) -> str:
    participants = execute_query(
        """
        SELECT u.user_id, u.first_name, u.last_name, u.mafia_nick, u.telegram_username, u.vk_username, u.platform, u.platform_user_id
        FROM registrations r
        JOIN users u ON r.user_id = u.user_id
        WHERE r.game_id = %s AND r.status = %s
        ORDER BY r.registered_at, r.user_id
        """,
        (game_id, 'registered'),
        fetch=True
    )
    thinking_users = set(await get_thinking(game_id))
    late_users = set(await get_late_players(game_id))
    player_of_month_id = get_player_of_month_id(game_id)
    host_user_id = get_game_host_id(game_id)

    if not participants and not thinking_users:
        return f"На игру {title} пока никто не записался."

    response = f"Список участников на игру {title}:\n"
    ordered_participants = order_with_host_first(participants, host_user_id, late_users)

    regular_index = 1
    for user_id, first_name, last_name, nick, tg_username, vk_username, platform, platform_user_id in ordered_participants:
        mark = " (думает)" if user_id in thinking_users else ""
        late_mark = " (опоздает)" if user_id in late_users else ""
        participant_view = build_admin_participant_display(
            first_name,
            last_name,
            nick,
            platform,
            platform_user_id,
            tg_username,
            vk_username,
            participants_format,
        )
        participant_view = decorate_player_of_month(participant_view, user_id, player_of_month_id)
        participant_view = add_host_label(participant_view, user_id, host_user_id)
        response += f"{participant_number(regular_index, user_id, host_user_id)}. {participant_view}{mark}{late_mark}\n"
        if user_id != host_user_id:
            regular_index += 1

    participant_ids = {user_id for user_id, *_ in participants}
    for uid in thinking_users:
        if uid not in participant_ids:
            ud = execute_query(
                "SELECT first_name, last_name, mafia_nick, telegram_username, vk_username, platform, platform_user_id FROM users WHERE user_id=%s",
                (uid,),
                fetchone=True
            )
            if ud:
                participant_view = build_admin_participant_display(
                    ud[0], ud[1], ud[2], ud[5], ud[6], ud[3], ud[4], participants_format
                )
                participant_view = decorate_player_of_month(participant_view, uid, player_of_month_id)
                response += f"- {participant_view} (думает)\n"
    return response.strip()

# Состояния FSM
class Form(StatesGroup):
    start = State()
    get_name = State()
    get_lastname = State()
    get_nick = State()
    get_age = State()
    get_birth_date_consent = State()
    get_birth_date = State()
    edit_profile_nick = State()
    edit_profile_name = State()
    edit_profile_lastname = State()
    edit_profile_age = State()
    menu = State()
    user_view_participants = State()
    game_registration = State()
    game_cancellation = State()
    admin_menu = State()
    add_game_date = State()
    add_game_type = State()
    add_custom_game_name = State()
    add_custom_gathering_time = State()
    add_custom_start_time = State()
    admin_edit_game = State()
    admin_edit_game_type = State()
    admin_edit_custom_name = State()
    admin_edit_gathering_time = State()
    admin_edit_start_time = State()
    admin_edit_game_price = State()
    delete_game = State()
    view_participants = State()
    view_participants_format = State()
    admin_cancel_game = State()
    edit_schedule = State()
    confirm_profile_update = State()
    admin_reminder = State()
    admin_share_game_link = State()
    admin_get_announcement = State()
    admin_reminder_audience = State()
    admin_reminder_custom_users = State()
    admin_broadcast = State()
    admin_broadcast_game = State()
    admin_broadcast_audience = State()
    admin_broadcast_custom_users = State()
    admin_broadcast_message = State()
    restore_game = State()
    admin_manual_register_game = State()
    admin_manual_register_source = State()
    admin_manual_register_existing = State()
    admin_manual_register_first_name = State()
    admin_manual_register_last_name = State()
    admin_manual_register_nick = State()
    admin_manual_register_action = State()
    admin_club_members = State()
    admin_player_of_month = State()
    admin_assign_host_game = State()
    admin_assign_host_player = State()
    admin_restore_players = State()

# Главное меню
def main_menu_keyboard(user_id):
    builder = ReplyKeyboardBuilder()
    builder.button(text="📝Записаться на игру")
    builder.button(text="❌Отменить запись")
    builder.button(text="✏️Обновить профиль")
    builder.button(text="📅Расписание игр")
    builder.button(text="👥Список участников")
    builder.button(text="📍Как до нас добраться?")
    if is_telegram_admin(user_id):
        builder.button(text="⚙️Админ-панель")
    builder.adjust(2)
    return builder.as_markup(resize_keyboard=True)

def admin_menu_keyboard():
    builder = ReplyKeyboardBuilder()
    builder.button(text="➕Добавить игру")
    builder.button(text="✏️Изменить игру")
    builder.button(text="❌Удалить игру")
    builder.button(text="♻️Восстановить игру")
    builder.button(text="🚫Отмена игры")
    builder.button(text="🔔Напомнить об игре")
    builder.button(text="🔗Получить ссылку на запись")
    builder.button(text="📣Получить анонс")
    builder.button(text="📢Рассылка")
    builder.button(text="👥Список участников")
    builder.button(text="👥Члены клуба")
    builder.button(text="🏆Титулы игроков")
    builder.button(text="🎙Назначить ведущего")
    builder.button(text="✍️Ручная запись игрока")
    builder.button(text="🧹Удалить неактивных игроков")
    builder.button(text="♻️Восстановить игрока")
    builder.button(text="🏠Главное меню")
    builder.adjust(2)
    return builder.as_markup(resize_keyboard=True)


@dp.callback_query(Form.admin_restore_players, F.data.startswith("restore_player_"))
async def restore_archived_player_callback(callback: types.CallbackQuery, state: FSMContext):
    if not is_telegram_admin(callback.from_user.id):
        await callback.answer("Нет доступа.", show_alert=True)
        return
    if callback.data == "restore_player_back":
        await state.set_state(Form.admin_menu)
        await callback.message.edit_text("Возвращаюсь в админ-меню.")
        await callback.message.answer("Админ-меню", reply_markup=admin_menu_keyboard())
        await callback.answer()
        return
    archive_id = int(callback.data.rsplit("_", 1)[1])
    player = await asyncio.to_thread(database.restore_archived_player, archive_id)
    if not player:
        await callback.answer("Игрок уже восстановлен или удалён из архива.", show_alert=True)
        return
    _, first, last, nick = player
    await callback.message.edit_text(f"Игрок восстановлен: {first or ''} {last or ''} ({nick or 'без ника'}).")
    await callback.answer("Восстановлено")
    await state.set_state(Form.admin_menu)


def vk_main_menu_keyboard(user_id: int = None):
    keyboard = VkKeyboard(one_time=False)
    keyboard.add_button("📝Записаться на игру", color=VkKeyboardColor.SECONDARY, payload={"command": "register"})
    keyboard.add_button("❌Отменить запись", color=VkKeyboardColor.SECONDARY, payload={"command": "cancel_registration"})
    keyboard.add_line()
    keyboard.add_button("✏️Обновить профиль", color=VkKeyboardColor.SECONDARY, payload={"command": "edit_profile"})
    keyboard.add_button("📅Расписание игр", color=VkKeyboardColor.SECONDARY, payload={"command": "schedule"})
    keyboard.add_line()
    keyboard.add_button("👥Список участников", color=VkKeyboardColor.SECONDARY, payload={"command": "participants"})
    keyboard.add_button("📍Как до нас добраться?", color=VkKeyboardColor.SECONDARY, payload={"command": "location"})
    if user_id == make_internal_user_id(PLATFORM_VK, VK_ADMIN_ID):
        keyboard.add_line()
        keyboard.add_button("⚙️Админ-панель", color=VkKeyboardColor.SECONDARY, payload={"command": "admin_panel"})
    return keyboard.get_keyboard()


def vk_admin_menu_keyboard():
    keyboard = VkKeyboard(one_time=False)
    keyboard.add_button("➕Добавить игру", color=VkKeyboardColor.SECONDARY, payload={"command": "admin_add_game"})
    keyboard.add_button("❌Удалить игру", color=VkKeyboardColor.SECONDARY, payload={"command": "admin_delete_game"})
    keyboard.add_line()
    keyboard.add_button("♻️Восстановить игру", color=VkKeyboardColor.SECONDARY, payload={"command": "admin_restore_game"})
    keyboard.add_button("🚫Отмена игры", color=VkKeyboardColor.SECONDARY, payload={"command": "admin_cancel_game"})
    keyboard.add_line()
    keyboard.add_button("👥Список участников админ", color=VkKeyboardColor.SECONDARY, payload={"command": "admin_view_participants"})
    keyboard.add_button("🎙Назначить ведущего", color=VkKeyboardColor.SECONDARY, payload={"command": "admin_assign_host"})
    keyboard.add_line()
    keyboard.add_button("👥Члены клуба", color=VkKeyboardColor.SECONDARY, payload={"command": "admin_club_members"})
    keyboard.add_button("🔔Напомнить об игре", color=VkKeyboardColor.SECONDARY, payload={"command": "admin_reminder"})
    keyboard.add_line()
    keyboard.add_button("📢Рассылка", color=VkKeyboardColor.SECONDARY, payload={"command": "admin_broadcast"})
    keyboard.add_line()
    keyboard.add_button("🧹Удалить неактивных", color=VkKeyboardColor.SECONDARY, payload={"command": "admin_cleanup_players"})
    keyboard.add_button("♻️Восстановить игрока", color=VkKeyboardColor.SECONDARY, payload={"command": "admin_restore_player"})
    keyboard.add_line()
    keyboard.add_button("🏠Главное меню", color=VkKeyboardColor.SECONDARY, payload={"command": "main_menu"})
    return keyboard.get_keyboard()


def admin_participants_format_keyboard():
    builder = ReplyKeyboardBuilder()
    builder.button(text=ADMIN_PARTICIPANTS_FORMAT_LABELS[ADMIN_PARTICIPANTS_FORMAT_NAME])
    builder.button(text=ADMIN_PARTICIPANTS_FORMAT_LABELS[ADMIN_PARTICIPANTS_FORMAT_NAME_NICK])
    builder.button(text=ADMIN_PARTICIPANTS_FORMAT_LABELS[ADMIN_PARTICIPANTS_FORMAT_FULL])
    builder.button(text="🔙 Назад")
    builder.adjust(1)
    return builder.as_markup(resize_keyboard=True)

# Helper для "думающих" (теперь в БД)
async def mark_thinking(user_id: int, game_id: int):
    # One transaction releases the seat and clears both versions of the late flag.
    conn = database.get_connection()
    try:
        with conn:
            with conn.cursor() as cursor:
                cursor.execute("SELECT 1 FROM thinking_players WHERE user_id = %s AND game_id = %s", (user_id, game_id))
                already_thinking = cursor.fetchone() is not None
                cursor.execute(
                    "UPDATE registrations SET status = 'declined', is_late = FALSE WHERE user_id = %s AND game_id = %s",
                    (user_id, game_id),
                )
                cursor.execute("DELETE FROM late_players WHERE user_id = %s AND game_id = %s", (user_id, game_id))
                cursor.execute("INSERT INTO thinking_players (user_id, game_id) VALUES (%s, %s) ON CONFLICT DO NOTHING", (user_id, game_id))
                return not already_thinking
    finally:
        conn.close()

async def get_thinking(game_id: int):
    rows = execute_query("SELECT user_id FROM thinking_players WHERE game_id = %s", (game_id,), fetch=True)
    return [r[0] for r in rows]

async def mark_late(user_id: int, game_id: int):
    try:
        execute_query(
            """
            UPDATE registrations
            SET is_late = TRUE
            WHERE user_id = %s AND game_id = %s AND status = 'registered'
            """,
            (user_id, game_id)
        )
    except Exception as e:
        logging.warning(f"Не удалось обновить registrations.is_late: {e}")

    # legacy-совместимость со старыми данными
    try:
        execute_query(
            "INSERT INTO late_players (user_id, game_id) VALUES (%s, %s) ON CONFLICT DO NOTHING",
            (user_id, game_id)
        )
    except Exception as e:
        logging.warning(f"Не удалось записать late_players: {e}")

async def unmark_late(user_id: int, game_id: int):
    try:
        execute_query(
            "UPDATE registrations SET is_late = FALSE WHERE user_id = %s AND game_id = %s",
            (user_id, game_id)
        )
    except Exception as e:
        logging.warning(f"Не удалось сбросить registrations.is_late: {e}")

    try:
        execute_query(
            "DELETE FROM late_players WHERE user_id = %s AND game_id = %s",
            (user_id, game_id)
        )
    except Exception as e:
        logging.warning(f"Не удалось удалить late_players: {e}")

async def get_late_players(game_id: int):
    late_ids = set()

    try:
        rows = execute_query(
            "SELECT user_id FROM registrations WHERE game_id = %s AND status = 'registered' AND is_late = TRUE",
            (game_id,),
            fetch=True
        )
        late_ids.update(int(uid) for (uid,) in rows)
    except Exception as e:
        logging.warning(f"Не удалось прочитать registrations.is_late: {e}")

    # fallback + совместимость с уже сохраненными отметками
    try:
        rows = execute_query("SELECT user_id FROM late_players WHERE game_id = %s", (game_id,), fetch=True)
        late_ids.update(int(uid) for (uid,) in rows)
    except Exception as e:
        logging.warning(f"Не удалось прочитать late_players: {e}")

    return late_ids

def late_button_keyboard(game_id: int):
    builder = InlineKeyboardBuilder()
    builder.button(text="⏰Опоздаю", callback_data=f"late_{game_id}")
    return builder.as_markup()


def schedule_change_keyboard(game_id: int, is_registered: bool):
    builder = InlineKeyboardBuilder()
    if is_registered:
        builder.button(text="❌Отменить запись", callback_data=f"cancelreg_{game_id}")
        builder.button(text="⏰Опоздаю", callback_data=f"late_{game_id}")
    else:
        builder.button(text="📝Записаться", callback_data=f"reg_{game_id}")
        builder.button(text="❌Не приду", callback_data=f"decline_{game_id}")
    builder.adjust(2)
    return builder.as_markup()


def thinking_reminder_keyboard(game_id: int):
    builder = InlineKeyboardBuilder()
    builder.button(text="Да, приду", callback_data=f"thinkrem_yes_{game_id}")
    builder.button(text="Нет, не смогу", callback_data=f"thinkrem_no_{game_id}")
    builder.button(text="Все еще думаю", callback_data=f"thinkrem_still_{game_id}")
    builder.adjust(1)
    return builder.as_markup()


def reminder_actions_keyboard(game_id: int):
    builder = InlineKeyboardBuilder()
    builder.button(text="📝Записаться", callback_data=f"reg_{game_id}")
    builder.button(text="🤔Думаю", callback_data=f"think_{game_id}")
    builder.button(text="❌Не приду", callback_data=f"decline_{game_id}")
    builder.adjust(3)
    return builder.as_markup()


def registered_reminder_keyboard(game_id: int):
    builder = InlineKeyboardBuilder()
    builder.button(text="⏰Опоздаю", callback_data=f"late_{game_id}")
    builder.button(text="❌Отменить запись", callback_data=f"cancelreg_{game_id}")
    builder.button(text="🤔Думаю", callback_data=f"think_{game_id}")
    builder.adjust(2)
    return builder.as_markup()


def reminder_game_text(game_name: str, game_date: str) -> str:
    """Build the game block used in a reminder.

    Older games can have a date without the weekday (or an ISO date), while new
    games store the already formatted value.  Reminders should look identical
    for both kinds of records, so the weekday is restored when possible.
    """
    rules = get_game_rules(game_name, game_date).strip()
    if "Городская мафия" not in game_name:
        rules = rules.replace("сбор и объяснение правил", "сбор игроков")
        rules = rules.replace("сбор игроков и объяснение правил", "сбор игроков")
    return f"{format_reminder_game_date(game_date)} {game_name}\n{rules}\n{get_game_cost(game_name, game_date).strip()}"


def reminder_games_keyboard(games):
    builder = InlineKeyboardBuilder()
    for game_id, game_name, game_date in games:
        builder.button(
            text=f"{format_reminder_game_date(game_date)} {game_name}",
            callback_data=f"reminder_select_{game_id}",
        )
    builder.adjust(1)
    return builder.as_markup()


def reminder_text(games):
    blocks = [reminder_game_text(game_name, game_date) for _, game_name, game_date in games]
    return (
        "Привет! 👋\n"
        "Напоминаем, что на этой неделе в Тайной комнате будут проходить следующие игры:\n\n"
        + "\n\n".join(blocks)
        + "\n\nВыбери игру для записи👇"
    )


def reminder_action_rows(existing_markup, selected_game_id, actions=None):
    rows = []
    for row in (existing_markup.inline_keyboard if existing_markup else []):
        is_selected_game_row = any(
            button.callback_data == f"reminder_select_{selected_game_id}"
            or (
                button.callback_data
                and button.callback_data.startswith("reminder_action_")
                and button.callback_data.endswith(f"_{selected_game_id}")
            )
            for button in row
        )
        if is_selected_game_row:
            if actions:
                rows.append([
                    types.InlineKeyboardButton(
                        text=label,
                        callback_data=f"reminder_action_{action}_{selected_game_id}",
                    )
                    for action, label in actions
                ])
        else:
            rows.append(row)
    return types.InlineKeyboardMarkup(inline_keyboard=rows) if rows else None


@dp.callback_query(F.data.startswith("reminder_select_"))
async def reminder_select_callback(callback: types.CallbackQuery):
    game_id = int(callback.data.rsplit("_", 1)[1])
    if not fetch_available_game(game_id):
        await callback.answer("Игра уже недоступна.", show_alert=True)
        return
    registration = execute_query(
        "SELECT status FROM registrations WHERE user_id=%s AND game_id=%s",
        (telegram_internal_user_id(callback.from_user), game_id), fetchone=True,
    )
    is_registered = bool(registration and registration[0] == "registered")
    actions = (
        [("late", "⏰Опоздаю"), ("cancel", "❌Отменить запись"), ("think", "🤔Думаю")]
        if is_registered else
        [("register", "📝Записаться"), ("think", "🤔Думаю"), ("decline", "❌Отказаться от игры")]
    )
    markup = reminder_action_rows(callback.message.reply_markup, game_id, actions)
    if markup is None:
        await callback.answer("Не удалось найти выбранную игру.", show_alert=True)
        return
    await callback.message.edit_reply_markup(reply_markup=markup)
    await callback.answer()


@dp.callback_query(F.data.startswith("reminder_action_"))
async def reminder_action_callback(callback: types.CallbackQuery):
    _, _, action, raw_game_id = callback.data.split("_", 3)
    game_id = int(raw_game_id)
    user_id = telegram_internal_user_id(callback.from_user)
    game = fetch_available_game(game_id)
    if not game:
        await callback.answer("Игра не найдена или уже недоступна.", show_alert=True)
        return
    game_name, game_date = game
    registration_success = False
    user = execute_query(
        "SELECT first_name, last_name, mafia_nick FROM users WHERE user_id=%s",
        (user_id,), fetchone=True,
    )
    if action == "register":
        age_row = execute_query("SELECT age FROM users WHERE user_id=%s", (user_id,), fetchone=True)
        rejection = get_registration_age_rejection(game_name, age_row[0] if age_row else None)
        if rejection:
            await callback.answer(rejection, show_alert=True)
            return
        if await is_game_full(game_id, game_name, user_id):
            await callback.answer("На игру больше нельзя записаться.", show_alert=True)
            return
        execute_query("DELETE FROM thinking_players WHERE user_id=%s AND game_id=%s", (user_id, game_id))
        execute_query(
            """INSERT INTO registrations (user_id, game_id, status, is_late)
               VALUES (%s, %s, 'registered', FALSE)
               ON CONFLICT (user_id, game_id) DO UPDATE SET status='registered', is_late=FALSE,
               registered_at=CASE WHEN registrations.status='registered'
                                   THEN registrations.registered_at ELSE clock_timestamp() END""",
            (user_id, game_id),
        )
        await unmark_late(user_id, game_id)
        registration_success = True
        if user:
            await notify_admin(f"Новая запись: {user[0]} {user[1]} ({user[2]}) на {display_game_date(game_date)} {game_name}")
        answer = "Запись подтверждена! 😊"
    elif action == "think":
        newly_marked = await mark_thinking(user_id, game_id)
        if newly_marked and user:
            await notify_admin(f"🤔Игрок думает: {user[0]} {user[1]} ({user[2]}) на {display_game_date(game_date)} {game_name}")
        answer = "Запомнили☺️. Будем ждать твое решение."
    elif action == "late":
        registered = execute_query(
            "SELECT 1 FROM registrations WHERE user_id=%s AND game_id=%s AND status='registered'",
            (user_id, game_id), fetchone=True,
        )
        if not registered:
            await callback.answer("Сначала нужно записаться на игру.", show_alert=True)
            return
        await mark_late(user_id, game_id)
        if user:
            await notify_admin(f"⏰Опоздает: {user[0]} {user[1]} ({user[2]}) на {game_date} {game_name}")
        answer = "Отметили, что вы опоздаете ⏰"
    elif action in {"cancel", "decline"}:
        execute_query(
            """INSERT INTO registrations (user_id, game_id, status) VALUES (%s, %s, 'declined')
               ON CONFLICT (user_id, game_id) DO UPDATE SET status='declined'""",
            (user_id, game_id),
        )
        execute_query("DELETE FROM thinking_players WHERE user_id=%s AND game_id=%s", (user_id, game_id))
        await unmark_late(user_id, game_id)
        if user:
            label = "Отмена записи" if action == "cancel" else "Отказ от игры"
            await notify_admin(f"❌{label}: {user[0]} {user[1]} ({user[2]}) на {game_date} {game_name}")
        answer = "Запись отменена." if action == "cancel" else "Спасибо за ответ!"
    else:
        await callback.answer("Неизвестное действие.", show_alert=True)
        return

    next_actions = (
        [("late", "⏰Опоздаю"), ("cancel", "❌Отменить запись"), ("think", "🤔Думаю")]
        if registration_success else None
    )
    await callback.message.edit_reply_markup(
        reply_markup=reminder_action_rows(callback.message.reply_markup, game_id, next_actions)
    )
    if action == "think":
        await callback.message.answer(
            answer
            + "\n\n"
            + await format_user_participants_async(game_id, build_game_title(game_name, game_date)),
            reply_markup=main_menu_keyboard(callback.from_user.id),
        )
    if registration_success:
        await callback.message.answer(
            build_registration_success_text(game_date, game_name),
            reply_markup=late_button_keyboard(game_id),
        )
        await callback.message.answer(
            await format_user_participants_async(game_id, build_game_title(game_name, game_date))
        )
        await callback.answer("Запись подтверждена! 😊")
    else:
        await callback.answer(answer, show_alert=True)

def registered_reminder_text(game_name: str, game_date: str) -> str:
    return (f"Привет! Напоминаем, что ты записался на игру {format_reminder_game_date(game_date)} {game_name}.\n"
            f"{get_game_cost(game_name, game_date)}\nБудем тебя ждать!😊\nПредупреди, если опоздаешь.")


def thinking_reminder_text(game_name: str, game_date: str) -> str:
    return (f"Привет! Пора определяться придешь ли ты на игру {format_reminder_game_date(game_date)} {game_name}.\n"
            f"{get_game_cost(game_name, game_date)}\nБудем тебя ждать!😊\nПредупреди, если опоздаешь.")


def parse_game_date(game_date: str):
    return parse_date(game_date, default_year=LEGACY_GAME_YEAR)


def is_upcoming_game(game_date: str) -> bool:
    parsed = parse_game_date(game_date)
    if not parsed:
        return False
    return parsed >= datetime.date.today()

def filter_upcoming_games(games):
    return [game for game in games if is_upcoming_game(game[2])]


def sort_games_by_date(games, date_index: int = 2):
    def sort_key(game):
        parsed = parse_game_date(game[date_index])
        if parsed is None:
            return (1, datetime.date.max, str(game[date_index]))
        return (0, parsed, str(game[date_index]))

    return sorted(games, key=sort_key)


def create_manual_user(first_name, last_name, mafia_nick):
    row = execute_query(
        """INSERT INTO users (user_id, platform, platform_user_id, first_name, last_name, mafia_nick)
           VALUES (nextval('manual_user_ids'), 'manual', NULL, %s, %s, %s)
           RETURNING user_id""",
        (first_name, last_name, mafia_nick), fetchone=True,
    )
    return row[0]


def fetch_available_game(game_id):
    game = execute_query(
        "SELECT game_name, game_date FROM games WHERE game_id = %s AND is_deleted = FALSE",
        (game_id,), fetchone=True,
    )
    return game if game and is_upcoming_game(game[1]) else None


def admin_manual_action_keyboard():
    builder = ReplyKeyboardBuilder()
    builder.button(text="✅Записать игрока")
    builder.button(text="❌Отменить запись игрока")
    builder.button(text="⏰Отметить опоздание")
    builder.button(text="🤔Отметить думает")
    builder.button(text="🔙Назад")
    builder.adjust(1)
    return builder.as_markup(resize_keyboard=True)

def get_game_limit(game_name: str) -> int:
    if "Рейтинговая игра" in game_name:
        return 12
    return 15

async def is_game_full(game_id: int, game_name: str, user_id: int) -> bool:
    # Custom game names entered by an admin do not have a player limit.
    if game_name not in GAME_TYPES:
        return False

    existing = execute_query(
        "SELECT status FROM registrations WHERE user_id=%s AND game_id=%s",
        (user_id, game_id),
        fetchone=True
    )
    if existing and existing[0] == "registered":
        return False

    registered_users = execute_query(
        "SELECT user_id FROM registrations WHERE game_id=%s AND status='registered'",
        (game_id,),
        fetch=True
    )
    registered_ids = {uid for (uid,) in registered_users}
    late_users = await get_late_players(game_id)
    late_registered_count = len(registered_ids & late_users)
    limit = get_game_limit(game_name) + late_registered_count
    return len(registered_ids) >= limit

WEEKDAY_GAME_RULES = "19:30 – сбор игроков\n19:45 – начало игр\n\n"
WEEKEND_GAME_RULES = "18:00 – сбор игроков\n18:15 – начало игр\n\n"


def is_weekday_game(game_date: str) -> bool:
    parsed = parse_game_date(game_date)
    if not parsed:
        return False
    return parsed.weekday() < 5


def get_game_rules(game_name: str, game_date: str = None):
    # Explicit times set for an individual game remain supported. Otherwise,
    # the schedule is determined only by the date, never by the game name.
    if game_date:
        custom_times = execute_query(
            """SELECT gathering_time, start_time FROM games
               WHERE game_name = %s AND game_date = %s AND is_deleted = FALSE
               LIMIT 1""",
            (game_name, game_date), fetchone=True,
        )
        if custom_times and custom_times[0] and custom_times[1]:
            return (
                f"{custom_times[0]} – сбор игроков\n"
                f"{custom_times[1]} – начало игр\n\n"
            )
    is_weekday = is_weekday_game(game_date)
    return WEEKDAY_GAME_RULES if is_weekday else WEEKEND_GAME_RULES

def get_game_price(game_name: str, game_date: str = None, game_id: int = None) -> int:
    if game_id is not None:
        row = execute_query("SELECT game_price FROM games WHERE game_id=%s", (game_id,), fetchone=True)
    elif game_date is not None:
        row = execute_query("SELECT game_price FROM games WHERE game_name=%s AND game_date=%s AND is_deleted=FALSE LIMIT 1", (game_name, game_date), fetchone=True)
    else:
        row = None
    return int(row[0]) if row and row[0] is not None else 600


def format_game_cost(price: int, announcement: bool = False) -> str:
    pass_price = price - 600
    prefix = "Стоимость игр " if announcement else "💵Стоимость игр "
    suffix = " с человека" if announcement else " с человека💵"
    return f"{prefix}{price} руб.{suffix}" + (f"\nПо абонементу - {pass_price} руб." if pass_price > 0 else "\nПо абонементу - бесплатно.")


def get_game_cost(game_name, game_date=None):
    return format_game_cost(get_game_price(game_name, game_date)) + "\n"

def get_announcement_cost_info(game_name: str, game_date: str = None) -> str:
    return format_game_cost(get_game_price(game_name, game_date), announcement=True)


def build_admin_announcement_text(games) -> str:
    """Build an announcement for all games selected by an administrator."""
    return format_announcement(games, get_game_rules, get_announcement_cost_info)


def build_registration_success_text(game_date: str, game_name: str) -> str:
    return (
        f"Ты успешно записался на игру {display_game_date(game_date)} {game_name}!\n\n"
        f"{get_game_rules(game_name, game_date)}"
        f"{get_game_cost(game_name, game_date)}"
        "Оплачиваете после игры\n\n"
        "P.S. Если на улице мокро или лежит снег, возьмите, пожалуйста, с собой сменку или пользуйтесь тапочками ТК🙏\n\n"
        "❗️Игра не состоится, если придут меньше 10 человек❗️\n\n"
        "Предупреди, если опоздаешь"
    )


def get_age_restriction_notice() -> str:
    return (
        "В Тайной комнате действуют возрастные ограничения для игры в мафию:\n"
        "• 18+ для Спортивной мафии\n"
        "• 16+ для Городской мафии"
    )


def get_min_age_for_game(game_name: str):
    if "Спортивная мафия" in game_name:
        return 18
    if "Городская мафия" in game_name:
        return 16
    return None


def get_registration_age_rejection(game_name: str, user_age: int):
    min_age = get_min_age_for_game(game_name)
    if min_age is None:
        return None
    if user_age is None:
        return "Не удалось определить твой возраст. Пожалуйста, обнови профиль и укажи корректный возраст."
    if user_age < min_age:
        return f"К сожалению, на игру {game_name} можно записаться только с {min_age} лет."
    return None

async def wake_up_all_users():
    users = execute_query("SELECT user_id FROM users", fetch=True)
    if not users:
        logging.info("Нет пользователей для wake-up уведомления")
        return

    sent = 0
    for (user_id,) in users:
        try:
            await send_text_to_user(
                user_id,
                "✅ Бот снова на связи после обновления. Можно пользоваться как обычно."
            )
            sent += 1
            await asyncio.sleep(0.03)
        except Exception as e:
            logging.warning(f"Wake-up: не удалось отправить сообщение пользователю {user_id}: {e}")

    logging.info(f"Wake-up завершен: уведомлено {sent}/{len(users)} пользователей")

# ===================== /start и профиль =====================
def claim_intro_prompt(platform: str, platform_user_id: int) -> bool:
    claimed = execute_query(
        """
        INSERT INTO intro_prompts (platform, platform_user_id, last_sent_at)
        VALUES (%s, %s, clock_timestamp())
        ON CONFLICT (platform, platform_user_id) DO UPDATE
        SET last_sent_at = clock_timestamp()
        WHERE intro_prompts.last_sent_at < clock_timestamp() - INTERVAL '30 seconds'
        RETURNING 1
        """,
        (platform, int(platform_user_id)),
        fetchone=True,
    )
    return bool(claimed)


def release_intro_prompt(platform: str, platform_user_id: int):
    execute_query(
        "DELETE FROM intro_prompts WHERE platform = %s AND platform_user_id = %s",
        (platform, int(platform_user_id)),
    )


@dp.message(Command("start"))
async def cmd_start(message: types.Message, state: FSMContext):
    internal_user_id = telegram_internal_user_id(message.from_user)
    start_payload = (message.text or "").partition(" ")[2].strip()
    if start_payload.startswith("game_"):
        try:
            game_id = int(start_payload.removeprefix("game_"))
        except ValueError:
            game_id = None
        game = fetch_available_game(game_id) if game_id is not None else None
        if not game:
            await message.answer("Игра не найдена или уже недоступна для записи.")
            return
        user = get_user_record(internal_user_id)
        if not user:
            await message.answer("Сначала зарегистрируйся в боте, затем открой ссылку ещё раз.")
            return
        registration = execute_query(
            "SELECT status FROM registrations WHERE user_id=%s AND game_id=%s",
            (internal_user_id, game_id), fetchone=True,
        )
        is_registered = bool(registration and registration[0] == "registered")
        await message.answer(
            f"Записаться на игру {game[0]}?\n{reminder_game_text(game[0], game[1])}",
            reply_markup=reminder_actions_keyboard(game_id) if not is_registered else registered_reminder_keyboard(game_id),
        )
        await state.set_state(Form.menu)
        return
    user = execute_query("SELECT first_name, last_name, mafia_nick FROM users WHERE user_id = %s", (internal_user_id,), fetchone=True)

    if user:
        await message.answer(
            f"С возвращением, {user[2]}!\n"
            "Вижу, что мы с тобой уже знакомились☺️ Хочешь изменить свое имя, фамилию или ник?\n\n"
            "Выбери один из вариантов кнопками ниже.",
            reply_markup=confirm_profile_update_keyboard()
        )
        await state.set_state(Form.confirm_profile_update)
        return

    if await state.get_state() == Form.start.state:
        return
    if not claim_intro_prompt(PLATFORM_TELEGRAM, message.from_user.id):
        return

    await message.answer(
        "Привет!👋\n"
        "Я бот, который поможет тебе записываться на мафию в клубе настольных игр Тайная комната.\n\n"
        "Если возникнут вопросы - пиши Нате @natabordo\n\n"
        "Готов познакомиться?",
        reply_markup=intro_yes_no_keyboard()
    )
    await state.set_state(Form.start)

@dp.message(Form.confirm_profile_update)
async def process_confirm_profile_update(message: types.Message, state: FSMContext):
    user_text = (message.text or "").strip().lower()
    if user_text in {"✏️обновить профиль", "обновить профиль", "обновить"}:
        builder = ReplyKeyboardBuilder()
        builder.button(text="🔙 Назад")
        await message.answer(
            "Хорошо! Давай обновим твою анкету. Какой твой игровой ник в мафии?",
            reply_markup=builder.as_markup(resize_keyboard=True)
        )
        await state.set_state(Form.edit_profile_nick)
    elif user_text in {"✅оставить как есть", "оставить как есть", "оставить"}:
        await message.answer("Отлично! Переходим в главное меню.", reply_markup=main_menu_keyboard(message.from_user.id))
        await state.set_state(Form.menu)
    else:
        await message.answer("Пожалуйста, выбери вариант кнопкой ниже.", reply_markup=confirm_profile_update_keyboard())

@dp.message(Form.start)
async def process_start(message: types.Message, state: FSMContext):
    user_text = (message.text or "").strip().lower()
    normalized_text = user_text.replace(" ", "")
    if normalized_text in {"да", "✅да"}:
        await message.answer(
            "Какой твой игровой ник в мафии?\n\n"
            "P.S. В мафии используют ники для того, чтобы разделять игру и реальную жизнь, и не переносить негативные эмоции на личности игроков"
        )
        await state.set_state(Form.get_nick)
    elif normalized_text in {"нет", "❌нет"}:
        release_intro_prompt(PLATFORM_TELEGRAM, message.from_user.id)
        await message.answer("Хорошо, запускай бота снова, когда будешь готов.")
    else:
        await message.answer("Пожалуйста, выбери «Да» или «Нет» кнопкой ниже.", reply_markup=intro_yes_no_keyboard())

@dp.message(Form.get_nick)
async def process_name(message: types.Message, state: FSMContext):
    await state.update_data(mafia_nick=message.text)
    await message.answer(
        "Спасибо! Также напиши, пожалуйста, свое имя.\n\n"
        "P.S. Его увидит только админ😉"
    )
    await state.set_state(Form.get_name)

@dp.message(Form.get_name)
async def process_lastname(message: types.Message, state: FSMContext):
    await state.update_data(first_name=message.text)
    await message.answer(
        "Отлично! А теперь, напиши, пожалуйста, свою фамилию🙏"
    )
    await state.set_state(Form.get_lastname)

@dp.message(Form.get_lastname)
async def process_nick(message: types.Message, state: FSMContext):
    await state.update_data(last_name=message.text)
    await message.answer("И последнее: сколько тебе лет?")
    await state.set_state(Form.get_age)

@dp.message(Form.get_age)
async def process_age(message: types.Message, state: FSMContext):
    try:
        age = int(message.text)
    except (ValueError, TypeError):
        await message.answer("Пожалуйста, введи корректный возраст цифрами.")
        return
    await state.update_data(age=age)
    await state.set_state(Form.get_birth_date_consent)
    await message.answer(
        "Разреши нам запомнить твою дату рождения, если хочешь, чтобы клуб тебя с ним поздравил!🎉\n"
        "Выбери «Разрешаю» или «Пропустить».",
        reply_markup=birth_date_consent_keyboard(),
    )


def birth_date_consent_keyboard():
    builder = ReplyKeyboardBuilder()
    builder.button(text="✅Разрешаю")
    builder.button(text="Пропустить")
    builder.adjust(2)
    return builder.as_markup(resize_keyboard=True, one_time_keyboard=True)


async def save_telegram_profile(message: types.Message, state: FSMContext, birth_date=None, birth_year_known=None):
    data = await state.get_data()
    age = data['age']
    upsert_user(
        platform=PLATFORM_TELEGRAM,
        platform_user_id=message.from_user.id,
        first_name=data['first_name'],
        last_name=data['last_name'],
        mafia_nick=data['mafia_nick'],
        age=age,
        telegram_username=message.from_user.username,
        birth_date=birth_date,
        birth_year_known=birth_year_known,
    )
    await notify_admin_about_new_user(
        platform=PLATFORM_TELEGRAM,
        platform_user_id=message.from_user.id,
        first_name=data['first_name'],
        last_name=data['last_name'],
        mafia_nick=data['mafia_nick'],
        age=age,
        telegram_username=message.from_user.username,
    )

    if age < 18:
        await message.answer(get_age_restriction_notice())

    await message.answer(
        "Спасибо за знакомство!☺️\n\n"
        "Обрати внимание на кнопки меню ниже. С их помощью ты сможешь:\n"
        "• Записаться на игру\n"
        "• Отменить запись на игру\n"
        "• Посмотреть, кто записался на ближайшие игры\n"
        "• Посмотреть расписание ближайших игр\n"
        "• Узнать, как до нас добраться\n\n"
        "Если возникнут вопросы - пиши Нате @natabordo",
        reply_markup=main_menu_keyboard(message.from_user.id)
    )
    await state.set_state(Form.menu)


@dp.message(Form.get_birth_date_consent)
async def process_birth_date_consent(message: types.Message, state: FSMContext):
    text = (message.text or "").strip().lower()
    if text in {"пропустить", "нет", "не разрешаю", "❌нет"}:
        await save_telegram_profile(message, state)
        return
    if text in {"✅разрешаю", "разрешаю", "да", "✅да"}:
        await state.set_state(Form.get_birth_date)
        await message.answer("Введи дату рождения как ДД.ММ.ГГГГ или ГГГГ.ММ.ДД, либо нажми «Пропустить».", reply_markup=birth_date_consent_keyboard())
        return
    await message.answer("Выбери «Разрешаю» или «Пропустить».", reply_markup=birth_date_consent_keyboard())


@dp.message(Form.get_birth_date)
async def process_birth_date(message: types.Message, state: FSMContext):
    text = (message.text or "").strip().lower()
    if text in {"пропустить", "нет", "не разрешаю", "❌нет"}:
        await save_telegram_profile(message, state)
        return
    try:
        birth_date = parse_vk_birth_date(text)
        if not birth_date:
            raise ValueError
        year_known = birthday_year_is_known(text)
        parsed_birth_date = datetime.date.fromisoformat(birth_date) if year_known else None
        if parsed_birth_date and parsed_birth_date > datetime.date.today():
            raise ValueError
    except ValueError:
        await message.answer("Не удалось распознать дату. Введи ДД.ММ.ГГГГ, ГГГГ.ММ.ДД или нажми «Пропустить».", reply_markup=birth_date_consent_keyboard())
        return
    await save_telegram_profile(
        message,
        state,
        birth_date=birth_date,
        birth_year_known=year_known,
    )


@dp.message(Form.menu, F.text == "✏️Обновить профиль")
async def edit_profile_start(message: types.Message, state: FSMContext):
    builder = ReplyKeyboardBuilder()
    builder.button(text="🔙 Назад")
    await message.answer(
        "Давай обновим профиль. Какой у тебя сейчас игровой ник в мафии?",
        reply_markup=builder.as_markup(resize_keyboard=True)
    )
    await state.set_state(Form.edit_profile_nick)


@dp.message(Form.edit_profile_nick)
async def edit_profile_nick_handler(message: types.Message, state: FSMContext):
    if message.text == "🔙 Назад":
        await message.answer("Хорошо, возвращаю в главное меню.", reply_markup=main_menu_keyboard(message.from_user.id))
        await state.set_state(Form.menu)
        return
    await state.update_data(edit_mafia_nick=message.text)
    await message.answer("Отлично! Теперь напиши своё имя.")
    await state.set_state(Form.edit_profile_name)


@dp.message(Form.edit_profile_name)
async def edit_profile_name_handler(message: types.Message, state: FSMContext):
    if message.text in {"🔙Назад", "🔙 Назад"}:
        await message.answer("Хорошо, возвращаю в главное меню.", reply_markup=main_menu_keyboard(message.from_user.id))
        await state.set_state(Form.menu)
        return
    await state.update_data(edit_first_name=message.text)
    await message.answer("Отлично! Также напиши, пожалуйста, свою фамилию.")
    await state.set_state(Form.edit_profile_lastname)


@dp.message(Form.edit_profile_lastname)
async def edit_profile_lastname_handler(message: types.Message, state: FSMContext):
    if message.text in {"🔙Назад", "🔙 Назад"}:
        await message.answer("Хорошо, возвращаю в главное меню.", reply_markup=main_menu_keyboard(message.from_user.id))
        await state.set_state(Form.menu)
        return
    await state.update_data(edit_last_name=message.text)
    await message.answer("И последнее: сколько тебе лет?")
    await state.set_state(Form.edit_profile_age)


@dp.message(Form.edit_profile_age)
async def edit_profile_age_handler(message: types.Message, state: FSMContext):
    if message.text in {"🔙Назад", "🔙 Назад"}:
        await message.answer("Хорошо, возвращаю в главное меню.", reply_markup=main_menu_keyboard(message.from_user.id))
        await state.set_state(Form.menu)
        return
    try:
        age = int(message.text)
    except (ValueError, TypeError):
        await message.answer("Пожалуйста, введи корректный возраст цифрами.")
        return

    data = await state.get_data()
    save_platform_profile(
        platform=PLATFORM_TELEGRAM,
        platform_user_id=message.from_user.id,
        first_name=data["edit_first_name"],
        last_name=data["edit_last_name"],
        mafia_nick=data["edit_mafia_nick"],
        age=age,
        telegram_username=message.from_user.username,
    )

    if age < 18:
        await message.answer(get_age_restriction_notice())

    await message.answer("Профиль обновлен.", reply_markup=main_menu_keyboard(message.from_user.id))
    await state.set_state(Form.menu)

@dp.message(Form.menu, F.text == "⚙️Админ-панель")
async def admin_panel(message: types.Message, state: FSMContext):
    if not is_telegram_admin(message.from_user.id):
        return
    await message.answer("Добро пожаловать в админ-панель!", reply_markup=admin_menu_keyboard())
    await state.set_state(Form.admin_menu)


@dp.callback_query(F.data.startswith("admin_game_"))
async def admin_game_choice_callback(callback: types.CallbackQuery, state: FSMContext):
    """Handle game choices without leaving a Reply keyboard on screen."""
    parts = callback.data.split("_")
    action = parts[2] if len(parts) > 2 else "back"
    if action == "back":
        await callback.message.edit_reply_markup(reply_markup=None)
        await callback.message.answer("Вы вернулись в админ-меню.", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        await callback.answer()
        return
    try:
        game_id = int(parts[3])
    except (IndexError, ValueError):
        await callback.answer("Не удалось определить игру.", show_alert=True)
        return
    game = execute_query(
        "SELECT game_id, game_name, game_date FROM games WHERE game_id = %s",
        (game_id,), fetchone=True,
    )
    if not game:
        await callback.answer("Игра не найдена.", show_alert=True)
        return
    label = f"{display_game_date(game[2])} {game[1]}"
    handlers = {
        "edit": admin_edit_game_handler,
        "delete": delete_game_handler,
        "restore": restore_game_handler,
        "view": admin_view_participants_handler,
        "manual": admin_manual_register_game_handler,
        "cancel": admin_cancel_game_handler,
    }
    handler = handlers.get(action)
    if not handler:
        await callback.answer("Неизвестное действие.", show_alert=True)
        return
    proxy = callback.message.model_copy(update={"text": label})
    await callback.message.edit_reply_markup(reply_markup=None)
    await handler(proxy, state)
    await callback.answer()

@dp.message(Form.admin_menu)
async def admin_menu_handler(message: types.Message, state: FSMContext):
    if message.text == "♻️Восстановить игрока":
        players = await asyncio.to_thread(database.get_archived_players)
        if not players:
            await message.answer("Архив удалённых игроков пуст.", reply_markup=admin_menu_keyboard())
            return
        builder = InlineKeyboardBuilder()
        for archive_id, user_id, first, last, nick in players:
            builder.button(text=f"{first or ''} {last or ''} ({nick or 'без ника'}) · ID {user_id}", callback_data=f"restore_player_{archive_id}")
        builder.button(text="🔙Назад", callback_data="restore_player_back")
        builder.adjust(1)
        await message.answer("Выберите игрока для восстановления:", reply_markup=builder.as_markup())
        await state.set_state(Form.admin_restore_players)
    elif message.text == "🧹Удалить неактивных игроков":
        deleted = await asyncio.to_thread(database.delete_inactive_players)
        summary = "\n".join(f"• {p[2] or ''} {p[3] or ''} ({p[4] or 'ник не указан'}) · ID {p[1]}" for p in deleted)
        await message.answer((f"Удалены игроки:\n{summary}" if deleted else "Неактивных игроков для удаления нет."), reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
    elif message.text == "➕Добавить игру":
        await message.answer(
            "Введите дату игры цифрами в формате ДД.ММ или ДД.ММ.ГГГГ.\n"
            "Например: 27.03 или 27.03.2026"
        )
        await state.set_state(Form.add_game_date)
    elif message.text == "✏️Изменить игру":
        games = fetch_admin_games()
        if not games:
            await message.answer("Список активных игр пуст.")
            return
        builder = InlineKeyboardBuilder()
        for _, name, date in games:
            builder.button(text=f"{display_game_date(date)} {name}", callback_data=f"admin_game_edit_{_}")
        builder.button(text="🔙Назад", callback_data="admin_game_back")
        builder.adjust(1)
        await message.answer("Какую игру изменить?", reply_markup=builder.as_markup())
        await state.set_state(Form.admin_edit_game)
    elif message.text == "❌Удалить игру":
        games = fetch_admin_games()
        if not games:
            await message.answer("Список активных игр пуст.")
            return
        builder = InlineKeyboardBuilder()
        for _, name, date in games:
            builder.button(text=f"{name} {display_game_date(date)}", callback_data=f"admin_game_delete_{_}")
        builder.button(text="🔙 Назад", callback_data="admin_game_back")
        builder.adjust(1)
        await message.answer("Какую игру удалить?", reply_markup=builder.as_markup())
        await state.set_state(Form.delete_game)
    elif message.text == "♻️Восстановить игру":
        games = sort_games_by_date(execute_query("SELECT game_id, game_name, game_date FROM games WHERE is_deleted = TRUE", fetch=True))
        if not games:
            await message.answer("Нет удаленных игр для восстановления.")
            return
        builder = InlineKeyboardBuilder()
        for _, name, date in games:
            builder.button(text=f"{name} {display_game_date(date)}", callback_data=f"admin_game_restore_{_}")
        builder.button(text="🔙 Назад", callback_data="admin_game_back")
        builder.adjust(1)
        await message.answer("Какую игру восстановить?", reply_markup=builder.as_markup())
        await state.set_state(Form.restore_game)
    elif message.text == "👥Список участников":
        games = fetch_admin_games()
        if not games:
            await message.answer("Список игр пуст.")
            return
        builder = InlineKeyboardBuilder()
        for _, name, date in games:
            builder.button(text=f"{display_game_date(date)} {name}", callback_data=f"admin_game_view_{_}")
        builder.button(text="🔙Назад", callback_data="admin_game_back")
        builder.adjust(1)
        await message.answer("Выберите игру для просмотра списка участников:", reply_markup=builder.as_markup())
        await state.set_state(Form.view_participants)

    elif message.text == "👥Члены клуба":
        users = fetch_club_members()
        if not users:
            await message.answer("В боте пока нет зарегистрированных пользователей.", reply_markup=admin_menu_keyboard())
            return
        await state.update_data(club_members=users, club_members_page=0)
        await message.answer(
            club_members_page_title(users, 0),
            reply_markup=telegram_club_members_keyboard(users, 0),
        )
        await state.set_state(Form.admin_club_members)
    elif message.text == "🏆Титулы игроков":
        users = fetch_club_members()
        if not users:
            await message.answer("В боте пока нет зарегистрированных игроков.", reply_markup=admin_menu_keyboard())
            return
        builder = InlineKeyboardBuilder()
        for key, title in PLAYER_TITLES.items():
            if key == "birthday":
                continue
            builder.button(text=title, callback_data=f"player_title_{key}")
        builder.button(text="🔙 Назад", callback_data="player_title_back")
        builder.adjust(1)
        await state.update_data(player_of_month_users=users, player_of_month_page=0)
        await message.answer("Выберите титул:", reply_markup=builder.as_markup())
        await state.set_state(Form.admin_player_of_month)
    elif message.text == "🎙Назначить ведущего":
        games = fetch_admin_games()
        if not games:
            await message.answer("Нет доступных игр.", reply_markup=admin_menu_keyboard())
            return
        builder = InlineKeyboardBuilder()
        for game_id, name, date in games:
            builder.button(text=f"{display_game_date(date)} {name}", callback_data=f"hostgame_{game_id}")
        builder.button(text="🔙Назад", callback_data="hostgame_back")
        builder.adjust(1)
        await message.answer("Выберите игру:", reply_markup=builder.as_markup())
        await state.set_state(Form.admin_assign_host_game)
    elif message.text == "✍️Ручная запись игрока":
        games = fetch_admin_games()
        if not games:
            await message.answer("Нет доступных игр для ручной записи.")
            return
        builder = InlineKeyboardBuilder()
        for _, name, date in games:
            builder.button(text=f"{display_game_date(date)} {name}", callback_data=f"admin_game_manual_{_}")
        builder.button(text="🔙Назад", callback_data="admin_game_back")
        builder.adjust(1)
        await message.answer("Выберите игру для ручной записи:", reply_markup=builder.as_markup())
        await state.set_state(Form.admin_manual_register_game)
    elif message.text == "🚫Отмена игры":
        games = fetch_admin_games()
        if not games:
            await message.answer("Список игр пуст.")
            return
        builder = InlineKeyboardBuilder()
        for _, name, date in games:
            builder.button(text=f"{display_game_date(date)} {name}", callback_data=f"admin_game_cancel_{_}")
        builder.button(text="🔙Назад", callback_data="admin_game_back")
        builder.adjust(1)
        await message.answer("Выберите игру для отмены и уведомления игроков:", reply_markup=builder.as_markup())
        await state.set_state(Form.admin_cancel_game)
    elif message.text == "🔔Напомнить об игре":
        games = fetch_admin_games()
        if not games:
            await message.answer("Список игр пуст.")
            return
        await state.update_data(reminder_games=games, reminder_game_ids=[])
        await message.answer(
            "Выберите одну или несколько игр:",
            reply_markup=telegram_reminder_games_keyboard(games, []),
        )
        await state.set_state(Form.admin_reminder)
    elif message.text == "🔗Получить ссылку на запись":
        games = fetch_admin_games()
        if not games:
            await message.answer("Нет доступных игр для записи.", reply_markup=admin_menu_keyboard())
            return
        builder = InlineKeyboardBuilder()
        for game_id, name, date in games:
            builder.button(text=f"{display_game_date(date)} {name}", callback_data=f"share_game_{game_id}")
        builder.button(text="🔙Назад", callback_data="share_game_back")
        builder.adjust(1)
        await message.answer("Для какой игры получить ссылку?", reply_markup=builder.as_markup())
        await state.set_state(Form.admin_share_game_link)
    elif message.text == "📣Получить анонс":
        games = fetch_admin_games()
        if not games:
            await message.answer("Список игр пуст.")
            return
        await state.update_data(announcement_games=games, announcement_game_ids=[])
        await message.answer(
            "Выберите одну или несколько игр для анонса:",
            reply_markup=telegram_announcement_games_keyboard(games, []),
        )
        await state.set_state(Form.admin_get_announcement)
    elif message.text == "📢Рассылка":
        builder = InlineKeyboardBuilder()
        for text, key in (("👥Всем пользователям", "all"), ("✅Только записавшимся", "registered"), ("❌Только не записавшимся", "not_registered"), ("👤Выбор пользователей", "custom")):
            builder.button(text=text, callback_data=f"admin_audience_{key}")
        builder.button(text="🔙Назад", callback_data="admin_audience_back")
        builder.adjust(1)
        await message.answer("Выберите аудиторию для рассылки:", reply_markup=builder.as_markup())
        await state.set_state(Form.admin_broadcast)
    elif message.text == "🏠Главное меню":
        await message.answer("Вы вернулись в главное меню.", reply_markup=main_menu_keyboard(message.from_user.id))
        await state.set_state(Form.menu)


@dp.callback_query(F.data.startswith("admin_audience_"))
async def admin_audience_choice_callback(callback: types.CallbackQuery, state: FSMContext):
    key = callback.data.rsplit("_", 1)[-1]
    labels = {"all": "👥Всем пользователям", "registered": "✅Только записавшимся", "not_registered": "❌Только не записавшимся", "custom": "👤Выбор пользователей"}
    if key == "back":
        await callback.message.edit_reply_markup(reply_markup=None)
        await callback.message.answer("Вы вернулись в админ-меню.", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        await callback.answer()
        return
    proxy = callback.message.model_copy(update={"text": labels.get(key, "")})
    await callback.message.edit_reply_markup(reply_markup=None)
    await admin_broadcast_handler(proxy, state)
    await callback.answer()


@dp.callback_query(F.data.startswith("game_type_"))
async def game_type_choice_callback(callback: types.CallbackQuery, state: FSMContext):
    if callback.data == "game_type_custom":
        current = await state.get_state()
        if current not in {Form.add_game_type.state, Form.admin_edit_game_type.state}:
            await callback.answer("Ручной ввод сейчас недоступен.", show_alert=True)
            return
        await callback.message.edit_reply_markup(reply_markup=None)
        if current == Form.admin_edit_game_type.state:
            data = await state.get_data()
            await callback.message.answer(
                f"Введите новое название игры или нажмите «прежнее» (сейчас: {data['old_game_name']}):",
                reply_markup=keep_previous_keyboard(),
            )
            await state.set_state(Form.admin_edit_custom_name)
        else:
            await callback.message.answer("Введите название игры:")
            await state.set_state(Form.add_custom_game_name)
        await callback.answer()
        return
    index = int(callback.data.rsplit("_", 1)[-1])
    if index < 0 or index >= len(GAME_TYPES):
        await callback.answer("Неизвестный тип игры.", show_alert=True)
        return
    proxy = callback.message.model_copy(update={"text": GAME_TYPES[index]})
    await callback.message.edit_reply_markup(reply_markup=None)
    current = await state.get_state()
    if current == Form.add_game_type.state:
        await process_add_game_type(proxy, state)
    elif current == Form.admin_edit_game_type.state:
        await admin_edit_game_type_handler(proxy, state)
    await callback.answer()


def game_type_inline_keyboard(include_custom=False):
    builder = InlineKeyboardBuilder()
    for index, game_type in enumerate(GAME_TYPES):
        builder.button(text=game_type, callback_data=f"game_type_{index}")
    if include_custom:
        builder.button(text="✍️Ввести вручную", callback_data="game_type_custom")
    builder.adjust(1)
    return builder.as_markup()

@dp.callback_query(SimpleCalendarCallback.filter())
async def process_simple_calendar(callback_query: types.CallbackQuery, callback_data: SimpleCalendarCallback, state: FSMContext):
    if not is_telegram_admin(callback_query.from_user.id) or await state.get_state() != Form.add_game_date.state:
        await callback_query.answer("Календарь недоступен. Откройте добавление игры заново.", show_alert=True)
        return
    if callback_data.act == SimpleCalAct.cancel:
        current_state = await state.get_state()
        if current_state == Form.add_game_date.state:
            await callback_query.message.answer("Добавление игры отменено.", reply_markup=admin_menu_keyboard())
            await state.set_state(Form.admin_menu)
        await callback_query.answer()
        await callback_query.message.edit_reply_markup(reply_markup=None)
        return

    selected, date = await SimpleCalendar().process_selection(callback_query, callback_data)
    if selected:
        formatted_date = stored_game_date(date)

        await state.update_data(game_date=formatted_date)

        await callback_query.message.answer(
            f"Выбрана дата: {formatted_date}\nТеперь выберите тип игры:",
            reply_markup=game_type_inline_keyboard(include_custom=True)
        )
        await state.set_state(Form.add_game_type)


@dp.message(Form.add_game_date)
async def process_add_game_date_text(message: types.Message, state: FSMContext):
    parsed = parse_date(message.text)
    if not parsed:
        await message.answer("Не удалось распознать дату. Введите дату в формате ДД.ММ или ДД.ММ.ГГГГ.")
        return

    formatted_date = stored_game_date(parsed)
    await state.update_data(game_date=formatted_date)

    await message.answer(
        f"Дата принята: {formatted_date}\nТеперь выберите тип игры:",
        reply_markup=game_type_inline_keyboard(include_custom=True)
    )
    await state.set_state(Form.add_game_type)

@dp.message(Form.add_game_type)
async def process_add_game_type(message: types.Message, state: FSMContext):
    if message.text not in GAME_TYPES:
        await message.answer("Пожалуйста, выберите один из вариантов кнопками.")
        return

    data = await state.get_data()
    date = data['game_date']
    name = message.text

    execute_query("INSERT INTO games (game_date, game_name) VALUES (%s, %s)", (date, name))
    await message.answer(f"Игра '{display_game_date(date)} {name}' успешно добавлена!", reply_markup=admin_menu_keyboard())
    await state.set_state(Form.admin_menu)


@dp.message(Form.add_custom_game_name)
async def process_custom_game_name(message: types.Message, state: FSMContext):
    name = (message.text or "").strip()
    if not name:
        await message.answer("Введите непустое название игры.")
        return
    await state.update_data(custom_game_name=name)
    await message.answer("Введите время сбора игроков в формате ЧЧ:ММ:")
    await state.set_state(Form.add_custom_gathering_time)


@dp.message(Form.add_custom_gathering_time)
async def process_custom_game_gathering_time(message: types.Message, state: FSMContext):
    try:
        gathering = normalize_game_time(message.text)
    except ValueError:
        await message.answer("Введите время в формате ЧЧ:ММ.")
        return
    if gathering is None:
        await message.answer("Введите время в формате ЧЧ:ММ.")
        return
    await state.update_data(custom_gathering_time=gathering)
    await message.answer("Введите время начала игры в формате ЧЧ:ММ:")
    await state.set_state(Form.add_custom_start_time)


@dp.message(Form.add_custom_start_time)
async def process_custom_game_start_time(message: types.Message, state: FSMContext):
    try:
        start = normalize_game_time(message.text)
    except ValueError:
        await message.answer("Введите время в формате ЧЧ:ММ.")
        return
    if start is None:
        await message.answer("Введите время в формате ЧЧ:ММ.")
        return
    data = await state.get_data()
    execute_query(
        "INSERT INTO games (game_date, game_name, gathering_time, start_time) VALUES (%s, %s, %s, %s)",
        (data["game_date"], data["custom_game_name"], data["custom_gathering_time"], start),
    )
    await message.answer(
        f"Игра '{display_game_date(data['game_date'])} {data['custom_game_name']}' успешно добавлена!",
        reply_markup=admin_menu_keyboard(),
    )
    await state.set_state(Form.admin_menu)


def default_game_times(game_name: str, game_date: str):
    lines = [line.strip() for line in get_game_rules(game_name, game_date).splitlines() if line.strip()]
    gathering = next((line.split(" ", 1)[0] for line in lines if "сбор" in line), "18:00")
    start = next((line.split(" ", 1)[0] for line in lines if "начало" in line), "18:30")
    return gathering, start


def keep_previous_keyboard():
    builder = ReplyKeyboardBuilder()
    builder.button(text="прежнее")
    builder.adjust(1)
    return builder.as_markup(resize_keyboard=True, one_time_keyboard=True)


@dp.message(Form.admin_edit_game)
async def admin_edit_game_handler(message: types.Message, state: FSMContext):
    if message.text == "🔙Назад":
        await message.answer("Вы вернулись в админ-меню", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return
    selected = find_game_by_label(message.text)
    game = execute_query("SELECT game_id, game_name, game_date, gathering_time, start_time, game_price FROM games WHERE game_id = %s", (selected[0],), fetchone=True) if selected else None
    if not game:
        await message.answer("Игра не найдена.")
        return
    gathering, start = default_game_times(game[1], game[2])
    await state.update_data(edit_game_id=game[0], old_game_name=game[1], game_date=game[2],
                            old_gathering_time=game[3] or gathering, old_start_time=game[4] or start,
                            old_game_price=game[5] or 600)
    await message.answer("Выберите вид игры:", reply_markup=game_type_inline_keyboard(include_custom=True))
    await state.set_state(Form.admin_edit_game_type)


@dp.message(Form.admin_edit_game_type)
async def admin_edit_game_type_handler(message: types.Message, state: FSMContext):
    if message.text not in GAME_TYPES:
        await message.answer("Пожалуйста, выберите вид игры кнопкой.")
        return
    await state.update_data(new_game_name=message.text)
    data = await state.get_data()
    await message.answer(f"Введите время сбора в формате ЧЧ:ММ (сейчас {data['old_gathering_time']}):", reply_markup=keep_previous_keyboard())
    await state.set_state(Form.admin_edit_gathering_time)


@dp.message(Form.admin_edit_custom_name)
async def admin_edit_custom_name_handler(message: types.Message, state: FSMContext):
    data = await state.get_data()
    value = (message.text or "").strip()
    if value.lower() == "прежнее":
        value = data["old_game_name"]
    elif not value:
        await message.answer("Введите непустое название игры или нажмите «прежнее».")
        return
    await state.update_data(new_game_name=value)
    await message.answer(
        f"Введите время сбора в формате ЧЧ:ММ (сейчас {data['old_gathering_time']}):",
        reply_markup=keep_previous_keyboard(),
    )
    await state.set_state(Form.admin_edit_gathering_time)


@dp.message(Form.admin_edit_gathering_time)
async def admin_edit_gathering_time_handler(message: types.Message, state: FSMContext):
    data = await state.get_data()
    value = data["old_gathering_time"] if (message.text or "").strip().lower() == "прежнее" else normalize_game_time(message.text)
    if not value:
        await message.answer("Некорректное время. Введите его в формате ЧЧ:ММ, например 18:00.")
        return
    await state.update_data(new_gathering_time=value)
    await message.answer(f"Введите время начала игры в формате ЧЧ:ММ (сейчас {data['old_start_time']}):", reply_markup=keep_previous_keyboard())
    await state.set_state(Form.admin_edit_start_time)


@dp.message(Form.admin_edit_start_time)
async def admin_edit_start_time_handler(message: types.Message, state: FSMContext):
    data = await state.get_data()
    start_time = data["old_start_time"] if (message.text or "").strip().lower() == "прежнее" else normalize_game_time(message.text)
    if not start_time:
        await message.answer("Некорректное время. Введите его в формате ЧЧ:ММ, например 18:30.")
        return
    changed = {
        field for field, old, new in (
            ("game_name", data["old_game_name"], data["new_game_name"]),
            ("gathering_time", data["old_gathering_time"], data["new_gathering_time"]),
            ("start_time", data["old_start_time"], start_time),
        ) if old != new
    }
    execute_query(
        "UPDATE games SET game_name=%s, gathering_time=%s, start_time=%s WHERE game_id=%s",
        (data["new_game_name"], data["new_gathering_time"], start_time, data["edit_game_id"]),
    )
    participants = execute_query(
        "SELECT user_id FROM registrations WHERE game_id=%s AND status='registered'",
        (data["edit_game_id"],), fetch=True,
    )
    thinking_players = execute_query(
        "SELECT user_id FROM thinking_players WHERE game_id=%s",
        (data["edit_game_id"],), fetch=True,
    )
    recipients = schedule_change_recipients(
        (user_id for (user_id,) in participants),
        (user_id for (user_id,) in thinking_players),
    )
    notification = format_schedule_change(display_game_date(data["game_date"]), data["new_game_name"],
                                          data["new_gathering_time"], start_time, changed)
    sent = 0
    if changed:
        for user_id, is_registered in recipients:
            try:
                if detect_platform_by_user_id(user_id) == PLATFORM_TELEGRAM:
                    keyboard = schedule_change_keyboard(data["edit_game_id"], is_registered)
                else:
                    keyboard = vk_schedule_change_keyboard(data["edit_game_id"], is_registered)
                await send_text_to_user(
                    user_id,
                    notification,
                    parse_mode="HTML",
                    reply_markup=keyboard,
                )
                sent += 1
            except Exception as exc:
                logging.error("Не удалось уведомить пользователя %s об изменении игры: %s", user_id, exc)
    await message.answer(f"Введите новую стоимость игры в рублях (сейчас {data['old_game_price']}):", reply_markup=keep_previous_keyboard())
    await state.set_state(Form.admin_edit_game_price)


@dp.message(Form.admin_edit_game_price)
async def admin_edit_game_price_handler(message: types.Message, state: FSMContext):
    data = await state.get_data()
    value = (message.text or "").strip()
    price = data["old_game_price"] if value.lower() == "прежнее" else (int(value) if value.isdigit() else None)
    if price is None or price < 0:
        await message.answer("Введите стоимость целым числом рублей, например 800.")
        return
    execute_query("UPDATE games SET game_price=%s WHERE game_id=%s", (price, data["edit_game_id"]))
    recipients = execute_query("SELECT user_id FROM registrations WHERE game_id=%s AND status='registered'", (data["edit_game_id"],), fetch=True)
    notification = (
        f"Стоимость игры {display_game_date(data['game_date'])} {data['new_game_name']} изменена.\n"
        f"{get_game_cost(data['new_game_name'], data['game_date'])}Оплачиваете после игры"
    )
    sent = 0
    if price != data["old_game_price"]:
        for (user_id,) in recipients:
            try:
                await send_text_to_user(user_id, notification)
                sent += 1
            except Exception as exc:
                logging.error("Не удалось уведомить пользователя %s об изменении стоимости: %s", user_id, exc)
    await message.answer(f"Игра изменена. Уведомлены игроки: {sent}.", reply_markup=admin_menu_keyboard())
    await state.set_state(Form.admin_menu)

@dp.message(Form.delete_game)
async def delete_game_handler(message: types.Message, state: FSMContext):
    if (message.text or "").replace(" ", "") == "🔙Назад":
        await message.answer("Ты вернулся в админ-меню", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return
    selected = find_game_by_label(message.text)
    result = (selected[0],) if selected else None
    if result:
        game_id = result[0]
        execute_query("UPDATE games SET is_deleted = TRUE WHERE game_id = %s", (game_id,))
        await message.answer(f"Игра '{message.text}' удалена. Ты можешь восстановить её через меню восстановления.", reply_markup=admin_menu_keyboard())
    else:
        await message.answer("Игра не найдена.", reply_markup=admin_menu_keyboard())
    await state.set_state(Form.admin_menu)

@dp.message(Form.restore_game)
async def restore_game_handler(message: types.Message, state: FSMContext):
    if message.text == "🔙Назад":
        await message.answer("Ты вернулся в админ-меню", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return
    selected = find_game_by_label(message.text, deleted=True)
    result = (selected[0],) if selected else None
    if result:
        game_id = result[0]
        execute_query("UPDATE games SET is_deleted = FALSE WHERE game_id = %s", (game_id,))
        await message.answer(f"Игра '{message.text}' успешно восстановлена вместе со всеми участниками!", reply_markup=admin_menu_keyboard())
    else:
        await message.answer("Игра не найдена.", reply_markup=admin_menu_keyboard())
    await state.set_state(Form.admin_menu)

# Для админ-панели
@dp.message(Form.view_participants)
async def admin_view_participants_handler(message: types.Message, state: FSMContext):
    if message.text == "🔙Назад":
        await message.answer("Вы вернулись в админ-меню", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return

    # Текст кнопки = "date name", поэтому ищем так же
    clean_text = message.text.replace("📅", "").strip() if message.text else ""
    selected = find_game_by_label(clean_text)
    result = (selected[0],) if selected else None

    if not result:
        await message.answer("Игра не найдена.", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return

    await state.update_data(admin_participants_game_id=result[0], admin_participants_game_title=clean_text)
    await message.answer(
        "Выберите формат списка участников:",
        reply_markup=admin_participants_format_keyboard()
    )
    await state.set_state(Form.view_participants_format)


@dp.message(Form.view_participants_format)
async def admin_view_participants_format_handler(message: types.Message, state: FSMContext):
    if message.text == "🔙Назад":
        await message.answer("Вы вернулись в админ-меню", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return

    selected_format = None
    for format_key, format_label in ADMIN_PARTICIPANTS_FORMAT_LABELS.items():
        if message.text == format_label:
            selected_format = format_key
            break

    if not selected_format:
        await message.answer("Выберите один из форматов кнопкой ниже.", reply_markup=admin_participants_format_keyboard())
        return

    state_data = await state.get_data()
    game_id = state_data.get("admin_participants_game_id")
    game_title = state_data.get("admin_participants_game_title")
    if not game_id or not game_title:
        await message.answer("Не удалось определить игру. Попробуйте снова из админ-меню.", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return

    response = await format_admin_participants_with_format(game_id, game_title, selected_format)
    await message.answer(response, reply_markup=admin_menu_keyboard())
    await state.set_state(Form.admin_menu)



@dp.callback_query(Form.admin_club_members, F.data.startswith("club_members_page_"))
async def admin_club_members_page_handler(callback: types.CallbackQuery, state: FSMContext):
    requested_page = int(callback.data.replace("club_members_page_", "", 1))
    state_data = await state.get_data()
    users = state_data.get("club_members") or fetch_club_members()
    current_page, _ = club_members_page_details(users, requested_page)
    await state.update_data(club_members=users, club_members_page=current_page)
    await callback.message.edit_text(
        club_members_page_title(users, current_page),
        reply_markup=telegram_club_members_keyboard(users, current_page),
    )
    await callback.answer()


@dp.callback_query(Form.admin_club_members, F.data.startswith("club_member_"))
async def admin_club_member_info_handler(callback: types.CallbackQuery, state: FSMContext):
    user_id = int(callback.data.replace("club_member_", "", 1))
    user = execute_query(
        """
        SELECT user_id, platform, platform_user_id, first_name, last_name, mafia_nick,
               age, telegram_username, vk_username, birth_date, birth_year_known
        FROM users
        WHERE user_id = %s
        """,
        (user_id,),
        fetchone=True,
    )
    if not user:
        await callback.answer("Пользователь не найден.", show_alert=True)
        return
    await callback.message.answer(format_club_member_info(user), reply_markup=admin_menu_keyboard())
    await callback.message.edit_reply_markup(reply_markup=None)
    await callback.answer()
    await state.set_state(Form.admin_menu)


@dp.callback_query(Form.admin_player_of_month, F.data.startswith("player_month_page_"))
async def admin_player_of_month_page_handler(callback: types.CallbackQuery, state: FSMContext):
    requested_page = int(callback.data.replace("player_month_page_", "", 1))
    state_data = await state.get_data()
    users = state_data.get("player_of_month_users") or fetch_club_members()
    current_page, _ = clamp_page(len(users), requested_page, PLAYER_OF_MONTH_PAGE_SIZE)
    title_key = state_data.get("player_title_key", "month")
    await state.update_data(player_of_month_users=users, player_of_month_page=current_page)
    await callback.message.edit_text(
        f"Выберите обладателя титула «{PLAYER_TITLES[title_key]}» (страница {current_page + 1}/{max(1, (len(users) + PLAYER_OF_MONTH_PAGE_SIZE - 1) // PLAYER_OF_MONTH_PAGE_SIZE)}):",
        reply_markup=telegram_player_of_month_keyboard(users, current_page),
    )
    await callback.answer()


@dp.callback_query(Form.admin_player_of_month, F.data.startswith("player_title_"))
async def admin_player_title_handler(callback: types.CallbackQuery, state: FSMContext):
    title_key = callback.data.removeprefix("player_title_")
    if title_key == "back":
        await callback.message.edit_reply_markup(reply_markup=None)
        await callback.message.answer("Вы вернулись в админ-меню.", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        await callback.answer()
        return
    if title_key not in PLAYER_TITLES:
        await callback.answer("Титул не найден.", show_alert=True)
        return
    await state.update_data(player_title_key=title_key)
    users = (await state.get_data()).get("player_of_month_users") or fetch_club_members()
    await callback.message.edit_text(
        f"Выберите обладателя титула «{PLAYER_TITLES[title_key]}» (страница 1/{max(1, (len(users) + PLAYER_OF_MONTH_PAGE_SIZE - 1) // PLAYER_OF_MONTH_PAGE_SIZE)}):",
        reply_markup=telegram_player_of_month_keyboard(users, 0),
    )
    await callback.answer()


@dp.callback_query(Form.admin_player_of_month, F.data.startswith("player_month_select_"))
async def admin_player_of_month_select_handler(callback: types.CallbackQuery, state: FSMContext):
    user_id = int(callback.data.replace("player_month_select_", "", 1))
    user = execute_query(
        "SELECT first_name, last_name, mafia_nick FROM users WHERE user_id = %s",
        (user_id,),
        fetchone=True,
    )
    if not user:
        await callback.answer("Игрок не найден.", show_alert=True)
        return
    title_key = (await state.get_data()).get("player_title_key", "month")
    if title_key == "table_savior":
        games = fetch_active_games()
        if not games:
            await callback.answer("Нет доступных игр.", show_alert=True)
            return
        await state.update_data(player_title_user_id=user_id)
        builder = InlineKeyboardBuilder()
        for game_id, name, date in games:
            builder.button(text=f"{display_game_date(date)} {name}", callback_data=f"savior_game_select_{game_id}")
        builder.button(text="🔙 Назад", callback_data="savior_game_back")
        builder.adjust(1)
        await callback.message.edit_text("Выберите игру, для которой действует титул:", reply_markup=builder.as_markup())
        await callback.answer()
        return
    set_player_of_month(user_id, title_key)
    display_name = user[2] or f"{user[0] or ''} {user[1] or ''}".strip() or f"ID {user_id}"
    try:
        await send_text_to_user(user_id, f"🎉 Поздравляем! Тебе присвоен титул «{PLAYER_TITLES[title_key]}».")
    except Exception as exc:
        logging.warning("Не удалось уведомить игрока %s о присвоении титула: %s", user_id, exc)
    await callback.message.edit_reply_markup(reply_markup=None)
    await callback.message.answer(
        f"{PLAYER_TITLES[title_key]} назначен игрок {display_name}.",
        reply_markup=admin_menu_keyboard(),
    )
    await callback.answer("Титул назначен")
    await state.set_state(Form.admin_menu)


@dp.callback_query(Form.admin_player_of_month, F.data.startswith("savior_game_"))
async def admin_table_savior_game_handler(callback: types.CallbackQuery, state: FSMContext):
    if callback.data == "savior_game_back":
        state_data = await state.get_data()
        users = state_data.get("player_of_month_users") or fetch_club_members()
        await callback.message.edit_text(
            f"Выберите обладателя титула «{PLAYER_TITLES['table_savior']}» (страница 1/{max(1, (len(users) + PLAYER_OF_MONTH_PAGE_SIZE - 1) // PLAYER_OF_MONTH_PAGE_SIZE)}):",
            reply_markup=telegram_player_of_month_keyboard(users, 0),
        )
        await callback.answer()
        return
    try:
        game_id = int(callback.data.removeprefix("savior_game_select_"))
    except ValueError:
        await callback.answer("Игра не найдена.", show_alert=True)
        return
    state_data = await state.get_data()
    user_id = state_data.get("player_title_user_id")
    game = execute_query("SELECT game_name, game_date FROM games WHERE game_id = %s AND is_deleted = FALSE", (game_id,), fetchone=True)
    user = execute_query("SELECT first_name, last_name, mafia_nick FROM users WHERE user_id = %s", (user_id,), fetchone=True) if user_id else None
    if not game or not user:
        await callback.answer("Игрок или игра не найдены.", show_alert=True)
        return
    set_player_of_month(user_id, "table_savior", game_id)
    display_name = user[2] or f"{user[0] or ''} {user[1] or ''}".strip() or f"ID {user_id}"
    try:
        await send_text_to_user(user_id, f"🎉 Поздравляем! Тебе присвоен титул «{PLAYER_TITLES['table_savior']}» на игру {build_game_title(game[0], game[1])}.")
    except Exception as exc:
        logging.warning("Не удалось уведомить игрока %s о присвоении титула: %s", user_id, exc)
    await callback.message.edit_reply_markup(reply_markup=None)
    await callback.message.answer(f"{PLAYER_TITLES['table_savior']} назначен игроку {display_name} на игру {build_game_title(game[0], game[1])}.", reply_markup=admin_menu_keyboard())
    await callback.answer("Титул назначен")
    await state.set_state(Form.admin_menu)


@dp.callback_query(Form.admin_player_of_month, F.data == "player_month_back")
async def admin_player_of_month_back_handler(callback: types.CallbackQuery, state: FSMContext):
    await callback.message.edit_reply_markup(reply_markup=None)
    await callback.message.answer("Вы вернулись в админ-меню.", reply_markup=admin_menu_keyboard())
    await callback.answer()
    await state.set_state(Form.admin_menu)


@dp.callback_query(Form.admin_assign_host_game, F.data.startswith("hostgame_"))
async def admin_assign_host_game_handler(callback: types.CallbackQuery, state: FSMContext):
    if callback.data == "hostgame_back":
        await callback.message.edit_reply_markup(reply_markup=None)
        await callback.message.answer("Вы вернулись в админ-меню.", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        await callback.answer()
        return

    game_id = int(callback.data.removeprefix("hostgame_"))
    players = execute_query(
        """
        SELECT u.user_id, u.mafia_nick
        FROM registrations r JOIN users u ON u.user_id = r.user_id
        WHERE r.game_id = %s AND r.status = 'registered'
        ORDER BY u.mafia_nick, u.user_id
        """,
        (game_id,),
        fetch=True,
    )
    if not players:
        await callback.answer("На эту игру никто не записан.", show_alert=True)
        return
    builder = InlineKeyboardBuilder()
    for user_id, nick in players:
        builder.button(text=nick or f"ID {user_id}", callback_data=f"hostplayer_{user_id}")
    builder.button(text="🔙Назад", callback_data="hostplayer_back")
    builder.adjust(1)
    await state.update_data(host_game_id=game_id)
    await callback.message.edit_reply_markup(reply_markup=None)
    await callback.message.answer("Выберите ведущего из записавшихся игроков:", reply_markup=builder.as_markup())
    await state.set_state(Form.admin_assign_host_player)
    await callback.answer()


@dp.callback_query(Form.admin_assign_host_player, F.data.startswith("hostplayer_"))
async def admin_assign_host_player_handler(callback: types.CallbackQuery, state: FSMContext):
    if callback.data == "hostplayer_back":
        await callback.message.edit_reply_markup(reply_markup=None)
        await callback.message.answer("Вы вернулись в админ-меню.", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        await callback.answer()
        return
    data = await state.get_data()
    game_id = data.get("host_game_id")
    user_id = int(callback.data.removeprefix("hostplayer_"))
    player = execute_query(
        """
        SELECT u.mafia_nick FROM registrations r JOIN users u ON u.user_id = r.user_id
        WHERE r.game_id = %s AND r.user_id = %s AND r.status = 'registered'
        """,
        (game_id, user_id),
        fetchone=True,
    )
    if not game_id or not player:
        await callback.answer("Игрок больше не записан на эту игру.", show_alert=True)
        return
    set_game_host(game_id, user_id)
    await callback.message.edit_reply_markup(reply_markup=None)
    await callback.message.answer(
        f"Ведущим назначен {player[0] or f'ID {user_id}' }.",
        reply_markup=admin_menu_keyboard(),
    )
    await state.set_state(Form.admin_menu)
    await callback.answer("Ведущий назначен")


@dp.message(Form.admin_manual_register_game)
async def admin_manual_register_game_handler(message: types.Message, state: FSMContext):
    if message.text == "🔙Назад":
        await message.answer("Вы вернулись в админ-меню", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return

    selected = find_game_by_label(message.text, upcoming=True)
    if not selected:
        await message.answer("Игра не найдена. Выберите игру кнопкой.")
        return

    game_id, game_name, game_date = selected
    await state.update_data(manual_game_id=game_id, manual_game_title=f"{display_game_date(game_date)} {game_name}")

    builder = ReplyKeyboardBuilder()
    builder.button(text="👥Выбрать из базы")
    builder.button(text="✍️Ввести вручную")
    builder.button(text="🔙Назад")
    builder.adjust(1)
    await message.answer("Как добавить игрока?", reply_markup=builder.as_markup(resize_keyboard=True))
    await state.set_state(Form.admin_manual_register_source)


@dp.message(Form.admin_manual_register_source)
async def admin_manual_register_source_handler(message: types.Message, state: FSMContext):
    if message.text == "🔙Назад":
        await message.answer("Вы вернулись в админ-меню", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return

    if message.text == "👥Выбрать из базы":
        users = execute_query(
            """
            SELECT user_id, first_name, last_name, mafia_nick
            FROM users
            ORDER BY first_name NULLS LAST, last_name NULLS LAST, mafia_nick NULLS LAST
            """,
            fetch=True
        )
        if not users:
            await message.answer("В базе пока нет игроков. Используйте ручной ввод.")
            return
        builder = ReplyKeyboardBuilder()
        labels = []
        for user_id, first_name, last_name, nick in users:
            label = f"{(first_name or '').strip()} {(last_name or '').strip()} ({(nick or '').strip()})".strip()
            labels.append({"label": label, "user_id": user_id})
            builder.button(text=label)
        builder.button(text="🔙Назад")
        builder.adjust(1)
        await state.update_data(manual_existing_users=labels)
        await message.answer("Выберите игрока:", reply_markup=builder.as_markup(resize_keyboard=True))
        await state.set_state(Form.admin_manual_register_existing)
        return

    if message.text == "✍️Ввести вручную":
        await message.answer("Введите имя игрока:")
        await state.set_state(Form.admin_manual_register_first_name)
        return

    await message.answer("Выберите вариант кнопкой.")


@dp.message(Form.admin_manual_register_existing)
async def admin_manual_register_existing_handler(message: types.Message, state: FSMContext):
    if message.text == "🔙Назад":
        await message.answer("Вы вернулись в админ-меню", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return

    data = await state.get_data()
    users = data.get("manual_existing_users", [])
    selected = next((item for item in users if item["label"] == message.text), None)
    if not selected:
        await message.answer("Игрок не найден. Выберите кнопкой из списка.")
        return

    await state.update_data(manual_target_user_id=selected["user_id"])
    await message.answer(
        "Выберите действие для игрока:",
        reply_markup=admin_manual_action_keyboard()
    )
    await state.set_state(Form.admin_manual_register_action)


@dp.message(Form.admin_manual_register_first_name)
async def admin_manual_register_first_name_handler(message: types.Message, state: FSMContext):
    await state.update_data(manual_first_name=message.text.strip())
    await message.answer("Введите фамилию игрока:")
    await state.set_state(Form.admin_manual_register_last_name)


@dp.message(Form.admin_manual_register_last_name)
async def admin_manual_register_last_name_handler(message: types.Message, state: FSMContext):
    await state.update_data(manual_last_name=message.text.strip())
    await message.answer("Введите ник игрока:")
    await state.set_state(Form.admin_manual_register_nick)


@dp.message(Form.admin_manual_register_nick)
async def admin_manual_register_nick_handler(message: types.Message, state: FSMContext):
    await state.update_data(manual_nick=message.text.strip())
    data = await state.get_data()
    internal_user_id = create_manual_user(
        data.get("manual_first_name"), data.get("manual_last_name"), data.get("manual_nick")
    )
    await state.update_data(manual_target_user_id=internal_user_id)
    await message.answer(
        f"Игрок {data.get('manual_first_name')} {data.get('manual_last_name')} ({data.get('manual_nick')}) создан.\n"
        "Выберите действие для этой игры:",
        reply_markup=admin_manual_action_keyboard()
    )
    await state.set_state(Form.admin_manual_register_action)


@dp.message(Form.admin_manual_register_action)
async def admin_manual_register_action_handler(message: types.Message, state: FSMContext):
    if message.text == "🔙Назад":
        await message.answer("Вы вернулись в админ-меню", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return

    data = await state.get_data()
    target_user_id = data.get("manual_target_user_id")
    game_id = data.get("manual_game_id")
    game_title = data.get("manual_game_title")

    if not target_user_id or not game_id:
        await message.answer("Не удалось определить игрока или игру. Начните заново из админ-меню.", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return

    if message.text == "✅Записать игрока":
        execute_query(
            """
            INSERT INTO registrations (user_id, game_id, status)
            VALUES (%s, %s, 'registered')
            ON CONFLICT (user_id, game_id)
            DO UPDATE SET status = 'registered', is_late = FALSE,
                registered_at = CASE
                    WHEN registrations.status = 'registered' THEN registrations.registered_at
                    ELSE clock_timestamp()
                END
            """,
            (target_user_id, game_id)
        )
        execute_query("DELETE FROM thinking_players WHERE user_id = %s AND game_id = %s", (target_user_id, game_id))
        await unmark_late(target_user_id, game_id)
        await message.answer(f"Игрок записан на игру {game_title}.", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return

    if message.text == "❌Отменить запись игрока":
        execute_query(
            """
            INSERT INTO registrations (user_id, game_id, status)
            VALUES (%s, %s, 'declined')
            ON CONFLICT (user_id, game_id)
            DO UPDATE SET status = 'declined', is_late = FALSE
            """,
            (target_user_id, game_id)
        )
        execute_query("DELETE FROM thinking_players WHERE user_id = %s AND game_id = %s", (target_user_id, game_id))
        await unmark_late(target_user_id, game_id)
        await message.answer(f"Запись игрока на игру {game_title} отменена.", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return

    if message.text == "⏰Отметить опоздание":
        execute_query(
            """
            INSERT INTO registrations (user_id, game_id, status)
            VALUES (%s, %s, 'registered')
            ON CONFLICT (user_id, game_id)
            DO UPDATE SET status = 'registered',
                registered_at = CASE
                    WHEN registrations.status = 'registered' THEN registrations.registered_at
                    ELSE clock_timestamp()
                END
            """,
            (target_user_id, game_id)
        )
        execute_query("DELETE FROM thinking_players WHERE user_id = %s AND game_id = %s", (target_user_id, game_id))
        await mark_late(target_user_id, game_id)
        await message.answer(f"Для игрока отмечено опоздание на игру {game_title}.", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return

    if message.text == "🤔Отметить думает":
        await mark_thinking(target_user_id, game_id)
        await message.answer(f"Для игрока отмечен статус «думает» на игру {game_title}.", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return

    await message.answer("Выберите одно из действий кнопкой.", reply_markup=admin_manual_action_keyboard())

@dp.message(Form.menu)
async def menu_handler(message: types.Message, state: FSMContext):
    if message.text == "📝Записаться на игру":
        user_id = telegram_internal_user_id(message.from_user)
        games = limit_registration_games(fetch_upcoming_games())
        registered_game_ids = {
            row[0] for row in execute_query(
                "SELECT game_id FROM registrations WHERE user_id=%s AND status='registered' AND game_id = ANY(%s)",
                (user_id, [game[0] for game in games]), fetch=True
            )
        } if games else set()
        if not games:
            await message.answer("К сожалению, на данный момент игр для записи нет.", reply_markup=main_menu_keyboard(message.from_user.id))
            return

        builder = InlineKeyboardBuilder()
        for game_id, name, date in games:
            display_name = name
            if "Спортивная мафия" in name and "🌃" not in name:
                display_name = name.replace("🏆", "🌃")
            registered_mark = " ✅ Вы записаны" if game_id in registered_game_ids else ""
            builder.button(text=f"📆{display_game_date(date)} {display_name}{registered_mark}", callback_data=f"reg_{game_id}")
        builder.button(text="🔙В меню", callback_data="menu_back")
        builder.adjust(1)

        await message.answer("На какую игру ты хочешь записаться?", reply_markup=builder.as_markup())
        await state.set_state(Form.menu)
    elif message.text == "❌Отменить запись":
        internal_user_id = telegram_internal_user_id(message.from_user)
        games = execute_query("""
            SELECT g.game_id, g.game_name, g.game_date 
            FROM registrations r
            JOIN games g ON r.game_id=g.game_id
            WHERE r.user_id=%s AND r.status = 'registered' AND g.is_deleted = FALSE
        """, (internal_user_id,), fetch=True)
        games = sort_games_by_date(filter_upcoming_games(games))
        if not games:
            await message.answer("Ты пока не записан ни на какую игру.", reply_markup=main_menu_keyboard(message.from_user.id))
            return
        builder = InlineKeyboardBuilder()
        for game_id, name, date in games:
            display_name = name
            if "Спортивная мафия" in name and "🌃" not in name:
                display_name = name.replace("🏆", "🌃")
            builder.button(text=f"📆{display_game_date(date)} {display_name}", callback_data=f"cancel_{game_id}")
        builder.button(text="🔙В меню", callback_data="menu_back")
        builder.adjust(1)

        await message.answer("Запись на какую игру ты хочешь отменить?", reply_markup=builder.as_markup())
        await state.set_state(Form.menu)
    elif message.text == "📅Расписание игр":
        games = sort_games_by_date(
            [g for g in execute_query("SELECT game_name, game_date FROM games WHERE is_deleted = FALSE", fetch=True) if is_upcoming_game(g[1])],
            date_index=1
        )
        if not games:
            await message.answer("<b>Расписание ближайших игр:</b>\n\nИгр пока не запланировано.", parse_mode="HTML")
            return
        schedule_text = "<b>Расписание ближайших игр:</b>\n"
        for name, date in games:
            display_name = name
            if "Спортивная мафия" in name and "🌃" not in name:
                display_name = name.replace("🏆", "🌃")
            schedule_text += f"📆{display_game_date(date)} {display_name}\n"
            schedule_text += get_game_rules(display_name, date)
        await message.answer(schedule_text.strip(), parse_mode="HTML")
    elif message.text == "📍Как до нас добраться?":
        await message.answer(
            "<b>Мы находимся по адресу</b>\n\n"
            "г. Королев, ул. Декабристов, д. 8\n"
            "Вход со стороны дороги (не со двора), ищи стеклянную дверь с надписью «Тайная комната» и спускайся по лестнице в самый низ.",
            parse_mode="HTML"
        )
    elif message.text == "👥Список участников":
        games = limit_registration_games(fetch_upcoming_games())
        if not games:
            await message.answer("К сожалению, на данный момент игр нет.", reply_markup=main_menu_keyboard(message.from_user.id))
            return

        builder = InlineKeyboardBuilder()
        for game_id, name, date in games:
            display_name = name
            if "Спортивная мафия" in name and "🌃" not in name:
                display_name = name.replace("🏆", "🌃")
            builder.button(text=f"📅{display_game_date(date)} {display_name}", callback_data=f"participants_{game_id}")
        builder.button(text="🔙В меню", callback_data="menu_back")
        builder.adjust(1)

        await message.answer("Список участников какой игры ты хочешь посмотреть?", reply_markup=builder.as_markup())
        await state.set_state(Form.menu)

@dp.callback_query(F.data.startswith("participants_"))
async def callback_participants(callback: types.CallbackQuery, state: FSMContext):
    game_id = int(callback.data.split("_")[1])

    # Acknowledge immediately so Telegram does not leave the button spinning
    # while database queries build the participant list.
    await callback.answer()

    try:
        game = execute_query(
            "SELECT game_name, game_date FROM games WHERE game_id = %s AND is_deleted = FALSE",
            (game_id,),
            fetchone=True,
        )
    except Exception:
        logging.exception("Не удалось загрузить игру %s для списка участников", game_id)
        await callback.message.answer("Не удалось загрузить список участников. Попробуйте ещё раз позже.")
        return
    if not game:
        await callback.message.answer("Игра не найдена.")
        return

    game_name, game_date = game

    title = f"📅{display_game_date(game_date)} {game_name}"
    try:
        response = await format_user_participants_async(game_id, title)
    except Exception:
        logging.exception("Не удалось сформировать список участников для игры %s", game_id)
        await callback.message.answer("Не удалось загрузить список участников. Попробуйте ещё раз позже.")
        return
    await callback.message.answer(response, reply_markup=main_menu_keyboard(callback.from_user.id))

    await callback.message.edit_reply_markup(reply_markup=None)
    await state.set_state(Form.menu)

@dp.callback_query(F.data == "menu_back")
async def callback_menu_back(callback: types.CallbackQuery, state: FSMContext):
    await callback.answer()
    await callback.message.edit_reply_markup(reply_markup=None)
    await callback.message.answer("Ты вернулся в меню.", reply_markup=main_menu_keyboard(callback.from_user.id))
    await state.set_state(Form.menu)

@dp.callback_query(F.data.startswith("cancel_"))
async def callback_cancel(callback: types.CallbackQuery, state: FSMContext):
    game_id = int(callback.data.split("_")[1])
    user_id = telegram_internal_user_id(callback.from_user)

    game = execute_query("SELECT game_name, game_date FROM games WHERE game_id = %s", (game_id,), fetchone=True)
    if not game:
        await callback.answer("Игра не найдена.", show_alert=True)
        return

    game_name, game_date = game

    execute_query("DELETE FROM thinking_players WHERE user_id = %s AND game_id = %s", (user_id, game_id))
    await unmark_late(user_id, game_id)
    execute_query("DELETE FROM registrations WHERE user_id=%s AND game_id=%s", (user_id, game_id))

    await callback.message.answer(
        "Запись отменена.\n"
        "Спасибо за то, что уважаешь клуб и других игроков!☺️\n"
        "Будем ждать тебя на следующих играх.",
        reply_markup=main_menu_keyboard(user_id),
        parse_mode="HTML"
    )

    ud = execute_query("SELECT first_name, last_name, mafia_nick FROM users WHERE user_id=%s", (user_id,), fetchone=True)
    if ud:
        await notify_admin(f"❌Отмена записи: {ud[0]} {ud[1]} ({ud[2]}) на {display_game_date(game_date)} {game_name}")

    await callback.answer("Запись отменена")
    await callback.message.edit_reply_markup(reply_markup=None)
    await state.set_state(Form.menu)

@dp.message(Form.user_view_participants)
async def user_view_participants_handler(message: types.Message, state: FSMContext):
    if message.text == "🔙В меню":
        await message.answer("Ты вернулся в меню.", reply_markup=main_menu_keyboard(message.from_user.id))
        await state.set_state(Form.menu)
        return
    clean_text = message.text.replace("📅", "").strip() if message.text else ""
    result = execute_query("SELECT game_id FROM games WHERE game_date || ' ' || game_name = %s OR game_name || ' ' || game_date = %s", (clean_text, clean_text), fetchone=True)
    if result:
        game_id = result[0]
        participants = execute_query("""
            SELECT u.user_id, u.mafia_nick
            FROM registrations r
            JOIN users u ON r.user_id = u.user_id
            WHERE r.game_id = %s
                AND r.status = %s
            ORDER BY r.registered_at, r.user_id
        """, (game_id,'registered'), fetch=True)

        # Получаем думающих через Redis
        thinking_users = await get_thinking(game_id)
        thinking_users = set(map(int, thinking_users))
        late_users = await get_late_players(game_id)
        player_of_month_id = get_player_of_month_id(game_id)

        if not participants and not thinking_users:
            await message.answer(f"На игру {message.text} пока никто не записался.", reply_markup=main_menu_keyboard(message.from_user.id))
        else:
            response = f"Список участников на игру {build_game_title(game_name, game_date)}:\n"
            participant_ids = {uid for uid, _ in participants}
            participants = order_with_host_first(participants, None, late_users)
            idx = 1
            for uid, nick in participants:
                mark = " (думает)" if uid in thinking_users else ""
                late_mark = " (опоздает)" if uid in late_users else ""
                nick = decorate_player_of_month(nick, uid, player_of_month_id)
                response += f"{idx}. {nick}{mark}{late_mark}\n"
                idx += 1

            for uid in thinking_users:
                # Проверяем, что не в списке основных
                if uid not in participant_ids:
                    ud = execute_query("SELECT mafia_nick FROM users WHERE user_id=%s", (uid,), fetchone=True)
                    if ud:
                        nick = decorate_player_of_month(ud[0], uid, player_of_month_id)
                        response += f"- {nick} (думает)\n"

            await message.answer(response, reply_markup=main_menu_keyboard(message.from_user.id))
    else:
        await message.answer("Игра не найдена.", reply_markup=main_menu_keyboard(message.from_user.id))
    await state.set_state(Form.menu)

@dp.message(Form.game_registration)
async def register_game(message: types.Message, state: FSMContext):
    if message.text == "🔙В меню":
        await message.answer("Ты вернулся в меню.", reply_markup=main_menu_keyboard(message.from_user.id))
        await state.set_state(Form.menu)
        return
    internal_user_id = telegram_internal_user_id(message.from_user)
    clean_text = message.text.replace("📆", "").strip() if message.text else ""
    result = execute_query(
        """
        SELECT game_id, game_name, game_date
        FROM games
        WHERE is_deleted = FALSE
          AND %s LIKE '%' || game_date || '%'
          AND (
              %s LIKE '%' || game_name || '%'
              OR %s LIKE '%' || REPLACE(game_name, '🏆', '🌃') || '%'
          )
        """,
        (clean_text, clean_text, clean_text),
        fetchone=True
        )
    if result and is_upcoming_game(result[2]):
        game_id, game_name, game_date = result
        user_age_row = execute_query("SELECT age FROM users WHERE user_id = %s", (internal_user_id,), fetchone=True)
        user_age = user_age_row[0] if user_age_row else None
        age_rejection = get_registration_age_rejection(game_name, user_age)
        if age_rejection:
            await message.answer(age_rejection, reply_markup=main_menu_keyboard(message.from_user.id))
            await state.set_state(Form.menu)
            return

        if await is_game_full(game_id, game_name, internal_user_id):
            await message.answer(
                "К сожалению, на данную игру записалось максимальное количество участников😢\n"
                "Попробуй записаться на другую игру или напиши Нате @natabordo, возможно она сможет что-то придумать☺️",
                reply_markup=main_menu_keyboard(message.from_user.id)
            )
            await state.set_state(Form.menu)
            return

        # Удаляем из списка думающих при регистрации
        execute_query("DELETE FROM thinking_players WHERE user_id = %s AND game_id = %s", (internal_user_id, game_id))
        execute_query("""
            INSERT INTO registrations (user_id, game_id, status, is_late)
            VALUES (%s, %s, 'registered', FALSE)
            ON CONFLICT (user_id, game_id)
            DO UPDATE SET status = 'registered', is_late = FALSE,
                registered_at = CASE
                    WHEN registrations.status = 'registered' THEN registrations.registered_at
                    ELSE clock_timestamp()
                END
        """, (internal_user_id, game_id))
        await unmark_late(internal_user_id, game_id)
        await message.answer(
            build_registration_success_text(game_date, game_name),
            reply_markup=late_button_keyboard(game_id)
        )
        await message.answer(
            await format_user_participants_async(game_id, build_game_title(game_name, game_date))
        )
        ud = execute_query("SELECT first_name, last_name, mafia_nick FROM users WHERE user_id=%s", (internal_user_id,), fetchone=True)
        if ud:
            await notify_admin(f"Новая запись: {ud[0]} {ud[1]} ({ud[2]}) на {message.text}")
    else:
        await message.answer("Не удалось найти выбранную игру. Попробуй выбрать её из списка ещё раз.", reply_markup=main_menu_keyboard(message.from_user.id))
    await state.set_state(Form.menu)

@dp.message(Form.game_cancellation)
async def cancel_game(message: types.Message, state: FSMContext):
    if message.text == "🔙В меню":
        await message.answer("Ты вернулся в меню.", reply_markup=main_menu_keyboard(message.from_user.id))
        await state.set_state(Form.menu)
        return
    internal_user_id = telegram_internal_user_id(message.from_user)
    clean_text = message.text.replace("📆", "").strip() if message.text else ""
    result = execute_query(
        """
        SELECT game_id
        FROM games
        WHERE is_deleted = FALSE
          AND (
              game_date || ' ' || game_name = %s
              OR game_name || ' ' || game_date = %s
              OR game_date || ' ' || REPLACE(game_name, '🏆', '🌃') = %s
          )
        """,
        (clean_text, clean_text, clean_text),
        fetchone=True
    )
    if result:
        game_id = result[0]
        # Удаляем из всех списков
        execute_query("DELETE FROM thinking_players WHERE user_id = %s AND game_id = %s", (internal_user_id, game_id))
        await unmark_late(internal_user_id, game_id)
        execute_query("DELETE FROM registrations WHERE user_id=%s AND game_id=%s", (internal_user_id, game_id))
        await message.answer("Запись отменена.\n"
                             "Спасибо за то, что уважаешь клуб и других игроков!☺️\n"
                             "Будем ждать тебя на следующих играх.",
                             reply_markup=main_menu_keyboard(message.from_user.id),
                             parse_mode="HTML"
                            )
        ud = execute_query("SELECT first_name, last_name, mafia_nick FROM users WHERE user_id=%s", (internal_user_id,), fetchone=True)
        if ud:
            await notify_admin(f"❌Отмена записи: {ud[0]} {ud[1]} ({ud[2]}) на {message.text}")
    else:
        await message.answer("Не удалось найти выбранную игру. Попробуй выбрать её из списка ещё раз.", reply_markup=main_menu_keyboard(message.from_user.id))
    await state.set_state(Form.menu)


@dp.callback_query(F.data.startswith("thinkrem_yes_"))
async def callback_thinking_reminder_yes(callback: types.CallbackQuery, state: FSMContext):
    game_id = int(callback.data.split("_")[2])
    user_id = telegram_internal_user_id(callback.from_user)

    game = fetch_available_game(game_id)
    if not game:
        await callback.answer("Игра удалена, завершена или недоступна для записи.", show_alert=True)
        return

    game_name, game_date = game
    user_age_row = execute_query("SELECT age FROM users WHERE user_id = %s", (user_id,), fetchone=True)
    user_age = user_age_row[0] if user_age_row else None
    age_rejection = get_registration_age_rejection(game_name, user_age)
    if age_rejection:
        await callback.message.answer(age_rejection, reply_markup=main_menu_keyboard(callback.from_user.id))
        await callback.answer("Возрастное ограничение", show_alert=True)
        await callback.message.edit_reply_markup(reply_markup=None)
        await state.set_state(Form.menu)
        return

    if await is_game_full(game_id, game_name, user_id):
        await callback.message.answer(
            "К сожалению, на данную игру записалось максимальное количество участников😢\n"
            "Попробуй записаться на другую игру или напиши Нате @natabordo, возможно она сможет что-то придумать☺️",
            reply_markup=main_menu_keyboard(user_id)
        )
        await callback.answer("На игру больше нельзя записаться", show_alert=True)
        await callback.message.edit_reply_markup(reply_markup=None)
        await state.set_state(Form.menu)
        return

    execute_query("DELETE FROM thinking_players WHERE user_id = %s AND game_id = %s", (user_id, game_id))
    execute_query(
        """
        INSERT INTO registrations (user_id, game_id, status, is_late)
        VALUES (%s, %s, 'registered', FALSE)
        ON CONFLICT (user_id, game_id)
        DO UPDATE SET status = 'registered', is_late = FALSE,
                registered_at = CASE
                    WHEN registrations.status = 'registered' THEN registrations.registered_at
                    ELSE clock_timestamp()
                END
        """,
        (user_id, game_id)
    )

    await unmark_late(user_id, game_id)
    await callback.message.answer(
        build_registration_success_text(game_date, game_name),
        reply_markup=late_button_keyboard(game_id)
    )
    await callback.message.answer(
        await format_user_participants_async(game_id, build_game_title(game_name, game_date))
    )
    await callback.answer("Запись подтверждена!😊")
    await callback.message.edit_reply_markup(reply_markup=None)
    await state.set_state(Form.menu)

    ud = execute_query(
        "SELECT first_name, last_name, mafia_nick FROM users WHERE user_id=%s",
        (user_id,),
        fetchone=True
    )
    if ud:
        await notify_admin(f"Новая запись: {ud[0]} {ud[1]} ({ud[2]}) на {display_game_date(game_date)} {game_name}")


@dp.callback_query(F.data.startswith("thinkrem_no_"))
async def callback_thinking_reminder_no(callback: types.CallbackQuery, state: FSMContext):
    game_id = int(callback.data.split("_")[2])
    user_id = telegram_internal_user_id(callback.from_user)
    response = await handle_thinking_reminder_decline(user_id, game_id)
    await callback.message.answer(response, reply_markup=main_menu_keyboard(user_id))
    await callback.answer("Спасибо за ответ!")
    await callback.message.edit_reply_markup(reply_markup=None)
    await state.set_state(Form.menu)


@dp.callback_query(F.data.startswith("thinkrem_still_"))
async def callback_thinking_reminder_still(callback: types.CallbackQuery, state: FSMContext):
    user_id = telegram_internal_user_id(callback.from_user)
    game_id = int(callback.data.split("_")[2])
    game = fetch_available_game(game_id)
    response = "Хорошо, оставили отметку «думаю» без изменений."
    if game:
        response += "\n\n" + await format_user_participants_async(game_id, build_game_title(game[0], game[1]))
    await callback.message.answer(response, reply_markup=main_menu_keyboard(user_id))
    await callback.answer("Оставили без изменений")
    await callback.message.edit_reply_markup(reply_markup=None)
    await state.set_state(Form.menu)

@dp.callback_query(F.data.startswith("think_"))
async def callback_think(callback: types.CallbackQuery):
    game_id = int(callback.data.split("_")[1])
    user_id = telegram_internal_user_id(callback.from_user)

    game = fetch_available_game(game_id)
    if not game:
        await callback.answer("Игра удалена, завершена или недоступна для записи.", show_alert=True)
        return

    # Сохраняем игрока в БД как думающего
    newly_marked = await mark_thinking(user_id, game_id)

    await callback.message.answer(
        "Запомнили☺️. Будем ждать твое решение.\n\n"
        + await format_user_participants_async(game_id, build_game_title(game[0], game[1])),
        reply_markup=main_menu_keyboard(callback.from_user.id),
    )
    await callback.answer("Запомнили☺️. Будем ждать твое решение.")
    await callback.message.edit_reply_markup(reply_markup=None)

    # Notify admin
    ud = execute_query("SELECT first_name, last_name, mafia_nick FROM users WHERE user_id=%s", (user_id,), fetchone=True)
    if newly_marked and ud:
        await notify_admin(f"🤔Игрок думает: {ud[0]} {ud[1]} ({ud[2]}) на {game[1]} {game[0]}")

@dp.callback_query(F.data.startswith("reg_"))
async def callback_reg(callback: types.CallbackQuery, state: FSMContext):
    game_id = int(callback.data.split("_")[1])
    user_id = telegram_internal_user_id(callback.from_user)

    game = fetch_available_game(game_id)
    if not game:
        await callback.answer("Игра удалена, завершена или недоступна для записи.", show_alert=True)
        return

    game_name, game_date = game
    user_age_row = execute_query("SELECT age FROM users WHERE user_id = %s", (user_id,), fetchone=True)
    user_age = user_age_row[0] if user_age_row else None
    age_rejection = get_registration_age_rejection(game_name, user_age)
    if age_rejection:
        await callback.message.answer(age_rejection, reply_markup=main_menu_keyboard(callback.from_user.id))
        await callback.answer("Возрастное ограничение", show_alert=True)
        await callback.message.edit_reply_markup(reply_markup=None)
        await state.set_state(Form.menu)
        return

    if await is_game_full(game_id, game_name, user_id):
        await callback.message.answer(
            "К сожалению, на данную игру записалось максимальное количество участников😢\n"
            "Попробуй записаться на другую игру или напиши Нате @natabordo, возможно она сможет что-то придумать☺️",
            reply_markup=main_menu_keyboard(user_id)
        )
        await callback.answer("На игру больше нельзя записаться", show_alert=True)
        await callback.message.edit_reply_markup(reply_markup=None)
        await state.set_state(Form.menu)
        return

    # Удаляем из списка думающих
    execute_query(
        "DELETE FROM thinking_players WHERE user_id = %s AND game_id = %s",
        (user_id, game_id)
    )

    # Регистрируем или обновляем статус
    execute_query("""
        INSERT INTO registrations (user_id, game_id, status, is_late)
        VALUES (%s, %s, 'registered', FALSE)
        ON CONFLICT (user_id, game_id)
        DO UPDATE SET status = 'registered', is_late = FALSE,
                registered_at = CASE
                    WHEN registrations.status = 'registered' THEN registrations.registered_at
                    ELSE clock_timestamp()
                END
    """, (user_id, game_id))

    await unmark_late(user_id, game_id)
    await callback.message.answer(
        build_registration_success_text(game_date, game_name),
        reply_markup=late_button_keyboard(game_id)
    )
    await callback.message.answer(
        await format_user_participants_async(game_id, build_game_title(game_name, game_date))
    )

    await callback.answer("Запись подтверждена!😊")
    await callback.message.edit_reply_markup(reply_markup=None)
    await state.set_state(Form.menu)

    # Уведомление админу
    ud = execute_query(
        "SELECT first_name, last_name, mafia_nick FROM users WHERE user_id=%s",
        (user_id,),
        fetchone=True
    )

    if ud:
        await notify_admin(f"Новая запись: {ud[0]} {ud[1]} ({ud[2]}) на {display_game_date(game_date)} {game_name}")

@dp.callback_query(F.data.startswith("late_"))
async def callback_late(callback: types.CallbackQuery):
    game_id = int(callback.data.split("_")[1])
    user_id = telegram_internal_user_id(callback.from_user)

    reg = execute_query(
        "SELECT 1 FROM registrations WHERE user_id=%s AND game_id=%s AND status='registered'",
        (user_id, game_id),
        fetchone=True
    )
    if not reg:
        await callback.answer("Сначала нужно записаться на игру.", show_alert=True)
        return

    await mark_late(user_id, game_id)
    await callback.answer("Отметили, что вы опоздаете⏰")
    await callback.message.edit_reply_markup(reply_markup=None)

    game = execute_query("SELECT game_name, game_date FROM games WHERE game_id = %s", (game_id,), fetchone=True)
    ud = execute_query("SELECT first_name, last_name, mafia_nick FROM users WHERE user_id=%s", (user_id,), fetchone=True)
    if game and ud:
        await notify_admin(f"⏰Опоздает: {ud[0]} {ud[1]} ({ud[2]}) на {game[1]} {game[0]}")

@dp.callback_query(F.data.startswith("decline_"))
async def callback_decline(callback: types.CallbackQuery):
    game_id = int(callback.data.split("_")[1])
    user_id = telegram_internal_user_id(callback.from_user)

    execute_query("""
        INSERT INTO registrations (user_id, game_id, status)
        VALUES (%s, %s, 'declined')
        ON CONFLICT (user_id, game_id)
        DO UPDATE SET status = 'declined'
    """, (user_id, game_id))
    execute_query(
        "DELETE FROM thinking_players WHERE user_id = %s AND game_id = %s",
        (user_id, game_id),
    )
    await unmark_late(user_id, game_id)

    await callback.answer("Спасибо за ответ!")
    await callback.message.edit_reply_markup(reply_markup=None)

    ud = execute_query(
        "SELECT first_name, last_name, mafia_nick FROM users WHERE user_id=%s",
        (user_id,),
        fetchone=True
    )

    if ud:
        await notify_admin(f"❌Отказ от игры: {ud[0]} {ud[1]} ({ud[2]})")

@dp.callback_query(F.data.startswith("cancelreg_"))
async def callback_cancel_registration(callback: types.CallbackQuery):
    game_id = int(callback.data.split("_")[1])
    user_id = telegram_internal_user_id(callback.from_user)

    execute_query("""
        UPDATE registrations
        SET status = 'declined'
        WHERE user_id=%s AND game_id=%s
    """, (user_id, game_id))
    await unmark_late(user_id, game_id)

    await callback.answer("Запись отменена!")
    await callback.message.edit_reply_markup(reply_markup=None)

    ud = execute_query(
        "SELECT first_name, last_name, mafia_nick FROM users WHERE user_id=%s",
        (user_id,),
        fetchone=True
    )

    if ud:
        await notify_admin(f"❌Отмена записи: {ud[0]} {ud[1]} ({ud[2]})")

@dp.message(Form.admin_cancel_game)
async def admin_cancel_game_handler(message: types.Message, state: FSMContext):
    if message.text == "🔙Назад":
        await message.answer("Вы вернулись в админ-меню", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return
    result = find_game_by_label(message.text)
    if result:
        game_id = result[0]
        game_info = message.text
        participants = execute_query(
            "SELECT user_id FROM registrations WHERE game_id = %s AND status = 'registered'",
            (game_id,), fetch=True,
        )
        thinking_players = execute_query(
            "SELECT user_id FROM thinking_players WHERE game_id = %s",
            (game_id,), fetch=True,
        )
        recipients = game_cancellation_recipients(
            (user_id for (user_id,) in participants),
            (user_id for (user_id,) in thinking_players),
        )
        sent = 0
        for user_id in recipients:
            try:
                await send_text_to_user(user_id, f"⚠️ Внимание! Отмена игры на {game_info}!⚠️")
                sent += 1
            except Exception as e:
                logging.error(f"Не удалось отправить уведомление пользователю {user_id}: {e}")
        execute_query("DELETE FROM thinking_players WHERE game_id = %s", (game_id,))
        execute_query("DELETE FROM registrations WHERE game_id = %s", (game_id,))
        execute_query("DELETE FROM games WHERE game_id = %s", (game_id,))
        await message.answer(f"Игра '{game_info}' отменена. Игроки ({sent} чел.) уведомлены.", reply_markup=admin_menu_keyboard())
    else:
        await message.answer("Игра не найдена.", reply_markup=admin_menu_keyboard())
    await state.set_state(Form.admin_menu)

@dp.message(Form.admin_reminder)
async def admin_reminder_handler(message: types.Message, state: FSMContext):
    if message.text in {"🔙Назад", "🔙 Назад"}:
        await message.answer("Вы вернулись в админ-меню", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return
    await message.answer("Выберите игры кнопками под сообщением.")


@dp.callback_query(Form.admin_reminder, F.data.startswith("remgame_"))
async def admin_reminder_games_handler(callback: types.CallbackQuery, state: FSMContext):
    data = await state.get_data()
    games = data.get("reminder_games", [])
    selected = set(data.get("reminder_game_ids", []))
    action = callback.data.replace("remgame_", "", 1)

    if action == "done":
        if not selected:
            await callback.answer("Выберите хотя бы одну игру.", show_alert=True)
            return
        await callback.message.edit_text(
            f"Выбрано игр: {len(selected)}.",
            reply_markup=None,
        )
        await callback.message.answer("Кому отправить напоминание?", reply_markup=admin_reminder_audience_keyboard())
        await state.set_state(Form.admin_reminder_audience)
        await callback.answer()
        return

    game_id = int(action)
    if game_id in selected:
        selected.remove(game_id)
    else:
        selected.add(game_id)
    await state.update_data(reminder_game_ids=list(selected))
    await callback.message.edit_reply_markup(reply_markup=telegram_reminder_games_keyboard(games, selected))
    await callback.answer()


@dp.callback_query(Form.admin_share_game_link, F.data.startswith("share_game_"))
async def admin_share_game_link_callback(callback: types.CallbackQuery, state: FSMContext):
    if not is_telegram_admin(callback.from_user.id):
        await callback.answer("Нет доступа.", show_alert=True)
        return
    if callback.data == "share_game_back":
        await callback.message.edit_text("Возвращаюсь в админ-меню.")
        await callback.message.answer("Админ-меню", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        await callback.answer()
        return
    try:
        game_id = int(callback.data.removeprefix("share_game_"))
    except ValueError:
        await callback.answer("Не удалось определить игру.", show_alert=True)
        return
    game = fetch_available_game(game_id)
    if not game:
        await callback.answer("Игра уже недоступна.", show_alert=True)
        return
    bot_user = await bot.get_me()
    telegram_link = f"https://t.me/{bot_user.username}?start=game_{game_id}"
    vk_link = f"https://vk.me/club{VK_GROUP_ID}?ref=game_{game_id}" if VK_GROUP_ID else "не настроена (не задан VK_GROUP_ID)"
    await callback.message.edit_text(
        f"Ссылки на запись на {display_game_date(game[1])} {game[0]}:\n"
        f"Telegram: {telegram_link}\n"
        f"ВКонтакте: {vk_link}"
    )
    await callback.message.answer("Админ-меню", reply_markup=admin_menu_keyboard())
    await state.set_state(Form.admin_menu)
    await callback.answer()

@dp.message(Form.admin_get_announcement)
async def admin_get_announcement_handler(message: types.Message, state: FSMContext):
    if message.text in {"🔙Назад", "🔙 Назад"}:
        await message.answer("Вы вернулись в админ-меню", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return

    await message.answer("Выберите игры кнопками под сообщением.")


@dp.callback_query(Form.admin_get_announcement, F.data.startswith("announcement_game_"))
async def admin_announcement_games_handler(callback: types.CallbackQuery, state: FSMContext):
    data = await state.get_data()
    games = data.get("announcement_games", [])
    selected = set(data.get("announcement_game_ids", []))
    action = callback.data.replace("announcement_game_", "", 1)

    if action == "back":
        await callback.message.edit_reply_markup(reply_markup=None)
        await callback.message.answer("Вы вернулись в админ-меню", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        await callback.answer()
        return

    if action == "done":
        if not selected:
            await callback.answer("Выберите хотя бы одну игру.", show_alert=True)
            return
        selected_games = [game for game in games if game[0] in selected]
        await callback.message.edit_reply_markup(reply_markup=None)
        await callback.message.answer(
            build_admin_announcement_text(selected_games),
            reply_markup=admin_menu_keyboard(),
        )
        await state.set_state(Form.admin_menu)
        await callback.answer()
        return

    game_id = int(action)
    if game_id in selected:
        selected.remove(game_id)
    else:
        selected.add(game_id)
    await state.update_data(announcement_game_ids=list(selected))
    await callback.message.edit_reply_markup(
        reply_markup=telegram_announcement_games_keyboard(games, selected)
    )
    await callback.answer()

@dp.message(Form.admin_reminder_audience)
async def admin_reminder_audience_handler(message: types.Message, state: FSMContext):
    if message.text == "🔙Назад":
        games = fetch_admin_games()
        if not games:
            await message.answer("Список игр пуст.", reply_markup=admin_menu_keyboard())
            await state.set_state(Form.admin_menu)
            return

        await state.update_data(reminder_games=games, reminder_game_ids=[])
        await message.answer("Выберите одну или несколько игр:", reply_markup=telegram_reminder_games_keyboard(games, []))
        await state.set_state(Form.admin_reminder)
        return

    data = await state.get_data()
    game_ids = data.get('reminder_game_ids', [])

    target_users = []
    if message.text == "👥Всем пользователям":
        rows = execute_query("SELECT user_id FROM users", fetch=True)
        target_users = [r[0] for r in rows]
    elif message.text == "✅Только записавшимся":
        rows = execute_query(
            """
            SELECT user_id FROM registrations
            WHERE game_id = ANY(%s) AND status = 'registered'
            UNION
            SELECT user_id FROM thinking_players WHERE game_id = ANY(%s)
            """,
            (game_ids, game_ids),
            fetch=True,
        )
        target_users = [r[0] for r in rows]
    elif message.text == "❌Только не записавшимся":
        rows = execute_query(
            """
            SELECT user_id FROM users
            WHERE user_id NOT IN (
                SELECT user_id FROM registrations
                WHERE game_id = ANY(%s) AND status IN ('registered', 'declined')
                UNION
                SELECT user_id FROM thinking_players WHERE game_id = ANY(%s)
            )
            """,
            (game_ids, game_ids),
            fetch=True,
        )
        target_users = [r[0] for r in rows]
    elif message.text == "🤔Думающим игрокам":
        rows = execute_query("SELECT DISTINCT user_id FROM thinking_players WHERE game_id = ANY(%s)", (game_ids,), fetch=True)
        target_users = [r[0] for r in rows]
        if not target_users:
            await message.answer("Нет думающих игроков для этой игры.", reply_markup=admin_menu_keyboard())
            await state.set_state(Form.admin_menu)
            return
        count = await send_game_reminders(target_users, game_ids)
        await message.answer(f"Напоминания отправлены {count} думающим игрокам.", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return
    elif message.text in {"👤Выбрать пользователей", "👤Выбор пользователей"}:
        users = execute_query("SELECT user_id, first_name, last_name, mafia_nick FROM users", fetch=True)
        if not users:
            await message.answer("Пользователей не найдено.")
            return

        await state.update_data(all_users_for_selection=users, selected_users=[])

        builder = InlineKeyboardBuilder()
        for uid, fn, ln, nick in users:
            builder.button(text=f"{fn} {ln} ({nick})", callback_data=f"seluser_{uid}")
        builder.button(text="✅Готово", callback_data="seluser_done")
        builder.adjust(1)

        await message.answer("Выберите пользователей из списка:", reply_markup=builder.as_markup())
        await state.set_state(Form.admin_reminder_custom_users)
        return
    else:
        await message.answer("Пожалуйста, используйте кнопки.")
        return

    if not target_users:
        await message.answer("Нет пользователей, подходящих под критерии.", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return

    count = await send_game_reminders(target_users, game_ids)
    await message.answer(f"Напоминания отправлены {count} пользователям.", reply_markup=admin_menu_keyboard())
    await state.set_state(Form.admin_menu)

@dp.callback_query(Form.admin_reminder_custom_users, F.data.startswith("seluser_"))
async def process_user_selection(callback: types.CallbackQuery, state: FSMContext):
    data = await state.get_data()
    selected = data.get('selected_users', [])
    all_users = data.get('all_users_for_selection', [])

    action = callback.data.split("_")[1]

    if action == "done":
        if not selected:
            await callback.answer("Никто не выбран!", show_alert=True)
            return

        game_ids = data.get('reminder_game_ids', [])
        count = await send_game_reminders(selected, game_ids)
        await callback.message.edit_text(f"Напоминания отправлены {count} выбранным пользователям.")
        await callback.message.answer("Возвращаюсь в админ-меню.", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        await callback.answer()
        return

    user_id = int(action)
    if user_id in selected:
        selected.remove(user_id)
        await callback.answer("Пользователь удален из списка")
    else:
        selected.append(user_id)
        await callback.answer("Пользователь добавлен в список")

    await state.update_data(selected_users=selected)

    builder = InlineKeyboardBuilder()
    for uid, fn, ln, nick in all_users:
        mark = "✅" if uid in selected else ""
        builder.button(text=f"{mark}{fn} {ln} ({nick})", callback_data=f"seluser_{uid}")
    builder.button(text="✅Готово", callback_data="seluser_done")
    builder.adjust(1)

    await callback.message.edit_reply_markup(reply_markup=builder.as_markup())

async def send_game_reminders(user_ids, game_ids):
    count = 0
    if isinstance(game_ids, int):
        game_ids = [game_ids]
    if not game_ids:
        return 0
    games = execute_query(
        "SELECT game_id, game_name, game_date FROM games WHERE game_id = ANY(%s) AND is_deleted = FALSE",
        (list(game_ids),),
        fetch=True,
    )
    games = sort_games_by_date(games)
    if not games:
        return 0

    # A user can occur in more than one audience query (for example, when the
    # caller combines selections).  Never send the same reminder twice.
    unique_user_ids = list(dict.fromkeys(user_ids))
    for uid in unique_user_ids:
        if detect_platform_by_user_id(uid) == PLATFORM_MANUAL:
            continue
        try:
            platform = detect_platform_by_user_id(uid)
            if platform == PLATFORM_TELEGRAM:
                await bot.send_message(
                    get_platform_user_id(uid),
                    reminder_text(games),
                    reply_markup=reminder_games_keyboard(games),
                )
            else:
                await send_text_to_user(
                    uid,
                    reminder_text(games),
                    reply_markup=vk_reminder_selection_keyboard(games),
                )
            count += 1
        except Exception as e:
            logging.error(f"Не удалось отправить напоминание {uid}: {e}")

    return count

@dp.message(Form.admin_broadcast)
async def admin_broadcast_handler(message: types.Message, state: FSMContext):
    if message.text == "🔙Назад":
        await message.answer("Вы вернулись в админ-меню", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return

    if message.text == "👥Всем пользователям":
        users = execute_query("SELECT user_id FROM users", fetch=True)
        target_users = [uid for (uid,) in users]
        await state.update_data(broadcast_target_users=target_users)
        await message.answer("Введите сообщение для рассылки:")
        await state.set_state(Form.admin_broadcast_message)
        return

    if message.text in ["✅Только записавшимся", "❌Только не записавшимся"]:
        games = sort_games_by_date(filter_upcoming_games(execute_query("SELECT game_id, game_name, game_date FROM games WHERE is_deleted = FALSE", fetch=True)))
        if not games:
            await message.answer("Нет доступных игр для выбора.", reply_markup=admin_menu_keyboard())
            await state.set_state(Form.admin_menu)
            return

        await state.update_data(broadcast_filter_type=message.text)
        builder = ReplyKeyboardBuilder()
        for _, name, date in games:
            builder.button(text=f"{display_game_date(date)} {name}")
        builder.button(text="🔙Назад")
        builder.adjust(1)
        await message.answer("Выберите игру для фильтра аудитории:", reply_markup=builder.as_markup(resize_keyboard=True))
        await state.set_state(Form.admin_broadcast_game)
        return

    if message.text in {"👤Выбрать пользователей", "👤Выбор пользователей"}:
        users = execute_query("SELECT user_id, first_name, last_name, mafia_nick FROM users", fetch=True)
        if not users:
            await message.answer("Пользователей не найдено.")
            return

        await state.update_data(all_users_for_broadcast_selection=users, selected_broadcast_users=[])
        builder = InlineKeyboardBuilder()
        for uid, fn, ln, nick in users:
            builder.button(text=f"{fn} {ln} ({nick})", callback_data=f"bseluser_{uid}")
        builder.button(text="✅Готово", callback_data="bseluser_done")
        builder.adjust(1)
        await message.answer("Выберите пользователей из списка:", reply_markup=builder.as_markup())
        await state.set_state(Form.admin_broadcast_custom_users)
        return

    await message.answer("Пожалуйста, используйте кнопки.")

@dp.message(Form.admin_broadcast_game)
async def admin_broadcast_game_handler(message: types.Message, state: FSMContext):
    if message.text == "🔙Назад":
        await message.answer("Вы вернулись в админ-меню", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return

    clean_text = message.text.strip() if message.text else ""
    selected = find_game_by_label(clean_text, upcoming=True)
    result = (selected[0],) if selected else None
    if not result:
        await message.answer("Игра не найдена. Выбери игру кнопкой из списка.")
        return

    game_id = result[0]
    data = await state.get_data()
    filter_type = data.get("broadcast_filter_type")

    if filter_type == "✅Только записавшимся":
        rows = execute_query("SELECT user_id FROM registrations WHERE game_id = %s AND status = 'registered'", (game_id,), fetch=True)
        target_users = [r[0] for r in rows]
    else:
        rows = execute_query(
            "SELECT user_id FROM users WHERE user_id NOT IN (SELECT user_id FROM registrations WHERE game_id = %s AND status = 'registered')",
            (game_id,),
            fetch=True
        )
        target_users = [r[0] for r in rows]

    await state.update_data(broadcast_target_users=target_users)
    await message.answer("Введите сообщение для рассылки:")
    await state.set_state(Form.admin_broadcast_message)

@dp.callback_query(Form.admin_broadcast_custom_users, F.data.startswith("bseluser_"))
async def process_broadcast_user_selection(callback: types.CallbackQuery, state: FSMContext):
    data = await state.get_data()
    selected = data.get('selected_broadcast_users', [])
    all_users = data.get('all_users_for_broadcast_selection', [])

    action = callback.data.split("_")[1]
    if action == "done":
        if not selected:
            await callback.answer("Никто не выбран!", show_alert=True)
            return

        await state.update_data(broadcast_target_users=selected)
        await callback.message.edit_text("Пользователи выбраны.")
        await callback.message.answer("Введите сообщение для рассылки:")
        await state.set_state(Form.admin_broadcast_message)
        await callback.answer()
        return

    user_id = int(action)
    if user_id in selected:
        selected.remove(user_id)
        await callback.answer("Пользователь удален из списка")
    else:
        selected.append(user_id)
        await callback.answer("Пользователь добавлен в список")

    await state.update_data(selected_broadcast_users=selected)

    builder = InlineKeyboardBuilder()
    for uid, fn, ln, nick in all_users:
        mark = "✅" if uid in selected else ""
        builder.button(text=f"{mark}{fn} {ln} ({nick})", callback_data=f"bseluser_{uid}")
    builder.button(text="✅Готово", callback_data="bseluser_done")
    builder.adjust(1)
    await callback.message.edit_reply_markup(reply_markup=builder.as_markup())

@dp.message(Form.admin_broadcast_message)
async def admin_broadcast_message_handler(message: types.Message, state: FSMContext):
    if message.text == "🔙Назад":
        await message.answer("Вы вернулись в админ-меню", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return

    data = await state.get_data()
    users = data.get("broadcast_target_users", [])
    if not users:
        await message.answer("Нет пользователей для рассылки.", reply_markup=admin_menu_keyboard())
        await state.set_state(Form.admin_menu)
        return

    count = 0
    for user_id in users:
        try:
            await send_text_to_user(user_id, message.text)
            count += 1
        except Exception as e:
            logging.error(f"Error sending broadcast to {user_id}: {e}")

    await message.answer(f"Сообщение отправлено {count} пользователям.", reply_markup=admin_menu_keyboard())
    await state.set_state(Form.admin_menu)


def set_vk_state(user_id: int, state_name: str, **data):
    vk_states[user_id] = {"state": state_name, **data}


def clear_vk_state(user_id: int):
    vk_states.pop(user_id, None)


def get_vk_state(user_id: int):
    return vk_states.get(user_id, {"state": "menu"})


def send_vk_message(user_id: int, text: str, keyboard: str = None):
    if not vk_api_client:
        logging.warning("VK API client недоступен, сообщение не отправлено пользователю %s", user_id)
        return
    vk_api_client.messages.send(
        user_id=user_id,
        random_id=uuid.uuid4().int & 0x7FFFFFFF,
        message=text,
        keyboard=keyboard
    )


def prompt_vk_main_menu(vk_user_id: int):
    send_vk_message(vk_user_id, "Выбери действие в меню ниже.", vk_main_menu_keyboard(make_internal_user_id(PLATFORM_VK, vk_user_id)))
    clear_vk_state(make_internal_user_id(PLATFORM_VK, vk_user_id))


def parse_vk_payload(payload_raw):
    if not payload_raw:
        return {}
    if isinstance(payload_raw, dict):
        return payload_raw
    if isinstance(payload_raw, str):
        try:
            parsed = json.loads(payload_raw)
            return parsed if isinstance(parsed, dict) else {}
        except json.JSONDecodeError:
            logging.warning("Не удалось распарсить payload VK: %s", payload_raw)
    return {}


def vk_number_choice_keyboard(items_count: int, back_label: str = "🔙 Назад"):
    keyboard = VkKeyboard(one_time=True)
    per_row = 4

    for index in range(items_count):
        if index > 0 and index % per_row == 0:
            keyboard.add_line()
        keyboard.add_button(
            str(index + 1),
            color=VkKeyboardColor.SECONDARY,
            payload={"select_index": index}
        )

    if back_label:
        keyboard.add_line()
        keyboard.add_button(back_label, color=VkKeyboardColor.SECONDARY, payload={"command": "back"})

    return keyboard.get_keyboard()


def vk_option_keyboard(labels, back_label: str = "🔙 Назад"):
    keyboard = VkKeyboard(one_time=True)
    for index, label in enumerate(labels):
        if index > 0:
            keyboard.add_line()
        keyboard.add_button(label, color=VkKeyboardColor.SECONDARY, payload={"select_label": label})
    if back_label:
        keyboard.add_line()
        keyboard.add_button(back_label, color=VkKeyboardColor.SECONDARY, payload={"command": "back"})
    return keyboard.get_keyboard()


def vk_admin_participants_format_keyboard():
    keyboard = VkKeyboard(one_time=True)
    keyboard.add_button(
        ADMIN_PARTICIPANTS_FORMAT_LABELS[ADMIN_PARTICIPANTS_FORMAT_NAME],
        color=VkKeyboardColor.SECONDARY,
        payload={"participants_format": ADMIN_PARTICIPANTS_FORMAT_NAME},
    )
    keyboard.add_line()
    keyboard.add_button(
        ADMIN_PARTICIPANTS_FORMAT_LABELS[ADMIN_PARTICIPANTS_FORMAT_NAME_NICK],
        color=VkKeyboardColor.SECONDARY,
        payload={"participants_format": ADMIN_PARTICIPANTS_FORMAT_NAME_NICK},
    )
    keyboard.add_line()
    keyboard.add_button(
        ADMIN_PARTICIPANTS_FORMAT_LABELS[ADMIN_PARTICIPANTS_FORMAT_FULL],
        color=VkKeyboardColor.SECONDARY,
        payload={"participants_format": ADMIN_PARTICIPANTS_FORMAT_FULL},
    )
    keyboard.add_line()
    keyboard.add_button("🔙Назад", color=VkKeyboardColor.SECONDARY, payload={"command": "back"})
    return keyboard.get_keyboard()


def vk_games_keyboard(games, back_label: str = "🔙Назад"):
    keyboard = VkKeyboard(one_time=True)
    for index, game in enumerate(games):
        game_id, game_name, game_date = game[:3]
        registered = len(game) > 3 and game[3]
        if index > 0:
            keyboard.add_line()
        keyboard.add_button(
            f"{display_game_date(game_date)} {game_name}{' ✅ Вы записаны' if registered else ''}",
            color=VkKeyboardColor.SECONDARY,
            payload={"game_id": game_id}
        )
    if back_label:
        keyboard.add_line()
        keyboard.add_button(back_label, color=VkKeyboardColor.SECONDARY, payload={"command": "back"})
    return keyboard.get_keyboard()


def telegram_reminder_games_keyboard(games, selected_ids):
    selected = set(selected_ids)
    builder = InlineKeyboardBuilder()
    for game_id, game_name, game_date in games:
        mark = "✅ " if game_id in selected else ""
        builder.button(
            text=f"{mark}{display_game_date(game_date)} {game_name}",
            callback_data=f"remgame_{game_id}",
        )
    builder.button(text="✅Готово", callback_data="remgame_done")
    builder.adjust(1)
    return builder.as_markup()


def telegram_announcement_games_keyboard(games, selected_ids):
    selected = set(selected_ids)
    builder = InlineKeyboardBuilder()
    for game_id, game_name, game_date in games:
        mark = "✅ " if game_id in selected else ""
        builder.button(
            text=f"{mark}{display_game_date(game_date)} {game_name}",
            callback_data=f"announcement_game_{game_id}",
        )
    builder.button(text="✅Готово", callback_data="announcement_game_done")
    builder.button(text="🔙Назад", callback_data="announcement_game_back")
    builder.adjust(1)
    return builder.as_markup()


def admin_reminder_audience_keyboard():
    builder = ReplyKeyboardBuilder()
    builder.button(text="👥Всем пользователям")
    builder.button(text="✅Только записавшимся")
    builder.button(text="❌Только не записавшимся")
    builder.button(text="🤔Думающим игрокам")
    builder.button(text="👤Выбор пользователей")
    builder.button(text="🔙Назад")
    builder.adjust(1)
    return builder.as_markup(resize_keyboard=True)


def vk_reminder_games_keyboard(games, selected_ids):
    selected = set(selected_ids)
    keyboard = VkKeyboard(one_time=True)
    for index, (game_id, game_name, game_date) in enumerate(games):
        if index > 0 and index % 2 == 0:
            keyboard.add_line()
        mark = "✅ " if game_id in selected else ""
        keyboard.add_button(
            f"{mark}{display_game_date(game_date)} {game_name}",
            color=VkKeyboardColor.SECONDARY,
            payload={"command": "rem_game_toggle", "game_id": game_id},
        )
    if games:
        keyboard.add_line()
    keyboard.add_button("✅Готово", color=VkKeyboardColor.POSITIVE, payload={"command": "rem_games_done"})
    keyboard.add_line()
    keyboard.add_button("🔙Назад", color=VkKeyboardColor.SECONDARY, payload={"command": "back"})
    return keyboard.get_keyboard()


def vk_late_button_keyboard(game_id: int):
    keyboard = VkKeyboard(one_time=True)
    keyboard.add_button("⏰Опоздаю", color=VkKeyboardColor.SECONDARY, payload={"command": "mark_late", "game_id": game_id})
    keyboard.add_line()
    keyboard.add_button("🏠В меню", color=VkKeyboardColor.SECONDARY, payload={"command": "main_menu"})
    return keyboard.get_keyboard()


def vk_schedule_change_keyboard(game_id: int, is_registered: bool):
    keyboard = VkKeyboard(one_time=True)
    if is_registered:
        keyboard.add_button("❌Отменить запись", color=VkKeyboardColor.SECONDARY, payload={"command": "reminder_cancel", "game_id": game_id})
        keyboard.add_line()
        keyboard.add_button("⏰Опоздаю", color=VkKeyboardColor.SECONDARY, payload={"command": "reminder_late", "game_id": game_id})
    else:
        keyboard.add_button("📝Записаться", color=VkKeyboardColor.SECONDARY, payload={"command": "reminder_register", "game_id": game_id})
        keyboard.add_line()
        keyboard.add_button("❌Не приду", color=VkKeyboardColor.SECONDARY, payload={"command": "reminder_decline", "game_id": game_id})
    return keyboard.get_keyboard()


def vk_thinking_reminder_actions_keyboard(game_id: int):
    keyboard = VkKeyboard(one_time=True)
    keyboard.add_button("Да, приду", color=VkKeyboardColor.POSITIVE, payload={"command": "thinking_reminder_yes", "game_id": game_id})
    keyboard.add_line()
    keyboard.add_button("Нет, не смогу", color=VkKeyboardColor.NEGATIVE, payload={"command": "thinking_reminder_no", "game_id": game_id})
    keyboard.add_line()
    keyboard.add_button("Все еще думаю", color=VkKeyboardColor.SECONDARY, payload={"command": "thinking_reminder_still", "game_id": game_id})
    return keyboard.get_keyboard()


def vk_reminder_actions_keyboard(game_id: int, is_registered: bool):
    keyboard = VkKeyboard(one_time=True)
    if is_registered:
        keyboard.add_button("⏰Опоздаю", color=VkKeyboardColor.SECONDARY, payload={"command": "reminder_late", "game_id": game_id})
        keyboard.add_line()
        keyboard.add_button("❌Отменить запись", color=VkKeyboardColor.SECONDARY, payload={"command": "reminder_cancel", "game_id": game_id})
        keyboard.add_line()
        keyboard.add_button("🤔Думаю", color=VkKeyboardColor.SECONDARY, payload={"command": "reminder_think", "game_id": game_id})
    else:
        keyboard.add_button("📝Записаться", color=VkKeyboardColor.SECONDARY, payload={"command": "reminder_register", "game_id": game_id})
        keyboard.add_line()
        keyboard.add_button("🤔Думаю", color=VkKeyboardColor.SECONDARY, payload={"command": "reminder_think", "game_id": game_id})
        keyboard.add_line()
        keyboard.add_button("❌Не приду", color=VkKeyboardColor.SECONDARY, payload={"command": "reminder_decline", "game_id": game_id})
    keyboard.add_line()
    keyboard.add_button("🏠В меню", color=VkKeyboardColor.SECONDARY, payload={"command": "main_menu"})
    return keyboard.get_keyboard()


def vk_reminder_selection_keyboard(games):
    keyboard = VkKeyboard(one_time=True)
    for index, (game_id, game_name, game_date) in enumerate(games):
        if index:
            keyboard.add_line()
        keyboard.add_button(
            f"{format_reminder_game_date(game_date)} {game_name}",
            color=VkKeyboardColor.SECONDARY,
            payload={"command": "reminder_select", "game_id": game_id},
        )
    return keyboard.get_keyboard()


def vk_reminder_user_selection_keyboard(users, selected_ids, page: int = 0, page_size: int = VK_REMINDER_USERS_PAGE_SIZE):
    keyboard = VkKeyboard(one_time=True)
    safe_page_size = max(1, min(page_size, VK_MAX_LINES - 2))
    total_pages = max(1, (len(users) + safe_page_size - 1) // safe_page_size)
    current_page = max(0, min(page, total_pages - 1))
    start = current_page * safe_page_size
    end = start + safe_page_size
    users_on_page = users[start:end]

    for index, (uid, first_name, last_name, nick) in enumerate(users_on_page):
        if index > 0:
            keyboard.add_line()
        mark = "✅" if uid in selected_ids else ""
        keyboard.add_button(
            f"{mark}{first_name} {last_name} ({nick})",
            color=VkKeyboardColor.SECONDARY,
            payload={"command": "rem_sel_toggle", "user_id": uid, "page": current_page}
        )

    if total_pages > 1:
        if users_on_page:
            keyboard.add_line()
        if current_page > 0:
            keyboard.add_button("◀️", color=VkKeyboardColor.SECONDARY, payload={"command": "rem_sel_page", "page": current_page - 1})
        if current_page < total_pages - 1:
            keyboard.add_button("▶️", color=VkKeyboardColor.SECONDARY, payload={"command": "rem_sel_page", "page": current_page + 1})

    if users_on_page or total_pages > 1:
        keyboard.add_line()
    keyboard.add_button("✅Готово", color=VkKeyboardColor.SECONDARY, payload={"command": "rem_sel_done", "page": current_page})
    keyboard.add_button("🔙Назад", color=VkKeyboardColor.SECONDARY, payload={"command": "back"})
    return keyboard.get_keyboard()



def club_members_page_details(users, page: int, page_size: int = CLUB_MEMBERS_PAGE_SIZE):
    total_pages = max(1, (len(users) + page_size - 1) // page_size)
    current_page = max(0, min(page, total_pages - 1))
    return current_page, total_pages


def club_members_page_title(users, page: int) -> str:
    current_page, total_pages = club_members_page_details(users, page)
    return f"Выберите участника клуба (страница {current_page + 1} из {total_pages}):"


def telegram_club_members_keyboard(users, page: int = 0):
    builder = InlineKeyboardBuilder()
    current_page, total_pages = club_members_page_details(users, page)
    start = current_page * CLUB_MEMBERS_PAGE_SIZE
    for user in users[start:start + CLUB_MEMBERS_PAGE_SIZE]:
        builder.button(text=format_club_member_label(user), callback_data=f"club_member_{user[0]}")
    builder.adjust(1)

    navigation_buttons = []
    if current_page > 0:
        navigation_buttons.append(types.InlineKeyboardButton(text="◀️", callback_data=f"club_members_page_{current_page - 1}"))
    if current_page < total_pages - 1:
        navigation_buttons.append(types.InlineKeyboardButton(text="▶️", callback_data=f"club_members_page_{current_page + 1}"))
    if navigation_buttons:
        builder.row(*navigation_buttons)
    return builder.as_markup()


def vk_club_members_keyboard(users, page: int = 0, page_size: int = CLUB_MEMBERS_PAGE_SIZE):
    keyboard = VkKeyboard(one_time=True)
    current_page, total_pages = club_members_page_details(users, page, page_size)
    start = current_page * page_size
    users_on_page = users[start:start + page_size]

    for index, user in enumerate(users_on_page):
        if index > 0 and index % 2 == 0:
            keyboard.add_line()
        keyboard.add_button(
            format_club_member_label(user),
            color=VkKeyboardColor.SECONDARY,
            payload={"command": "club_member_select", "user_id": user[0], "page": current_page}
        )

    if total_pages > 1:
        if users_on_page:
            keyboard.add_line()
        if current_page > 0:
            keyboard.add_button("◀️", color=VkKeyboardColor.SECONDARY, payload={"command": "club_members_page", "page": current_page - 1})
        if current_page < total_pages - 1:
            keyboard.add_button("▶️", color=VkKeyboardColor.SECONDARY, payload={"command": "club_members_page", "page": current_page + 1})

    if users_on_page or total_pages > 1:
        keyboard.add_line()
    keyboard.add_button("🔙Назад", color=VkKeyboardColor.SECONDARY, payload={"command": "back"})
    return keyboard.get_keyboard()


def vk_game_type_keyboard():
    keyboard = VkKeyboard(one_time=True)
    for game_type in GAME_TYPES:
        keyboard.add_button(game_type, color=VkKeyboardColor.SECONDARY, payload={"game_type": game_type})
        keyboard.add_line()
    keyboard.add_button("✍️Ввести вручную", color=VkKeyboardColor.SECONDARY, payload={"command": "game_type_custom"})
    keyboard.add_line()
    keyboard.add_button("🔙 Назад", color=VkKeyboardColor.SECONDARY, payload={"command": "back"})
    return keyboard.get_keyboard()


def vk_audience_keyboard(include_thinking: bool = False):
    keyboard = VkKeyboard(one_time=True)
    keyboard.add_button("👥Всем пользователям", color=VkKeyboardColor.SECONDARY, payload={"audience": "all"})
    keyboard.add_line()
    keyboard.add_button("✅Только записавшимся", color=VkKeyboardColor.SECONDARY, payload={"audience": "registered"})
    keyboard.add_line()
    keyboard.add_button("❌Только не записавшимся", color=VkKeyboardColor.SECONDARY, payload={"audience": "not_registered"})
    if include_thinking:
        keyboard.add_line()
        keyboard.add_button("🤔Думающим игрокам", color=VkKeyboardColor.SECONDARY, payload={"audience": "thinking"})
    keyboard.add_line()
    keyboard.add_button("👤Выбор пользователей", color=VkKeyboardColor.SECONDARY, payload={"audience": "custom"})
    keyboard.add_line()
    keyboard.add_button("🔙Назад", color=VkKeyboardColor.SECONDARY, payload={"command": "back"})
    return keyboard.get_keyboard()


def vk_back_keyboard():
    keyboard = VkKeyboard(one_time=True)
    keyboard.add_button("🔙Назад", color=VkKeyboardColor.SECONDARY, payload={"command": "back"})
    return keyboard.get_keyboard()


def vk_remove_keyboard():
    return json.dumps({"buttons": [], "one_time": False})


def vk_yes_no_keyboard():
    keyboard = VkKeyboard(one_time=True)
    keyboard.add_button("Да", color=VkKeyboardColor.SECONDARY, payload={"answer": "yes"})
    keyboard.add_button("Нет", color=VkKeyboardColor.SECONDARY, payload={"answer": "no"})
    return keyboard.get_keyboard()


def confirm_profile_update_keyboard():
    builder = ReplyKeyboardBuilder()
    builder.button(text="✏️Обновить профиль")
    builder.button(text="✅Оставить как есть")
    builder.adjust(2)
    return builder.as_markup(resize_keyboard=True)


def intro_yes_no_keyboard():
    builder = ReplyKeyboardBuilder()
    builder.button(text="✅Да")
    builder.button(text="❌Нет")
    builder.adjust(2)
    return builder.as_markup(resize_keyboard=True)


def vk_start_keyboard():
    keyboard = VkKeyboard(one_time=True)
    keyboard.add_button("Начать", color=VkKeyboardColor.SECONDARY, payload={"command": "start"})
    return keyboard.get_keyboard()


def vk_confirm_profile_update_keyboard():
    keyboard = VkKeyboard(one_time=True)
    keyboard.add_button("✏️Обновить профиль", color=VkKeyboardColor.SECONDARY, payload={"command": "edit_profile"})
    keyboard.add_line()
    keyboard.add_button("✅Оставить как есть", color=VkKeyboardColor.SECONDARY, payload={"command": "keep_profile"})
    return keyboard.get_keyboard()


def fetch_vk_user_profile(vk_user_id: int, include_birthday: bool = False):
    if not vk_api_client:
        return {}
    try:
        fields = "screen_name,bdate" if include_birthday else "screen_name"
        users = vk_api_client.users.get(user_ids=vk_user_id, fields=fields)
        if users:
            return users[0]
    except Exception as e:
        logging.warning("Не удалось получить данные профиля VK для %s: %s", vk_user_id, e)
    return {}


def save_platform_profile(
    platform: str,
    platform_user_id: int,
    first_name: str,
    last_name: str,
    mafia_nick: str,
    age: int = None,
    telegram_username: str = None,
):
    internal_user_id = make_internal_user_id(platform, platform_user_id)
    existing = execute_query(
        "SELECT age, vk_username FROM users WHERE user_id = %s",
        (internal_user_id,),
        fetchone=True
    )
    saved_age = existing[0] if existing and existing[0] is not None else 18
    vk_username = existing[1] if existing and len(existing) > 1 else None
    resolved_age = saved_age if age is None else age
    return upsert_user(
        platform=platform,
        platform_user_id=platform_user_id,
        first_name=first_name,
        last_name=last_name,
        mafia_nick=mafia_nick,
        age=resolved_age,
        telegram_username=telegram_username,
        vk_username=vk_username,
    )


def send_vk_games_list(
    vk_user_id: int,
    games,
    action: str,
    title: str,
    back_label: str = "🔙Назад",
    use_game_buttons: bool = False
):
    if not games:
        send_vk_message(vk_user_id, "Список игр сейчас пуст.", vk_main_menu_keyboard(make_internal_user_id(PLATFORM_VK, vk_user_id)))
        return

    if use_game_buttons:
        send_vk_message(vk_user_id, title, vk_games_keyboard(games, back_label=back_label))
    else:
        lines = [title]
        for index, (_, game_name, game_date) in enumerate(games, start=1):
            lines.append(f"{index}. {display_game_date(game_date)} {game_name}")
        lines.append("")
        lines.append("Выбери игру кнопкой ниже или отправь её номер сообщением.")
        send_vk_message(vk_user_id, "\n".join(lines), vk_number_choice_keyboard(len(games), back_label=back_label))
    set_vk_state(make_internal_user_id(PLATFORM_VK, vk_user_id), action, games=[game[:3] for game in games])


def get_vk_selected_game(state, selected_text: str, payload: dict = None):
    payload = payload or {}
    games = state.get("games", [])

    game_id = payload.get("game_id")
    if isinstance(game_id, int):
        for game in games:
            if int(game[0]) == game_id:
                return game
        return None

    if isinstance(payload.get("select_index"), int):
        index = payload["select_index"]
    elif selected_text.isdigit():
        index = int(selected_text) - 1
    else:
        normalized = selected_text.strip().lower()
        for game in games:
            game_label = f"{game[2]} {game[1]}".strip().lower()
            if normalized == game_label:
                return game
        return None

    if index < 0 or index >= len(games):
        return None
    return games[index]


def send_vk_user_selection_list(vk_user_id: int, users, title: str):
    if not users:
        send_vk_message(vk_user_id, "Пользователи не найдены.", vk_admin_menu_keyboard())
        return

    lines = [title]
    for index, (_, first_name, last_name, nick) in enumerate(users, start=1):
        lines.append(f"{index}. {first_name} {last_name} ({nick})")
    lines.append("")
    lines.append("Отправь номера пользователей через запятую, например: 1,3,5")
    send_vk_message(vk_user_id, "\n".join(lines), vk_back_keyboard())




async def handle_thinking_reminder_decline(user_id: int, game_id: int):
    game = execute_query(
        "SELECT game_name, game_date FROM games WHERE game_id = %s",
        (game_id,),
        fetchone=True
    )
    if not game:
        return "Игра не найдена."

    execute_query("DELETE FROM thinking_players WHERE user_id = %s AND game_id = %s", (user_id, game_id))

    user_row = execute_query(
        "SELECT first_name, last_name, mafia_nick FROM users WHERE user_id=%s",
        (user_id,),
        fetchone=True
    )
    if user_row:
        await notify_admin(f"❌Отказ на игру: {user_row[0]} {user_row[1]} ({user_row[2]}) на {game[1]} {game[0]}")

    return "Отметку «думаю» сняли. Спасибо за ответ!"

async def handle_vk_registration(internal_user_id: int, game_id: int):
    game = fetch_available_game(game_id)
    if not game:
        return "Игра удалена, завершена или недоступна для записи."

    game_name, game_date = game
    user_age_row = execute_query("SELECT age FROM users WHERE user_id = %s", (internal_user_id,), fetchone=True)
    user_age = user_age_row[0] if user_age_row else None
    age_rejection = get_registration_age_rejection(game_name, user_age)
    if age_rejection:
        return age_rejection

    if await is_game_full(game_id, game_name, internal_user_id):
        return (
            "К сожалению, на данную игру записалось максимальное количество участников😢\n"
            "Попробуй выбрать другую игру."
        )

    execute_query("DELETE FROM thinking_players WHERE user_id = %s AND game_id = %s", (internal_user_id, game_id))
    execute_query(
        """
        INSERT INTO registrations (user_id, game_id, status, is_late)
        VALUES (%s, %s, 'registered', FALSE)
        ON CONFLICT (user_id, game_id)
        DO UPDATE SET status = 'registered', is_late = FALSE,
                registered_at = CASE
                    WHEN registrations.status = 'registered' THEN registrations.registered_at
                    ELSE clock_timestamp()
                END
        """,
        (internal_user_id, game_id)
    )

    await unmark_late(internal_user_id, game_id)
    user_row = execute_query("SELECT first_name, last_name, mafia_nick FROM users WHERE user_id=%s", (internal_user_id,), fetchone=True)
    if user_row:
        await notify_admin(f"Новая запись: {user_row[0]} {user_row[1]} ({user_row[2]}) на {display_game_date(game_date)} {game_name}")

    return build_registration_success_text(game_date, game_name)


async def handle_vk_mark_late(internal_user_id: int, game_id: int):
    reg = execute_query(
        "SELECT 1 FROM registrations WHERE user_id=%s AND game_id=%s AND status='registered'",
        (internal_user_id, game_id),
        fetchone=True
    )
    if not reg:
        return "Сначала нужно записаться на игру."

    game = execute_query("SELECT game_name, game_date FROM games WHERE game_id = %s", (game_id,), fetchone=True)
    if not game:
        return "Игра не найдена."

    await mark_late(internal_user_id, game_id)
    user_row = execute_query("SELECT first_name, last_name, mafia_nick FROM users WHERE user_id=%s", (internal_user_id,), fetchone=True)
    if user_row:
        await notify_admin(f"⏰Опоздает: {user_row[0]} {user_row[1]} ({user_row[2]}) на {game[1]} {game[0]}")
    return "Отметили, что ты опоздаешь⏰"


async def handle_vk_cancel_registration(internal_user_id: int, game_id: int):
    game = execute_query("SELECT game_name, game_date FROM games WHERE game_id = %s AND is_deleted = FALSE", (game_id,), fetchone=True)
    if not game:
        return "Игра не найдена."

    execute_query("DELETE FROM thinking_players WHERE user_id = %s AND game_id = %s", (internal_user_id, game_id))
    await unmark_late(internal_user_id, game_id)
    execute_query("DELETE FROM registrations WHERE user_id=%s AND game_id=%s", (internal_user_id, game_id))

    user_row = execute_query("SELECT first_name, last_name, mafia_nick FROM users WHERE user_id=%s", (internal_user_id,), fetchone=True)
    if user_row:
        await notify_admin(f"❌Отмена записи: {user_row[0]} {user_row[1]} ({user_row[2]}) на {game[1]} {game[0]}")
    return "Запись отменена. Будем ждать тебя на следующих играх."


def handle_vk_profile_step(internal_user_id: int, vk_user_id: int, text: str, command: str = None):
    state = get_vk_state(internal_user_id)
    current = state.get("state")
    normalized_text = text.strip().lower()

    if current == "awaiting_intro_confirm":
        if normalized_text in {"да", "✅да"}:
            set_vk_state(internal_user_id, "awaiting_nick")
            send_vk_message(
                vk_user_id,
                "Какой твой игровой ник в мафии?\n\n"
                "P.S. В мафии используют ники для того, чтобы разделять игру и реальную жизнь.",
                vk_remove_keyboard(),
            )
            return True
        if normalized_text in {"нет", "❌нет"}:
            clear_vk_state(internal_user_id)
            release_intro_prompt(PLATFORM_VK, vk_user_id)
            send_vk_message(vk_user_id, "Хорошо, напиши «Начать», когда будешь готов.", vk_start_keyboard())
            return True
        send_vk_message(vk_user_id, "Пожалуйста, выбери «Да» или «Нет» кнопкой ниже.", vk_yes_no_keyboard())
        return True

    if current == "vk_confirm_profile_update":
        if normalized_text in {"✏️обновить профиль", "обновить профиль", "обновить"}:
            set_vk_state(internal_user_id, "vk_edit_profile_nick")
            send_vk_message(vk_user_id, "Давай обновим профиль. Какой у тебя сейчас игровой ник в мафии?", vk_back_keyboard())
            return True
        if normalized_text in {"✅оставить как есть", "оставить как есть", "оставить"}:
            clear_vk_state(internal_user_id)
            send_vk_message(vk_user_id, "Отлично! Переходим в главное меню.", vk_main_menu_keyboard(internal_user_id))
            return True
        send_vk_message(vk_user_id, "Выбери один из вариантов кнопкой ниже.", vk_confirm_profile_update_keyboard())
        return True

    if current in {"vk_edit_profile_nick", "vk_edit_profile_age"} and (
        normalized_text in {"назад", "🔙назад", "🔙 назад"} or command == "back"
    ):
        clear_vk_state(internal_user_id)
        send_vk_message(vk_user_id, "Хорошо, возвращаю в главное меню.", vk_main_menu_keyboard(internal_user_id))
        return True

    if current == "vk_edit_profile_nick":
        set_vk_state(internal_user_id, "vk_edit_profile_age", mafia_nick=text.strip())
        send_vk_message(vk_user_id, "Отлично! Теперь укажи свой возраст цифрами.", vk_back_keyboard())
        return True

    if current == "vk_edit_profile_age":
        try:
            age = int(text.strip())
        except ValueError:
            send_vk_message(vk_user_id, "Пожалуйста, введи возраст цифрами.", vk_back_keyboard())
            return True

        vk_profile = fetch_vk_user_profile(vk_user_id)
        first_name = vk_profile.get("first_name") or "Имя"
        last_name = vk_profile.get("last_name") or "Фамилия"
        vk_username = vk_profile.get("screen_name")

        upsert_user(
            platform=PLATFORM_VK,
            platform_user_id=vk_user_id,
            first_name=first_name,
            last_name=last_name,
            mafia_nick=state.get("mafia_nick"),
            age=age,
            vk_username=vk_username,
        )

        messages = []
        if age < 18:
            messages.append(get_age_restriction_notice())
        messages.append("Профиль обновлен.")
        clear_vk_state(internal_user_id)
        send_vk_message(vk_user_id, "\n\n".join(messages), vk_main_menu_keyboard(internal_user_id))
        return True

    if current == "awaiting_nick":
        set_vk_state(internal_user_id, "awaiting_age", mafia_nick=text.strip())
        send_vk_message(vk_user_id, "Отлично! Теперь укажи свой возраст цифрами.")
        return True

    if current == "awaiting_age":
        try:
            age = int(text.strip())
        except ValueError:
            send_vk_message(vk_user_id, "Пожалуйста, введи возраст цифрами.")
            return True

        set_vk_state(internal_user_id, "awaiting_birth_consent", mafia_nick=state.get("mafia_nick"), age=age)
        send_vk_message(
            vk_user_id,
            "Разреши нам запомнить твою дату рождения, если хочешь, чтобы клуб тебя с ним поздравил!🎉",
            vk_yes_no_keyboard(),
        )
        return True

    if current == "awaiting_birth_consent":
        if normalized_text not in {"да", "✅да", "нет", "❌нет"}:
            send_vk_message(vk_user_id, "Пожалуйста, выбери «Да» или «Нет».", vk_yes_no_keyboard())
            return True
        permitted = normalized_text in {"да", "✅да"}
        vk_profile = fetch_vk_user_profile(vk_user_id, include_birthday=permitted)
        first_name = vk_profile.get("first_name") or "Имя"
        last_name = vk_profile.get("last_name") or "Фамилия"
        vk_username = vk_profile.get("screen_name")
        raw_birth_date = vk_profile.get("bdate") if permitted else None
        birth_date = parse_vk_birth_date(raw_birth_date)
        birth_year_known = birthday_year_is_known(raw_birth_date) if permitted else None
        if permitted and not birth_date:
            logging.warning(
                "VK API did not return a usable bdate for user %s (field_present=%s)",
                vk_user_id,
                bool(raw_birth_date),
            )
            set_vk_state(
                internal_user_id,
                "awaiting_birth_date_manual",
                mafia_nick=state.get("mafia_nick"),
                age=state.get("age"),
                first_name=first_name,
                last_name=last_name,
                vk_username=vk_username,
                birth_year_known=birth_year_known,
            )
            send_vk_message(
                vk_user_id,
                "VK не передал дату рождения боту. Введи её вручную как ДД.ММ.ГГГГ, ГГГГ.ММ.ДД или ДД.ММ, если хочешь сохранить её.",
                vk_back_keyboard(),
            )
            return True

        upsert_user(
            platform=PLATFORM_VK,
            platform_user_id=vk_user_id,
            first_name=first_name,
            last_name=last_name,
            mafia_nick=state.get("mafia_nick"),
            age=state.get("age"),
            vk_username=vk_username,
            birth_date=birth_date,
            birth_year_known=birth_year_known,
        )
        clear_vk_state(internal_user_id)
        message_parts = []
        if state.get("age") < 18:
            message_parts.append(get_age_restriction_notice())
        message_parts.append("Спасибо за знакомство! Теперь ты можешь записываться на игры и смотреть общие списки участников.")
        send_vk_message(
            vk_user_id,
            "\n\n".join(message_parts),
            vk_main_menu_keyboard(internal_user_id),
        )
        return True

    if current == "awaiting_birth_date_manual":
        manual_birth_date = parse_vk_birth_date(text.strip())
        if not manual_birth_date:
            send_vk_message(vk_user_id, "Введи дату как ДД.ММ.ГГГГ, ГГГГ.ММ.ДД или ДД.ММ.", vk_back_keyboard())
            return True
        upsert_user(
            platform=PLATFORM_VK,
            platform_user_id=vk_user_id,
            first_name=state.get("first_name"),
            last_name=state.get("last_name"),
            mafia_nick=state.get("mafia_nick"),
            age=state.get("age"),
            vk_username=state.get("vk_username"),
            birth_date=manual_birth_date,
            birth_year_known=birthday_year_is_known(text.strip()),
        )
        clear_vk_state(internal_user_id)
        message_parts = []
        if state.get("age") < 18:
            message_parts.append(get_age_restriction_notice())
        message_parts.append("Спасибо за знакомство! Теперь ты можешь записываться на игры и смотреть общие списки участников.")
        send_vk_message(vk_user_id, "\n\n".join(message_parts), vk_main_menu_keyboard(internal_user_id))
        return True

    return False


async def handle_vk_admin_flow(internal_user_id: int, vk_user_id: int, text: str, payload: dict = None):
    state = get_vk_state(internal_user_id)
    current = state.get("state")
    normalized_text = text.strip()
    payload = payload or {}
    command = payload.get("command")
    audience = payload.get("audience")
    is_admin = vk_user_id == VK_ADMIN_ID
    admin_commands = {
        "admin_cleanup_players",
        "admin_restore_player",
        "admin_panel",
        "admin_add_game",
        "admin_delete_game",
        "admin_restore_game",
        "admin_cancel_game",
        "admin_view_participants",
        "admin_club_members",
        "admin_reminder",
        "admin_broadcast",
        "main_menu",
    }
    admin_labels = {
        "🧹Удалить неактивных",
        "♻️Восстановить игрока",
        "⚙️Админ-панель",
        "➕Добавить игру",
        "❌Удалить игру",
        "♻️Восстановить игру",
        "🚫Отмена игры",
        "👥Список участников админ",
        "👥Члены клуба",
        "🔔Напомнить об игре",
        "📢Рассылка",
        "🏠Главное меню",
    }
    has_admin_context = str(current).startswith("admin_")

    if not is_admin and not has_admin_context and command not in admin_commands and normalized_text not in admin_labels:
        return False

    if not is_admin:
        clear_vk_state(internal_user_id)
        send_vk_message(vk_user_id, "У тебя нет доступа к админ-меню.", vk_main_menu_keyboard(internal_user_id))
        return True


    if command == "admin_cleanup_players" or normalized_text == "🧹Удалить неактивных":
        deleted = await asyncio.to_thread(database.delete_inactive_players)
        if deleted:
            names = "\\n".join(f"• {p[2] or ''} {p[3] or ''} ({p[4] or 'ник не указан'}) · ID {p[1]}" for p in deleted)
            await notify_admin(f"🧹 Удалены неактивные игроки:\\n{names}")
            reply = f"Удалены игроки:\\n{names}"
        else:
            reply = "Неактивных игроков для удаления нет."
        clear_vk_state(internal_user_id)
        send_vk_message(vk_user_id, reply, vk_admin_menu_keyboard())
        return True

    if command == "admin_restore_player" or normalized_text == "♻️Восстановить игрока":
        players = await asyncio.to_thread(database.get_archived_players)
        if not players:
            send_vk_message(vk_user_id, "Архив удалённых игроков пуст.", vk_admin_menu_keyboard())
            return True
        lines = ["Выберите игрока для восстановления:"]
        lines.extend(f"{index}. {first or ''} {last or ''} ({nick or 'без ника'}) · ID {user_id}" for index, (_, user_id, first, last, nick) in enumerate(players, 1))
        set_vk_state(internal_user_id, "admin_restore_player_choice", archived_players=players)
        send_vk_message(vk_user_id, "\\n".join(lines), vk_number_choice_keyboard(len(players)))
        return True

    if current == "admin_restore_player_choice":
        players = state.get("archived_players", [])
        try:
            index = int(payload["select_index"]) if "select_index" in payload else int(normalized_text) - 1
        except (TypeError, ValueError):
            index = -1
        if index < 0 or index >= len(players):
            send_vk_message(vk_user_id, "Выберите игрока кнопкой с его номером.", vk_number_choice_keyboard(len(players)))
            return True
        restored = await asyncio.to_thread(database.restore_archived_player, players[index][0])
        clear_vk_state(internal_user_id)
        if restored:
            send_vk_message(vk_user_id, f"Игрок восстановлен: {restored[1] or ''} {restored[2] or ''} ({restored[3] or 'без ника'}).", vk_admin_menu_keyboard())
        else:
            send_vk_message(vk_user_id, "Игрок уже восстановлен.", vk_admin_menu_keyboard())
        return True

    if command == "admin_add_game":
        set_vk_state(internal_user_id, "admin_add_date")
        send_vk_message(
            vk_user_id,
            "Введи дату игры цифрами в формате ДД.ММ или ДД.ММ.ГГГГ.\nНапример: 27.03 или 27.03.2026",
            vk_back_keyboard()
        )
        return True

    if normalized_text == "🏠Главное меню" or command == "main_menu":
        clear_vk_state(internal_user_id)
        send_vk_message(vk_user_id, "Возвращаюсь в главное меню.", vk_main_menu_keyboard(internal_user_id))
        return True

    if normalized_text == "🔙Назад" or command == "back":
        if current == "admin_add_type":
            set_vk_state(internal_user_id, "admin_add_date")
            send_vk_message(
                vk_user_id,
                "Введи дату игры цифрами в формате ДД.ММ или ДД.ММ.ГГГГ.",
                vk_back_keyboard()
            )
        elif current in {"admin_add_custom_name", "admin_add_custom_gathering", "admin_add_custom_start"}:
            set_vk_state(internal_user_id, "admin_add_type", game_date=state.get("game_date"))
            send_vk_message(vk_user_id, "Выбери тип игры или введи его название вручную.", vk_game_type_keyboard())
        elif current == "admin_reminder_audience":
            games = fetch_admin_games()
            set_vk_state(internal_user_id, "admin_reminder_game", reminder_games=games, reminder_game_ids=[])
            send_vk_message(vk_user_id, "Выбери одну или несколько игр:", vk_reminder_games_keyboard(games, []))
        elif current == "admin_reminder_custom_users":
            set_vk_state(internal_user_id, "admin_reminder_audience", reminder_game_ids=state.get("reminder_game_ids", []))
            send_vk_message(vk_user_id, "Кому отправить напоминание?", vk_audience_keyboard(include_thinking=True))
        elif current == "admin_club_members":
            clear_vk_state(internal_user_id)
            send_vk_message(vk_user_id, "Возвращаюсь в админ-меню.", vk_admin_menu_keyboard())
        elif current in {"admin_broadcast_game", "admin_broadcast_custom_users", "admin_broadcast_message"}:
            set_vk_state(internal_user_id, "admin_broadcast_audience")
            send_vk_message(vk_user_id, "Кому отправить сообщение?", vk_audience_keyboard())
        else:
            clear_vk_state(internal_user_id)
            send_vk_message(vk_user_id, "Возвращаюсь в админ-меню.", vk_admin_menu_keyboard())
        return True

    if current == "admin_add_date":
        parsed = parse_date(normalized_text)

        if not parsed:
            send_vk_message(
                vk_user_id,
                "Не удалось распознать дату. Введи дату цифрами в формате ДД.ММ или ДД.ММ.ГГГГ.",
                vk_back_keyboard()
            )
            return True
        formatted_date = stored_game_date(parsed)
        set_vk_state(
            internal_user_id,
            "admin_add_type",
            game_date=formatted_date
        )
        send_vk_message(
            vk_user_id,
            "Выбери тип игры кнопкой ниже.",
            vk_game_type_keyboard()
        )
        return True

    if current == "admin_add_type":
        if command == "game_type_custom":
            set_vk_state(internal_user_id, "admin_add_custom_name")
            send_vk_message(vk_user_id, "Введи название игры.", vk_back_keyboard())
            return True
        game_types = {str(index): game_type for index, game_type in enumerate(GAME_TYPES, start=1)}
        game_types.update({game_type.lower(): game_type for game_type in GAME_TYPES})
        selected_type = payload.get("game_type") or game_types.get(text.strip().lower())
        if selected_type not in GAME_TYPES:
            send_vk_message(vk_user_id, "Пожалуйста, выбери тип игры кнопкой ниже.", vk_game_type_keyboard())
            return True
        game_date = state.get("game_date")
        execute_query("INSERT INTO games (game_date, game_name) VALUES (%s, %s)", (game_date, selected_type))
        clear_vk_state(internal_user_id)
        send_vk_message(vk_user_id, f"Игра '{display_game_date(game_date)} {selected_type}' успешно добавлена.", vk_admin_menu_keyboard())
        return True

    if current == "admin_add_custom_name":
        name = normalized_text
        if not name:
            send_vk_message(vk_user_id, "Введи непустое название игры.", vk_back_keyboard())
            return True
        set_vk_state(internal_user_id, "admin_add_custom_gathering", game_name=name, game_date=state.get("game_date"))
        send_vk_message(vk_user_id, "Введи время сбора игроков в формате ЧЧ:ММ.", vk_back_keyboard())
        return True

    if current == "admin_add_custom_gathering":
        gathering = normalize_game_time(normalized_text)
        if not gathering:
            send_vk_message(vk_user_id, "Введи время в формате ЧЧ:ММ.", vk_back_keyboard())
            return True
        set_vk_state(internal_user_id, "admin_add_custom_start", game_name=state.get("game_name"), game_date=state.get("game_date"), gathering_time=gathering)
        send_vk_message(vk_user_id, "Введи время начала игры в формате ЧЧ:ММ.", vk_back_keyboard())
        return True

    if current == "admin_add_custom_start":
        start = normalize_game_time(normalized_text)
        if not start:
            send_vk_message(vk_user_id, "Введи время в формате ЧЧ:ММ.", vk_back_keyboard())
            return True
        execute_query(
            "INSERT INTO games (game_date, game_name, gathering_time, start_time) VALUES (%s, %s, %s, %s)",
            (state.get("game_date"), state.get("game_name"), state.get("gathering_time"), start),
        )
        clear_vk_state(internal_user_id)
        send_vk_message(
            vk_user_id,
            f"Игра '{display_game_date(state.get('game_date'))} {state.get('game_name')}' успешно добавлена.",
            vk_admin_menu_keyboard(),
        )
        return True


    if current == "admin_club_members":
        users = state.get("club_members", [])
        current_page = state.get("club_members_page", 0)

        if command == "club_members_page":
            requested_page = payload.get("page")
            if not isinstance(requested_page, int):
                send_vk_message(vk_user_id, "Не удалось переключить страницу. Попробуй ещё раз.")
                return True
            set_vk_state(internal_user_id, "admin_club_members", club_members=users, club_members_page=requested_page)
            send_vk_message(vk_user_id, club_members_page_title(users, requested_page), vk_club_members_keyboard(users, page=requested_page))
            return True

        selected_user_id = payload.get("user_id")
        if command == "club_member_select" and isinstance(selected_user_id, int):
            user = next((item for item in users if int(item[0]) == selected_user_id), None)
            if not user:
                user = execute_query(
                    """
                    SELECT user_id, platform, platform_user_id, first_name, last_name, mafia_nick,
                           age, telegram_username, vk_username, birth_date, birth_year_known
                    FROM users
                    WHERE user_id = %s
                    """,
                    (selected_user_id,),
                    fetchone=True,
                )
            if not user:
                send_vk_message(vk_user_id, "Пользователь не найден.", vk_club_members_keyboard(users, page=current_page))
                return True
            clear_vk_state(internal_user_id)
            send_vk_message(vk_user_id, format_club_member_info(user), vk_admin_menu_keyboard())
            return True

        send_vk_message(vk_user_id, "Выберите участника клуба кнопкой ниже.", vk_club_members_keyboard(users, page=current_page))
        return True

    if current == "admin_reminder_game":
        games = state.get("reminder_games", [])
        selected = set(state.get("reminder_game_ids", []))
        if command == "rem_game_toggle":
            game_id = payload.get("game_id")
            if not isinstance(game_id, int):
                send_vk_message(vk_user_id, "Не удалось определить игру.")
                return True
            if game_id in selected:
                selected.remove(game_id)
            else:
                selected.add(game_id)
            set_vk_state(internal_user_id, "admin_reminder_game", reminder_games=games, reminder_game_ids=list(selected))
            send_vk_message(vk_user_id, "Выбери одну или несколько игр:", vk_reminder_games_keyboard(games, selected))
            return True
        if command != "rem_games_done":
            send_vk_message(vk_user_id, "Выбери игры кнопками ниже.", vk_reminder_games_keyboard(games, selected))
            return True
        if not selected:
            send_vk_message(vk_user_id, "Выбери хотя бы одну игру.", vk_reminder_games_keyboard(games, selected))
            return True
        set_vk_state(
            internal_user_id,
            "admin_reminder_audience",
            reminder_game_ids=list(selected),
        )
        send_vk_message(vk_user_id, "Кому отправить напоминание?", vk_audience_keyboard(include_thinking=True))
        return True

    if current == "admin_reminder_audience":
        game_ids = state.get("reminder_game_ids", [])
        if normalized_text == "👥 Всем пользователям" or audience == "all":
            rows = execute_query("SELECT user_id FROM users", fetch=True)
            target_users = [r[0] for r in rows]
        elif normalized_text == "✅Только записавшимся" or audience == "registered":
            rows = execute_query(
                """
                SELECT user_id FROM registrations
                WHERE game_id = ANY(%s) AND status = 'registered'
                UNION
                SELECT user_id FROM thinking_players WHERE game_id = ANY(%s)
                """,
                (game_ids, game_ids),
                fetch=True,
            )
            target_users = [r[0] for r in rows]
        elif normalized_text == "❌Только не записавшимся" or audience == "not_registered":
            rows = execute_query(
                """
                SELECT user_id FROM users
                WHERE user_id NOT IN (
                    SELECT user_id FROM registrations
                    WHERE game_id = ANY(%s) AND status IN ('registered', 'declined')
                    UNION
                    SELECT user_id FROM thinking_players WHERE game_id = ANY(%s)
                )
                """,
                (game_ids, game_ids),
                fetch=True,
            )
            target_users = [r[0] for r in rows]
        elif normalized_text == "🤔Думающим игрокам" or audience == "thinking":
            rows = execute_query("SELECT DISTINCT user_id FROM thinking_players WHERE game_id = ANY(%s)", (game_ids,), fetch=True)
            target_users = [r[0] for r in rows]
            if not target_users:
                clear_vk_state(internal_user_id)
                send_vk_message(vk_user_id, "Нет думающих игроков для этой игры.", vk_admin_menu_keyboard())
                return True
            count = await send_game_reminders(target_users, game_ids)
            clear_vk_state(internal_user_id)
            send_vk_message(vk_user_id, f"Напоминания отправлены {count} думающим игрокам.", vk_admin_menu_keyboard())
            return True
        elif normalized_text in {"👤Выбрать пользователей", "👤Выбор пользователей"} or audience == "custom":
            users = execute_query("SELECT user_id, first_name, last_name, mafia_nick FROM users", fetch=True)
            set_vk_state(
                internal_user_id,
                "admin_reminder_custom_users",
                reminder_game_ids=game_ids,
                selectable_users=users,
                selected_user_ids=[],
                selected_user_page=0
            )
            send_vk_message(
                vk_user_id,
                "Выбери пользователей для напоминания:",
                vk_reminder_user_selection_keyboard(users, [], page=0)
            )
            return True
        else:
            send_vk_message(vk_user_id, "Выбери аудиторию кнопкой ниже.", vk_audience_keyboard(include_thinking=(current == "admin_reminder_audience")))
            return True

        count = await send_game_reminders(target_users, game_ids)
        clear_vk_state(internal_user_id)
        send_vk_message(vk_user_id, f"Напоминания отправлены {count} пользователям.", vk_admin_menu_keyboard())
        return True

    if current == "admin_reminder_custom_users":
        users = state.get("selectable_users", [])
        selected = set(state.get("selected_user_ids", []))
        current_page = state.get("selected_user_page", 0)

        if command == "rem_sel_page":
            requested_page = payload.get("page")
            if not isinstance(requested_page, int):
                send_vk_message(vk_user_id, "Не удалось переключить страницу. Попробуй ещё раз.")
                return True
            set_vk_state(
                internal_user_id,
                "admin_reminder_custom_users",
                reminder_game_ids=state.get("reminder_game_ids", []),
                selectable_users=users,
                selected_user_ids=list(selected),
                selected_user_page=requested_page
            )
            send_vk_message(
                vk_user_id,
                "Выбери пользователей для напоминания:",
                vk_reminder_user_selection_keyboard(users, selected, page=requested_page)
            )
            return True

        if command == "rem_sel_toggle":
            user_id = payload.get("user_id")
            page = payload.get("page", current_page)
            if not isinstance(user_id, int):
                send_vk_message(vk_user_id, "Не удалось определить пользователя. Попробуй ещё раз.")
                return True
            if user_id in selected:
                selected.remove(user_id)
            else:
                selected.add(user_id)
            set_vk_state(
                internal_user_id,
                "admin_reminder_custom_users",
                reminder_game_ids=state.get("reminder_game_ids", []),
                selectable_users=users,
                selected_user_ids=list(selected),
                selected_user_page=page
            )
            send_vk_message(
                vk_user_id,
                "Выбери пользователей для напоминания:",
                vk_reminder_user_selection_keyboard(users, selected, page=page)
            )
            return True

        if command != "rem_sel_done":
            send_vk_message(
                vk_user_id,
                "Выбирай пользователей кнопками ниже.",
                vk_reminder_user_selection_keyboard(users, selected, page=current_page)
            )
            return True

        if not selected:
            send_vk_message(vk_user_id, "Никто не выбран. Выбери хотя бы одного пользователя.")
            return True

        count = await send_game_reminders(list(selected), state.get("reminder_game_ids", []))
        clear_vk_state(internal_user_id)
        send_vk_message(vk_user_id, f"Напоминания отправлены {count} выбранным пользователям.", vk_admin_menu_keyboard())
        return True

    if current == "admin_broadcast_audience":
        if normalized_text == "👥 Всем пользователям" or audience == "all":
            rows = execute_query("SELECT user_id FROM users", fetch=True)
            target_users = [r[0] for r in rows]
            set_vk_state(internal_user_id, "admin_broadcast_message", broadcast_target_users=target_users)
            send_vk_message(vk_user_id, "Введи сообщение для рассылки.", vk_back_keyboard())
            return True
        if normalized_text in {"✅Только записавшимся", "❌Только не записавшимся"} or audience in {"registered", "not_registered"}:
            filter_type = normalized_text
            if audience == "registered":
                filter_type = "✅Только записавшимся"
            elif audience == "not_registered":
                filter_type = "❌Только не записавшимся"
            set_vk_state(internal_user_id, "admin_broadcast_game", broadcast_filter_type=filter_type)
            games = fetch_admin_games()
            send_vk_games_list(vk_user_id, games, "admin_broadcast_game", "Для какой игры отфильтровать аудиторию?", use_game_buttons=True)
            return True
        if normalized_text in {"👤Выбрать пользователей", "👤Выбор пользователей"} or audience == "custom":
            users = execute_query("SELECT user_id, first_name, last_name, mafia_nick FROM users", fetch=True)
            set_vk_state(internal_user_id, "admin_broadcast_custom_users", selectable_users=users)
            send_vk_user_selection_list(vk_user_id, users, "Выбери пользователей для рассылки:")
            return True
        send_vk_message(vk_user_id, "Выбери аудиторию кнопкой ниже.", vk_audience_keyboard(include_thinking=(current == "admin_reminder_audience")))
        return True

    if current == "admin_broadcast_custom_users":
        users = state.get("selectable_users", [])
        try:
            indexes = [int(item.strip()) - 1 for item in normalized_text.split(",") if item.strip()]
        except ValueError:
            send_vk_message(vk_user_id, "Не удалось распознать номера. Отправь их через запятую, например: 1,3,5", vk_back_keyboard())
            return True
        if not indexes or any(index < 0 or index >= len(users) for index in indexes):
            send_vk_message(vk_user_id, "Проверь номера пользователей и попробуй еще раз.", vk_back_keyboard())
            return True
        target_users = [users[index][0] for index in indexes]
        set_vk_state(internal_user_id, "admin_broadcast_message", broadcast_target_users=target_users)
        send_vk_message(vk_user_id, "Введи сообщение для рассылки.", vk_back_keyboard())
        return True

    if current == "admin_broadcast_game":
        selected_game = get_vk_selected_game(state, normalized_text, payload)
        if not selected_game:
            send_vk_message(vk_user_id, "Пожалуйста, выбери игру кнопкой ниже.")
            return True
        game_id = selected_game[0]
        filter_type = state.get("broadcast_filter_type")
        if filter_type == "✅Только записавшимся":
            rows = execute_query("SELECT user_id FROM registrations WHERE game_id = %s AND status = 'registered'", (game_id,), fetch=True)
            target_users = [r[0] for r in rows]
        else:
            rows = execute_query(
                "SELECT user_id FROM users WHERE user_id NOT IN (SELECT user_id FROM registrations WHERE game_id = %s AND status = 'registered')",
                (game_id,),
                fetch=True
            )
            target_users = [r[0] for r in rows]
        set_vk_state(internal_user_id, "admin_broadcast_message", broadcast_target_users=target_users)
        send_vk_message(vk_user_id, "Введи сообщение для рассылки.", vk_back_keyboard())
        return True

    if current == "admin_broadcast_message":
        users = state.get("broadcast_target_users", [])
        count = 0
        for user_id in users:
            try:
                await send_text_to_user(user_id, normalized_text)
                count += 1
            except Exception as e:
                logging.error(f"Error sending VK broadcast to {user_id}: {e}")
        clear_vk_state(internal_user_id)
        send_vk_message(vk_user_id, f"Сообщение отправлено {count} пользователям.", vk_admin_menu_keyboard())
        return True

    if current in {"admin_delete_game", "admin_restore_game", "admin_cancel_game", "admin_view_participants", "admin_assign_host_game"}:
        selected_game = get_vk_selected_game(state, normalized_text, payload)
        if not selected_game:
            send_vk_message(vk_user_id, "Пожалуйста, выбери игру кнопкой ниже.")
            return True
        game_id, game_name, game_date = selected_game[:3]
        if current == "admin_delete_game":
            execute_query("UPDATE games SET is_deleted = TRUE WHERE game_id = %s", (game_id,))
            clear_vk_state(internal_user_id)
            send_vk_message(vk_user_id, f"Игра '{display_game_date(game_date)} {game_name}' удалена.", vk_admin_menu_keyboard())
            return True
        if current == "admin_restore_game":
            execute_query("UPDATE games SET is_deleted = FALSE WHERE game_id = %s", (game_id,))
            clear_vk_state(internal_user_id)
            send_vk_message(vk_user_id, f"Игра '{display_game_date(game_date)} {game_name}' восстановлена.", vk_admin_menu_keyboard())
            return True
        if current == "admin_cancel_game":
            participants = execute_query(
                "SELECT user_id FROM registrations WHERE game_id = %s AND status = 'registered'",
                (game_id,), fetch=True,
            )
            thinking_players = execute_query(
                "SELECT user_id FROM thinking_players WHERE game_id = %s",
                (game_id,), fetch=True,
            )
            recipients = game_cancellation_recipients(
                (user_id for (user_id,) in participants),
                (user_id for (user_id,) in thinking_players),
            )
            sent = 0
            for participant_id in recipients:
                try:
                    await send_text_to_user(participant_id, f"⚠️Внимание! Отмена игры на {display_game_date(game_date)} {game_name}!⚠️")
                    sent += 1
                except Exception as exc:
                    logging.error("Не удалось уведомить пользователя %s об отмене игры: %s", participant_id, exc)
            execute_query("DELETE FROM thinking_players WHERE game_id = %s", (game_id,))
            execute_query("DELETE FROM registrations WHERE game_id = %s", (game_id,))
            execute_query("DELETE FROM games WHERE game_id = %s", (game_id,))
            clear_vk_state(internal_user_id)
            send_vk_message(
                vk_user_id,
                f"Игра '{display_game_date(game_date)} {game_name}' отменена. Игроки ({sent} чел.) уведомлены.",
                vk_admin_menu_keyboard(),
            )
            return True
        if current == "admin_assign_host_game":
            players = execute_query(
                """
                SELECT u.user_id, u.mafia_nick FROM registrations r
                JOIN users u ON u.user_id = r.user_id
                WHERE r.game_id = %s AND r.status = 'registered'
                ORDER BY u.mafia_nick, u.user_id
                """,
                (game_id,),
                fetch=True,
            )
            if not players:
                send_vk_message(vk_user_id, "На эту игру никто не записан.", vk_admin_menu_keyboard())
                clear_vk_state(internal_user_id)
                return True
            set_vk_state(internal_user_id, "admin_assign_host_player", host_game_id=game_id, host_players=players)
            lines = ["Выберите ведущего из записавшихся игроков:"]
            lines.extend(f"{index}. {nick or f'ID {user_id}'}" for index, (user_id, nick) in enumerate(players, 1))
            send_vk_message(vk_user_id, "\n".join(lines), vk_number_choice_keyboard(len(players)))
            return True
        game_title = build_game_title(game_name, game_date)
        send_vk_message(
            vk_user_id,
            await format_admin_participants_with_format(game_id, game_title, ADMIN_PARTICIPANTS_FORMAT_NAME_NICK),
            vk_admin_menu_keyboard()
        )
        clear_vk_state(internal_user_id)
        return True

    if current == "admin_assign_host_player":
        players = state.get("host_players", [])
        selected_index = payload.get("select_index")
        if not isinstance(selected_index, int):
            try:
                selected_index = int(normalized_text) - 1
            except ValueError:
                selected_index = -1
        if selected_index < 0 or selected_index >= len(players):
            send_vk_message(vk_user_id, "Выберите игрока кнопкой ниже.", vk_number_choice_keyboard(len(players)))
            return True
        user_id, nick = players[selected_index]
        game_id = state.get("host_game_id")
        still_registered = execute_query(
            "SELECT 1 FROM registrations WHERE game_id = %s AND user_id = %s AND status = 'registered'",
            (game_id, user_id),
            fetchone=True,
        )
        if not still_registered:
            send_vk_message(vk_user_id, "Игрок больше не записан на эту игру.", vk_admin_menu_keyboard())
            clear_vk_state(internal_user_id)
            return True
        set_game_host(game_id, user_id)
        clear_vk_state(internal_user_id)
        send_vk_message(vk_user_id, f"Ведущим назначен {nick or f'ID {user_id}' }.", vk_admin_menu_keyboard())
        return True

    return False


async def handle_vk_message(vk_user_id: int, text: str, payload_raw=None):
    normalized_text = (text or "").strip()
    payload = parse_vk_payload(payload_raw)
    command = payload.get("command")
    internal_user_id = make_internal_user_id(PLATFORM_VK, vk_user_id)
    user_exists = execute_query("SELECT 1 FROM users WHERE user_id = %s", (internal_user_id,), fetchone=True)

    if command == "keep_profile":
        normalized_text = "✅Оставить как есть"
    elif command == "edit_profile":
        normalized_text = "✏️Обновить профиль"
    elif payload.get("answer") == "yes":
        normalized_text = "Да"
    elif payload.get("answer") == "no":
        normalized_text = "Нет"

    normalized_text_lower = normalized_text.lower()
    is_start_command = normalized_text_lower in {"start", "начать", "/start"} or command == "start"
    current_state = get_vk_state(internal_user_id).get("state")

    if current_state == "awaiting_intro_confirm":
        if normalized_text_lower in {"да", "✅да", "нет", "❌нет"}:
            if handle_vk_profile_step(internal_user_id, vk_user_id, normalized_text, command):
                return
        if is_start_command:
            return

    if is_start_command:
        if user_exists:
            set_vk_state(internal_user_id, "vk_confirm_profile_update")
            send_vk_message(
                vk_user_id,
                "С возвращением! Хочешь обновить профиль или оставить как есть?",
                vk_confirm_profile_update_keyboard()
            )
        else:
            if not claim_intro_prompt(PLATFORM_VK, vk_user_id):
                return
            set_vk_state(internal_user_id, "awaiting_intro_confirm")
            send_vk_message(
                vk_user_id,
                "Привет!👋\n"
                "Я бот, который поможет тебе записываться на мафию в клубе настольных игр Тайная комната.\n\n"
                "Здесь можно выбрать подходящую игру, записаться на неё, отменить запись, "
                "посмотреть расписание и списки участников.\n\n"
                "Если возникнут вопросы — пиши Нате https://vk.com/nata_bordo\n\n"
                "Готов познакомиться?",
                vk_yes_no_keyboard(),
            )
        return

    if not user_exists:
        if handle_vk_profile_step(internal_user_id, vk_user_id, normalized_text, command):
            return
        clear_vk_state(internal_user_id)
        send_vk_message(vk_user_id, "Нажми кнопку «Начать», чтобы запустить бота.", vk_start_keyboard())
        return

    if handle_vk_profile_step(internal_user_id, vk_user_id, normalized_text, command):
        return

    vk_ref = payload.get("ref") or payload.get("start")
    if isinstance(vk_ref, str) and vk_ref.startswith("game_"):
        try:
            game_id = int(vk_ref.removeprefix("game_"))
        except ValueError:
            game_id = None
        game = fetch_available_game(game_id) if game_id is not None else None
        if not game:
            send_vk_message(vk_user_id, "Игра не найдена или уже недоступна для записи.", vk_main_menu_keyboard(internal_user_id))
            return
        registration = execute_query(
            "SELECT status FROM registrations WHERE user_id=%s AND game_id=%s",
            (internal_user_id, game_id), fetchone=True,
        )
        is_registered = bool(registration and registration[0] == "registered")
        send_vk_message(
            vk_user_id,
            f"Записаться на игру {game[0]}?\n{reminder_game_text(game[0], game[1])}",
            vk_reminder_actions_keyboard(game_id, is_registered),
        )
        return

    state = get_vk_state(internal_user_id)
    current = state.get("state")
    if current in {"vk_register_select", "vk_cancel_select", "vk_participants_select"} and (normalized_text == "🔙 Назад" or command == "back"):
        prompt_vk_main_menu(vk_user_id)
        return

    if await handle_vk_admin_flow(internal_user_id, vk_user_id, normalized_text, payload):
        return

    state = get_vk_state(internal_user_id)
    current = state.get("state")
    if normalized_text == "🔙 Назад" or command == "back":
        prompt_vk_main_menu(vk_user_id)
        return

    if normalized_text == "🏠Главное меню" or command == "main_menu":
        prompt_vk_main_menu(vk_user_id)
        return

    if current == "vk_register_select":
        selected_game = get_vk_selected_game(state, normalized_text, payload)
        if not selected_game:
            send_vk_message(vk_user_id, "Пожалуйста, выбери игру кнопкой ниже.")
            return
        response = await handle_vk_registration(internal_user_id, selected_game[0])
        keyboard = vk_late_button_keyboard(selected_game[0]) if response.startswith("Ты успешно записался на игру") else vk_main_menu_keyboard(internal_user_id)
        send_vk_message(vk_user_id, response, keyboard)
        if response.startswith("Ты успешно записался на игру"):
            send_vk_message(
                vk_user_id,
                await format_user_participants_async(selected_game[0], build_game_title(selected_game[1], selected_game[2])),
            )
        clear_vk_state(internal_user_id)
        return

    if current == "vk_cancel_select":
        selected_game = get_vk_selected_game(state, normalized_text, payload)
        if not selected_game:
            send_vk_message(vk_user_id, "Пожалуйста, выбери игру кнопкой ниже.")
            return
        response = await handle_vk_cancel_registration(internal_user_id, selected_game[0])
        send_vk_message(vk_user_id, response, vk_main_menu_keyboard(internal_user_id))
        clear_vk_state(internal_user_id)
        return

    if current == "vk_participants_select":
        selected_game = get_vk_selected_game(state, normalized_text, payload)
        if not selected_game:
            send_vk_message(vk_user_id, "Пожалуйста, выбери игру кнопкой ниже.")
            return
        game_id, game_name, game_date = selected_game
        send_vk_message(
            vk_user_id,
            await format_user_participants_async(game_id, build_game_title(game_name, game_date)),
            vk_main_menu_keyboard(internal_user_id)
        )
        clear_vk_state(internal_user_id)
        return

    if normalized_text == "📝Записаться на игру" or command == "register":
        games = limit_registration_games(fetch_upcoming_games())
        registered_ids = {game[0] for game in games if execute_query("SELECT 1 FROM registrations WHERE user_id=%s AND game_id=%s AND status='registered'", (internal_user_id, game[0]), fetchone=True)}
        games = [(*game, game[0] in registered_ids) for game in games]
        send_vk_games_list(vk_user_id, games, "vk_register_select", "Выбери игру для записи:", use_game_buttons=True)
        return

    if normalized_text == "❌Отменить запись" or command == "cancel_registration":
        games = execute_query(
            """
            SELECT g.game_id, g.game_name, g.game_date
            FROM registrations r
            JOIN games g ON r.game_id = g.game_id
            WHERE r.user_id = %s AND g.is_deleted = FALSE AND r.status = 'registered'
            """,
            (internal_user_id,),
            fetch=True
        )
        games = sort_games_by_date(filter_upcoming_games(games))
        send_vk_games_list(vk_user_id, games, "vk_cancel_select", "Выбери игру, запись на которую хочешь отменить:", use_game_buttons=True)
        return

    if normalized_text == "✏️Обновить профиль" or command == "edit_profile":
        set_vk_state(internal_user_id, "vk_edit_profile_nick")
        send_vk_message(
            vk_user_id,
            "Давай обновим профиль. Какой у тебя сейчас игровой ник в мафии?",
            vk_back_keyboard()
        )
        return

    if normalized_text == "📅Расписание игр" or command == "schedule":
        games = fetch_upcoming_games()
        if not games:
            send_vk_message(vk_user_id, "Игр пока не запланировано.", vk_main_menu_keyboard(internal_user_id))
            return
        lines = ["Расписание ближайших игр:\n"]
        for _, game_name, game_date in games:
            lines.append(f"📆{display_game_date(game_date)} {game_name}")
            lines.append(get_game_rules(game_name, game_date).strip())
            lines.append(f"\n")
        send_vk_message(vk_user_id, "\n".join(line for line in lines if line), vk_main_menu_keyboard(internal_user_id))
        return

    if normalized_text == "👥Список участников" or command == "participants":
        send_vk_games_list(vk_user_id, limit_registration_games(fetch_upcoming_games()), "vk_participants_select", "Выбери игру, список участников которой хочешь посмотреть:", use_game_buttons=True)
        return

    if normalized_text == "⏰Опоздаю" or command == "mark_late":
        game_id = payload.get("game_id")
        if not isinstance(game_id, int):
            send_vk_message(vk_user_id, "Не удалось определить игру. Попробуй отметить опоздание заново.", vk_main_menu_keyboard(internal_user_id))
            return
        response = await handle_vk_mark_late(internal_user_id, game_id)
        send_vk_message(vk_user_id, response, vk_main_menu_keyboard(internal_user_id))
        return

    if command in {"thinking_reminder_yes", "thinking_reminder_no", "thinking_reminder_still"}:
        game_id = payload.get("game_id")
        if not isinstance(game_id, int):
            send_vk_message(vk_user_id, "Не удалось определить игру. Попробуй ещё раз.", vk_main_menu_keyboard(internal_user_id))
            return

        if command == "thinking_reminder_yes":
            response = await handle_vk_registration(internal_user_id, game_id)
            keyboard = vk_late_button_keyboard(game_id) if response.startswith("Ты успешно записался на игру") else vk_main_menu_keyboard(internal_user_id)
            send_vk_message(vk_user_id, response, keyboard)
            if response.startswith("Ты успешно записался на игру"):
                game = fetch_available_game(game_id)
                if game:
                    send_vk_message(vk_user_id, await format_user_participants_async(game_id, build_game_title(game[0], game[1])))
            return

        if command == "thinking_reminder_no":
            response = await handle_thinking_reminder_decline(internal_user_id, game_id)
            send_vk_message(vk_user_id, response, vk_main_menu_keyboard(internal_user_id))
            return

        game = fetch_available_game(game_id)
        response = "Хорошо, оставили отметку «думаю» без изменений."
        if game:
            response += "\n\n" + await format_user_participants_async(game_id, build_game_title(game[0], game[1]))
        send_vk_message(vk_user_id, response, vk_main_menu_keyboard(internal_user_id))
        return

    if command == "reminder_select":
        game_id = payload.get("game_id")
        game = fetch_available_game(game_id) if isinstance(game_id, int) else None
        if not game:
            send_vk_message(vk_user_id, "Игра не найдена или уже недоступна.", vk_main_menu_keyboard(internal_user_id))
            return
        registration = execute_query(
            "SELECT status FROM registrations WHERE user_id=%s AND game_id=%s",
            (internal_user_id, game_id), fetchone=True,
        )
        is_registered = bool(registration and registration[0] == "registered")
        send_vk_message(
            vk_user_id,
            reminder_game_text(game[0], game[1]),
            vk_reminder_actions_keyboard(game_id, is_registered),
        )
        return

    if command in {"reminder_register", "reminder_cancel", "reminder_late", "reminder_think", "reminder_decline"}:
        game_id = payload.get("game_id")
        if not isinstance(game_id, int):
            send_vk_message(vk_user_id, "Не удалось определить игру. Попробуй ещё раз.", vk_main_menu_keyboard(internal_user_id))
            return

        if command == "reminder_register":
            response = await handle_vk_registration(internal_user_id, game_id)
            keyboard = vk_late_button_keyboard(game_id) if response.startswith("Ты успешно записался на игру") else vk_main_menu_keyboard(internal_user_id)
            send_vk_message(vk_user_id, response, keyboard)
            if response.startswith("Ты успешно записался на игру"):
                game = fetch_available_game(game_id)
                if game:
                    send_vk_message(vk_user_id, await format_user_participants_async(game_id, build_game_title(game[0], game[1])))
            return

        if command == "reminder_cancel":
            response = await handle_vk_cancel_registration(internal_user_id, game_id)
            send_vk_message(vk_user_id, response, vk_main_menu_keyboard(internal_user_id))
            return

        if command == "reminder_late":
            response = await handle_vk_mark_late(internal_user_id, game_id)
            send_vk_message(vk_user_id, response, vk_main_menu_keyboard(internal_user_id))
            return

        if command == "reminder_think":
            game = fetch_available_game(game_id)
            if not game:
                send_vk_message(vk_user_id, "Игра удалена, завершена или недоступна для записи.", vk_main_menu_keyboard(internal_user_id))
                return
            newly_marked = await mark_thinking(internal_user_id, game_id)
            user_row = execute_query("SELECT first_name, last_name, mafia_nick FROM users WHERE user_id=%s", (internal_user_id,), fetchone=True)
            if newly_marked and game and user_row:
                await notify_admin(f"🤔Игрок думает: {user_row[0]} {user_row[1]} ({user_row[2]}) на {game[1]} {game[0]}")
            send_vk_message(
                vk_user_id,
                "Запомнили☺️. Будем ждать твое решение.\n\n"
                + await format_user_participants_async(game_id, build_game_title(game[0], game[1])),
                vk_main_menu_keyboard(internal_user_id),
            )
            return

        execute_query(
            """
            INSERT INTO registrations (user_id, game_id, status)
            VALUES (%s, %s, 'declined')
            ON CONFLICT (user_id, game_id)
            DO UPDATE SET status = 'declined'
            """,
            (internal_user_id, game_id)
        )
        execute_query("DELETE FROM thinking_players WHERE user_id = %s AND game_id = %s", (internal_user_id, game_id))
        await unmark_late(internal_user_id, game_id)
        game = execute_query("SELECT game_name, game_date FROM games WHERE game_id = %s", (game_id,), fetchone=True)
        user_row = execute_query("SELECT first_name, last_name, mafia_nick FROM users WHERE user_id=%s", (internal_user_id,), fetchone=True)
        if game and user_row:
            await notify_admin(f"❌Отказ: {user_row[0]} {user_row[1]} ({user_row[2]}) на {game[1]} {game[0]}")
        send_vk_message(vk_user_id, "Отметили, что ты не придёшь.", vk_main_menu_keyboard(internal_user_id))
        return

    if normalized_text == "📍Как до нас добраться?" or command == "location":
        send_vk_message(
            vk_user_id,
            "Мы находимся по адресу:\nг. Королев, ул. Декабристов, д. 8\nВход со стороны дороги, стеклянная дверь с надписью «Тайная комната».",
            vk_main_menu_keyboard(internal_user_id)
        )
        return

    if (normalized_text == "⚙️Админ-панель" or command == "admin_panel") and vk_user_id == VK_ADMIN_ID:
        send_vk_message(vk_user_id, "Добро пожаловать в админ-панель.", vk_admin_menu_keyboard())
        clear_vk_state(internal_user_id)
        return

    if vk_user_id == VK_ADMIN_ID and (normalized_text == "➕Добавить игру" or command == "admin_add_game"):
        set_vk_state(internal_user_id, "admin_add_date")
        send_vk_message(
            vk_user_id,
            "Введи дату игры цифрами в формате ДД.ММ или ДД.ММ.ГГГГ.\nНапример: 27.03 или 27.03.2026",
            vk_back_keyboard()
        )
        return

    if vk_user_id == VK_ADMIN_ID and (normalized_text == "❌Удалить игру" or command == "admin_delete_game"):
        games = fetch_admin_games()
        send_vk_games_list(vk_user_id, games, "admin_delete_game", "Какую игру удалить?", use_game_buttons=True)
        return

    if vk_user_id == VK_ADMIN_ID and (normalized_text == "♻️Восстановить игру" or command == "admin_restore_game"):
        games = fetch_active_games(include_deleted=True)
        deleted_games = [game[:3] for game in games if len(game) > 3 and game[3]]
        send_vk_games_list(vk_user_id, deleted_games, "admin_restore_game", "Какую игру восстановить?", use_game_buttons=True)
        return

    if vk_user_id == VK_ADMIN_ID and (normalized_text == "🚫Отмена игры" or command == "admin_cancel_game"):
        games = fetch_admin_games()
        send_vk_games_list(vk_user_id, games, "admin_cancel_game", "Какую игру отменить?", use_game_buttons=True)
        return

    if vk_user_id == VK_ADMIN_ID and (normalized_text == "👥Список участников админ" or command == "admin_view_participants"):
        games = fetch_admin_games()
        send_vk_games_list(vk_user_id, games, "admin_view_participants", "Для какой игры показать список участников?", use_game_buttons=True)
        return

    if vk_user_id == VK_ADMIN_ID and (normalized_text == "🎙Назначить ведущего" or command == "admin_assign_host"):
        games = fetch_admin_games()
        send_vk_games_list(vk_user_id, games, "admin_assign_host_game", "Выберите игру:", use_game_buttons=True)
        return


    if vk_user_id == VK_ADMIN_ID and (normalized_text == "👥Члены клуба" or command == "admin_club_members"):
        users = fetch_club_members()
        if not users:
            send_vk_message(vk_user_id, "В боте пока нет зарегистрированных пользователей.", vk_admin_menu_keyboard())
            return
        set_vk_state(internal_user_id, "admin_club_members", club_members=users, club_members_page=0)
        send_vk_message(vk_user_id, club_members_page_title(users, 0), vk_club_members_keyboard(users, page=0))
        return

    if vk_user_id == VK_ADMIN_ID and (normalized_text == "🔔Напомнить об игре" or command == "admin_reminder"):
        games = fetch_admin_games()
        if not games:
            send_vk_message(vk_user_id, "Список игр пуст.", vk_admin_menu_keyboard())
            return
        set_vk_state(internal_user_id, "admin_reminder_game", reminder_games=games, reminder_game_ids=[])
        send_vk_message(vk_user_id, "Выбери одну или несколько игр:", vk_reminder_games_keyboard(games, []))
        return

    if vk_user_id == VK_ADMIN_ID and (normalized_text == "📢Рассылка" or command == "admin_broadcast"):
        set_vk_state(internal_user_id, "admin_broadcast_audience")
        send_vk_message(vk_user_id, "Кому отправить сообщение?", vk_audience_keyboard())
        return

    send_vk_message(vk_user_id, "Не понял команду. Пожалуйста, используй кнопки меню.", vk_main_menu_keyboard(internal_user_id))


def vk_polling_loop(loop: asyncio.AbstractEventLoop):
    if not VK_TOKEN or not VK_GROUP_ID:
        logging.warning("VK_BOT_TOKEN или VK_GROUP_ID не заданы. VK-бот не будет запущен.")
        return

    if VK_BOT_TOKEN_ENV and VK_TOKEN_ENV and VK_BOT_TOKEN_ENV != VK_TOKEN_ENV:
        logging.warning(
            "Одновременно заданы VK_BOT_TOKEN и VK_TOKEN с разными значениями. "
            "Будет использован VK_BOT_TOKEN=%s, VK_TOKEN=%s",
            mask_secret(VK_BOT_TOKEN_ENV),
            mask_secret(VK_TOKEN_ENV),
        )

    logging.info(
        "Запуск VK long poll с group_id=%s и токеном %s",
        VK_GROUP_ID,
        mask_secret(VK_TOKEN),
    )

    global vk_session, vk_api_client, vk_longpoll
    while True:
        try:
            vk_session = vk_api.VkApi(token=VK_TOKEN)
            vk_api_client = vk_session.get_api()
            vk_longpoll = VkBotLongPoll(vk_session, int(VK_GROUP_ID))
        except vk_api.exceptions.ApiError as exc:
            logging.error(
                "VK long poll не запущен: %s. Проверь, что VK_BOT_TOKEN — это токен сообщества "
                "с правами на сообщения, а VK_GROUP_ID принадлежит этому сообществу.",
                exc
            )
            return
        except Exception as exc:
            logging.exception("Не удалось инициализировать VK long poll: %s", exc)
            logging.info(
                "Повторная попытка запуска VK long poll через %s сек.",
                VK_LONGPOLL_RECONNECT_DELAY_SECONDS,
            )
            time.sleep(VK_LONGPOLL_RECONNECT_DELAY_SECONDS)
            continue

        logging.info("VK long poll запущен")

        try:
            for event in vk_longpoll.listen():
                if event.type == VkBotEventType.MESSAGE_ALLOW:
                    event_object = event.object
                    if isinstance(event_object, dict):
                        vk_user_id = event_object.get("user_id")
                    else:
                        vk_user_id = getattr(event_object, "user_id", None)
                        if vk_user_id is None and hasattr(event_object, "get"):
                            vk_user_id = event_object.get("user_id")

                    if not vk_user_id:
                        logging.warning("Пропуск VK message_allow: не удалось извлечь user_id из event.object=%r", event_object)
                        continue

                    future = asyncio.run_coroutine_threadsafe(
                        handle_vk_message(int(vk_user_id), "Начать", {"command": "start"}),
                        loop,
                    )
                    try:
                        future.result()
                    except Exception as exc:
                        logging.exception("Ошибка обработки VK message_allow: %s", exc)
                    continue

                if event.type != VkBotEventType.MESSAGE_NEW:
                    continue

                event_object = event.object
                if isinstance(event_object, dict):
                    message = event_object.get("message") or event_object
                else:
                    message = getattr(event_object, "message", None)
                    if message is None and hasattr(event_object, "get"):
                        message = event_object.get("message")

                if not isinstance(message, dict):
                    logging.warning("Пропуск VK события: не удалось извлечь message из event.object=%r", event_object)
                    continue

                if message.get("from_id", 0) <= 0:
                    continue

                text = message.get("text", "")
                payload = message.get("payload")
                future = asyncio.run_coroutine_threadsafe(handle_vk_message(message["from_id"], text, payload), loop)
                try:
                    future.result()
                except Exception as exc:
                    logging.exception("Ошибка обработки VK-сообщения: %s", exc)
        except Exception as exc:
            logging.exception("VK long poll остановлен из-за ошибки: %s", exc)
            logging.info(
                "Переподключаю VK long poll через %s сек.",
                VK_LONGPOLL_RECONNECT_DELAY_SECONDS,
            )
            time.sleep(VK_LONGPOLL_RECONNECT_DELAY_SECONDS)

async def main():
    vk_thread = None
    cleanup_task = asyncio.create_task(monthly_player_cleanup())
    birthday_task = asyncio.create_task(birthday_notification_scheduler())
    try:
        if DISABLE_TELEGRAM_POLLING:
            logging.warning(
                "Telegram polling отключен через DISABLE_TELEGRAM_POLLING. "
                "Запускаем только VK long poll."
            )
        else:
            # Удаляем вебхук перед запуском polling, чтобы избежать конфликтов
            await bot.delete_webhook(drop_pending_updates=False)

        if VK_TOKEN and VK_GROUP_ID:
            vk_thread = threading.Thread(target=vk_polling_loop, args=(asyncio.get_running_loop(),), daemon=True)
            vk_thread.start()

        if DISABLE_TELEGRAM_POLLING:
            while True:
                await asyncio.sleep(3600)
        else:
            # Оставляем pending updates, чтобы пользователям не приходилось заново нажимать кнопки после деплоя
            await dp.start_polling(bot, skip_updates=False)
    finally:
        cleanup_task.cancel()
        birthday_task.cancel()
        try:
            await cleanup_task
        except asyncio.CancelledError:
            pass
        try:
            await birthday_task
        except asyncio.CancelledError:
            pass
        await bot.session.close()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (KeyboardInterrupt, SystemExit):
        logging.info("Бот остановлен")
