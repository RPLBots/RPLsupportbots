import asyncio
import logging
import os
import re
from datetime import datetime, timedelta, timezone
from html import escape
from zoneinfo import ZoneInfo

import asyncpg
from dotenv import load_dotenv

from aiogram import Bot, Dispatcher, Router, F
from aiogram.client.default import DefaultBotProperties
from aiogram.enums import ParseMode
from aiogram.filters import Command, CommandStart
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import StatesGroup, State
from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.types import Message, CallbackQuery, InlineKeyboardMarkup, ErrorEvent
from aiogram.utils.keyboard import InlineKeyboardBuilder

# =========================================================
#                          КОНФИГ
# =========================================================

load_dotenv()

BOT_TOKEN = os.getenv("BOT_TOKEN", "")
DATABASE_URL = os.getenv("DATABASE_URL", "")
ADMIN_LOGIN = os.getenv("ADMIN_LOGIN", "")
ADMIN_PASSWORD = os.getenv("ADMIN_PASSWORD", "")

REMIND_EARLY = 45        # раннее напоминание, минут до матча (0 = выключить)
REMIND_RASKATKA = 15     # раскатка с данными сервера, минут до матча
SCHEDULER_INTERVAL = 20  # как часто проверять расписание, секунд
ALBUM_WAIT = 2           # сколько ждать все части альбома, секунд

ALLOWED_HASHTAGS = {"#rplpuck", "#matchday", "#result"}

MSK = ZoneInfo("Europe/Moscow")

_tasks: set = set()


def spawn(coro):
    """Фоновая задача, ссылка на которую не теряется."""
    task = asyncio.create_task(coro)
    _tasks.add(task)
    task.add_done_callback(_tasks.discard)


def esc(value) -> str:
    return escape(str(value if value is not None else ""))


def fmt_time(dt: datetime) -> str:
    return dt.astimezone(MSK).strftime("%d.%m.%Y %H:%M") + " МСК"


# =========================================================
#                       БАЗА ДАННЫХ
# =========================================================

pool: asyncpg.Pool | None = None

SCHEMA = """
CREATE TABLE IF NOT EXISTS chats (
    id SERIAL PRIMARY KEY,
    chat_id BIGINT UNIQUE NOT NULL,
    name TEXT NOT NULL,
    logo_emoji_id TEXT,
    logo_emoji TEXT
);
CREATE TABLE IF NOT EXISTS channels (
    id SERIAL PRIMARY KEY,
    channel_id BIGINT UNIQUE NOT NULL,
    title TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS channel_chats (
    id SERIAL PRIMARY KEY,
    channel_id BIGINT NOT NULL REFERENCES channels(channel_id) ON DELETE CASCADE,
    chat_id BIGINT NOT NULL,
    UNIQUE(channel_id, chat_id)
);
CREATE TABLE IF NOT EXISTS servers (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    ip TEXT NOT NULL,
    port TEXT NOT NULL,
    password TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE TABLE IF NOT EXISTS matches (
    id SERIAL PRIMARY KEY,
    team_home_chat_id BIGINT NOT NULL,
    team_home_name TEXT NOT NULL,
    team_away_chat_id BIGINT NOT NULL,
    team_away_name TEXT NOT NULL,
    match_time TIMESTAMPTZ NOT NULL,
    server_name TEXT NOT NULL DEFAULT '',
    server_ip TEXT NOT NULL DEFAULT '',
    server_port TEXT NOT NULL DEFAULT '',
    server_password TEXT NOT NULL DEFAULT '',
    notified_45 BOOLEAN NOT NULL DEFAULT FALSE,
    notified_15 BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
ALTER TABLE chats ADD COLUMN IF NOT EXISTS logo_emoji_id TEXT;
ALTER TABLE chats ADD COLUMN IF NOT EXISTS logo_emoji TEXT;
"""


async def init_db():
    global pool
    pool = await asyncpg.create_pool(dsn=DATABASE_URL, min_size=1, max_size=5, command_timeout=10)
    await pool.execute(SCHEMA)


# ---------- команды ----------

async def add_team(chat_id: int, name: str):
    await pool.execute(
        "INSERT INTO chats (chat_id, name) VALUES ($1, $2) "
        "ON CONFLICT (chat_id) DO UPDATE SET name = EXCLUDED.name",
        chat_id, name,
    )
    await sync_match_names(chat_id, name)


async def get_teams():
    return await pool.fetch("SELECT * FROM chats ORDER BY name")


async def get_team(chat_id: int):
    return await pool.fetchrow("SELECT * FROM chats WHERE chat_id = $1", chat_id)


async def sync_match_names(chat_id: int, name: str):
    """Новое название команды должно попасть и в уже созданные матчи."""
    await pool.execute("UPDATE matches SET team_home_name = $1 WHERE team_home_chat_id = $2", name, chat_id)
    await pool.execute("UPDATE matches SET team_away_name = $1 WHERE team_away_chat_id = $2", name, chat_id)


async def rename_team(chat_id: int, name: str):
    await pool.execute("UPDATE chats SET name = $1 WHERE chat_id = $2", name, chat_id)
    await sync_match_names(chat_id, name)


async def set_team_emoji(chat_id: int, emoji_id: str, emoji_char: str):
    await pool.execute(
        "UPDATE chats SET logo_emoji_id = $1, logo_emoji = $2 WHERE chat_id = $3",
        emoji_id, emoji_char, chat_id,
    )


async def delete_team(chat_id: int):
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute(
            "DELETE FROM matches WHERE team_home_chat_id = $1 OR team_away_chat_id = $1", chat_id
        )
        await conn.execute("DELETE FROM channel_chats WHERE chat_id = $1", chat_id)
        await conn.execute("DELETE FROM chats WHERE chat_id = $1", chat_id)


async def team_label(chat_id: int, name: str) -> str:
    """Название команды с логотипом (если он задан)."""
    team = await get_team(chat_id)
    if team and team["logo_emoji_id"]:
        return f'<tg-emoji emoji-id="{team["logo_emoji_id"]}">{team["logo_emoji"]}</tg-emoji> {esc(name)}'
    return esc(name)


# ---------- каналы ----------

async def save_channel(channel_id: int, title: str, chat_ids: set):
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute(
            "INSERT INTO channels (channel_id, title) VALUES ($1, $2) "
            "ON CONFLICT (channel_id) DO UPDATE SET title = EXCLUDED.title",
            channel_id, title,
        )
        await conn.execute("DELETE FROM channel_chats WHERE channel_id = $1", channel_id)
        for chat_id in chat_ids:
            await conn.execute(
                "INSERT INTO channel_chats (channel_id, chat_id) VALUES ($1, $2)", channel_id, chat_id
            )


async def get_channels():
    return await pool.fetch("SELECT * FROM channels ORDER BY title")


async def get_linked_teams(channel_id: int):
    return await pool.fetch(
        "SELECT c.* FROM chats c JOIN channel_chats cc ON cc.chat_id = c.chat_id "
        "WHERE cc.channel_id = $1 ORDER BY c.name",
        channel_id,
    )


async def delete_channel(channel_id: int):
    await pool.execute("DELETE FROM channels WHERE channel_id = $1", channel_id)


# ---------- серверы ----------

async def add_server(name: str, ip: str, port: str, password: str):
    return await pool.fetchrow(
        "INSERT INTO servers (name, ip, port, password) VALUES ($1,$2,$3,$4) RETURNING *",
        name, ip, port, password,
    )


async def get_servers():
    return await pool.fetch("SELECT * FROM servers ORDER BY id DESC")


async def get_server(server_id: int):
    return await pool.fetchrow("SELECT * FROM servers WHERE id = $1", server_id)


async def delete_server(server_id: int):
    await pool.execute("DELETE FROM servers WHERE id = $1", server_id)


# ---------- матчи ----------

async def add_match(home_id, home_name, away_id, away_name, match_time, server):
    return await pool.fetchrow(
        """
        INSERT INTO matches (
            team_home_chat_id, team_home_name, team_away_chat_id, team_away_name,
            match_time, server_name, server_ip, server_port, server_password
        ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
        RETURNING *
        """,
        home_id, home_name, away_id, away_name, match_time,
        server["name"], server["ip"], server["port"], server["password"],
    )


async def get_upcoming_matches():
    return await pool.fetch(
        "SELECT * FROM matches WHERE match_time > NOW() - INTERVAL '2 hours' ORDER BY match_time"
    )


async def get_match(match_id: int):
    return await pool.fetchrow("SELECT * FROM matches WHERE id = $1", match_id)


async def delete_match(match_id: int):
    await pool.execute("DELETE FROM matches WHERE id = $1", match_id)


async def get_due_matches(minutes_before: int, column: str):
    # column подставляется только из кода, не из пользовательского ввода
    return await pool.fetch(
        f"""
        SELECT * FROM matches
        WHERE {column} = FALSE
          AND match_time - (INTERVAL '1 minute' * $1) <= NOW()
          AND match_time > NOW() - INTERVAL '30 minutes'
        """,
        minutes_before,
    )


async def mark_notified(match_id: int, column: str):
    await pool.execute(f"UPDATE matches SET {column} = TRUE WHERE id = $1", match_id)


# =========================================================
#                   РАСКАТКА И НАПОМИНАНИЯ
# =========================================================

async def send_safe(bot: Bot, chat_id: int, text: str):
    try:
        await bot.send_message(chat_id, text)
    except Exception as e:
        logging.warning(f"Ошибка отправки в чат {chat_id}: {e}")


def raskatka_text(match, home: str, away: str, color: str) -> str:
    return (
        "🛷 <b>Калл! Раскатка!</b>\n\n"
        f"🧊 <b>{esc(match['server_name'])}</b>\n"
        f"🌐 IP сервера: <code>{esc(match['server_ip'])}</code>\n"
        f"🔌 Port сервера: <code>{esc(match['server_port'])}</code>\n"
        f"🔑 Password сервера: <code>{esc(match['server_password'])}</code>\n\n"
        f"👉 Вы <b>{color}</b>.\n\n"
        "ℹ️ Составы по цветам:\n"
        f"🔴 Хозяева (ред) — {home}\n"
        f"🔵 Гости (блу) — {away}"
    )


async def check_reminders(bot: Bot):
    if REMIND_EARLY:
        for m in await get_due_matches(REMIND_EARLY, "notified_45"):
            # матч создан впритык — раннее напоминание уже не нужно
            if m["match_time"] - datetime.now(timezone.utc) > timedelta(minutes=REMIND_RASKATKA):
                home = await team_label(m["team_home_chat_id"], m["team_home_name"])
                away = await team_label(m["team_away_chat_id"], m["team_away_name"])
                text = (
                    f"⏳ <b>Внимание, до матча осталось {REMIND_EARLY} минут!</b>\n"
                    "Не забудьте прийти! 🧤\n\n"
                    f"🆚 <b>{home}</b> — <b>{away}</b>"
                )
                await send_safe(bot, m["team_home_chat_id"], text)
                await send_safe(bot, m["team_away_chat_id"], text)
            await mark_notified(m["id"], "notified_45")

    for m in await get_due_matches(REMIND_RASKATKA, "notified_15"):
        home = await team_label(m["team_home_chat_id"], m["team_home_name"])
        away = await team_label(m["team_away_chat_id"], m["team_away_name"])
        await send_safe(bot, m["team_home_chat_id"], raskatka_text(m, home, away, "ред"))
        await send_safe(bot, m["team_away_chat_id"], raskatka_text(m, home, away, "блу"))
        await mark_notified(m["id"], "notified_15")


async def scheduler_loop(bot: Bot):
    while True:
        try:
            await check_reminders(bot)
        except Exception as e:
            logging.warning(f"Ошибка планировщика матчей: {e}")
        await asyncio.sleep(SCHEDULER_INTERVAL)


# =========================================================
#                    FSM И КЛАВИАТУРЫ
# =========================================================

class AdminAuth(StatesGroup):
    login = State()
    password = State()


class AddTeam(StatesGroup):
    chat_id = State()
    name = State()


class EditTeam(StatesGroup):
    name = State()
    emoji = State()


class AddServer(StatesGroup):
    name = State()
    ip = State()
    port = State()
    password = State()


class AddMatch(StatesGroup):
    home = State()
    away = State()
    datetime = State()
    server = State()


class AddSchedule(StatesGroup):
    file = State()
    server = State()


class AddChannel(StatesGroup):
    channel_id = State()
    title = State()
    chats = State()


def build_kb(buttons, width: int = 1) -> InlineKeyboardMarkup:
    kb = InlineKeyboardBuilder()
    for text, data in buttons:
        kb.button(text=text, callback_data=data)
    kb.adjust(width)
    return kb.as_markup()


BACK = ("⬅️ В меню", "adm:menu")
MENU_TITLE = "🎅 <b>Админ-панель RPL</b>"


def main_menu() -> InlineKeyboardMarkup:
    return build_kb([
        ("🆚 Добавить матч", "adm:add_match"),
        ("📄 Расписание из txt", "adm:upload"),
        ("🗓 Расписание", "adm:matches"),
        ("❄️ Добавить команду", "adm:add_team"),
        ("✏️ Команды", "adm:teams"),
        ("📡 Добавить тгк", "adm:add_channel"),
        ("🔗 Список тгк", "adm:channels"),
        ("🧊 Добавить сервер", "adm:add_server"),
        ("🗄 Серверы", "adm:servers"),
    ], width=2)


def back_kb() -> InlineKeyboardMarkup:
    return build_kb([BACK])


def teams_kb(teams, prefix: str) -> InlineKeyboardMarkup:
    return build_kb([(t["name"], f"{prefix}:{t['chat_id']}") for t in teams] + [BACK])


def team_card_kb(chat_id: int) -> InlineKeyboardMarkup:
    return build_kb([
        ("✏️ Изменить название", f"team_name:{chat_id}"),
        ("🖼 Изменить эмодзи-лого", f"team_emoji:{chat_id}"),
        ("🗑 Удалить команду", f"team_del:{chat_id}"),
        ("⬅️ К командам", "adm:teams"),
    ])


def channel_chats_kb(teams, selected: set) -> InlineKeyboardMarkup:
    buttons = [
        (f"{'✅' if t['chat_id'] in selected else '⬜️'} {t['name']}", f"cf_toggle:{t['chat_id']}")
        for t in teams
    ]
    return build_kb(buttons + [("✔️ Готово", "cf_done"), BACK])


# =========================================================
#                         РОУТЕРЫ
# =========================================================

common_router = Router()
auth_router = Router()
panel_router = Router()
channel_router = Router()

auth_router.message.filter(F.chat.type == "private")
panel_router.message.filter(F.chat.type == "private")

AUTHED_ADMINS: set[int] = set()


async def require_text(handler, event: Message, data):
    state_name = data.get("raw_state")
    # в состоянии загрузки расписания ждём файл, а не текст
    if state_name and state_name != AddSchedule.file.state and not event.text:
        await event.answer("❄️ Пришлите ответ обычным текстом (или /cancel).")
        return
    return await handler(event, data)


async def only_admin_msg(handler, event: Message, data):
    if event.from_user.id in AUTHED_ADMINS:
        return await handler(event, data)


async def only_admin_cb(handler, event: CallbackQuery, data):
    if event.from_user.id not in AUTHED_ADMINS:
        await event.answer("⛔️ Сначала войдите: /adminkarpl", show_alert=True)
        return
    return await handler(event, data)


auth_router.message.middleware(require_text)
panel_router.message.middleware(only_admin_msg)
panel_router.message.middleware(require_text)
panel_router.callback_query.middleware(only_admin_cb)


# ---------- общие команды ----------

@common_router.message(CommandStart())
async def cmd_start(message: Message, state: FSMContext):
    await state.clear()
    await message.answer(
        "☃️ <b>Привет!</b>\n\nЯ присылаю раскатки перед матчами и пересылаю новости RPL из канала."
    )


@common_router.message(Command("getid"))
@channel_router.channel_post(Command("getid"))
async def cmd_getid(message: Message):
    await message.answer(f"❄️ ID этого чата: <code>{message.chat.id}</code>")


@common_router.message(Command("cancel"), F.chat.type == "private")
async def cmd_cancel(message: Message, state: FSMContext):
    await state.clear()
    await message.answer("❄️ Действие отменено.")


# ---------- вход в админку ----------

@auth_router.message(Command("adminkarpl"))
async def cmd_admin(message: Message, state: FSMContext):
    if message.from_user.id in AUTHED_ADMINS:
        await state.clear()
        await message.answer(MENU_TITLE, reply_markup=main_menu())
        return
    await state.set_state(AdminAuth.login)
    await message.answer("🎅 Введите <b>логин</b>:")


@auth_router.message(AdminAuth.login)
async def process_login(message: Message, state: FSMContext):
    if message.text != ADMIN_LOGIN:
        await state.clear()
        await message.answer("❌ Неверный логин. Попробуйте ещё раз: /adminkarpl")
        return
    await state.set_state(AdminAuth.password)
    await message.answer("🔑 Введите <b>пароль</b>:")


@auth_router.message(AdminAuth.password)
async def process_password(message: Message, state: FSMContext):
    try:
        await message.delete()
    except Exception:
        pass
    await state.clear()
    if message.text != ADMIN_PASSWORD:
        await message.answer("❌ Неверный пароль. Попробуйте ещё раз: /adminkarpl")
        return
    AUTHED_ADMINS.add(message.from_user.id)
    await message.answer(f"✅ Доступ разрешён!\n\n{MENU_TITLE}", reply_markup=main_menu())


@panel_router.callback_query(F.data == "adm:menu")
async def cb_menu(call: CallbackQuery, state: FSMContext):
    await state.clear()
    await call.message.edit_text(MENU_TITLE, reply_markup=main_menu())
    await call.answer()


# =========================================================
#                         КОМАНДЫ
# =========================================================

@panel_router.callback_query(F.data == "adm:add_team")
async def cb_add_team(call: CallbackQuery, state: FSMContext):
    await state.set_state(AddTeam.chat_id)
    await call.message.edit_text(
        "❄️ <b>Новая команда</b>\n\nПришлите <b>ID чата</b> команды (узнать: /getid в чате):",
        reply_markup=back_kb(),
    )
    await call.answer()


@panel_router.message(AddTeam.chat_id)
async def process_team_id(message: Message, state: FSMContext):
    try:
        chat_id = int(message.text.strip())
    except ValueError:
        await message.answer("❌ ID должен быть числом. Попробуйте ещё раз:")
        return
    await state.update_data(chat_id=chat_id)
    await state.set_state(AddTeam.name)
    await message.answer("✏️ Пришлите <b>название</b> команды:")


@panel_router.message(AddTeam.name)
async def process_team_name(message: Message, state: FSMContext):
    data = await state.get_data()
    name = message.text.strip()
    await add_team(data["chat_id"], name)
    await state.clear()
    await message.answer(f"✅ Команда <b>{esc(name)}</b> добавлена!", reply_markup=main_menu())


@panel_router.callback_query(F.data == "adm:teams")
async def cb_teams(call: CallbackQuery, state: FSMContext):
    await state.clear()
    teams = await get_teams()
    if not teams:
        await call.message.edit_text("📋 Команд пока нет.", reply_markup=back_kb())
    else:
        await call.message.edit_text("🏒 <b>Выберите команду:</b>", reply_markup=teams_kb(teams, "team"))
    await call.answer()


@panel_router.callback_query(F.data.startswith("team:"))
async def cb_team_card(call: CallbackQuery):
    chat_id = int(call.data.split(":")[1])
    team = await get_team(chat_id)
    if not team:
        await call.answer("Команда не найдена.", show_alert=True)
        return
    label = await team_label(chat_id, team["name"])
    await call.message.edit_text(
        f"🏒 <b>{label}</b>\nID чата: <code>{chat_id}</code>", reply_markup=team_card_kb(chat_id)
    )
    await call.answer()


@panel_router.callback_query(F.data.startswith("team_name:"))
async def cb_team_rename(call: CallbackQuery, state: FSMContext):
    await state.update_data(edit_chat_id=int(call.data.split(":")[1]))
    await state.set_state(EditTeam.name)
    await call.message.edit_text("Пришлите новое название команды:", reply_markup=back_kb())
    await call.answer()


@panel_router.message(EditTeam.name)
async def process_rename(message: Message, state: FSMContext):
    data = await state.get_data()
    name = message.text.strip()
    await rename_team(data["edit_chat_id"], name)
    await state.clear()
    await message.answer(f"✅ Новое название: <b>{esc(name)}</b>", reply_markup=main_menu())


@panel_router.callback_query(F.data.startswith("team_emoji:"))
async def cb_team_emoji(call: CallbackQuery, state: FSMContext):
    await state.update_data(edit_chat_id=int(call.data.split(":")[1]))
    await state.set_state(EditTeam.emoji)
    await call.message.edit_text("Пришлите сообщение с одним premium-эмодзи:", reply_markup=back_kb())
    await call.answer()


@panel_router.message(EditTeam.emoji)
async def process_emoji(message: Message, state: FSMContext):
    entity = next((e for e in (message.entities or []) if e.type == "custom_emoji"), None)
    if not entity:
        await message.answer("❌ Это не premium-эмодзи. Попробуйте ещё раз или /cancel.")
        return
    data = await state.get_data()
    await set_team_emoji(data["edit_chat_id"], entity.custom_emoji_id, entity.extract_from(message.text))
    await state.clear()
    await message.answer("✅ Лого команды обновлено!", reply_markup=main_menu())


@panel_router.callback_query(F.data.startswith("team_del:"))
async def cb_team_delete_confirm(call: CallbackQuery):
    chat_id = int(call.data.split(":")[1])
    await call.message.edit_text(
        "⚠️ Удалить команду? Вместе с ней удалятся её матчи и привязки к тгк.",
        reply_markup=build_kb([("🗑 Да, удалить", f"team_delyes:{chat_id}"), ("❌ Отмена", f"team:{chat_id}")]),
    )
    await call.answer()


@panel_router.callback_query(F.data.startswith("team_delyes:"))
async def cb_team_delete(call: CallbackQuery):
    await delete_team(int(call.data.split(":")[1]))
    await call.message.edit_text("✅ Команда удалена.", reply_markup=main_menu())
    await call.answer()


# =========================================================
#                         СЕРВЕРЫ
# =========================================================

@panel_router.callback_query(F.data == "adm:add_server")
async def cb_add_server(call: CallbackQuery, state: FSMContext):
    await state.clear()
    await state.set_state(AddServer.name)
    await call.message.edit_text("🧊 Пришлите <b>название</b> сервера:", reply_markup=back_kb())
    await call.answer()


@panel_router.callback_query(AddMatch.server, F.data == "srv_new")
async def cb_add_server_for_match(call: CallbackQuery, state: FSMContext):
    await state.update_data(resume_match=True)
    await state.set_state(AddServer.name)
    await call.message.edit_text("🧊 Пришлите <b>название</b> сервера:", reply_markup=back_kb())
    await call.answer()


@panel_router.message(AddServer.name)
async def process_server_name(message: Message, state: FSMContext):
    await state.update_data(srv_name=message.text.strip())
    await state.set_state(AddServer.ip)
    await message.answer("Пришлите <b>IP</b> сервера:")


@panel_router.message(AddServer.ip)
async def process_server_ip(message: Message, state: FSMContext):
    await state.update_data(srv_ip=message.text.strip())
    await state.set_state(AddServer.port)
    await message.answer("Пришлите <b>Port</b> сервера:")


@panel_router.message(AddServer.port)
async def process_server_port(message: Message, state: FSMContext):
    await state.update_data(srv_port=message.text.strip())
    await state.set_state(AddServer.password)
    await message.answer("Пришлите <b>Password</b> сервера:")


@panel_router.message(AddServer.password)
async def process_server_password(message: Message, state: FSMContext):
    data = await state.get_data()
    server = await add_server(data["srv_name"], data["srv_ip"], data["srv_port"], message.text.strip())
    if data.get("resume_match"):
        await message.answer(await create_match(state, server), reply_markup=main_menu())
        return
    await state.clear()
    await message.answer(f"✅ Сервер <b>{esc(server['name'])}</b> сохранён!", reply_markup=main_menu())


async def show_servers(call: CallbackQuery):
    servers = await get_servers()
    if not servers:
        await call.message.edit_text("🗄 Серверов пока нет.", reply_markup=back_kb())
        return
    buttons = [(f"🗑 {s['name']} ({s['ip']}:{s['port']})", f"srv_del:{s['id']}") for s in servers]
    await call.message.edit_text("🗄 <b>Серверы</b> (нажмите, чтобы удалить):",
                                 reply_markup=build_kb(buttons + [BACK]))


@panel_router.callback_query(F.data == "adm:servers")
async def cb_servers(call: CallbackQuery):
    await show_servers(call)
    await call.answer()


@panel_router.callback_query(F.data.startswith("srv_del:"))
async def cb_delete_server(call: CallbackQuery):
    await delete_server(int(call.data.split(":")[1]))
    await call.answer("🗑 Сервер удалён")
    await show_servers(call)


# =========================================================
#                        РАСПИСАНИЕ
# =========================================================

@panel_router.callback_query(F.data == "adm:add_match")
async def cb_add_match(call: CallbackQuery, state: FSMContext):
    await state.clear()
    teams = await get_teams()
    if len(teams) < 2:
        await call.message.edit_text("❌ Сначала добавьте минимум 2 команды.", reply_markup=back_kb())
    else:
        await state.set_state(AddMatch.home)
        await call.message.edit_text("1️⃣ Выберите <b>хозяев (ред)</b>:", reply_markup=teams_kb(teams, "home"))
    await call.answer()


@panel_router.callback_query(AddMatch.home, F.data.startswith("home:"))
async def cb_pick_home(call: CallbackQuery, state: FSMContext):
    team = await get_team(int(call.data.split(":")[1]))
    if not team:
        await call.answer("Команда не найдена.", show_alert=True)
        return
    await state.update_data(home_id=team["chat_id"], home_name=team["name"])
    await state.set_state(AddMatch.away)
    others = [t for t in await get_teams() if t["chat_id"] != team["chat_id"]]
    await call.message.edit_text("2️⃣ Выберите <b>гостей (блу)</b>:", reply_markup=teams_kb(others, "away"))
    await call.answer()


@panel_router.callback_query(AddMatch.away, F.data.startswith("away:"))
async def cb_pick_away(call: CallbackQuery, state: FSMContext):
    team = await get_team(int(call.data.split(":")[1]))
    if not team:
        await call.answer("Команда не найдена.", show_alert=True)
        return
    await state.update_data(away_id=team["chat_id"], away_name=team["name"])
    await state.set_state(AddMatch.datetime)
    await call.message.edit_text(
        "3️⃣ Пришлите дату и время по МСК:\n<code>ДД.ММ.ГГГГ ЧЧ:ММ</code>\n"
        "Например: <code>10.01.2027 20:30</code>",
        reply_markup=back_kb(),
    )
    await call.answer()


@panel_router.message(AddMatch.datetime)
async def process_match_datetime(message: Message, state: FSMContext):
    try:
        match_time = datetime.strptime(message.text.strip(), "%d.%m.%Y %H:%M").replace(tzinfo=MSK)
    except ValueError:
        await message.answer("❌ Неверный формат. Пример: <code>10.01.2027 20:30</code>")
        return
    if match_time <= datetime.now(MSK):
        await message.answer("❌ Это время уже прошло. Пришлите будущую дату:")
        return
    await state.update_data(match_time=match_time.isoformat())
    await state.set_state(AddMatch.server)
    buttons = [(f"🧊 {s['name']} ({s['ip']}:{s['port']})", f"srv:{s['id']}") for s in await get_servers()]
    await message.answer(
        "4️⃣ Выберите <b>сервер</b>:",
        reply_markup=build_kb(buttons + [("❄️ Новый сервер", "srv_new"), BACK]),
    )


async def create_match(state: FSMContext, server) -> str:
    data = await state.get_data()
    match = await add_match(
        data["home_id"], data["home_name"], data["away_id"], data["away_name"],
        datetime.fromisoformat(data["match_time"]), server,
    )
    await state.clear()
    return (
        "✅ <b>Матч добавлен!</b>\n\n"
        f"🆚 <b>{esc(match['team_home_name'])}</b> — <b>{esc(match['team_away_name'])}</b>\n"
        f"🕒 {fmt_time(match['match_time'])}\n"
        f"🧊 {esc(match['server_name'])}\n\n"
        "Раскатка отправится автоматически 🔔"
    )


@panel_router.callback_query(AddMatch.server, F.data.startswith("srv:"))
async def cb_pick_server(call: CallbackQuery, state: FSMContext):
    server = await get_server(int(call.data.split(":")[1]))
    if not server:
        await call.answer("Сервер не найден.", show_alert=True)
        return
    await call.message.edit_text(await create_match(state, server), reply_markup=main_menu())
    await call.answer()


async def show_matches(call: CallbackQuery):
    matches = await get_upcoming_matches()
    if not matches:
        await call.message.edit_text("🗓 Ближайших матчей нет.", reply_markup=back_kb())
        return
    buttons = [
        (
            f"{m['match_time'].astimezone(MSK):%d.%m %H:%M} {m['team_home_name']} 🆚 {m['team_away_name']}",
            f"match:{m['id']}",
        )
        for m in matches[:50]
    ]
    await call.message.edit_text("🗓 <b>Расписание</b> (МСК):", reply_markup=build_kb(buttons + [BACK]))


@panel_router.callback_query(F.data == "adm:matches")
async def cb_matches(call: CallbackQuery):
    await show_matches(call)
    await call.answer()


@panel_router.callback_query(F.data.startswith("match:"))
async def cb_match_card(call: CallbackQuery):
    match_id = int(call.data.split(":")[1])
    m = await get_match(match_id)
    if not m:
        await call.answer("Матч не найден.", show_alert=True)
        return
    text = (
        f"🆚 <b>{esc(m['team_home_name'])} — {esc(m['team_away_name'])}</b>\n"
        f"🕒 {fmt_time(m['match_time'])}\n\n"
        f"🧊 {esc(m['server_name'])}\n"
        f"🌐 IP: <code>{esc(m['server_ip'])}</code>\n"
        f"🔌 Port: <code>{esc(m['server_port'])}</code>\n"
        f"🔑 Password: <code>{esc(m['server_password'])}</code>\n\n"
        f"Раскатка: {'✅ отправлена' if m['notified_15'] else '⏳ ожидает'}"
    )
    await call.message.edit_text(
        text,
        reply_markup=build_kb([("🗑 Удалить матч", f"match_del:{match_id}"), ("⬅️ К расписанию", "adm:matches")]),
    )
    await call.answer()


@panel_router.callback_query(F.data.startswith("match_del:"))
async def cb_delete_match(call: CallbackQuery):
    await delete_match(int(call.data.split(":")[1]))
    await call.answer("🗑 Матч удалён")
    await show_matches(call)


# =========================================================
#                   РАСПИСАНИЕ ИЗ TXT
# =========================================================

LINE_PATTERN = re.compile(r"^(.*?)\s+(\d{1,2}\.\d{1,2}\.\d{4})\s+(\d{1,2}:\d{2})$")
SEPARATORS = {"-", "—", "–", "vs", "🆚"}
MAX_FILE_SIZE = 100_000


def normalize(name: str) -> str:
    """Регистр, ё/е, кавычки, тире и лишние пробелы не важны."""
    words = name.casefold().replace("ё", "е").translate(str.maketrans("", "", '«»"')).split()
    return " ".join(w for w in words if w not in SEPARATORS)


def parse_schedule(text: str, teams) -> tuple[list[dict], list[str]]:
    by_name = {normalize(t["name"]): t for t in teams}
    matches, errors, seen = [], [], set()

    for number, raw in enumerate(text.splitlines(), 1):
        line = " ".join(raw.split())
        if not line:
            continue

        def fail(reason: str):
            errors.append(f"Строка {number}: {reason} — {esc(line[:80])}")

        found = LINE_PATTERN.match(line)
        if not found:
            fail("неверный формат")
            continue
        names, date_part, time_part = found.groups()
        try:
            match_time = datetime.strptime(
                f"{date_part} {time_part}", "%d.%m.%Y %H:%M"
            ).replace(tzinfo=MSK)
        except ValueError:
            fail("такой даты не существует")
            continue
        if match_time <= datetime.now(MSK):
            fail("время уже прошло")
            continue

        # названия могут состоять из нескольких слов, поэтому пробуем все деления
        words = normalize(names).split()
        pairs = [
            (by_name.get(" ".join(words[:i])), by_name.get(" ".join(words[i:])))
            for i in range(1, len(words))
        ]
        pair = next(((h, a) for h, a in pairs if h and a), None)
        if not pair:
            fail("команды не найдены")
            continue
        home, away = pair
        if home["chat_id"] == away["chat_id"]:
            fail("команда играет сама с собой")
            continue

        key = (home["chat_id"], away["chat_id"], match_time)
        if key in seen:
            fail("повтор в файле")
            continue
        seen.add(key)
        matches.append({
            "home_id": home["chat_id"], "home_name": home["name"],
            "away_id": away["chat_id"], "away_name": away["name"],
            "time": match_time.isoformat(),
        })

    return matches, errors


def short_list(lines: list[str], limit: int = 15) -> str:
    rest = len(lines) - limit
    return "\n".join(lines[:limit]) + (f"\n…и ещё {rest}" if rest > 0 else "")


@panel_router.callback_query(F.data == "adm:upload")
async def cb_upload(call: CallbackQuery, state: FSMContext):
    await state.clear()
    if not await get_servers():
        await call.message.edit_text("❌ Сначала добавьте сервер.", reply_markup=back_kb())
        await call.answer()
        return
    await state.set_state(AddSchedule.file)
    await call.message.edit_text(
        "📄 Пришлите <b>txt-файл</b>, один матч на строку (время по МСК):\n\n"
        "<code>Трактор Автомобилист 10.01.2027 20:00\n"
        "Адмирал Трактор 12.01.2027 21:30</code>\n\n"
        "Первая команда — хозяева (ред). Названия — как в списке команд.",
        reply_markup=back_kb(),
    )
    await call.answer()


@panel_router.message(AddSchedule.file)
async def process_schedule_file(message: Message, state: FSMContext, bot: Bot):
    document = message.document
    if not document or not (document.file_name or "").lower().endswith(".txt"):
        await message.answer("❌ Нужен файл .txt. Пришлите его или /cancel.")
        return
    if document.file_size > MAX_FILE_SIZE:
        await message.answer("❌ Файл слишком большой (максимум 100 КБ).")
        return

    data = (await bot.download(document)).read()
    try:
        text = data.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = data.decode("cp1251", errors="replace")  # Блокнот Windows (ANSI)

    matches, errors = parse_schedule(text, await get_teams())
    report = f"⚠️ <b>Ошибки ({len(errors)}):</b>\n{short_list(errors)}\n\n" if errors else ""
    if not matches:
        await message.answer(report + "❌ Нет ни одного подходящего матча. Пришлите исправленный файл.")
        return

    preview = [
        f"{datetime.fromisoformat(m['time']):%d.%m %H:%M} {esc(m['home_name'])} — {esc(m['away_name'])}"
        for m in matches
    ]
    await state.update_data(matches=matches)
    await state.set_state(AddSchedule.server)
    buttons = [(f"🧊 {s['name']} ({s['ip']}:{s['port']})", f"bulk_srv:{s['id']}") for s in await get_servers()]
    await message.answer(report + f"✅ <b>Распознано матчей: {len(matches)}</b>\n{short_list(preview)}")
    await message.answer(
        "Выберите <b>сервер</b> — матчи добавятся сразу:",
        reply_markup=build_kb(buttons + [("❌ Отмена", "adm:menu")]),
    )


@panel_router.callback_query(AddSchedule.server, F.data.startswith("bulk_srv:"))
async def cb_bulk_server(call: CallbackQuery, state: FSMContext):
    server = await get_server(int(call.data.split(":")[1]))
    if not server:
        await call.answer("Сервер не найден.", show_alert=True)
        return
    matches = (await state.get_data()).get("matches", [])
    await state.clear()  # защита от повторного нажатия
    await call.answer()

    existing = {
        (m["team_home_chat_id"], m["team_away_chat_id"], m["match_time"])
        for m in await get_upcoming_matches()
    }
    added = skipped = 0
    for m in matches:
        match_time = datetime.fromisoformat(m["time"])
        if (m["home_id"], m["away_id"], match_time) in existing:
            skipped += 1
            continue
        await add_match(m["home_id"], m["home_name"], m["away_id"], m["away_name"], match_time, server)
        added += 1

    text = f"✅ Добавлено матчей: <b>{added}</b>"
    if skipped:
        text += f"\nУже были в расписании: {skipped}"
    await call.message.edit_text(text, reply_markup=main_menu())


# =========================================================
#                        ТГ-КАНАЛЫ
# =========================================================

@panel_router.callback_query(F.data == "adm:add_channel")
async def cb_add_channel(call: CallbackQuery, state: FSMContext):
    await state.clear()
    await state.set_state(AddChannel.channel_id)
    await call.message.edit_text(
        "📡 Пришлите <b>ID канала</b> (например, <code>-1001234567890</code>).\n"
        "Бот должен быть админом этого канала.",
        reply_markup=back_kb(),
    )
    await call.answer()


@panel_router.message(AddChannel.channel_id)
async def process_channel_id(message: Message, state: FSMContext):
    try:
        channel_id = int(message.text.strip())
    except ValueError:
        await message.answer("❌ ID должен быть числом:")
        return
    await state.update_data(channel_id=channel_id)
    await state.set_state(AddChannel.title)
    await message.answer("✏️ Пришлите <b>название</b> канала:")


@panel_router.message(AddChannel.title)
async def process_channel_title(message: Message, state: FSMContext):
    teams = await get_teams()
    if not teams:
        await state.clear()
        await message.answer("❌ Сначала добавьте хотя бы одну команду.", reply_markup=main_menu())
        return
    data = await state.get_data()
    linked = {t["chat_id"] for t in await get_linked_teams(data["channel_id"])}
    await state.update_data(title=message.text.strip(), selected=list(linked))
    await state.set_state(AddChannel.chats)
    await message.answer("Выберите чаты для пересылки:", reply_markup=channel_chats_kb(teams, linked))


@panel_router.callback_query(AddChannel.chats, F.data.startswith("cf_toggle:"))
async def cb_toggle_chat(call: CallbackQuery, state: FSMContext):
    data = await state.get_data()
    selected = set(data.get("selected", []))
    selected ^= {int(call.data.split(":")[1])}
    await state.update_data(selected=list(selected))
    await call.message.edit_reply_markup(reply_markup=channel_chats_kb(await get_teams(), selected))
    await call.answer()


@panel_router.callback_query(AddChannel.chats, F.data == "cf_done")
async def cb_channel_done(call: CallbackQuery, state: FSMContext):
    data = await state.get_data()
    selected = set(data.get("selected", []))
    await save_channel(data["channel_id"], data["title"], selected)
    await state.clear()
    await call.message.edit_text(f"✅ Канал привязан к чатам: {len(selected)}", reply_markup=main_menu())
    await call.answer()


async def show_channels(call: CallbackQuery):
    channels = await get_channels()
    if not channels:
        await call.message.edit_text("🔗 Каналов пока нет.", reply_markup=back_kb())
        return
    lines, buttons = [], []
    for ch in channels:
        names = ", ".join(esc(t["name"]) for t in await get_linked_teams(ch["channel_id"])) or "—"
        lines.append(f"📡 <b>{esc(ch['title'])}</b> (<code>{ch['channel_id']}</code>)\n   ↳ чаты: {names}")
        buttons.append((f"🗑 Отвязать {ch['title']}", f"ch_del:{ch['channel_id']}"))
    await call.message.edit_text("\n\n".join(lines), reply_markup=build_kb(buttons + [BACK]))


@panel_router.callback_query(F.data == "adm:channels")
async def cb_channels(call: CallbackQuery):
    await show_channels(call)
    await call.answer()


@panel_router.callback_query(F.data.startswith("ch_del:"))
async def cb_delete_channel(call: CallbackQuery):
    await delete_channel(int(call.data.split(":")[1]))
    await call.answer("🗑 Канал отвязан")
    await show_channels(call)


# =========================================================
#                   ПЕРЕСЫЛКА ПО ХЕШТЕГАМ
# =========================================================

# media_group_id -> части альбома, пока они долетают
_albums: dict[str, list[Message]] = {}


def has_hashtag(message: Message) -> bool:
    text = message.text or message.caption or ""
    entities = message.entities or message.caption_entities or []
    return any(
        e.type == "hashtag" and e.extract_from(text).lower() in ALLOWED_HASHTAGS for e in entities
    )


async def forward_posts(bot: Bot, posts: list[Message]):
    if not any(has_hashtag(p) for p in posts):
        return
    channel_id = posts[0].chat.id
    message_ids = sorted(p.message_id for p in posts)
    for team in await get_linked_teams(channel_id):
        try:
            await bot.copy_messages(
                chat_id=team["chat_id"], from_chat_id=channel_id, message_ids=message_ids
            )
        except Exception as e:
            logging.warning(f"Не удалось переслать пост в чат {team['chat_id']}: {e}")
        await asyncio.sleep(0.05)


async def flush_album(bot: Bot, group_id: str):
    await asyncio.sleep(ALBUM_WAIT)
    await forward_posts(bot, _albums.pop(group_id))


@channel_router.channel_post()
async def on_channel_post(message: Message, bot: Bot):
    group_id = message.media_group_id
    if not group_id:
        await forward_posts(bot, [message])
        return
    if group_id not in _albums:
        _albums[group_id] = []
        spawn(flush_album(bot, group_id))
    _albums[group_id].append(message)


# =========================================================
#                           MAIN
# =========================================================

async def main():
    logging.basicConfig(level=logging.INFO)
    if not BOT_TOKEN or not DATABASE_URL:
        raise RuntimeError("Задайте BOT_TOKEN и DATABASE_URL!")
    if not ADMIN_LOGIN or not ADMIN_PASSWORD:
        raise RuntimeError("Задайте ADMIN_LOGIN и ADMIN_PASSWORD!")

    bot = Bot(token=BOT_TOKEN, default=DefaultBotProperties(parse_mode=ParseMode.HTML))
    dp = Dispatcher(storage=MemoryStorage())
    dp.include_routers(common_router, auth_router, panel_router, channel_router)

    @dp.errors()
    async def on_error(event: ErrorEvent):
        logging.error("Необработанное исключение", exc_info=event.exception)
        return True

    await init_db()
    spawn(scheduler_loop(bot))

    await bot.delete_webhook(drop_pending_updates=True)
    logging.info("Бот запущен")
    await dp.start_polling(bot)


if __name__ == "__main__":
    asyncio.run(main())
