#!/usr/bin/env python3
"""
Pinterest -> Discord

Бот следит за публичными досками Pinterest и присылает новые арты в каналы
Discord. Работает на любом количестве серверов: каждый сервер настраивает
свои доски сам, чужие доски ему не видны.

Кто может управлять досками (/board ...):
  * владелец бота (везде);
  * участники с правом «Управление сервером» (в том числе владелец сервера
    и администраторы);
  * люди из списка менеджеров сервера. Список меняют только администраторы:
    /board managers add | remove | list.

Источник данных: виджет доски (до 50 последних пинов, рабочие ссылки на пины).

Что считается новым пином: у каждой доски хранится «водораздел» (watermark),
наибольший id пина, который бот уже видел. Новым считается только пин с
id больше водораздела, которого нет в списке уже отправленных. Поэтому старые
пины не приходят повторно, даже если окно из 50 пинов сдвинулось.

Одна и та же доска, привязанная к нескольким каналам или серверам, читается
с Pinterest один раз за цикл.

Настройки берутся из файла .env рядом со скриптом или из переменных окружения:
    DISCORD_TOKEN    токен бота (обязательно)
    POLL_MINUTES     как часто проверять доски, по умолчанию 15
    GUILD_ID         режим разработки: ID сервера (или несколько через запятую),
                     команды появятся только на них и сразу. Если не задан,
                     команды регистрируются глобально для всех серверов
                     (Discord может раскатывать их до часа).
    CLEAR_GUILD_ID   разовая очистка: ID серверов, где нужно удалить серверные
                     копии команд (например, после перехода с GUILD_ID на
                     глобальный режим, чтобы команды не дублировались).
                     После запуска переменную можно убрать.

Требуется discord.py 2.6 или новее.
"""
import asyncio
import html
import logging
import os
import re
import sqlite3
from pathlib import Path
from urllib.parse import unquote

import aiohttp
import discord
from discord import app_commands
from discord.ext import commands, tasks

if not hasattr(discord.ui, "LayoutView"):
    raise SystemExit("Нужен discord.py 2.6 или новее: pip install -U discord.py")

BASE = Path(__file__).resolve().parent
USER_AGENT = (
    "Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0 Mobile Safari/537.36"
)
PINTEREST_RED = 0xE60023
REQUEST_TIMEOUT = aiohttp.ClientTimeout(total=30)
IMAGE_TIMEOUT = aiohttp.ClientTimeout(total=15)
SEND_DELAY = 1.5         # пауза между сообщениями, чтобы не упереться в лимиты Discord
BOARD_DELAY = 2          # пауза между запросами к разным доскам
ADD_ATTEMPTS = 3         # попыток прочитать доску при 429 в /board add
DEFAULT_RETRY_WAIT = 30  # сколько ждать при 429, если нет заголовка Retry-After
MAX_RETRY_WAIT = 60      # потолок ожидания по Retry-After, секунд
FAIL_LIMIT = 6           # столько проверок подряд канал может быть недоступен, потом доска убирается
SEEN_KEEP = 2000         # сколько записей «уже отправлено» хранить на канал
NAME_MAX = 100           # максимальная длина подписи под артом
NO_MENTIONS = discord.AllowedMentions.none()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("pinbot")


# ---------- Настройки ----------

def load_env(path: Path) -> None:
    """Читает пары КЛЮЧ=значение из файла .env в переменные окружения."""
    if not path.exists():
        return
    for line in path.read_text("utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip("\"'"))


load_env(BASE / ".env")
POLL_MINUTES = max(1, int(os.getenv("POLL_MINUTES", "15")))


# ---------- База данных (SQLite) ----------

db = sqlite3.connect(BASE / "pinbot.db")
db.row_factory = sqlite3.Row
db.execute("PRAGMA journal_mode=WAL")  # устойчивее к внезапному завершению процесса
db.executescript(
    """
    CREATE TABLE IF NOT EXISTS boards(
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        url TEXT NOT NULL,
        name TEXT NOT NULL,
        channel_id INTEGER NOT NULL,
        UNIQUE(url, channel_id)
    );
    CREATE TABLE IF NOT EXISTS seen(
        channel_id INTEGER NOT NULL,
        pin_id TEXT NOT NULL,
        PRIMARY KEY(channel_id, pin_id)
    );
    CREATE TABLE IF NOT EXISTS managers(
        guild_id INTEGER NOT NULL,
        user_id INTEGER NOT NULL,
        PRIMARY KEY(guild_id, user_id)
    );
    """
)
# Миграции. watermark: 0 = ещё не вычислен (посчитается при первой проверке).
# guild_id: 0 = неизвестен (для старых строк заполнится при запуске по каналу).
# fail_count: сколько проверок подряд не удалось отправить в канал.
_board_cols = {r["name"] for r in db.execute("PRAGMA table_info(boards)")}
for _col, _ddl in (
    ("watermark", "INTEGER NOT NULL DEFAULT 0"),
    ("guild_id", "INTEGER NOT NULL DEFAULT 0"),
    ("fail_count", "INTEGER NOT NULL DEFAULT 0"),
):
    if _col not in _board_cols:
        db.execute(f"ALTER TABLE boards ADD COLUMN {_col} {_ddl}")
db.execute("CREATE INDEX IF NOT EXISTS boards_guild ON boards(guild_id)")
db.commit()


def mark_seen(channel_id: int, pin_ids: list[str]) -> None:
    """Запоминает, что эти пины уже обработаны в данном канале."""
    db.executemany(
        "INSERT OR IGNORE INTO seen(channel_id, pin_id) VALUES (?, ?)",
        [(channel_id, pid) for pid in pin_ids],
    )
    db.commit()


def seen_ids(channel_id: int) -> set[str]:
    rows = db.execute("SELECT pin_id FROM seen WHERE channel_id=?", (channel_id,))
    return {row[0] for row in rows}


def prune_seen() -> None:
    """Обрезает «уже отправлено» до последних SEEN_KEEP записей на канал.
    Старые пины всё равно отсекает водораздел, так что таблица не должна расти."""
    channels = db.execute("SELECT DISTINCT channel_id FROM boards").fetchall()
    for (cid,) in channels:
        db.execute(
            "DELETE FROM seen WHERE channel_id=? AND rowid NOT IN ("
            "SELECT rowid FROM seen WHERE channel_id=? ORDER BY rowid DESC LIMIT ?)",
            (cid, cid, SEEN_KEEP),
        )
    db.commit()


def set_watermark(b: dict, value: int) -> None:
    """Поднимает водораздел доски (вниз он никогда не двигается)."""
    if value <= b.get("watermark", 0):
        return
    b["watermark"] = value
    db.execute("UPDATE boards SET watermark=? WHERE id=?", (value, b["id"]))
    db.commit()


def numbered_boards(guild_id: int | None) -> list[tuple[int, sqlite3.Row]]:
    """Доски сервера с номерами 1..N по порядку добавления. Номер считается на
    лету и только в пределах сервера, поэтому после удалений пропусков нет."""
    rows = db.execute(
        "SELECT * FROM boards WHERE guild_id=? ORDER BY id", (guild_id,)
    ).fetchall()
    return list(enumerate(rows, start=1))


def board_number(guild_id: int, board_id: int) -> int:
    """Порядковый номер доски (1..N) на сервере по её внутреннему id."""
    return db.execute(
        "SELECT COUNT(*) FROM boards WHERE guild_id=? AND id<=?", (guild_id, board_id)
    ).fetchone()[0]


def delete_board(board_id: int) -> None:
    """Удаляет привязку. Если в канале больше нет досок, забывает и его пины."""
    row = db.execute("SELECT channel_id FROM boards WHERE id=?", (board_id,)).fetchone()
    if not row:
        return
    channel_id = row["channel_id"]
    db.execute("DELETE FROM boards WHERE id=?", (board_id,))
    still_used = db.execute(
        "SELECT 1 FROM boards WHERE channel_id=?", (channel_id,)
    ).fetchone()
    if not still_used:
        db.execute("DELETE FROM seen WHERE channel_id=?", (channel_id,))
    db.commit()


def purge_guild(guild_id: int) -> int:
    """Убирает все данные сервера: доски, их пины и менеджеров."""
    rows = db.execute("SELECT id FROM boards WHERE guild_id=?", (guild_id,)).fetchall()
    for r in rows:
        delete_board(r["id"])
    db.execute("DELETE FROM managers WHERE guild_id=?", (guild_id,))
    db.commit()
    return len(rows)


def register_failure(b: dict, reason: str) -> None:
    """Считает неудачную отправку в канал; после FAIL_LIMIT подряд убирает доску."""
    fails = b.get("fail_count", 0) + 1
    if fails >= FAIL_LIMIT:
        log.warning(
            "[%s] %s (%d проверок подряд), убираю доску из канала %s",
            b["name"], reason, fails, b["channel_id"],
        )
        delete_board(b["id"])
        return
    b["fail_count"] = fails
    db.execute("UPDATE boards SET fail_count=? WHERE id=?", (fails, b["id"]))
    db.commit()
    log.warning("[%s] %s (%d/%d)", b["name"], reason, fails, FAIL_LIMIT)


def reset_failures(b: dict) -> None:
    if b.get("fail_count", 0):
        b["fail_count"] = 0
        db.execute("UPDATE boards SET fail_count=0 WHERE id=?", (b["id"],))
        db.commit()


# ---------- Pinterest ----------
#
# Пин везде описывается словарём:
#   id          числовой идентификатор пина (строка из цифр)
#   key         путь картинки без размера: не меняется, даже если сменился id
#   link        ссылка на пин
#   image       адрес картинки
#   board_name  название доски

session: aiohttp.ClientSession | None = None
_image_cache: dict[str, str] = {}  # адрес миниатюры -> лучший адрес, на один цикл


class RateLimited(Exception):
    """Pinterest ответил 429. wait: сколько секунд просили подождать."""

    def __init__(self, wait: int) -> None:
        super().__init__(f"Pinterest ограничил запросы (429), подождать {wait} с")
        self.wait = wait


def retry_after(response: aiohttp.ClientResponse) -> int:
    """Секунды из заголовка Retry-After (с потолком), либо значение по умолчанию."""
    try:
        wait = int(response.headers.get("Retry-After", ""))
    except ValueError:
        wait = DEFAULT_RETRY_WAIT
    return max(1, min(wait, MAX_RETRY_WAIT))


def normalize(url: str) -> str:
    """Приводит ссылку к виду https://www.pinterest.com/пользователь/доска."""
    u = url.strip().split("?")[0].split("#")[0].rstrip("/")
    if u.endswith(".rss"):
        u = u[:-4]
    u = re.sub(
        r"^https?://([a-z0-9-]+\.)?pinterest\.[a-z.]+",
        "https://www.pinterest.com",
        u,
        flags=re.I,
    )
    m = re.fullmatch(r"https://www\.pinterest\.com/([^/]+)/([^/]+)", u)
    if not m or m.group(1).lower() == "pin":
        raise ValueError(
            "Нужна ссылка на доску вида https://www.pinterest.com/пользователь/доска/"
        )
    return u


def image_key(url: str) -> str:
    """Путь картинки без размера (236x, 736x и т.д.)."""
    return re.sub(r"^https?://i\.pinimg\.com/[^/]+/", "", url)


def parse_widget(data: dict) -> list[dict]:
    """Пины из JSON виджета доски, от новых к старым."""
    payload = data.get("data") or {}
    # название приходит с HTML-кодами (эмодзи вида &#10084;), раскодируем
    board_name = html.unescape((payload.get("board") or {}).get("name") or "").strip()

    pins = []
    for raw in payload.get("pins") or []:
        pid = str(raw.get("id") or "").strip()
        images = [i for i in (raw.get("images") or {}).values() if i.get("url")]
        if not pid.isdigit() or not images:
            continue
        image = max(images, key=lambda i: i.get("width", 0))["url"]
        pins.append(
            {
                "id": pid,
                "key": image_key(image),
                "link": f"https://www.pinterest.com/pin/{pid}/",
                "image": image,
                "board_name": board_name,
            }
        )

    # числовой ID растёт со временем сохранения пина на доску
    pins.sort(key=lambda p: int(p["id"]), reverse=True)
    return pins


def widget_url(board_url: str) -> str:
    """Адрес виджета для нормализованной ссылки на доску."""
    user, slug = board_url.split("pinterest.com/", 1)[1].split("/", 1)
    return (
        f"https://widgets.pinterest.com/v3/pidgets/boards/{user}/{slug}/pins/"
        "?page_size=50"
    )


async def fetch_pins(board_url: str, attempts: int = 1) -> list[dict]:
    """Пины доски из виджета. При 429 ждёт по Retry-After и повторяет
    до attempts раз, потом бросает RateLimited. Других источников нет."""
    for attempt in range(1, attempts + 1):
        async with session.get(widget_url(board_url), timeout=REQUEST_TIMEOUT) as r:
            if r.status == 429:
                wait = retry_after(r)
                data = None
            else:
                r.raise_for_status()
                data = await r.json(content_type=None)
        if data is None:
            if attempt == attempts:
                raise RateLimited(wait)
            log.warning("429, жду %d с (попытка %d/%d)", wait, attempt, attempts)
            await asyncio.sleep(wait)
            continue
        if data.get("status") != "success":
            raise RuntimeError(
                f"виджет ответил: {data.get('message') or data.get('status')}"
            )
        return parse_widget(data)
    raise RuntimeError("не удалось прочитать доску")  # недостижимо при attempts >= 1


async def best_image(url: str) -> str:
    """Ищет версию картинки в максимальном качестве вместо миниатюры.
    Результат запоминается на цикл: одна доска в нескольких каналах не
    проверяется повторно."""
    if "pinimg.com" not in url:
        return url
    if url in _image_cache:
        return _image_cache[url]
    result = url
    for size in ("originals", "736x", "564x"):
        candidate = re.sub(r"pinimg\.com/[^/]+/", f"pinimg.com/{size}/", url, count=1)
        try:
            async with session.head(
                candidate, allow_redirects=True, timeout=IMAGE_TIMEOUT
            ) as r:
                if r.status == 200:
                    result = candidate
                    break
        except (aiohttp.ClientError, asyncio.TimeoutError):
            pass
    _image_cache[url] = result
    return result


# ---------- Сообщение в Discord ----------

def make_layout(pin: dict, board_name: str) -> discord.ui.LayoutView:
    """Картинка, а под ней строка «Название доски · Открыть пин»."""
    # название задаёт менеджер сервера: экранируем разметку и упоминания
    safe_name = discord.utils.escape_mentions(discord.utils.escape_markdown(board_name))
    container = discord.ui.Container(
        discord.ui.MediaGallery(discord.MediaGalleryItem(pin["image"])),
        discord.ui.TextDisplay(f"{safe_name} · [Открыть пин]({pin['link']})"),
        accent_colour=PINTEREST_RED,
    )
    view = discord.ui.LayoutView(timeout=None)
    view.add_item(container)
    return view


# ---------- Бот и проверка досок ----------

class PinBot(commands.Bot):
    def __init__(self) -> None:
        super().__init__(
            command_prefix=commands.when_mentioned,
            intents=discord.Intents.default(),
            allowed_mentions=NO_MENTIONS,  # ни одно сообщение бота никого не пингует
            status=discord.Status.online,
            activity=discord.CustomActivity(name="/board"),
        )
        self.lock = asyncio.Lock()  # не даёт проверкам досок идти одновременно

    async def setup_hook(self) -> None:
        global session
        session = aiohttp.ClientSession(headers={"User-Agent": USER_AGENT})
        self.tree.add_command(board_group)
        await self.tree.sync()  # глобально, Discord может раскатывать до часа
        poll_loop.start()

    async def close(self) -> None:
        if session:
            await session.close()
        await super().close()


bot = PinBot()


async def get_channel(channel_id: int) -> discord.abc.Messageable:
    return bot.get_channel(channel_id) or await bot.fetch_channel(channel_id)


async def fill_guild_ids() -> None:
    """Старые доски (до мультисерверности) не знают свой сервер: узнаём по каналу."""
    rows = db.execute("SELECT id, channel_id FROM boards WHERE guild_id=0").fetchall()
    for row in rows:
        try:
            channel = await get_channel(row["channel_id"])
        except discord.HTTPException as e:
            log.warning("доска #%s: не узнать сервер по каналу %s (%s)",
                        row["id"], row["channel_id"], e)
            continue
        guild_id = getattr(getattr(channel, "guild", None), "id", 0)
        if guild_id:
            db.execute("UPDATE boards SET guild_id=? WHERE id=?", (guild_id, row["id"]))
    db.commit()


def is_known(pin: dict, seen: set[str]) -> bool:
    """Пин уже виден, если известен его id ИЛИ путь картинки."""
    return pin["id"] in seen or pin["key"] in seen


async def process(
    b: dict,
    pins: list[dict] | None = None,
    initial: bool = False,
    backfill: int = 0,
) -> int:
    """Отправляет в канал новые пины доски и возвращает их число.

    Новый пин: id больше водораздела доски и его нет в seen.
    При initial=True (доску только что добавили) старые пины лишь помечаются
    просмотренными, а отправляются только backfill самых свежих.
    Если пины не удалось получить, бросает исключение и ничего не помечает.
    Вызывать под bot.lock.
    """
    if pins is None:
        pins = await fetch_pins(b["url"])
    if not pins:
        return 0  # пустой ответ = «ничего нового»
    channel_id = b["channel_id"]
    seen = seen_ids(channel_id)
    top_id = max(int(p["id"]) for p in pins)

    if initial:
        fresh = [p for p in pins if not is_known(p, seen)]
        to_post = fresh[:backfill]
        mark_seen(channel_id, [x for p in fresh[backfill:] for x in (p["id"], p["key"])])
        set_watermark(b, top_id)  # всё, что есть на доске сейчас, уже учтено
    else:
        if b.get("watermark", 0) == 0:
            # Доска из старой версии: водораздел считаем по уже известным пинам.
            known = [int(p["id"]) for p in pins if is_known(p, seen)]
            if not known:
                log.warning(
                    "[%s] нет ни одного известного пина, ставлю водораздел на самый "
                    "свежий (%d) и ничего не шлю",
                    b["name"],
                    top_id,
                )
                set_watermark(b, top_id)
                return 0
            set_watermark(b, max(known))
        watermark = b["watermark"]
        to_post = [
            p for p in pins if int(p["id"]) > watermark and not is_known(p, seen)
        ]

    if not to_post:
        return 0

    channel = await get_channel(channel_id)
    sent = 0
    for pin in reversed(to_post):  # от старых к новым
        pin["image"] = await best_image(pin["image"])
        await channel.send(
            view=make_layout(pin, b["name"]), allowed_mentions=NO_MENTIONS
        )
        mark_seen(channel_id, [pin["id"], pin["key"]])
        set_watermark(b, int(pin["id"]))
        sent += 1
        await asyncio.sleep(SEND_DELAY)
    return sent


async def run_binding(b: dict, pins: list[dict]) -> int:
    """Обрабатывает одну привязку «доска -> канал» по уже полученным пинам.
    Ошибки Discord не прерывают цикл; недоступный канал со временем отключается."""
    try:
        # копии пинов: process меняет адрес картинки, а пины общие для привязок
        sent = await process(b, pins=[dict(p) for p in pins])
    except discord.Forbidden:
        register_failure(b, f"нет прав писать в канал {b['channel_id']}")
        return 0
    except discord.NotFound:
        register_failure(b, f"канал {b['channel_id']} не найден")
        return 0
    except Exception as e:
        log.error("[%s] ошибка: %s", b["name"], e)
        return 0
    if sent:
        reset_failures(b)
    return sent


async def poll_all(guild_id: int | None = None) -> int:
    """Проверяет доски (все или одного сервера) и возвращает число отправленных
    пинов. Каждая доска читается с Pinterest один раз, даже если привязана к
    нескольким каналам.

    При 429 ждёт по Retry-After и пропускает остаток цикла: ничего не
    помечается, новые пины остаются в окне виджета до следующей проверки."""
    total = 0
    async with bot.lock:
        _image_cache.clear()
        if guild_id is None:
            rows = db.execute("SELECT * FROM boards ORDER BY id").fetchall()
        else:
            rows = db.execute(
                "SELECT * FROM boards WHERE guild_id=? ORDER BY id", (guild_id,)
            ).fetchall()
        by_url: dict[str, list[dict]] = {}
        for row in rows:
            by_url.setdefault(row["url"], []).append(dict(row))

        for url, bindings in by_url.items():
            try:
                pins = await fetch_pins(url)
            except RateLimited as e:
                log.warning("[%s] %s, пропускаю этот цикл", bindings[0]["name"], e)
                await asyncio.sleep(e.wait)
                break
            except Exception as e:
                log.error("[%s] ошибка: %s", bindings[0]["name"], e)
                await asyncio.sleep(BOARD_DELAY)
                continue
            for b in bindings:
                total += await run_binding(b, pins)
            await asyncio.sleep(BOARD_DELAY)
        prune_seen()
    if total:
        log.info("отправлено пинов: %d", total)
    return total


@tasks.loop(minutes=POLL_MINUTES)
async def poll_loop() -> None:
    try:
        await poll_all()
    except Exception:
        # необработанная ошибка остановила бы цикл навсегда
        log.exception("сбой цикла проверки, продолжу в следующий раз")


@poll_loop.before_loop
async def _wait_until_ready() -> None:
    await bot.wait_until_ready()
    await fill_guild_ids()


@bot.event
async def on_ready():
    log.info("Бот запущен: %s, серверов: %d", bot.user, len(bot.guilds))


@bot.event
async def on_guild_remove(guild: discord.Guild) -> None:
    """Бота убрали с сервера: забываем его доски, пины и менеджеров."""
    removed = purge_guild(guild.id)
    log.info("сервер %s: бот удалён, убрано досок: %d", guild.id, removed)


@bot.event
async def on_guild_channel_delete(channel: discord.abc.GuildChannel) -> None:
    """Канал удалён: его доски больше не нужны."""
    rows = db.execute("SELECT id FROM boards WHERE channel_id=?", (channel.id,)).fetchall()
    for r in rows:
        delete_board(r["id"])
    if rows:
        log.info("канал %s удалён, убрано досок: %d", channel.id, len(rows))


# ---------- Права ----------

async def can_manage(interaction: discord.Interaction) -> bool:
    """Владелец бота, право «Управление сервером» или менеджер из списка."""
    if interaction.guild_id is None:
        return False
    user = interaction.user
    if await bot.is_owner(user):
        return True
    if isinstance(user, discord.Member) and user.guild_permissions.manage_guild:
        return True
    row = db.execute(
        "SELECT 1 FROM managers WHERE guild_id=? AND user_id=?",
        (interaction.guild_id, user.id),
    ).fetchone()
    return row is not None


async def is_guild_admin(interaction: discord.Interaction) -> bool:
    """Владелец бота или администратор сервера (владелец сервера тоже им считается)."""
    if interaction.guild_id is None:
        return False
    user = interaction.user
    if await bot.is_owner(user):
        return True
    return isinstance(user, discord.Member) and user.guild_permissions.administrator


# default_member_permissions у команд не ставим: иначе менеджеры из списка не
# увидели бы их. Проверка идёт при вызове, а сервер при желании может
# ограничить команды сам (Настройки сервера -> Интеграции).

class BoardGroup(app_commands.Group):
    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if await can_manage(interaction):
            return True
        await interaction.response.send_message(
            "Эти команды доступны участникам с правом «Управление сервером» "
            "и менеджерам, которых назначил администратор.",
            ephemeral=True,
        )
        return False


class AdminGroup(app_commands.Group):
    async def interaction_check(self, interaction: discord.Interaction) -> bool:
        if await is_guild_admin(interaction):
            return True
        await interaction.response.send_message(
            "Список менеджеров могут менять только администраторы сервера.",
            ephemeral=True,
        )
        return False


board_group = BoardGroup(
    name="board",
    description="Управление досками Pinterest",
    guild_only=True,
)
managers_group = AdminGroup(
    name="managers",
    description="Кто ещё может управлять досками",
    parent=board_group,
)


def _guild_key(interaction: discord.Interaction):
    return interaction.guild_id


@bot.tree.error
async def on_app_error(
    interaction: discord.Interaction, error: app_commands.AppCommandError
) -> None:
    # CommandOnCooldown наследует CheckFailure, поэтому проверяем его первым
    if isinstance(error, app_commands.CommandOnCooldown):
        text = f"Не так быстро: повторите через {int(error.retry_after) + 1} с."
    elif isinstance(error, app_commands.CheckFailure):
        return  # ответ уже отправлен в interaction_check
    else:
        cause = getattr(error, "original", error)
        log.error("ошибка команды: %s", cause)
        if await bot.is_owner(interaction.user):
            text = f"Ошибка: {cause}"
        else:
            text = "Что-то пошло не так. Попробуйте позже."
    if interaction.response.is_done():
        await interaction.followup.send(text, ephemeral=True)
    else:
        await interaction.response.send_message(text, ephemeral=True)


# ---------- Команды управления досками ----------

async def board_autocomplete(interaction: discord.Interaction, current: str):
    if not await can_manage(interaction):
        return []
    query = current.lower()
    choices = []
    for n, row in numbered_boards(interaction.guild_id):
        label = f"#{n} {row['name']}"[:100]
        if query in label.lower() or query in row["url"].lower():
            # в value внутренний id: номер мог бы сместиться до выполнения команды
            choices.append(app_commands.Choice(name=label, value=f"id:{row['id']}"))
    return choices[:25]


@board_group.command(name="add", description="Добавить доску Pinterest в канал")
@app_commands.describe(
    url="Ссылка на публичную доску",
    channel="Куда присылать арты",
    name="Подпись под артом (по умолчанию название доски на Pinterest)",
    backfill="Сколько последних пинов прислать сразу (0-50)",
)
@app_commands.checks.cooldown(1, 10, key=_guild_key)
async def board_add(
    interaction: discord.Interaction,
    url: str,
    channel: discord.TextChannel,
    name: str | None = None,
    backfill: app_commands.Range[int, 0, 50] = 0,
) -> None:
    await interaction.response.defer(ephemeral=True)
    try:
        canon = normalize(url)
    except ValueError as e:
        await interaction.followup.send(str(e), ephemeral=True)
        return

    if channel.guild.id != interaction.guild_id:
        await interaction.followup.send(
            "Канал должен быть на этом сервере.", ephemeral=True
        )
        return

    perms = channel.permissions_for(interaction.guild.me)
    if not (perms.view_channel and perms.send_messages and perms.embed_links):
        await interaction.followup.send(
            f"У бота нет прав в {channel.mention}: нужны просмотр канала, "
            "отправка сообщений и встраивание ссылок.",
            ephemeral=True,
        )
        return

    # Доска создаётся только по полному снимку виджета: при 429 ретраи, потом отказ.
    try:
        pins = await fetch_pins(canon, attempts=ADD_ATTEMPTS)
    except RateLimited:
        await interaction.followup.send(
            "Pinterest временно ограничил запросы. Доска не добавлена, "
            "повторите через пару минут.",
            ephemeral=True,
        )
        return
    except Exception as e:
        await interaction.followup.send(
            f"Не удалось прочитать доску ({e}). Она точно публичная?", ephemeral=True
        )
        return
    if not pins:
        await interaction.followup.send(
            "Доска пуста или недоступна. Доска не добавлена, повторите позже.",
            ephemeral=True,
        )
        return

    custom = name.strip()[:NAME_MAX] if name else ""
    label = (
        custom
        or pins[0].get("board_name")
        or unquote(canon.rsplit("/", 1)[-1]).replace("-", " ")
    )[:NAME_MAX]
    try:
        cursor = db.execute(
            "INSERT INTO boards(url, name, channel_id, guild_id) VALUES (?, ?, ?, ?)",
            (canon, label, channel.id, interaction.guild_id),
        )
        db.commit()
    except sqlite3.IntegrityError:
        await interaction.followup.send(
            "Эта доска уже привязана к этому каналу.", ephemeral=True
        )
        return

    b = {
        "id": cursor.lastrowid,
        "url": canon,
        "name": label,
        "channel_id": channel.id,
        "guild_id": interaction.guild_id,
        "watermark": 0,
        "fail_count": 0,
    }
    try:
        async with bot.lock:
            sent = await process(b, pins=pins, initial=True, backfill=backfill)
    except discord.HTTPException as e:
        delete_board(b["id"])  # не оставляем наполовину настроенную доску
        await interaction.followup.send(
            f"Не удалось отправить сообщение в {channel.mention} ({e.text or e}). "
            "Доска не добавлена: проверьте права бота в канале и повторите.",
            ephemeral=True,
        )
        return
    await interaction.followup.send(
        f"Готово: доска «{label}» (#{board_number(interaction.guild_id, b['id'])}) "
        f"привязана к {channel.mention}. "
        f"Пинов получено: {len(pins)}, отправлено сразу: {sent}. "
        "Дальше буду присылать только новые.",
        ephemeral=True,
    )


@board_group.command(name="remove", description="Убрать доску")
@app_commands.describe(board="Какую доску убрать")
@app_commands.autocomplete(board=board_autocomplete)
async def board_remove(interaction: discord.Interaction, board: str) -> None:
    m = re.fullmatch(r"id:(\d+)", board.strip())
    if not m:
        await interaction.response.send_message(
            "Выберите доску из списка подсказок.", ephemeral=True
        )
        return
    # доска должна принадлежать этому серверу: чужие id не сработают
    row = db.execute(
        "SELECT * FROM boards WHERE id=? AND guild_id=?",
        (int(m.group(1)), interaction.guild_id),
    ).fetchone()
    if not row:
        await interaction.response.send_message("Такой доски нет.", ephemeral=True)
        return

    delete_board(row["id"])
    await interaction.response.send_message(
        f"Доска «{row['name']}» убрана.", ephemeral=True
    )


@board_group.command(name="list", description="Показать привязанные доски")
async def board_list(interaction: discord.Interaction) -> None:
    boards = numbered_boards(interaction.guild_id)
    if not boards:
        await interaction.response.send_message(
            "Пока нет ни одной доски. Добавьте через /board add.", ephemeral=True
        )
        return
    text = "\n".join(
        f"#{n} **{discord.utils.escape_markdown(row['name'])}** "
        f"→ <#{row['channel_id']}>\n{row['url']}"
        for n, row in boards
    )
    if len(text) > 1900:
        text = text[:1900] + "\n…"
    await interaction.response.send_message(text, ephemeral=True, suppress_embeds=True)


@board_group.command(
    name="test", description="Проверить, читается ли доска (ничего не отправляет)"
)
@app_commands.describe(url="Ссылка на доску")
@app_commands.checks.cooldown(1, 10, key=_guild_key)
async def board_test(interaction: discord.Interaction, url: str) -> None:
    await interaction.response.defer(ephemeral=True)
    try:
        pins = await fetch_pins(normalize(url), attempts=ADD_ATTEMPTS)
    except RateLimited:
        await interaction.followup.send(
            "Pinterest временно ограничил запросы (429). Повторите позже.",
            ephemeral=True,
        )
        return
    except Exception as e:
        await interaction.followup.send(f"Ошибка: {e}", ephemeral=True)
        return
    if not pins:
        await interaction.followup.send(
            "Доска прочиталась, но пинов в ней нет (или она недоступна).",
            ephemeral=True,
        )
        return

    latest = "\n".join(p["link"] for p in pins[:3])
    await interaction.followup.send(
        f"Всё в порядке. Пинов получено: {len(pins)}.\n"
        f"Три самых свежих:\n{latest}",
        ephemeral=True,
        suppress_embeds=True,
    )


@board_group.command(name="now", description="Проверить доски этого сервера прямо сейчас")
@app_commands.checks.cooldown(1, 60, key=_guild_key)
async def board_now(interaction: discord.Interaction) -> None:
    await interaction.response.defer(ephemeral=True)
    sent = await poll_all(interaction.guild_id)
    await interaction.followup.send(
        f"Проверка завершена, новых пинов: {sent}.", ephemeral=True
    )


# ---------- Менеджеры сервера (только администраторы) ----------

@managers_group.command(name="add", description="Дать человеку право управлять досками")
@app_commands.describe(user="Кого назначить менеджером")
async def managers_add(interaction: discord.Interaction, user: discord.Member) -> None:
    if user.bot:
        await interaction.response.send_message(
            "Ботов менеджерами назначать нельзя.", ephemeral=True
        )
        return
    cursor = db.execute(
        "INSERT OR IGNORE INTO managers(guild_id, user_id) VALUES (?, ?)",
        (interaction.guild_id, user.id),
    )
    db.commit()
    if cursor.rowcount == 0:
        text = f"{user.mention} уже в списке менеджеров."
    elif user.guild_permissions.manage_guild:
        text = (
            f"{user.mention} добавлен в список. Сейчас у него и так есть право "
            "«Управление сервером», но список сработает, если право заберут."
        )
    else:
        text = f"{user.mention} теперь может управлять досками."
    await interaction.response.send_message(text, ephemeral=True)


@managers_group.command(name="remove", description="Забрать у человека право управлять досками")
@app_commands.describe(user="Кого убрать из менеджеров")
async def managers_remove(interaction: discord.Interaction, user: discord.User) -> None:
    cursor = db.execute(
        "DELETE FROM managers WHERE guild_id=? AND user_id=?",
        (interaction.guild_id, user.id),
    )
    db.commit()
    if cursor.rowcount == 0:
        text = f"{user.mention} не было в списке менеджеров."
    else:
        text = (
            f"{user.mention} убран из менеджеров. Если у него есть право "
            "«Управление сервером», доски он по-прежнему сможет настраивать."
        )
    await interaction.response.send_message(text, ephemeral=True)


@managers_group.command(name="list", description="Показать менеджеров сервера")
async def managers_list(interaction: discord.Interaction) -> None:
    rows = db.execute(
        "SELECT user_id FROM managers WHERE guild_id=? ORDER BY rowid LIMIT 50",
        (interaction.guild_id,),
    ).fetchall()
    if not rows:
        text = (
            "Менеджеров в списке нет. Доски настраивают только участники "
            "с правом «Управление сервером»."
        )
    else:
        text = "Менеджеры (помимо обладателей права «Управление сервером»):\n" + "\n".join(
            f"<@{r['user_id']}>" for r in rows
        )
    await interaction.response.send_message(
        text, ephemeral=True, allowed_mentions=NO_MENTIONS
    )


# ---------- Запуск ----------

if __name__ == "__main__":
    token = os.getenv("DISCORD_TOKEN")
    if not token:
        raise SystemExit("Не задан DISCORD_TOKEN (файл .env или переменная окружения)")
    bot.run(token)
