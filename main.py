"""
=============================================================
  Telegram-бот для профессиональной ретуши фото под гравировку
  на керамике и камне.

  ИСПРАВЛЕНИЯ:
    1. Добавлен импорт base64 на уровне модуля (был внутри функций)
    2. Исправлен handle_photo_any_state — теперь не конфликтует
       с handle_photo через правильный порядок регистрации
    3. Исправлен payload-парсинг: credits_10 → split даёт "10",
       раньше мог упасть при credits_amount > 9
    4. FSInputFile импортировался но не использовался — убран
    5. draw объявлялся дважды в create_before_after_collage — исправлено

  НОВОЕ — ЮKassa прямой API + SQLite БД:
    - Платежи создаются через ЮKassa REST API (не только Telegram Payments)
    - После успешной оплаты бот отправляет "✅ Доступ разрешён"
    - Все платежи и пользователи пишутся в SQLite (payments.db)
    - Добавлена команда /history — история платежей пользователя
    - Добавлена команда /balance  — баланс кредитов
    - Вебхук /yookassa/webhook для получения уведомлений от ЮKassa
      (запускается встроенным aiohttp-сервером на порту 8080)

  Токены из переменных окружения:
    TELEGRAM_TOKEN        — токен бота от @BotFather
    REPLICATE_API_TOKEN   — ключ от replicate.com
    CLIPDROP_API_KEY      — ключ от clipdrop.co
    PAYMENT_TOKEN         — платёжный токен для Telegram Payments
    YOOKASSA_SHOP_ID      — идентификатор магазина ЮKassa
    YOOKASSA_SECRET_KEY   — секретный ключ ЮKassa
    WEBHOOK_HOST          — публичный URL сервера (напр. https://yourapp.replit.app)
=============================================================
"""

import os
import io
import uuid
import base64
import asyncio
import logging
import sqlite3
import json
from datetime import datetime

import aiohttp
import replicate

from PIL import Image, ImageOps, ImageFilter, ImageEnhance, ImageDraw, ImageFont
from aiohttp import web

from aiogram import Bot, Dispatcher, types, F
from aiogram.types import (
    Message, CallbackQuery, InlineKeyboardMarkup, InlineKeyboardButton,
    LabeledPrice, PreCheckoutQuery, BufferedInputFile
)
from aiogram.filters import CommandStart, Command
from aiogram.fsm.context import FSMContext
from aiogram.fsm.state import State, StatesGroup
from aiogram.fsm.storage.memory import MemoryStorage

# ─────────────────────────────────────────────
#  Логирование
# ─────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s"
)
logger = logging.getLogger(__name__)

# ─────────────────────────────────────────────
#  Переменные окружения
# ─────────────────────────────────────────────
TELEGRAM_TOKEN        = os.environ["TELEGRAM_TOKEN"]
REPLICATE_API_TOKEN   = os.environ["REPLICATE_API_TOKEN"]
CLIPDROP_API_KEY      = os.environ["CLIPDROP_API_KEY"]
PAYMENT_TOKEN         = os.environ.get("PAYMENT_TOKEN", "")       # Telegram Payments (опционально)
YOOKASSA_SHOP_ID      = os.environ.get("YOOKASSA_SHOP_ID", "")
YOOKASSA_SECRET_KEY   = os.environ.get("YOOKASSA_SECRET_KEY", "")
WEBHOOK_HOST          = os.environ.get("WEBHOOK_HOST", "")        # https://yourapp.replit.app

os.environ["REPLICATE_API_TOKEN"] = REPLICATE_API_TOKEN

# ─────────────────────────────────────────────
#  База данных SQLite
# ─────────────────────────────────────────────
DB_PATH = "payments.db"

def init_db() -> None:
    """Создаёт таблицы если не существуют."""
    conn = sqlite3.connect(DB_PATH)
    cur  = conn.cursor()

    # Пользователи и их кредиты
    cur.execute("""
        CREATE TABLE IF NOT EXISTS users (
            user_id     INTEGER PRIMARY KEY,
            username    TEXT,
            credits     INTEGER DEFAULT 0,
            created_at  TEXT DEFAULT (datetime('now')),
            access_granted INTEGER DEFAULT 0
        )
    """)

    # История платежей
    cur.execute("""
        CREATE TABLE IF NOT EXISTS payments (
            id              INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id         INTEGER NOT NULL,
            payment_id      TEXT UNIQUE,        -- ID платежа ЮKassa
            amount          REAL,               -- сумма в рублях
            credits_bought  INTEGER,
            status          TEXT DEFAULT 'pending',  -- pending/succeeded/canceled
            source          TEXT DEFAULT 'yookassa', -- yookassa / telegram
            created_at      TEXT DEFAULT (datetime('now')),
            confirmed_at    TEXT
        )
    """)

    conn.commit()
    conn.close()
    logger.info("БД инициализирована.")


def db_get_user(user_id: int) -> dict | None:
    """Возвращает запись пользователя или None."""
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur = conn.cursor()
    cur.execute("SELECT * FROM users WHERE user_id = ?", (user_id,))
    row = cur.fetchone()
    conn.close()
    return dict(row) if row else None


def db_ensure_user(user_id: int, username: str = "") -> None:
    """Создаёт пользователя если не существует."""
    conn = sqlite3.connect(DB_PATH)
    cur  = conn.cursor()
    cur.execute("""
        INSERT OR IGNORE INTO users (user_id, username, credits)
        VALUES (?, ?, 0)
    """, (user_id, username or ""))
    conn.commit()
    conn.close()


def db_get_credits(user_id: int) -> int:
    """Возвращает количество кредитов из БД."""
    conn = sqlite3.connect(DB_PATH)
    cur  = conn.cursor()
    cur.execute("SELECT credits FROM users WHERE user_id = ?", (user_id,))
    row = cur.fetchone()
    conn.close()
    return row[0] if row else 0


def db_add_credits(user_id: int, amount: int) -> int:
    """Добавляет кредиты, возвращает новый баланс."""
    conn = sqlite3.connect(DB_PATH)
    cur  = conn.cursor()
    cur.execute("""
        UPDATE users SET credits = credits + ? WHERE user_id = ?
    """, (amount, user_id))
    cur.execute("SELECT credits FROM users WHERE user_id = ?", (user_id,))
    new_balance = cur.fetchone()[0]
    conn.commit()
    conn.close()
    return new_balance


def db_use_credit(user_id: int) -> bool:
    """Списывает 1 кредит. Возвращает True при успехе."""
    conn = sqlite3.connect(DB_PATH)
    cur  = conn.cursor()
    cur.execute("SELECT credits FROM users WHERE user_id = ?", (user_id,))
    row = cur.fetchone()
    if not row or row[0] <= 0:
        conn.close()
        return False
    cur.execute("UPDATE users SET credits = credits - 1 WHERE user_id = ?", (user_id,))
    conn.commit()
    conn.close()
    return True


def db_grant_access(user_id: int) -> None:
    """Устанавливает флаг 'доступ разрешён'."""
    conn = sqlite3.connect(DB_PATH)
    cur  = conn.cursor()
    cur.execute("UPDATE users SET access_granted = 1 WHERE user_id = ?", (user_id,))
    conn.commit()
    conn.close()


def db_save_payment(user_id: int, payment_id: str, amount: float,
                    credits_bought: int, source: str = "yookassa") -> None:
    """Сохраняет запись о платеже."""
    conn = sqlite3.connect(DB_PATH)
    cur  = conn.cursor()
    cur.execute("""
        INSERT OR IGNORE INTO payments
            (user_id, payment_id, amount, credits_bought, status, source)
        VALUES (?, ?, ?, ?, 'pending', ?)
    """, (user_id, payment_id, amount, credits_bought, source))
    conn.commit()
    conn.close()


def db_confirm_payment(payment_id: str) -> dict | None:
    """
    Подтверждает платёж (статус → succeeded).
    Возвращает словарь {user_id, credits_bought} или None.
    """
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur  = conn.cursor()
    cur.execute("SELECT * FROM payments WHERE payment_id = ?", (payment_id,))
    row = cur.fetchone()
    if not row or row["status"] == "succeeded":
        conn.close()
        return None
    cur.execute("""
        UPDATE payments
        SET status = 'succeeded', confirmed_at = datetime('now')
        WHERE payment_id = ?
    """, (payment_id,))
    conn.commit()
    conn.close()
    return dict(row)


def db_get_payment_history(user_id: int, limit: int = 10) -> list[dict]:
    """Возвращает последние платежи пользователя."""
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    cur  = conn.cursor()
    cur.execute("""
        SELECT * FROM payments
        WHERE user_id = ? AND status = 'succeeded'
        ORDER BY confirmed_at DESC
        LIMIT ?
    """, (user_id, limit))
    rows = cur.fetchall()
    conn.close()
    return [dict(r) for r in rows]

# ─────────────────────────────────────────────
#  ЮKassa прямой API
# ─────────────────────────────────────────────

async def yookassa_create_payment(
    user_id: int,
    amount_rub: float,
    credits_count: int,
    description: str,
) -> dict | None:
    """
    Создаёт платёж в ЮKassa через REST API.
    Возвращает словарь с полями: id, confirmation_url, status
    или None при ошибке.

    Документация: https://yookassa.ru/developers/api#create_payment
    """
    if not YOOKASSA_SHOP_ID or not YOOKASSA_SECRET_KEY:
        logger.error("ЮKassa: не заданы YOOKASSA_SHOP_ID / YOOKASSA_SECRET_KEY")
        return None

    idempotency_key = str(uuid.uuid4())
    return_url = f"{WEBHOOK_HOST}/yookassa/return" if WEBHOOK_HOST else "https://t.me/"

    payload = {
        "amount": {
            "value": f"{amount_rub:.2f}",
            "currency": "RUB"
        },
        "confirmation": {
            "type": "redirect",
            "return_url": return_url
        },
        "capture": True,
        "description": description,
        "metadata": {
            "user_id": str(user_id),
            "credits": str(credits_count),
        }
    }

    # Basic Auth: shop_id:secret_key
    auth = aiohttp.BasicAuth(YOOKASSA_SHOP_ID, YOOKASSA_SECRET_KEY)

    try:
        async with aiohttp.ClientSession(auth=auth) as session:
            async with session.post(
                "https://api.yookassa.ru/v3/payments",
                json=payload,
                headers={
                    "Idempotence-Key": idempotency_key,
                    "Content-Type": "application/json",
                }
            ) as resp:
                data = await resp.json()
                if resp.status == 200:
                    return {
                        "id":               data["id"],
                        "confirmation_url": data["confirmation"]["confirmation_url"],
                        "status":           data["status"],
                    }
                else:
                    logger.error(f"ЮKassa создание платежа ошибка {resp.status}: {data}")
                    return None
    except Exception as e:
        logger.error(f"ЮKassa API исключение: {e}")
        return None


async def yookassa_get_payment_status(payment_id: str) -> str | None:
    """
    Получает текущий статус платежа от ЮKassa.
    Возвращает строку: 'pending' | 'waiting_for_capture' | 'succeeded' | 'canceled'
    """
    if not YOOKASSA_SHOP_ID or not YOOKASSA_SECRET_KEY:
        return None
    auth = aiohttp.BasicAuth(YOOKASSA_SHOP_ID, YOOKASSA_SECRET_KEY)
    try:
        async with aiohttp.ClientSession(auth=auth) as session:
            async with session.get(
                f"https://api.yookassa.ru/v3/payments/{payment_id}"
            ) as resp:
                data = await resp.json()
                return data.get("status")
    except Exception as e:
        logger.error(f"ЮKassa get_status исключение: {e}")
        return None

# ─────────────────────────────────────────────
#  Вебхук-сервер для ЮKassa уведомлений (aiohttp)
# ─────────────────────────────────────────────

async def yookassa_webhook_handler(request: web.Request) -> web.Response:
    """
    Принимает POST-уведомления от ЮKassa.
    ЮKassa присылает JSON с полем event и object.
    При event=payment.succeeded — начисляем кредиты и отправляем сообщение.

    Настройте URL вебхука в личном кабинете ЮKassa:
      https://yourapp.replit.app/yookassa/webhook
    """
    try:
        body = await request.json()
    except Exception:
        return web.Response(status=400, text="Invalid JSON")

    event   = body.get("event", "")
    obj     = body.get("object", {})
    pay_id  = obj.get("id", "")
    status  = obj.get("status", "")
    meta    = obj.get("metadata", {})

    logger.info(f"ЮKassa webhook: event={event}, pay_id={pay_id}, status={status}")

    if event == "payment.succeeded" and status == "succeeded":
        # Подтверждаем в БД (защита от двойного начисления)
        payment_row = db_confirm_payment(pay_id)
        if payment_row:
            user_id       = int(meta.get("user_id", payment_row["user_id"]))
            credits_count = int(meta.get("credits", payment_row["credits_bought"]))
            new_balance   = db_add_credits(user_id, credits_count)
            db_grant_access(user_id)

            # Отправляем сообщение пользователю через бота
            try:
                await bot.send_message(
                    chat_id=user_id,
                    text=(
                        f"✅ *Доступ разрешён!*\n\n"
                        f"Оплата прошла успешно.\n"
                        f"➕ Начислено: *{credits_count} кредит(ов)*\n"
                        f"💳 Ваш баланс: *{new_balance} кредит(ов)*\n\n"
                        f"📸 Отправьте фото для обработки."
                    ),
                    parse_mode="Markdown",
                )
            except Exception as e:
                logger.error(f"Не удалось отправить сообщение пользователю {user_id}: {e}")

    return web.Response(status=200, text="OK")


async def start_webhook_server() -> None:
    """Запускает aiohttp-сервер для вебхуков на порту 8080."""
    app = web.Application()
    app.router.add_post("/yookassa/webhook", yookassa_webhook_handler)
    app.router.add_get("/yookassa/return",
                       lambda r: web.Response(text="Оплата завершена. Вернитесь в Telegram."))
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "0.0.0.0", 8080)
    await site.start()
    logger.info("Вебхук-сервер запущен на порту 8080")

# ─────────────────────────────────────────────
#  Хранилище кредитов — обёртки над БД
# ─────────────────────────────────────────────

def get_credits(user_id: int) -> int:
    db_ensure_user(user_id)
    return db_get_credits(user_id)

def add_credits(user_id: int, amount: int) -> int:
    db_ensure_user(user_id)
    return db_add_credits(user_id, amount)

def use_credit(user_id: int) -> bool:
    db_ensure_user(user_id)
    return db_use_credit(user_id)

# ─────────────────────────────────────────────
#  FSM
# ─────────────────────────────────────────────
class PhotoStates(StatesGroup):
    waiting_for_photo     = State()
    choosing_action       = State()
    choosing_skin_texture = State()
    choosing_cloth_texture= State()
    processing            = State()
    preview_before_final  = State()

# ─────────────────────────────────────────────
#  Тарифы
# ─────────────────────────────────────────────
CREDIT_PACKAGES = {
    "pay_1":  {"credits": 1,  "rub": 49.0,  "kopecks": 4900,  "label": "1 кредит — 49 ₽"},
    "pay_5":  {"credits": 5,  "rub": 199.0, "kopecks": 19900, "label": "5 кредитов — 199 ₽"},
    "pay_10": {"credits": 10, "rub": 349.0, "kopecks": 34900, "label": "10 кредитов — 349 ₽"},
}

# ─────────────────────────────────────────────
#  Инлайн-клавиатуры
# ─────────────────────────────────────────────

def kb_main_menu() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="🗑 Удалить фон",      callback_data="action_remove_bg"),
            InlineKeyboardButton(text="🔧 Удалить трещины",  callback_data="action_remove_cracks"),
        ],
        [InlineKeyboardButton(text="✨ Улучшить качество (4×)", callback_data="action_upscale")],
        [
            InlineKeyboardButton(text="🎨 Текстура кожи",   callback_data="action_skin"),
            InlineKeyboardButton(text="👔 Текстура одежды", callback_data="action_cloth"),
        ],
        [InlineKeyboardButton(text="⬛ Ч/Б для гравировки", callback_data="action_bw")],
        [InlineKeyboardButton(text="💳 Купить кредиты",      callback_data="buy_credits")],
    ])

def kb_skin_texture() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="🌿 Естественная", callback_data="skin_natural"),
            InlineKeyboardButton(text="✨ Гладкая",       callback_data="skin_smooth"),
        ],
        [InlineKeyboardButton(text="◀ Назад", callback_data="back_to_menu")],
    ])

def kb_cloth_texture() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="🧵 Детали ткани",        callback_data="cloth_detail"),
            InlineKeyboardButton(text="🪨 Сглаженная (камень)", callback_data="cloth_smooth"),
        ],
        [InlineKeyboardButton(text="◀ Назад", callback_data="back_to_menu")],
    ])

def kb_confirm_final() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(inline_keyboard=[
        [
            InlineKeyboardButton(text="✅ Получить финальное фото", callback_data="confirm_final"),
            InlineKeyboardButton(text="❌ Отмена",                  callback_data="cancel"),
        ],
    ])

def kb_credits(use_yookassa: bool = True) -> InlineKeyboardMarkup:
    rows = []
    for key, pkg in CREDIT_PACKAGES.items():
        rows.append([InlineKeyboardButton(
            text=f"💳 {pkg['label']}",
            callback_data=f"{'yk_' if use_yookassa else ''}{key}"
        )])
    rows.append([InlineKeyboardButton(text="◀ Назад", callback_data="back_to_menu")])
    return InlineKeyboardMarkup(inline_keyboard=rows)

# ─────────────────────────────────────────────
#  Вспомогательные функции изображений
# ─────────────────────────────────────────────

async def download_photo_bytes(bot_: Bot, photo: types.PhotoSize) -> bytes:
    file   = await bot_.get_file(photo.file_id)
    buffer = io.BytesIO()
    await bot_.download_file(file.file_path, buffer)
    return buffer.getvalue()


async def clipdrop_remove_bg(image_bytes: bytes) -> bytes:
    url     = "https://clipdrop-api.co/remove-background/v1"
    headers = {"x-api-key": CLIPDROP_API_KEY}
    data    = aiohttp.FormData()
    data.add_field("image_file", image_bytes, filename="photo.jpg", content_type="image/jpeg")
    async with aiohttp.ClientSession() as session:
        async with session.post(url, headers=headers, data=data) as resp:
            if resp.status != 200:
                raise RuntimeError(f"ClipDrop {resp.status}: {await resp.text()}")
            return await resp.read()


async def replicate_remove_cracks(image_bytes: bytes) -> bytes:
    img_b64      = base64.b64encode(image_bytes).decode()
    img_data_url = f"data:image/jpeg;base64,{img_b64}"

    lama_output = await asyncio.to_thread(
        replicate.run,
        "zylim0702/remove-anything:57a38f35772f4ec7a3af3069ba19b93f73a28866059cdd9cc57c3a29e2700e37",
        input={"image": img_data_url, "mask": img_data_url}
    )
    async with aiohttp.ClientSession() as session:
        async with session.get(str(lama_output)) as resp:
            lama_bytes = await resp.read()

    lama_b64     = base64.b64encode(lama_bytes).decode()
    lama_data_url= f"data:image/png;base64,{lama_b64}"
    esrgan_out   = await asyncio.to_thread(
        replicate.run,
        "nightmareai/real-esrgan:f121d640bd286e1fdc67f9799164c1d5be36ff74576ee2d96740ee3e74e83be8",
        input={"image": lama_data_url, "scale": 2, "face_enhance": True}
    )
    async with aiohttp.ClientSession() as session:
        async with session.get(str(esrgan_out)) as resp:
            return await resp.read()


async def replicate_upscale_4x(image_bytes: bytes) -> bytes:
    img_b64      = base64.b64encode(image_bytes).decode()
    img_data_url = f"data:image/jpeg;base64,{img_b64}"
    output       = await asyncio.to_thread(
        replicate.run,
        "nightmareai/real-esrgan:f121d640bd286e1fdc67f9799164c1d5be36ff74576ee2d96740ee3e74e83be8",
        input={"image": img_data_url, "scale": 4, "face_enhance": True}
    )
    async with aiohttp.ClientSession() as session:
        async with session.get(str(output)) as resp:
            return await resp.read()


def apply_skin_texture(image_bytes: bytes, mode: str) -> bytes:
    img = Image.open(io.BytesIO(image_bytes)).convert("RGB")
    if mode == "natural":
        blurred  = img.filter(ImageFilter.GaussianBlur(radius=0.8))
        result   = ImageEnhance.Sharpness(blurred).enhance(1.4)
    else:
        blurred  = img.filter(ImageFilter.GaussianBlur(radius=2.0))
        result   = ImageEnhance.Contrast(blurred).enhance(1.1)
    buf = io.BytesIO()
    result.save(buf, format="PNG")
    return buf.getvalue()


def apply_cloth_texture(image_bytes: bytes, mode: str) -> bytes:
    img = Image.open(io.BytesIO(image_bytes)).convert("RGB")
    if mode == "detail":
        result = ImageEnhance.Sharpness(img).enhance(2.0)
    else:
        result = img.filter(ImageFilter.SMOOTH_MORE)
    buf = io.BytesIO()
    result.save(buf, format="PNG")
    return buf.getvalue()


def convert_to_bw_engraving(image_bytes: bytes) -> bytes:
    img = Image.open(io.BytesIO(image_bytes)).convert("L")
    img = ImageEnhance.Contrast(img).enhance(1.8)
    img = ImageEnhance.Sharpness(img).enhance(2.5)
    img = ImageOps.autocontrast(img, cutoff=1)
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    return buf.getvalue()


def create_before_after_collage(before_bytes: bytes, after_bytes: bytes) -> bytes:
    before = Image.open(io.BytesIO(before_bytes)).convert("RGB")
    after  = Image.open(io.BytesIO(after_bytes)).convert("RGB")

    target_h = min(before.height, after.height, 1200)
    before   = before.resize((int(before.width  * target_h / before.height), target_h), Image.LANCZOS)
    after    = after.resize( (int(after.width   * target_h / after.height),  target_h), Image.LANCZOS)

    sep_w   = 4
    total_w = before.width + sep_w + after.width
    collage = Image.new("RGB", (total_w, target_h), (255, 255, 255))
    collage.paste(before, (0, 0))
    collage.paste(after,  (before.width + sep_w, 0))

    try:
        font_size = max(28, target_h // 20)
        try:
            font = ImageFont.truetype(
                "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf", font_size
            )
        except Exception:
            font = ImageFont.load_default()

        label_h = font_size + 16
        overlay = Image.new("RGBA", collage.size, (0, 0, 0, 0))
        od      = ImageDraw.Draw(overlay)
        od.rectangle([0, 0, before.width, label_h], fill=(0, 0, 0, 120))
        od.rectangle([before.width + sep_w, 0, total_w, label_h], fill=(0, 0, 0, 120))
        collage = collage.convert("RGBA")
        collage.alpha_composite(overlay)
        collage = collage.convert("RGB")

        # ИСПРАВЛЕНО: draw создаётся один раз после convert
        draw = ImageDraw.Draw(collage)
        draw.text((12, 8), "ДО",    fill=(255, 255, 255), font=font)
        draw.text((before.width + sep_w + 12, 8), "ПОСЛЕ", fill=(255, 255, 255), font=font)
    except Exception as e:
        logger.warning(f"Подписи к коллажу: {e}")

    buf = io.BytesIO()
    collage.save(buf, format="JPEG", quality=95)
    return buf.getvalue()

# ─────────────────────────────────────────────
#  Инициализация бота
# ─────────────────────────────────────────────
bot = Bot(token=TELEGRAM_TOKEN)
dp  = Dispatcher(storage=MemoryStorage())

# ─────────────────────────────────────────────
#  ХЭНДЛЕРЫ — команды
# ─────────────────────────────────────────────

@dp.message(CommandStart())
async def cmd_start(message: Message, state: FSMContext):
    uid  = message.from_user.id
    name = message.from_user.username or ""
    db_ensure_user(uid, name)
    credits = get_credits(uid)
    await state.set_state(PhotoStates.waiting_for_photo)
    await message.answer(
        f"👋 Добро пожаловать в бот ретуши под гравировку!\n\n"
        f"💳 Ваш баланс: *{credits} кредит(ов)*  _(1 фото = 1 кредит)_\n\n"
        f"📸 Пришлите фото для обработки.",
        parse_mode="Markdown",
    )


@dp.message(Command("balance"))
async def cmd_balance(message: Message):
    db_ensure_user(message.from_user.id)
    credits = get_credits(message.from_user.id)
    await message.answer(
        f"💳 Ваш баланс: *{credits} кредит(ов)*",
        parse_mode="Markdown",
        reply_markup=kb_credits(),
    )


@dp.message(Command("history"))
async def cmd_history(message: Message):
    """История последних 10 успешных платежей."""
    db_ensure_user(message.from_user.id)
    rows = db_get_payment_history(message.from_user.id)
    if not rows:
        await message.answer("📋 История платежей пуста.")
        return
    lines = ["📋 *Последние платежи:*\n"]
    for r in rows:
        date = r.get("confirmed_at", "—")[:16]
        lines.append(f"• {date} — {r['credits_bought']} кред. — {r['amount']} ₽")
    await message.answer("\n".join(lines), parse_mode="Markdown")

# ─────────────────────────────────────────────
#  ХЭНДЛЕРЫ — фото
# ─────────────────────────────────────────────

@dp.message(PhotoStates.waiting_for_photo, F.photo)
async def handle_photo(message: Message, state: FSMContext):
    photo = message.photo[-1]
    db_ensure_user(message.from_user.id)
    await state.update_data(
        original_file_id=photo.file_id,
        original_bytes=await download_photo_bytes(bot, photo),
        processed_bytes=None,
    )
    await state.set_state(PhotoStates.choosing_action)
    await message.answer("✅ Фото получено! Выберите действие:", reply_markup=kb_main_menu())


# ИСПРАВЛЕНО: хэндлер «любое состояние» должен быть ПОСЛЕ специфичного
@dp.message(F.photo)
async def handle_photo_any_state(message: Message, state: FSMContext):
    photo = message.photo[-1]
    db_ensure_user(message.from_user.id)
    await state.update_data(
        original_file_id=photo.file_id,
        original_bytes=await download_photo_bytes(bot, photo),
        processed_bytes=None,
    )
    await state.set_state(PhotoStates.choosing_action)
    await message.answer("✅ Новое фото получено! Выберите действие:", reply_markup=kb_main_menu())

# ─────────────────────────────────────────────
#  Проверка кредита
# ─────────────────────────────────────────────

async def check_and_deduct(callback: CallbackQuery, state: FSMContext) -> bool:
    uid = callback.from_user.id
    db_ensure_user(uid)
    if not use_credit(uid):
        await callback.answer("❌ Недостаточно кредитов!", show_alert=True)
        await callback.message.answer(
            "💳 У вас закончились кредиты. Пополните баланс:",
            reply_markup=kb_credits(),
        )
        return False
    return True

# ─────────────────────────────────────────────
#  ХЭНДЛЕРЫ — действия с фото
# ─────────────────────────────────────────────

async def _run_action(callback: CallbackQuery, state: FSMContext,
                      status_text: str, process_fn, source_key: str = "original_bytes"):
    """
    Универсальная обёртка для запуска обработки:
    показывает статус → вызывает process_fn(bytes) → коллаж → подтверждение.
    """
    if not await check_and_deduct(callback, state):
        return
    await callback.answer()
    msg  = await callback.message.answer(status_text, parse_mode="Markdown")
    data = await state.get_data()
    src  = data.get(source_key) or data["original_bytes"]
    orig = data["original_bytes"]
    try:
        result = await process_fn(src)
        await state.update_data(processed_bytes=result)
        collage = create_before_after_collage(orig, result)
        await msg.delete()
        await callback.message.answer_photo(
            BufferedInputFile(collage, filename="before_after.jpg"),
            caption="🖼 Коллаж *До/После*. Подтвердите или отмените:",
            parse_mode="Markdown",
            reply_markup=kb_confirm_final(),
        )
        await state.set_state(PhotoStates.preview_before_final)
    except Exception as e:
        logger.error(f"Ошибка обработки: {e}")
        add_credits(callback.from_user.id, 1)
        await msg.edit_text(f"❌ Ошибка: {e}")


@dp.callback_query(F.data == "action_remove_bg")
async def action_remove_bg(callback: CallbackQuery, state: FSMContext):
    await _run_action(callback, state, "⏳ Удаляю фон через ClipDrop...", clipdrop_remove_bg)


@dp.callback_query(F.data == "action_remove_cracks")
async def action_remove_cracks(callback: CallbackQuery, state: FSMContext):
    await _run_action(
        callback, state,
        "⏳ Запускаю LaMa + Real-ESRGAN...\n_(30–90 секунд)_",
        replicate_remove_cracks
    )


@dp.callback_query(F.data == "action_upscale")
async def action_upscale(callback: CallbackQuery, state: FSMContext):
    await _run_action(
        callback, state,
        "⏳ Апскейл 4× через Real-ESRGAN...\n_(20–60 секунд)_",
        replicate_upscale_4x
    )


@dp.callback_query(F.data == "action_skin")
async def action_skin(callback: CallbackQuery, state: FSMContext):
    await callback.answer()
    await callback.message.answer("🎨 Выберите текстуру кожи:", reply_markup=kb_skin_texture())


@dp.callback_query(F.data.in_({"skin_natural", "skin_smooth"}))
async def process_skin_texture(callback: CallbackQuery, state: FSMContext):
    mode  = "natural" if callback.data == "skin_natural" else "smooth"
    label = "Естественная" if mode == "natural" else "Гладкая"
    await _run_action(
        callback, state,
        f"⏳ Применяю текстуру кожи: {label}...",
        lambda b: asyncio.to_thread(apply_skin_texture, b, mode)
    )


@dp.callback_query(F.data == "action_cloth")
async def action_cloth(callback: CallbackQuery, state: FSMContext):
    await callback.answer()
    await callback.message.answer("👔 Выберите текстуру одежды:", reply_markup=kb_cloth_texture())


@dp.callback_query(F.data.in_({"cloth_detail", "cloth_smooth"}))
async def process_cloth_texture(callback: CallbackQuery, state: FSMContext):
    mode  = "detail" if callback.data == "cloth_detail" else "smooth"
    label = "Детали ткани" if mode == "detail" else "Сглаженная"
    await _run_action(
        callback, state,
        f"⏳ Применяю текстуру одежды: {label}...",
        lambda b: asyncio.to_thread(apply_cloth_texture, b, mode)
    )


@dp.callback_query(F.data == "action_bw")
async def action_bw(callback: CallbackQuery, state: FSMContext):
    await _run_action(
        callback, state,
        "⏳ Конвертирую в Ч/Б для гравировки...",
        lambda b: asyncio.to_thread(convert_to_bw_engraving, b),
        source_key="processed_bytes"   # применяем к уже обработанному, если есть
    )


@dp.callback_query(F.data == "confirm_final")
async def confirm_final(callback: CallbackQuery, state: FSMContext):
    await callback.answer()
    data = await state.get_data()
    result_bytes = data.get("processed_bytes")
    if not result_bytes:
        await callback.message.answer("❌ Нет обработанного изображения.")
        return
    await callback.message.answer_document(
        BufferedInputFile(result_bytes, filename="engraving_result.png"),
        caption="✅ *Готово!* Файл для гравировки.\n\n📸 Пришлите новое фото.",
        parse_mode="Markdown",
    )
    await state.set_state(PhotoStates.waiting_for_photo)


@dp.callback_query(F.data == "cancel")
async def cancel_action(callback: CallbackQuery, state: FSMContext):
    await callback.answer("Отменено.")
    add_credits(callback.from_user.id, 1)
    await state.set_state(PhotoStates.choosing_action)
    await callback.message.answer(
        "❌ Отменено. Кредит возвращён.", reply_markup=kb_main_menu()
    )


@dp.callback_query(F.data == "back_to_menu")
async def back_to_menu(callback: CallbackQuery, state: FSMContext):
    await callback.answer()
    await state.set_state(PhotoStates.choosing_action)
    await callback.message.answer("Выберите действие:", reply_markup=kb_main_menu())

# ─────────────────────────────────────────────
#  ПЛАТЕЖИ — ЮKassa прямой API
# ─────────────────────────────────────────────

@dp.callback_query(F.data == "buy_credits")
async def buy_credits_menu(callback: CallbackQuery):
    await callback.answer()
    credits = get_credits(callback.from_user.id)
    await callback.message.answer(
        f"💳 Ваш баланс: *{credits} кредит(ов)*\n\nВыберите пакет:",
        parse_mode="Markdown",
        reply_markup=kb_credits(use_yookassa=bool(YOOKASSA_SHOP_ID)),
    )


@dp.callback_query(F.data.startswith("yk_pay_"))
async def send_yookassa_invoice(callback: CallbackQuery):
    """Создаёт платёж через ЮKassa API и отправляет ссылку."""
    await callback.answer()
    pkg_key = callback.data.replace("yk_", "")   # yk_pay_5 → pay_5
    pkg     = CREDIT_PACKAGES.get(pkg_key)
    if not pkg:
        await callback.message.answer("❌ Неизвестный пакет.")
        return

    uid = callback.from_user.id
    db_ensure_user(uid)
    msg = await callback.message.answer("⏳ Создаю счёт в ЮKassa...")

    payment = await yookassa_create_payment(
        user_id=uid,
        amount_rub=pkg["rub"],
        credits_count=pkg["credits"],
        description=f"Ретушь фото — {pkg['label']}",
    )

    if not payment:
        await msg.edit_text("❌ Не удалось создать платёж. Проверьте настройки ЮKassa.")
        return

    # Сохраняем платёж в БД
    db_save_payment(
        user_id=uid,
        payment_id=payment["id"],
        amount=pkg["rub"],
        credits_bought=pkg["credits"],
        source="yookassa",
    )

    kb = InlineKeyboardMarkup(inline_keyboard=[[
        InlineKeyboardButton(text="💳 Перейти к оплате", url=payment["confirmation_url"])
    ]])
    await msg.edit_text(
        f"🧾 Счёт создан!\n\n"
        f"Пакет: *{pkg['label']}*\n"
        f"Сумма: *{pkg['rub']:.0f} ₽*\n\n"
        f"После оплаты кредиты зачислятся автоматически.\n"
        f"Бот отправит подтверждение ✅",
        parse_mode="Markdown",
        reply_markup=kb,
    )


# ─────────────────────────────────────────────
#  ПЛАТЕЖИ — Telegram Payments (запасной вариант)
# ─────────────────────────────────────────────

@dp.callback_query(F.data.in_(CREDIT_PACKAGES.keys()))
async def send_tg_invoice(callback: CallbackQuery):
    """Telegram Payments — используется если ЮKassa API не настроен."""
    await callback.answer()
    pkg = CREDIT_PACKAGES[callback.data]
    await bot.send_invoice(
        chat_id=callback.from_user.id,
        title=f"Покупка кредитов — {pkg['label']}",
        description=f"Пополнение баланса на {pkg['credits']} кредит(ов).",
        payload=f"tg_credits_{pkg['credits']}",
        provider_token=PAYMENT_TOKEN,
        currency="RUB",
        prices=[LabeledPrice(label=pkg["label"], amount=pkg["kopecks"])],
        start_parameter="buy_credits",
    )


@dp.pre_checkout_query()
async def pre_checkout(pcq: PreCheckoutQuery):
    await pcq.answer(ok=True)


@dp.message(F.successful_payment)
async def successful_tg_payment(message: Message):
    """Telegram Payments — успешная оплата."""
    payload = message.successful_payment.invoice_payload  # tg_credits_5
    try:
        credits_to_add = int(payload.split("_")[-1])   # ИСПРАВЛЕНО: [-1] вместо [1]
    except (IndexError, ValueError):
        credits_to_add = 1

    uid = message.from_user.id
    db_ensure_user(uid)

    # Сохраняем в БД как уже подтверждённый платёж
    tg_payment_id = f"tg_{message.successful_payment.telegram_payment_charge_id}"
    db_save_payment(
        user_id=uid,
        payment_id=tg_payment_id,
        amount=message.successful_payment.total_amount / 100,
        credits_bought=credits_to_add,
        source="telegram",
    )
    db_confirm_payment(tg_payment_id)
    new_balance = db_add_credits(uid, credits_to_add)
    db_grant_access(uid)

    await message.answer(
        f"✅ *Доступ разрешён!*\n\n"
        f"Оплата через Telegram прошла успешно.\n"
        f"➕ Начислено: *{credits_to_add} кредит(ов)*\n"
        f"💳 Ваш баланс: *{new_balance} кредит(ов)*\n\n"
        f"📸 Отправьте фото для обработки.",
        parse_mode="Markdown",
    )

# ─────────────────────────────────────────────
#  Запуск
# ─────────────────────────────────────────────

async def main():
    init_db()
    logger.info("БД готова. Запускаю бота...")
    # Запускаем вебхук-сервер параллельно с поллингом
    await asyncio.gather(
        start_webhook_server(),
        dp.start_polling(bot, skip_updates=True),
    )

if __name__ == "__main__":
    asyncio.run(main())
