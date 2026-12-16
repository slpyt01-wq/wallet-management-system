
import asyncio
import base64
import binascii
import hashlib
import hmac
import io
import json
import logging
import math
import os
import secrets
import sqlite3
import time

from contextlib import contextmanager
from datetime import datetime, timezone, timedelta
from pathlib import Path

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import FileResponse
from PIL import Image
from pydantic import BaseModel, Field


# ============================================================
# CONFIGURATION
# ============================================================

BASE_DIR = Path(__file__).resolve().parent

ROOT_ENV_FILE = BASE_DIR.parent / ".env"
load_dotenv(ROOT_ENV_FILE)

BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
SESSION_SECRET = os.getenv("SESSION_SECRET", "").strip()

if not SESSION_SECRET:
    SESSION_SECRET = secrets.token_urlsafe(48)
    logging.warning(
        "SESSION_SECRET is not configured. Sessions will be invalidated "
        "when the application restarts. Set it in your .env file."
    )

INDEX_FILE = BASE_DIR / "index.html"
DATA_DIR = Path(os.getenv("WALLET_DATA_DIR", "/data" if os.getenv("RAILWAY_ENVIRONMENT") else str(BASE_DIR.parent / "data"))).resolve()
MODULE_DATA_DIR = DATA_DIR / "settlement_portal"
MODULE_DATA_DIR.mkdir(parents=True, exist_ok=True)
DB_FILE = MODULE_DATA_DIR / "settlement_portal.db"

AGENT_GROUPS_FILE = MODULE_DATA_DIR / "groups_agent.json"
PERSONAL_GROUPS_FILE = MODULE_DATA_DIR / "groups_personal.json"

COOKIE_NAME = "settlement_session"
SESSION_SECONDS = 8 * 60 * 60

MAX_EXCEL_ROWS = 100_000

MAX_IMAGE_BYTES = 9 * 1024 * 1024
MAX_BASE64_CHARS = ((MAX_IMAGE_BYTES + 2) // 3) * 4 + 16

MAX_CAPTION_LENGTH = 1024
MAX_DIMENSION_SUM = 10000
MAX_SINGLE_DIMENSION = 5000

REMINDER_ENABLED = (
    os.getenv("REMINDER_ENABLED", "true").strip().lower()
    in ("1", "true", "yes", "on")
)

REMINDER_DELAY_MINUTES = max(
    1,
    int(os.getenv("REMINDER_DELAY_MINUTES", "80"))
)

REMINDER_TEXT = os.getenv(
    "REMINDER_TEXT",
    "Hi Team, any updates regarding this settlement? "
    "Please check and share the latest status. Thank you."
).strip()

REMINDER_SCHEDULER_INTERVAL = 15

AGENT_USERNAME = os.getenv("AGENT_USERNAME", "agent").strip()
AGENT_PASSWORD = os.getenv("AGENT_PASSWORD", "").strip()

PERSONAL_USERNAME = os.getenv("PERSONAL_USERNAME", "personal").strip()
PERSONAL_PASSWORD = os.getenv("PERSONAL_PASSWORD", "").strip()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s"
)

logger = logging.getLogger("settlement-portal")

app = FastAPI(
    title="Settlement Request Portal",
    version="2.3.0"
)

# Background scheduler only.
# Telegram getUpdates polling is handled by the ROOT server.
reminder_scheduler_task = None
background_lock = asyncio.Lock()

# Prevent multiple scheduler executions in the same process.
scheduler_running = False


# ============================================================
# DATABASE
# ============================================================

@contextmanager
def get_db():
    """
    Open a SQLite connection and always close it.

    Commits successful operations and rolls back failed operations.
    """

    conn = sqlite3.connect(
        str(DB_FILE),
        timeout=30
    )

    conn.row_factory = sqlite3.Row

    try:
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA foreign_keys=ON")

        yield conn

        conn.commit()

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()


def init_database():

    with get_db() as conn:

        conn.execute("PRAGMA journal_mode=WAL")

        conn.execute("""
            CREATE TABLE IF NOT EXISTS role_datasets (
                role TEXT PRIMARY KEY,
                filename TEXT NOT NULL,
                uploaded_at TEXT NOT NULL,
                row_count INTEGER NOT NULL,
                rows_json TEXT NOT NULL,
                leaders_json TEXT NOT NULL
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS pending_settlement_reminders (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                role TEXT NOT NULL,
                shop TEXT NOT NULL,
                chat_id TEXT NOT NULL,
                message_id INTEGER NOT NULL,
                followup_message_id INTEGER,
                sent_at TEXT NOT NULL,
                reminder_due_at TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                answered_at TEXT,
                reminded_at TEXT,
                UNIQUE(chat_id, message_id)
            )
        """)

        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_settlement_reminders_due
            ON pending_settlement_reminders(status, reminder_due_at)
        """)

        # Retained for compatibility with the previous version.
        # The shared root Telegram listener now manages the update offset.
        conn.execute("""
            CREATE TABLE IF NOT EXISTS telegram_bot_state (
                state_key TEXT PRIMARY KEY,
                state_value TEXT NOT NULL
            )
        """)


init_database()


# ============================================================
# USER CONFIGURATION
# ============================================================

def get_credentials(role):

    if role == "agent":
        return AGENT_USERNAME, AGENT_PASSWORD

    if role == "personal":
        return PERSONAL_USERNAME, PERSONAL_PASSWORD

    return None, None


def verify_login(username, password):

    for role in ("agent", "personal"):

        saved_username, saved_password = get_credentials(role)

        if not saved_username or not saved_password:
            continue

        username_ok = hmac.compare_digest(
            username.encode("utf-8"),
            saved_username.encode("utf-8")
        )

        password_ok = hmac.compare_digest(
            password.encode("utf-8"),
            saved_password.encode("utf-8")
        )

        if username_ok and password_ok:
            return role

    return None


# ============================================================
# SESSION AUTHENTICATION
# ============================================================

def create_session_token(role):

    expires = int(time.time()) + SESSION_SECONDS
    nonce = secrets.token_urlsafe(16)

    payload = f"{role}.{expires}.{nonce}"

    signature = hmac.new(
        SESSION_SECRET.encode("utf-8"),
        payload.encode("utf-8"),
        hashlib.sha256
    ).hexdigest()

    return f"{payload}.{signature}"


def verify_session_token(token):

    if not token:
        return None

    try:

        parts = token.split(".")

        if len(parts) != 4:
            return None

        role, expires, nonce, supplied_signature = parts

        if role not in ("agent", "personal"):
            return None

        expires = int(expires)

        if expires < int(time.time()):
            return None

        payload = f"{role}.{expires}.{nonce}"

        expected_signature = hmac.new(
            SESSION_SECRET.encode("utf-8"),
            payload.encode("utf-8"),
            hashlib.sha256
        ).hexdigest()

        if not hmac.compare_digest(
            supplied_signature,
            expected_signature
        ):
            return None

        return role

    except Exception:
        return None


def get_role(request: Request):

    token = request.cookies.get(COOKIE_NAME)
    role = verify_session_token(token)

    if not role:
        raise HTTPException(
            status_code=401,
            detail="Your session has expired. Please log in again."
        )

    return role


# ============================================================
# PYDANTIC MODELS
# ============================================================

class LoginRequest(BaseModel):
    username: str = Field(min_length=1, max_length=100)
    password: str = Field(min_length=1, max_length=200)


class DatasetRequest(BaseModel):
    filename: str = Field(min_length=1, max_length=255)
    rows: list[dict] = Field(max_length=MAX_EXCEL_ROWS)
    leaders: dict = Field(default_factory=dict)


class SendRequest(BaseModel):
    shop: str = Field(min_length=1, max_length=255)
    caption: str = Field(default="", max_length=MAX_CAPTION_LENGTH)
    image_base64: str = Field(
        min_length=1,
        max_length=MAX_BASE64_CHARS
    )


class InvalidSettlementRowsRequest(BaseModel):
    rows: list[dict] = Field(default_factory=list, max_length=MAX_EXCEL_ROWS)


# ============================================================
# DATASET VALIDATION
# ============================================================

def clean_dataset_rows(rows):

    if len(rows) > MAX_EXCEL_ROWS:
        raise HTTPException(
            status_code=413,
            detail="Excel file contains too many rows."
        )

    cleaned = []

    for index, row in enumerate(rows):

        if not isinstance(row, dict):
            continue

        shop = str(row.get("s", "")).strip()
        account = str(row.get("a", "")).strip()
        leader = str(row.get("l", "N/A")).strip()

        try:
            amount = float(row.get("m", 0))
        except (TypeError, ValueError):
            raise HTTPException(
                status_code=400,
                detail=f"Invalid amount in row {index + 1}."
            )

        if not math.isfinite(amount):
            raise HTTPException(
                status_code=400,
                detail=f"Invalid amount in row {index + 1}."
            )

        if not shop or not account:
            continue

        cleaned.append({
            "s": shop[:255],
            "a": account[:255],
            "m": amount,
            "l": leader[:255] or "N/A"
        })

    return cleaned


def clean_leaders(leaders):

    if not isinstance(leaders, dict):
        return {}

    result = {}

    for shop, leader in leaders.items():

        shop = str(shop).strip()
        leader = str(leader).strip()

        if shop:
            result[shop[:255]] = leader[:255] or "N/A"

    return result


# ============================================================
# TELEGRAM GROUP CONFIGURATION
# ============================================================

def group_file_for_role(role):

    if role == "agent":
        return AGENT_GROUPS_FILE

    return PERSONAL_GROUPS_FILE


def load_groups(role):

    file_path = group_file_for_role(role)

    if not file_path.exists():
        logger.warning(
            "Telegram group configuration missing: %s",
            file_path.name
        )
        return {}

    try:

        with open(file_path, "r", encoding="utf-8") as file:
            data = json.load(file)

        if isinstance(data, dict) and isinstance(data.get("groups"), dict):
            data = data["groups"]

        if not isinstance(data, dict):
            return {}

        groups = {}

        for shop, chat_id in data.items():

            shop = str(shop).strip()
            chat_id = str(chat_id).strip()

            if shop and chat_id:
                groups[shop] = chat_id

        return groups

    except Exception:

        logger.exception(
            "Could not load %s",
            file_path.name
        )

        return {}


# ============================================================
# IMAGE VALIDATION
# ============================================================

def decode_image(image_base64):

    if not image_base64:
        raise HTTPException(
            status_code=400,
            detail="No image was provided."
        )

    if len(image_base64) > MAX_BASE64_CHARS:
        raise HTTPException(
            status_code=413,
            detail="Image is too large."
        )

    if image_base64.startswith("data:"):

        try:
            image_base64 = image_base64.split(",", 1)[1]
        except IndexError:
            raise HTTPException(
                status_code=400,
                detail="Invalid image data."
            )

    try:

        image_bytes = base64.b64decode(
            image_base64,
            validate=True
        )

    except (binascii.Error, ValueError):
        raise HTTPException(
            status_code=400,
            detail="Invalid base64 image data."
        )

    if not image_bytes:
        raise HTTPException(
            status_code=400,
            detail="The image is empty."
        )

    if len(image_bytes) > MAX_IMAGE_BYTES:
        raise HTTPException(
            status_code=413,
            detail="Image exceeds the 9 MB upload limit."
        )

    return image_bytes


def validate_original_png(image_bytes):

    try:

        with Image.open(io.BytesIO(image_bytes)) as image:

            if image.format != "PNG":
                raise HTTPException(
                    status_code=400,
                    detail="Only PNG settlement images are accepted."
                )

            image.verify()

        with Image.open(io.BytesIO(image_bytes)) as image:

            width, height = image.size

            if width <= 0 or height <= 0:
                raise HTTPException(
                    status_code=400,
                    detail="Invalid image dimensions."
                )

            if width > 12000 or height > 12000:
                raise HTTPException(
                    status_code=400,
                    detail="Image dimensions are too large."
                )

        return image_bytes

    except HTTPException:
        raise

    except Exception as exc:

        logger.exception("PNG validation failed")

        raise HTTPException(
            status_code=400,
            detail="Could not read the PNG image."
        ) from exc


def prepare_telegram_photo(original_png):

    try:

        with Image.open(io.BytesIO(original_png)) as image:

            image.load()

            width, height = image.size

            if (
                width + height <= MAX_DIMENSION_SUM
                and max(width, height) <= MAX_SINGLE_DIMENSION
            ):
                return original_png

            image.thumbnail(
                (MAX_SINGLE_DIMENSION, MAX_SINGLE_DIMENSION),
                Image.Resampling.LANCZOS
            )

            output = io.BytesIO()

            image.save(
                output,
                format="PNG",
                optimize=True
            )

            photo_bytes = output.getvalue()

            if len(photo_bytes) > MAX_IMAGE_BYTES:
                raise HTTPException(
                    status_code=413,
                    detail="Telegram photo is too large."
                )

            return photo_bytes

    except HTTPException:
        raise

    except Exception as exc:

        logger.exception("Photo preparation failed")

        raise HTTPException(
            status_code=400,
            detail="Could not prepare the Telegram photo."
        ) from exc


# ============================================================
# TELEGRAM API - PHOTO ONLY
# ============================================================

def telegram_api_url(method):

    return f"https://api.telegram.org/bot{BOT_TOKEN}/{method}"


async def telegram_upload_photo(
    chat_id,
    file_bytes,
    filename,
    caption
):

    if not BOT_TOKEN:
        raise HTTPException(
            status_code=500,
            detail="BOT_TOKEN is not configured in .env."
        )

    data = {
        "chat_id": chat_id,
        "caption": caption[:MAX_CAPTION_LENGTH]
    }

    files = {
        "photo": (
            filename,
            file_bytes,
            "image/png"
        )
    }

    try:

        async with httpx.AsyncClient(
            timeout=httpx.Timeout(90.0)
        ) as client:

            response = await client.post(
                telegram_api_url("sendPhoto"),
                data=data,
                files=files
            )

        try:
            result = response.json()
        except Exception:
            result = {}

        if not response.is_success or not result.get("ok"):

            description = result.get(
                "description",
                f"Telegram HTTP error {response.status_code}"
            )

            logger.error(
                "Telegram sendPhoto failed: %s",
                description
            )

            raise HTTPException(
                status_code=502,
                detail=f"Telegram photo failed: {description}"
            )

        return result

    except HTTPException:
        raise

    except httpx.TimeoutException:

        logger.exception("Telegram photo request timed out")

        raise HTTPException(
            status_code=504,
            detail=(
                "Telegram request timed out. "
                "Check the group before retrying to avoid duplicate delivery."
            )
        )

    except httpx.HTTPError as exc:

        logger.exception("Telegram photo connection error")

        raise HTTPException(
            status_code=502,
            detail="Could not connect to Telegram."
        ) from exc


async def send_settlement_to_telegram(
    chat_id,
    shop,
    caption,
    original_png
):

    # Exactly ONE sendPhoto request.
    # No sendDocument request.
    # No automatic retry after an ambiguous send failure.

    photo_bytes = prepare_telegram_photo(original_png)

    result = await telegram_upload_photo(
        chat_id=chat_id,
        file_bytes=photo_bytes,
        filename=f"Settlement_{shop}.png",
        caption=caption
    )

    telegram_message = result.get("result") or {}
    message_id = telegram_message.get("message_id")

    if not message_id:
        raise HTTPException(
            status_code=502,
            detail="Telegram accepted the request but did not return a message ID."
        )

    return {
        "ok": bool(result.get("ok")),
        "photo_sent": bool(result.get("ok")),
        "delivery": "photo_only",
        "message_id": int(message_id)
    }


# ============================================================
# SETTLEMENT REMINDER DATABASE OPERATIONS
# ============================================================

def save_pending_reminder(role, shop, chat_id, message_id):

    now = datetime.now(timezone.utc)
    due = now + timedelta(minutes=REMINDER_DELAY_MINUTES)

    with get_db() as conn:

        conn.execute("""
            INSERT OR IGNORE INTO pending_settlement_reminders
            (
                role,
                shop,
                chat_id,
                message_id,
                sent_at,
                reminder_due_at,
                status
            )
            VALUES (?, ?, ?, ?, ?, ?, 'pending')
        """, (
            role,
            shop,
            str(chat_id),
            int(message_id),
            now.isoformat(),
            due.isoformat()
        ))


def mark_settlement_answered(message):
    """
    Called by the ROOT shared Telegram listener.

    This function does not poll Telegram.

    It checks whether a human replied directly to:
      1. The original settlement photo message.
      2. The automatic settlement reminder message.
    """

    if not isinstance(message, dict):
        return False

    sender = message.get("from") or {}

    if sender.get("is_bot"):
        return False

    reply = message.get("reply_to_message")
    chat = message.get("chat") or {}

    if not reply:
        return False

    if chat.get("id") is None:
        return False

    if reply.get("message_id") is None:
        return False

    try:
        chat_id = str(chat["id"])
        replied_message_id = int(reply["message_id"])
    except (TypeError, ValueError):
        return False

    now = datetime.now(timezone.utc).isoformat()

    with get_db() as conn:

        cur = conn.execute("""
            UPDATE pending_settlement_reminders
            SET
                status='answered',
                answered_at=?
            WHERE chat_id=?
              AND status IN ('pending', 'sending', 'reminded')
              AND (
                    message_id=?
                    OR followup_message_id=?
              )
        """, (
            now,
            chat_id,
            replied_message_id,
            replied_message_id
        ))

        changed = cur.rowcount > 0

    if changed:

        logger.info(
            "Settlement reply detected. Reminder stopped. "
            "Chat=%s ReplyTo=%s",
            chat_id,
            replied_message_id
        )

    return changed


# ============================================================
# TELEGRAM REMINDER SENDING
# ============================================================

async def telegram_send_reminder(chat_id, original_message_id):

    if not BOT_TOKEN:
        raise RuntimeError("BOT_TOKEN is not configured.")

    body = {
        "chat_id": str(chat_id),
        "text": REMINDER_TEXT,
        "reply_to_message_id": int(original_message_id),
        "allow_sending_without_reply": True
    }

    try:

        async with httpx.AsyncClient(timeout=30) as client:

            response = await client.post(
                telegram_api_url("sendMessage"),
                json=body
            )

        try:
            payload = response.json()
        except Exception as exc:
            raise RuntimeError(
                "Telegram sendMessage returned a non-JSON response."
            ) from exc

        if not response.is_success or not payload.get("ok"):

            raise RuntimeError(
                payload.get(
                    "description",
                    f"Telegram HTTP {response.status_code}"
                )
            )

        return payload.get("result") or {}

    except httpx.TimeoutException as exc:

        # Do not automatically retry sendMessage after an ambiguous timeout.
        # Telegram may already have accepted the message.
        raise RuntimeError(
            "Telegram reminder timed out. It will not be automatically retried."
        ) from exc

    except httpx.HTTPError as exc:

        raise RuntimeError(
            "Could not connect to Telegram to send the reminder."
        ) from exc


# ============================================================
# CHECK AND SEND PENDING REMINDERS
# ============================================================

async def check_pending_reminders():

    if not REMINDER_ENABLED or not BOT_TOKEN:
        return

    now = datetime.now(timezone.utc).isoformat()

    with get_db() as conn:

        rows = conn.execute("""
            SELECT
                id,
                chat_id,
                message_id,
                shop
            FROM pending_settlement_reminders
            WHERE status='pending'
              AND reminder_due_at <= ?
            ORDER BY reminder_due_at ASC
            LIMIT 50
        """, (now,)).fetchall()

    for row in rows:

        reminder_id = row["id"]

        try:

            # Reserve the reminder before sending.
            # This prevents two scheduler executions from sending it twice.

            with get_db() as conn:

                conn.execute("BEGIN IMMEDIATE")

                cur = conn.execute("""
                    UPDATE pending_settlement_reminders
                    SET status='sending'
                    WHERE id=?
                      AND status='pending'
                      AND reminder_due_at <= ?
                """, (
                    reminder_id,
                    now
                ))

                claimed = cur.rowcount == 1

            if not claimed:
                continue

            # Send exactly one reminder message.
            sent = await telegram_send_reminder(
                row["chat_id"],
                row["message_id"]
            )

            followup_id = sent.get("message_id")

            if not followup_id:
                raise RuntimeError(
                    "Telegram reminder did not return a message ID."
                )

            reminded_at = datetime.now(timezone.utc).isoformat()

            with get_db() as conn:

                conn.execute("""
                    UPDATE pending_settlement_reminders
                    SET
                        status = CASE
                            WHEN status='answered' THEN 'answered'
                            ELSE 'reminded'
                        END,
                        followup_message_id=?,
                        reminded_at=?
                    WHERE id=?
                      AND status IN ('sending', 'answered')
                """, (
                    int(followup_id),
                    reminded_at,
                    reminder_id
                ))

            logger.info(
                "Settlement reminder sent: shop=%s chat=%s",
                row["shop"],
                row["chat_id"]
            )

        except asyncio.CancelledError:
            raise

        except Exception:

            # Do not automatically retry a failed or ambiguous send.
            # This prevents accidental duplicate Telegram reminders.

            with get_db() as conn:

                conn.execute("""
                    UPDATE pending_settlement_reminders
                    SET status='failed'
                    WHERE id=?
                      AND status='sending'
                """, (reminder_id,))

            logger.exception(
                "Settlement reminder failed and was marked as failed. "
                "It will not be sent again automatically. ID=%s",
                reminder_id
            )


# ============================================================
# BACKGROUND REMINDER SCHEDULER
# ============================================================

async def reminder_scheduler():

    logger.info(
        "Settlement reminder scheduler started. Enabled=%s Delay=%s minutes",
        REMINDER_ENABLED,
        REMINDER_DELAY_MINUTES
    )

    while True:

        try:

            if REMINDER_ENABLED and BOT_TOKEN:
                await check_pending_reminders()

            await asyncio.sleep(REMINDER_SCHEDULER_INTERVAL)

        except asyncio.CancelledError:
            raise

        except Exception:

            logger.exception(
                "Settlement reminder scheduler error."
            )

            await asyncio.sleep(10)


# ============================================================
# BACKGROUND TASK MANAGEMENT
# ============================================================

async def ensure_background_tasks():
    """
    Called by the root server.

    Starts only the reminder scheduler.
    Does NOT start a Telegram getUpdates polling worker.
    """

    global reminder_scheduler_task

    async with background_lock:

        if not REMINDER_ENABLED:
            logger.info("Settlement reminders are disabled.")
            return

        if not BOT_TOKEN:
            logger.warning(
                "Settlement reminder scheduler not started: "
                "BOT_TOKEN is missing."
            )
            return

        if (
            reminder_scheduler_task is None
            or reminder_scheduler_task.done()
        ):

            reminder_scheduler_task = asyncio.create_task(
                reminder_scheduler(),
                name="settlement-reminder-scheduler"
            )

            logger.info(
                "Settlement reminder scheduler created."
            )

        else:

            logger.info(
                "Settlement reminder scheduler is already running."
            )


async def shutdown_background_tasks():

    global reminder_scheduler_task

    async with background_lock:

        task = reminder_scheduler_task

        if task is not None:

            if not task.done():

                task.cancel()

                try:
                    await task
                except asyncio.CancelledError:
                    pass

            reminder_scheduler_task = None

    logger.info(
        "Settlement reminder scheduler stopped."
    )


# ============================================================
# WEBSITE
# ============================================================

@app.get("/")
async def homepage():

    if not INDEX_FILE.exists():
        raise HTTPException(
            status_code=404,
            detail="index.html was not found."
        )

    return FileResponse(
        INDEX_FILE,
        media_type="text/html"
    )


# ============================================================
# LOGIN
# ============================================================

@app.post("/api/login")
async def login(data: LoginRequest, response: Response):

    username = data.username.strip()
    password = data.password

    role = verify_login(username, password)

    if not role:
        raise HTTPException(
            status_code=401,
            detail="Invalid username or password."
        )

    token = create_session_token(role)

    response.set_cookie(
        key=COOKIE_NAME,
        value=token,
        max_age=SESSION_SECONDS,
        httponly=True,
        secure=os.getenv("COOKIE_SECURE", "false").lower() == "true",
        samesite="lax",
        path="/settlement"
    )

    logger.info(
        "Successful login: role=%s",
        role
    )

    return {
        "ok": True,
        "role": role
    }


@app.get("/api/me")
async def me(request: Request):

    role = get_role(request)

    return {
        "ok": True,
        "role": role
    }


@app.post("/api/logout")
async def logout(response: Response):

    response.delete_cookie(
        key=COOKIE_NAME,
        path="/settlement",
        httponly=True,
        secure=os.getenv("COOKIE_SECURE", "false").lower() == "true",
        samesite="lax"
    )

    return {
        "ok": True,
        "message": "Logged out."
    }


# ============================================================
# DATASET - ROLE SEPARATION
# ============================================================

@app.get("/api/dataset")
async def get_dataset(request: Request):

    role = get_role(request)

    with get_db() as conn:

        record = conn.execute(
            """
            SELECT
                filename,
                uploaded_at,
                row_count,
                rows_json,
                leaders_json
            FROM role_datasets
            WHERE role=?
            """,
            (role,)
        ).fetchone()

    if not record:

        return {
            "ok": True,
            "role": role,
            "filename": "",
            "uploaded_at": "",
            "row_count": 0,
            "rows": [],
            "leaders": {}
        }

    try:

        rows = json.loads(record["rows_json"])
        leaders = json.loads(record["leaders_json"])

    except Exception:

        logger.exception(
            "Could not read saved dataset for role=%s",
            role
        )

        raise HTTPException(
            status_code=500,
            detail="Saved dataset could not be read."
        )

    return {
        "ok": True,
        "role": role,
        "filename": record["filename"],
        "uploaded_at": record["uploaded_at"],
        "row_count": record["row_count"],
        "rows": rows,
        "leaders": leaders
    }


@app.post("/api/dataset")
async def save_dataset(
    data: DatasetRequest,
    request: Request
):

    role = get_role(request)

    cleaned_rows = clean_dataset_rows(data.rows)
    cleaned_leaders = clean_leaders(data.leaders)

    if not cleaned_rows:
        raise HTTPException(
            status_code=400,
            detail="No valid settlement rows were found."
        )

    filename = Path(data.filename).name[:255]

    uploaded_at = datetime.now(
        timezone.utc
    ).isoformat(timespec="seconds")

    rows_json = json.dumps(
        cleaned_rows,
        ensure_ascii=False,
        separators=(",", ":")
    )

    leaders_json = json.dumps(
        cleaned_leaders,
        ensure_ascii=False,
        separators=(",", ":")
    )

    try:

        with get_db() as conn:

            conn.execute(
                """
                INSERT INTO role_datasets (
                    role,
                    filename,
                    uploaded_at,
                    row_count,
                    rows_json,
                    leaders_json
                )
                VALUES (?, ?, ?, ?, ?, ?)

                ON CONFLICT(role)
                DO UPDATE SET
                    filename=excluded.filename,
                    uploaded_at=excluded.uploaded_at,
                    row_count=excluded.row_count,
                    rows_json=excluded.rows_json,
                    leaders_json=excluded.leaders_json
                """,
                (
                    role,
                    filename,
                    uploaded_at,
                    len(cleaned_rows),
                    rows_json,
                    leaders_json
                )
            )

    except sqlite3.Error as exc:

        logger.exception(
            "Dataset save failed for role=%s",
            role
        )

        raise HTTPException(
            status_code=500,
            detail="Could not save the Excel dataset."
        ) from exc

    logger.info(
        "Dataset saved: role=%s rows=%s filename=%s",
        role,
        len(cleaned_rows),
        filename
    )

    return {
        "ok": True,
        "role": role,
        "filename": filename,
        "uploaded_at": uploaded_at,
        "row_count": len(cleaned_rows)
    }


# ============================================================
# TELEGRAM SHOP MAPPING
# ============================================================

@app.get("/api/shops")
async def get_shops(request: Request):

    role = get_role(request)
    groups = load_groups(role)

    return {
        "ok": True,
        "role": role,
        "shops": groups,
        "count": len(groups)
    }


# ============================================================
# SEND SETTLEMENT - ONE PHOTO ONLY
# ============================================================

@app.post("/api/send-invalid-rows")
async def send_invalid_settlement_rows(
    data: InvalidSettlementRowsRequest,
    request: Request
):
    """Send invalid settlement Excel rows as clearly labelled Telegram text."""
    role = get_role(request)
    if not BOT_TOKEN:
        raise HTTPException(status_code=500, detail="BOT_TOKEN is missing from .env.")

    group_map = load_groups(role)
    grouped = {}
    skipped = []
    for item in data.rows:
        shop = str(item.get("shop", "")).strip()[:255]
        account = str(item.get("account", "")).strip()[:255]
        row_number = item.get("excel_row", "?")
        reason = str(item.get("reason", "Invalid Excel data")).strip()[:500]
        raw_values = item.get("raw_values", [])
        if not shop or not account:
            skipped.append({
                "excel_row": row_number,
                "shop": shop or "Unknown shop",
                "account": account or "Unknown account",
                "reason": "Cannot route invalid row: shop or account is missing. " + reason
            })
            continue
        if shop not in group_map:
            skipped.append({
                "excel_row": row_number,
                "shop": shop,
                "account": account,
                "reason": "No Telegram group mapping configured for this shop."
            })
            continue
        raw_text = " | ".join(str(v).strip() for v in raw_values if str(v).strip())
        line = f"Excel row {row_number} | Account: {account} | Issue: {reason}"
        if raw_text:
            line += f" | Original Excel data: {raw_text}"
        grouped.setdefault(shop, []).append((line, row_number, account, group_map[shop]))

    sent, failed = [], []
    for shop, entries in grouped.items():
        chat_id = group_map[shop]
        header = (
            "INVALID SETTLEMENT EXCEL ROWS - FOR REVIEW ONLY\n"
            f"Shop: {shop}\n"
            "These rows contain invalid or incomplete Excel data. "
            "Please verify them; do not treat them as confirmed settlement amounts.\n\n"
        )
        chunks, current = [], header
        for line, row_number, account, _ in entries:
            candidate = current + line + "\n"
            if len(candidate) > 3900 and current != header:
                chunks.append(current.rstrip())
                current = header + line + "\n"
            else:
                current = candidate
        if current != header:
            chunks.append(current.rstrip())
        for chunk_index, message in enumerate(chunks, start=1):
            try:
                async with httpx.AsyncClient(timeout=httpx.Timeout(45.0)) as client:
                    response = await client.post(
                        telegram_api_url("sendMessage"),
                        json={"chat_id": chat_id, "text": message}
                    )
                try:
                    result = response.json()
                except Exception:
                    result = {}
                if not response.is_success or not result.get("ok"):
                    raise RuntimeError(result.get("description", f"Telegram HTTP {response.status_code}"))
                msg_id = (result.get("result") or {}).get("message_id")
                # Each chunk is tracked with the exact rows contained in its text.
                included = [e for e in entries if f"Excel row {e[1]} | Account: {e[2]} |" in message]
                for _, row_number, account, _ in included:
                    sent.append({"shop": shop, "chat_id": str(chat_id), "excel_row": row_number,
                                 "account": account, "telegram_message_id": msg_id})
            except Exception as exc:
                included = [e for e in entries if f"Excel row {e[1]} | Account: {e[2]} |" in message]
                for _, row_number, account, _ in included:
                    failed.append({"shop": shop, "chat_id": str(chat_id), "excel_row": row_number,
                                   "account": account, "reason": str(exc)})

    return {"ok": True, "sent": sent, "failed": failed, "skipped": skipped,
            "sent_count": len(sent), "failed_count": len(failed), "skipped_count": len(skipped),
            "mapping_file": "groups_agent.json" if role == "agent" else "groups_personal.json"}


@app.post("/api/send")
async def send_settlement(
    data: SendRequest,
    request: Request
):

    role = get_role(request)
    shop = data.shop.strip()

    if not shop:
        raise HTTPException(
            status_code=400,
            detail="Shop name is required."
        )

    groups = load_groups(role)
    chat_id = groups.get(shop)

    if not chat_id:
        raise HTTPException(
            status_code=404,
            detail=(
                f"No Telegram group configured for Shop '{shop}' "
                f"in the {role} configuration."
            )
        )

    if not BOT_TOKEN:
        raise HTTPException(
            status_code=500,
            detail="BOT_TOKEN is missing from .env."
        )

    image_bytes = decode_image(data.image_base64)
    original_png = validate_original_png(image_bytes)

    logger.info(
        "Sending ONE Telegram photo: role=%s shop=%s bytes=%s",
        role,
        shop,
        len(original_png)
    )

    result = await send_settlement_to_telegram(
        chat_id=chat_id,
        shop=shop,
        caption=data.caption,
        original_png=original_png
    )

    logger.info(
        "ONE Telegram photo delivered: role=%s shop=%s message_id=%s",
        role,
        shop,
        result["message_id"]
    )

    if REMINDER_ENABLED:
        save_pending_reminder(
            role,
            shop,
            chat_id,
            result["message_id"]
        )

    return {
        "ok": True,
        "role": role,
        "shop": shop,
        "delivery": "photo_only",
        "photo_sent": result["photo_sent"],
        "images_sent": 1,
        "reminder_enabled": REMINDER_ENABLED,
        "reminder_delay_minutes": (
            REMINDER_DELAY_MINUTES if REMINDER_ENABLED else None
        )
    }


# ============================================================
# HEALTH CHECK
# ============================================================

@app.get("/api/health")
async def health():

    scheduler_running = (
        reminder_scheduler_task is not None
        and not reminder_scheduler_task.done()
    )

    return {
        "ok": True,
        "service": "Settlement Request Portal",
        "version": "2.3.0",
        "database": DB_FILE.exists(),
        "telegram_configured": bool(BOT_TOKEN),
        "telegram_delivery": "ONE PHOTO ONLY",
        "telegram_polling": "HANDLED BY ROOT SERVER",
        "shared_reply_handler_available": True,
        "reminder_enabled": REMINDER_ENABLED,
        "reminder_delay_minutes": (
            REMINDER_DELAY_MINUTES if REMINDER_ENABLED else None
        ),
        "reminder_scheduler_running": scheduler_running
    }


# ============================================================
# STARTUP AND SHUTDOWN
# ============================================================

@app.on_event("startup")
async def startup_event():

    logger.info("----------------------------------------")
    logger.info("Settlement Request Portal started")
    logger.info("Version: 2.3.0")
    logger.info("Database: %s", DB_FILE)
    logger.info("Agent group file: %s", AGENT_GROUPS_FILE)
    logger.info("Personal group file: %s", PERSONAL_GROUPS_FILE)
    logger.info("Telegram configured: %s", bool(BOT_TOKEN))
    logger.info("Telegram polling: ROOT SERVER")
    logger.info("Telegram delivery: ONE PHOTO ONLY")
    logger.info(
        "Settlement reminders: %s (%s minutes)",
        REMINDER_ENABLED,
        REMINDER_DELAY_MINUTES
    )
    logger.info("----------------------------------------")

    await ensure_background_tasks()


@app.on_event("shutdown")
async def shutdown_event():

    await shutdown_background_tasks()

    logger.info(
        "Settlement Portal shutdown complete."
    )
