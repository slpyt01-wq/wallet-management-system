
import asyncio
import html
import json
import logging
import os
import re
import sqlite3
import uuid

from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI, File, HTTPException, UploadFile, Body
from fastapi.responses import HTMLResponse
from openpyxl import load_workbook


# ============================================================
# CONFIGURATION
# ============================================================

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR.parent / ".env", override=False)

BOT_TOKEN = (
    os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    or os.getenv("BOT_TOKEN", "").strip()
)

REMINDER_MINUTES = max(
    1, int(os.getenv("UNKNOWN_CASH_IN_REMINDER_MINUTES", "60"))
)

MAX_REMINDERS = max(
    1, int(os.getenv("UNKNOWN_CASH_IN_MAX_REMINDERS", "1"))
)

MAX_REMINDER_ATTEMPTS = 3
REMINDER_RETRY_MINUTES = 5
STALE_SENDING_MINUTES = 10

DATA_DIR = Path(os.getenv("WALLET_DATA_DIR", "/data" if os.getenv("RAILWAY_ENVIRONMENT") else str(BASE_DIR.parent / "data"))).resolve()
MODULE_DATA_DIR = DATA_DIR / "unknown_cash_in"
MODULE_DATA_DIR.mkdir(parents=True, exist_ok=True)
DB_FILE = MODULE_DATA_DIR / "unknown_cash_in.db"
GROUP_FILE = MODULE_DATA_DIR / "group_chat_ids.json"
UPLOAD_DIR = MODULE_DATA_DIR / "uploads"
IMAGE_DIR = MODULE_DATA_DIR / "account_images"
HTML_FILE = BASE_DIR / "index.html"

MAX_EXCEL_SIZE = 25 * 1024 * 1024
MAX_IMAGE_SIZE = 10 * 1024 * 1024

TELEGRAM_MESSAGE_LIMIT = 4096
TELEGRAM_SAFE_LIMIT = 3500

ALLOWED_EXCEL_EXTENSIONS = {".xlsx", ".xlsm"}
ALLOWED_IMAGE_EXTENSIONS = {".jpg", ".jpeg", ".png", ".webp"}

UPLOAD_DIR.mkdir(parents=True, exist_ok=True)
IMAGE_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s"
)

logger = logging.getLogger("unknown_cash_in")
logging.getLogger("httpx").setLevel(logging.WARNING)
logging.getLogger("httpcore").setLevel(logging.WARNING)

app = FastAPI(title="Unknown Cash In")

telegram_http = None
reminder_task = None
telegram_polling_task = None
background_lock = asyncio.Lock()

reply_listener_running = False
reply_listener_message = "Not started"

telegram_offset = None
INSTANCE_ID = uuid.uuid4().hex


# ============================================================
# DATABASE
# ============================================================

@contextmanager
def db_connection():

    conn = sqlite3.connect(
        DB_FILE,
        timeout=30
    )

    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 30000")

    try:
        yield conn
        conn.commit()

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()


def utc_now():
    return datetime.now(timezone.utc)


def utc_iso():
    return utc_now().isoformat()


def initialize_database():

    with db_connection() as conn:

        conn.execute("""
            CREATE TABLE IF NOT EXISTS batches (
                id TEXT PRIMARY KEY,
                filename TEXT NOT NULL,
                created_at TEXT NOT NULL,
                total_accounts INTEGER NOT NULL DEFAULT 0,
                total_discrepancy REAL NOT NULL DEFAULT 0
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS records (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                batch_id TEXT NOT NULL,
                shop TEXT NOT NULL,
                account TEXT NOT NULL,
                r_bal REAL NOT NULL,
                a_bal REAL NOT NULL,
                discrepancy REAL NOT NULL,
                FOREIGN KEY(batch_id)
                    REFERENCES batches(id)
                    ON DELETE CASCADE
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS reminders (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                batch_id TEXT NOT NULL,
                shop TEXT NOT NULL,
                chat_id TEXT NOT NULL,
                report_message_id INTEGER NOT NULL,
                reminder_message_id INTEGER,
                sent_at TEXT NOT NULL,
                reminder_due_at TEXT NOT NULL,
                reminded_at TEXT,
                answered_at TEXT,
                status TEXT NOT NULL DEFAULT 'pending',
                reminder_count INTEGER NOT NULL DEFAULT 0,
                attempt_count INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,
                sending_at TEXT,
                UNIQUE(chat_id, report_message_id),
                FOREIGN KEY(batch_id)
                    REFERENCES batches(id)
                    ON DELETE CASCADE
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS app_settings (
                setting_key TEXT PRIMARY KEY,
                setting_value TEXT
            )
        """)

        conn.execute("""
            CREATE TABLE IF NOT EXISTS app_locks (
                lock_name TEXT PRIMARY KEY,
                owner_id TEXT NOT NULL,
                expires_at TEXT NOT NULL
            )
        """)

        # Existing database migrations.
        reminder_columns = {
            row["name"]
            for row in conn.execute(
                "PRAGMA table_info(reminders)"
            ).fetchall()
        }

        if "attempt_count" not in reminder_columns:
            conn.execute("""
                ALTER TABLE reminders
                ADD COLUMN attempt_count INTEGER NOT NULL DEFAULT 0
            """)

        if "sending_at" not in reminder_columns:
            conn.execute("""
                ALTER TABLE reminders
                ADD COLUMN sending_at TEXT
            """)

        # Links every report part to one reminder.
        conn.execute("""
            CREATE TABLE IF NOT EXISTS report_message_links (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                reminder_id INTEGER NOT NULL,
                chat_id TEXT NOT NULL,
                message_id INTEGER NOT NULL,
                UNIQUE(chat_id, message_id),
                FOREIGN KEY(reminder_id)
                    REFERENCES reminders(id)
                    ON DELETE CASCADE
            )
        """)

        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_records_batch
            ON records(batch_id)
        """)

        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_reminders_batch
            ON reminders(batch_id)
        """)

        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_reminders_due
            ON reminders(status, reminder_due_at)
        """)

        conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_report_links_message
            ON report_message_links(chat_id, message_id)
        """)

        # Backfill report message links for existing reminders.
        conn.execute("""
            INSERT OR IGNORE INTO report_message_links (
                reminder_id,
                chat_id,
                message_id
            )
            SELECT
                id,
                chat_id,
                report_message_id
            FROM reminders
        """)

        conn.execute("""
            INSERT OR IGNORE INTO report_message_links (
                reminder_id,
                chat_id,
                message_id
            )
            SELECT
                id,
                chat_id,
                reminder_message_id
            FROM reminders
            WHERE reminder_message_id IS NOT NULL
        """)


initialize_database()


# ============================================================
# GENERAL HELPERS
# ============================================================

def safe_filename(value):

    return re.sub(
        r"[^A-Za-z0-9_.-]",
        "_",
        str(value)
    )


def normalize_name(value):

    return re.sub(
        r"[^A-Z0-9]",
        "",
        str(value).upper()
    )


def account_shop(account):

    return str(account).split("-", 1)[0].strip().upper()


def money(value):

    return f"{float(value):,.2f}"


def number_value(value):

    if value is None:
        return 0.0

    if isinstance(value, (int, float)):
        return float(value)

    text_value = str(value).strip().replace(",", "")

    if text_value in ("", "-", "—", "N/A", "NA"):
        return 0.0

    if text_value.startswith("(") and text_value.endswith(")"):
        text_value = "-" + text_value[1:-1]

    try:
        return float(text_value)

    except ValueError:
        raise ValueError(f"Invalid number: {value}")


def load_group_chat_ids():

    if not GROUP_FILE.exists():
        return {}

    try:

        data = json.loads(
            GROUP_FILE.read_text(encoding="utf-8")
        )

        if not isinstance(data, dict):
            return {}

        return {
            str(shop).strip().upper(): str(chat_id).strip()
            for shop, chat_id in data.items()
            if str(shop).strip() and str(chat_id).strip()
        }

    except Exception:

        logger.exception(
            "Could not read group_chat_ids.json"
        )

        return {}


def get_batch(batch_id):

    with db_connection() as conn:

        row = conn.execute("""
            SELECT *
            FROM batches
            WHERE id=?
        """, (batch_id,)).fetchone()

    return dict(row) if row else None


def get_batch_records(batch_id):

    with db_connection() as conn:

        rows = conn.execute("""
            SELECT shop, account, r_bal, a_bal, discrepancy
            FROM records
            WHERE batch_id=?
            ORDER BY shop, account
        """, (batch_id,)).fetchall()

    return [dict(row) for row in rows]


def group_records(records):

    grouped = {}

    for record in records:

        shop = str(record["shop"]).strip().upper()

        grouped.setdefault(shop, []).append(record)

    return grouped


def get_unmapped_shops(records):

    mapping = load_group_chat_ids()

    return sorted({
        str(record["shop"]).strip().upper()
        for record in records
        if str(record["shop"]).strip().upper() not in mapping
    })


# ============================================================
# EXCEL READER
# ============================================================

def read_excel(file_path):

    workbook = load_workbook(
        file_path,
        read_only=True,
        data_only=True
    )

    try:

        worksheet = workbook.active
        rows = worksheet.iter_rows(values_only=True)

        try:
            headers = next(rows)

        except StopIteration:
            raise ValueError("Excel file is empty.")

        header_map = {
            str(value).strip().upper(): index
            for index, value in enumerate(headers)
            if value is not None
        }

        required = [
            "ACCOUNTS",
            "R. BAL",
            "A. BAL",
            "DISCREP"
        ]

        missing = [
            name for name in required
            if name not in header_map
        ]

        if missing:
            raise ValueError(
                "Missing Excel columns: "
                + ", ".join(missing)
            )

        records = []
        seen_accounts = set()

        account_index = header_map["ACCOUNTS"]
        r_index = header_map["R. BAL"]
        a_index = header_map["A. BAL"]

        for row_number, row in enumerate(rows, start=2):

            if account_index >= len(row):
                continue

            account_value = row[account_index]

            if account_value is None:
                continue

            account = str(account_value).strip()

            if not account:
                continue

            if account.upper() in ("ACCOUNTS", "TOTAL"):
                continue

            try:

                r_bal = number_value(
                    row[r_index] if r_index < len(row) else None
                )

                a_bal = number_value(
                    row[a_index] if a_index < len(row) else None
                )

            except ValueError as exc:

                raise ValueError(
                    f"Excel row {row_number}: {exc}"
                )

            discrepancy = round(r_bal - a_bal, 2)
            shop = account_shop(account)

            if not shop:
                continue

            account_key = account.upper()

            if account_key in seen_accounts:

                raise ValueError(
                    f"Duplicate account found: {account}"
                )

            seen_accounts.add(account_key)

            # Keep only positive unknown cash-in discrepancies.
            if discrepancy > 0:

                records.append({
                    "shop": shop,
                    "account": account,
                    "r_bal": round(r_bal, 2),
                    "a_bal": round(a_bal, 2),
                    "discrepancy": discrepancy
                })

        return records

    finally:
        workbook.close()


# ============================================================
# TELEGRAM REPORT BUILDER AND SPLITTER
# ============================================================

def split_telegram_report(shop, records, message_template=None):

    total = sum(
        record["discrepancy"]
        for record in records
    )

    default_template = (
        "<b>UNKNOWN CASH IN REPORT</b>\n\n"
        "Hi Team,\n\n"
        "The accounts listed below have unknown cash-in balances "
        "that need to be settled. Failure to settle the outstanding "
        "amounts may result in the closure of your DP account.\n\n"
        "<b>SHOP: {shop}</b>"
    )
    template = str(message_template or default_template).strip()
    if not template:
        template = default_template
    header = template.replace(
        "{shop}", html.escape(str(shop))
    ).replace(
        "{total}", html.escape(money(total))
    ).replace(
        "{accounts}", ""
    ) + "\n"

    account_lines = []

    for record in records:

        account = str(record["account"])

        account = re.sub(
            r"[\x00-\x1f\x7f]",
            " ",
            account
        )

        account = " ".join(account.split())

        line = (
            f"{html.escape(account)} - "
            f"{money(record['discrepancy'])}"
        )

        account_lines.append(line)

    if not account_lines:
        account_lines.append("No accounts found.")

    total_footer = (
        f"\n\n<b>TOTAL DISCREPANCY: {money(total)}</b>"
    )

    raw_parts = []
    current_lines = []

    # Reserve room for the final total and part heading.
    for line in account_lines:

        candidate_lines = current_lines + [line]

        candidate = (
            header
            + "\n<b>ACCOUNTS - PART 999/999</b>\n"
            + "<pre>\n"
            + "\n".join(candidate_lines)
            + "\n</pre>"
            + total_footer
        )

        if (
            len(candidate) > TELEGRAM_SAFE_LIMIT
            and current_lines
        ):

            raw_parts.append(current_lines)
            current_lines = [line]

        else:
            current_lines = candidate_lines

        single_candidate = (
            header
            + "\n<b>ACCOUNTS - PART 999/999</b>\n"
            + "<pre>\n"
            + line
            + "\n</pre>"
            + total_footer
        )

        if len(single_candidate) > TELEGRAM_SAFE_LIMIT:

            raise ValueError(
                "An individual account line is too long "
                "to fit in a Telegram message."
            )

    if current_lines:
        raw_parts.append(current_lines)

    total_parts = len(raw_parts)
    messages = []

    for index, lines in enumerate(raw_parts, start=1):

        footer = (
            total_footer
            if index == total_parts
            else ""
        )

        message = (
            header
            + f"\n<b>ACCOUNTS - PART {index}/{total_parts}</b>\n"
            + "<pre>\n"
            + "\n".join(lines)
            + "\n</pre>"
            + footer
        )

        if len(message) > TELEGRAM_SAFE_LIMIT:

            raise ValueError(
                f"Telegram report part {index} exceeds "
                "the safe message limit."
            )

        messages.append(message)

    return messages


# ============================================================
# TELEGRAM API
# ============================================================

def telegram_url(method):

    return (
        f"https://api.telegram.org/bot{BOT_TOKEN}/{method}"
    )


async def telegram_call(
    method,
    data=None,
    files=None,
    timeout=45,
    max_attempts=3
):

    if not BOT_TOKEN:

        raise RuntimeError(
            "Telegram bot token is missing from .env."
        )

    own_client = telegram_http is None

    client = telegram_http or httpx.AsyncClient(
        timeout=httpx.Timeout(timeout)
    )

    last_error = "Unknown Telegram error"

    try:

        for attempt in range(max_attempts):

            try:

                if files:

                    for file_info in files.values():

                        if (
                            isinstance(file_info, tuple)
                            and len(file_info) >= 2
                            and hasattr(file_info[1], "seek")
                        ):

                            file_info[1].seek(0)

                response = await client.post(
                    telegram_url(method),
                    data=data or {},
                    files=files,
                    timeout=timeout
                )

                try:
                    payload = response.json()

                except Exception:
                    payload = {}

                if response.status_code < 400 and payload.get("ok"):
                    return payload

                description = (
                    payload.get("description")
                    or response.text[:300]
                    or f"HTTP {response.status_code}"
                )

                last_error = (
                    f"Telegram {method} failed: {description}"
                )

                retryable = response.status_code in {
                    429, 500, 502, 503, 504
                }

                if not retryable or attempt == max_attempts - 1:
                    break

                retry_after = (
                    payload.get("parameters", {}).get("retry_after")
                )

                try:

                    delay = min(
                        max(float(retry_after), 1),
                        60
                    )

                except (TypeError, ValueError):

                    delay = min(
                        2 ** (attempt + 1),
                        20
                    )

                logger.warning(
                    "Telegram %s returned HTTP %s; retrying in %s seconds",
                    method,
                    response.status_code,
                    delay
                )

                await asyncio.sleep(delay)

            except asyncio.CancelledError:
                raise

            except httpx.RequestError as exc:

                last_error = (
                    f"Telegram {method} network error: "
                    f"{type(exc).__name__}"
                )

                # Do not automatically retry message sends after
                # a network timeout: Telegram may have accepted it.
                if method in {"sendMessage", "sendPhoto"}:

                    raise RuntimeError(
                        last_error
                        + ". Delivery status is unknown. "
                        "Check the Telegram group before resending."
                    ) from exc

                if attempt == max_attempts - 1:
                    break

                await asyncio.sleep(
                    min(2 ** (attempt + 1), 20)
                )

        raise RuntimeError(last_error)

    finally:

        if own_client:
            await client.aclose()


async def telegram_send_message(chat_id, message, reply_to_message_id=None):

    if len(message) > TELEGRAM_MESSAGE_LIMIT:

        raise ValueError(
            f"Message too long: {len(message)} characters."
        )

    return await telegram_call(
        "sendMessage",
        {
            "chat_id": str(chat_id),
            "text": message,
            "parse_mode": "HTML",
            "disable_web_page_preview": "true",
            **({"reply_to_message_id": int(reply_to_message_id)} if reply_to_message_id else {}),
            "allow_sending_without_reply": True,
        }
    )


async def telegram_send_photo(chat_id, image_path):

    with open(image_path, "rb") as image_file:

        return await telegram_call(
            "sendPhoto",
            {"chat_id": str(chat_id)},
            files={
                "photo": (
                    Path(image_path).name,
                    image_file,
                    "application/octet-stream"
                )
            },
            timeout=60
        )


# ============================================================
# ACCOUNT IMAGE MATCHING
# ============================================================

def find_account_images(account):

    normalized = normalize_name(account)

    if not IMAGE_DIR.exists():
        return []

    return sorted([
        path
        for path in IMAGE_DIR.iterdir()
        if (
            path.is_file()
            and path.suffix.lower() in ALLOWED_IMAGE_EXTENSIONS
            and normalize_name(path.stem) == normalized
        )
    ])


# ============================================================
# TELEGRAM OFFSET
# ============================================================

def get_saved_telegram_offset():

    with db_connection() as conn:

        row = conn.execute("""
            SELECT setting_value
            FROM app_settings
            WHERE setting_key='telegram_offset'
        """).fetchone()

    if not row or not row["setting_value"]:
        return None

    try:
        return int(row["setting_value"])

    except (TypeError, ValueError):
        return None


def save_telegram_offset(offset):

    with db_connection() as conn:

        conn.execute("""
            INSERT INTO app_settings (
                setting_key,
                setting_value
            )
            VALUES ('telegram_offset', ?)
            ON CONFLICT(setting_key)
            DO UPDATE SET setting_value=excluded.setting_value
        """, (str(int(offset)),))


# ============================================================
# TELEGRAM POLLING LOCK
# ============================================================

def acquire_telegram_lock():

    now = utc_now()
    expires = now + timedelta(seconds=90)

    with db_connection() as conn:

        conn.execute("""
            INSERT INTO app_locks (
                lock_name,
                owner_id,
                expires_at
            )
            VALUES ('telegram_polling', ?, ?)
            ON CONFLICT(lock_name)
            DO UPDATE SET
                owner_id=excluded.owner_id,
                expires_at=excluded.expires_at
            WHERE
                app_locks.owner_id=excluded.owner_id
                OR app_locks.expires_at<?
        """, (
            INSTANCE_ID,
            expires.isoformat(),
            now.isoformat()
        ))

        row = conn.execute("""
            SELECT owner_id
            FROM app_locks
            WHERE lock_name='telegram_polling'
        """).fetchone()

    return bool(
        row and row["owner_id"] == INSTANCE_ID
    )


def renew_telegram_lock():

    expires = utc_now() + timedelta(seconds=90)

    with db_connection() as conn:

        cursor = conn.execute("""
            UPDATE app_locks
            SET expires_at=?
            WHERE lock_name='telegram_polling'
              AND owner_id=?
        """, (
            expires.isoformat(),
            INSTANCE_ID
        ))

    return cursor.rowcount > 0


def release_telegram_lock():

    with db_connection() as conn:

        conn.execute("""
            DELETE FROM app_locks
            WHERE lock_name='telegram_polling'
              AND owner_id=?
        """, (INSTANCE_ID,))


# ============================================================
# REMINDER DATABASE FUNCTIONS
# ============================================================

def save_report_reminder(
    batch_id,
    shop,
    chat_id,
    report_message_ids
):

    if not report_message_ids:
        return

    now = utc_now()
    due = now + timedelta(minutes=REMINDER_MINUTES)

    first_message_id = int(report_message_ids[0])

    with db_connection() as conn:

        conn.execute("""
            INSERT OR IGNORE INTO reminders (
                batch_id,
                shop,
                chat_id,
                report_message_id,
                sent_at,
                reminder_due_at,
                status,
                reminder_count,
                attempt_count
            )
            VALUES (?, ?, ?, ?, ?, ?, 'pending', 0, 0)
        """, (
            batch_id,
            shop,
            str(chat_id),
            first_message_id,
            now.isoformat(),
            due.isoformat()
        ))

        row = conn.execute("""
            SELECT id
            FROM reminders
            WHERE chat_id=?
              AND report_message_id=?
        """, (
            str(chat_id),
            first_message_id
        )).fetchone()

        if not row:
            raise RuntimeError(
                "Could not create report reminder."
            )

        reminder_id = row["id"]

        for message_id in report_message_ids:

            conn.execute("""
                INSERT OR IGNORE INTO report_message_links (
                    reminder_id,
                    chat_id,
                    message_id
                )
                VALUES (?, ?, ?)
            """, (
                reminder_id,
                str(chat_id),
                int(message_id)
            ))


def mark_unknown_cash_in_answered(
    chat_id,
    reply_to_message_id
):

    if not reply_to_message_id:
        return False

    now = utc_iso()

    with db_connection() as conn:

        cursor = conn.execute("""
            UPDATE reminders
            SET status='answered',
                answered_at=?,
                sending_at=NULL
            WHERE id IN (
                SELECT reminder_id
                FROM report_message_links
                WHERE chat_id=?
                  AND message_id=?
            )
            AND status IN ('pending', 'reminded', 'sending')
        """, (
            now,
            str(chat_id),
            int(reply_to_message_id)
        ))

        # Backward compatibility with older reminder records.
        if cursor.rowcount == 0:

            cursor = conn.execute("""
                UPDATE reminders
                SET status='answered',
                    answered_at=?,
                    sending_at=NULL
                WHERE chat_id=?
                  AND (
                      report_message_id=?
                      OR reminder_message_id=?
                  )
                  AND status IN ('pending', 'reminded', 'sending')
            """, (
                now,
                str(chat_id),
                int(reply_to_message_id),
                int(reply_to_message_id)
            ))

    return cursor.rowcount > 0


def get_due_reminders():

    now = utc_iso()

    with db_connection() as conn:

        rows = conn.execute("""
            SELECT *
            FROM reminders
            WHERE status IN ('pending', 'reminded')
              AND reminder_due_at <= ?
              AND reminder_count < ?
              AND attempt_count < ?
            ORDER BY reminder_due_at ASC
            LIMIT 20
        """, (
            now,
            MAX_REMINDERS,
            MAX_REMINDER_ATTEMPTS
        )).fetchall()

    return [dict(row) for row in rows]


def claim_reminder(reminder_id):

    with db_connection() as conn:

        cursor = conn.execute("""
            UPDATE reminders
            SET status='sending',
                sending_at=?,
                attempt_count=attempt_count+1
            WHERE id=?
              AND status IN ('pending', 'reminded')
        """, (
            utc_iso(),
            reminder_id
        ))

    return cursor.rowcount > 0


def reminder_sent(reminder_id, message_id):

    now = utc_now()

    with db_connection() as conn:

        conn.execute("""
            UPDATE reminders
            SET status='reminded',
                reminded_at=?,
                reminder_message_id=?,
                reminder_count=reminder_count+1,
                attempt_count=0,
                sending_at=NULL,
                last_error=NULL,
                reminder_due_at=?
            WHERE id=?
        """, (
            now.isoformat(),
            int(message_id),
            (
                now + timedelta(minutes=REMINDER_MINUTES)
            ).isoformat(),
            reminder_id
        ))

        row = conn.execute("""
            SELECT chat_id
            FROM reminders
            WHERE id=?
        """, (reminder_id,)).fetchone()

        if row:

            conn.execute("""
                INSERT OR IGNORE INTO report_message_links (
                    reminder_id,
                    chat_id,
                    message_id
                )
                VALUES (?, ?, ?)
            """, (
                reminder_id,
                str(row["chat_id"]),
                int(message_id)
            ))


def reminder_failed(reminder_id, error):

    with db_connection() as conn:

        row = conn.execute("""
            SELECT attempt_count
            FROM reminders
            WHERE id=?
        """, (reminder_id,)).fetchone()

        if not row:
            return

        attempts = row["attempt_count"]

        if attempts >= MAX_REMINDER_ATTEMPTS:
            status = "failed"
            due = utc_now()

        else:
            status = "pending"
            due = utc_now() + timedelta(
                minutes=REMINDER_RETRY_MINUTES
            )

        conn.execute("""
            UPDATE reminders
            SET status=?,
                sending_at=NULL,
                reminder_due_at=?,
                last_error=?
            WHERE id=?
        """, (
            status,
            due.isoformat(),
            str(error)[:1000],
            reminder_id
        ))


def recover_stale_reminders():

    cutoff = (
        utc_now() - timedelta(minutes=STALE_SENDING_MINUTES)
    ).isoformat()

    with db_connection() as conn:

        conn.execute("""
            UPDATE reminders
            SET status='pending',
                sending_at=NULL,
                reminder_due_at=?,
                last_error='Recovered stale sending status'
            WHERE status='sending'
              AND (
                  sending_at IS NULL
                  OR sending_at<?
              )
        """, (
            utc_iso(),
            cutoff
        ))


# ============================================================
# TELEGRAM REPLY LISTENER
# ============================================================

def process_telegram_reply(message):
    """Handle replies delivered by the root application's single poller."""
    global reply_listener_running, reply_listener_message
    reply_listener_running = True
    reply_listener_message = "Listening through shared Telegram poller"
    if not isinstance(message, dict):
        return False
    chat_id = message.get("chat", {}).get("id")
    reply = message.get("reply_to_message")
    sender = message.get("from", {})
    if not chat_id or not reply or sender.get("is_bot"):
        return False
    reply_to_id = reply.get("message_id")
    if mark_unknown_cash_in_answered(chat_id, reply_to_id):
        logger.info("Unknown Cash In reply received in chat %s", chat_id)
        return True
    return False


# ============================================================
# AUTOMATIC REMINDER WORKER
# ============================================================

async def reminder_worker():

    while True:

        try:

            recover_stale_reminders()

            reminders = get_due_reminders()

            for reminder in reminders:

                reminder_id = reminder["id"]

                if not claim_reminder(reminder_id):
                    continue

                message = (
                    "🔔 <b>UNKNOWN CASH IN REMINDER</b>\n\n"
                    "Hi Team,\n"
                    "Any updates regarding the Unknown Cash In "
                    "report above? Please share the latest status. "
                    "Thank you.\n\n"
                    f"<b>Shop:</b> {html.escape(reminder['shop'])}"
                )

                try:

                    result = await telegram_send_message(
                        reminder["chat_id"],
                        message,
                        reply_to_message_id=reminder["report_message_id"],
                    )

                    message_id = (
                        result.get("result", {}).get("message_id")
                    )

                    if not message_id:

                        raise RuntimeError(
                            "Telegram did not return a reminder message ID."
                        )

                    reminder_sent(
                        reminder_id,
                        message_id
                    )

                except asyncio.CancelledError:
                    raise

                except Exception as exc:

                    logger.exception(
                        "Reminder failed for %s",
                        reminder["shop"]
                    )

                    reminder_failed(
                        reminder_id,
                        str(exc)
                    )

        except asyncio.CancelledError:
            raise

        except Exception:
            logger.exception("Reminder worker error")

        await asyncio.sleep(15)


# ============================================================
# FRONTEND
# ============================================================

@app.get("/", response_class=HTMLResponse)
async def index():

    if not HTML_FILE.exists():

        return HTMLResponse(
            "<h2>index.html not found. Put it beside server.py.</h2>",
            status_code=404
        )

    return HTMLResponse(
        HTML_FILE.read_text(encoding="utf-8")
    )


# ============================================================
# STATUS API
# ============================================================

@app.get("/api/status")
async def api_status():

    mapping = load_group_chat_ids()

    return {
        "telegram_configured": bool(BOT_TOKEN),
        "reminder_minutes": REMINDER_MINUTES,
        "max_reminders": MAX_REMINDERS,
        "max_reminder_attempts": MAX_REMINDER_ATTEMPTS,
        "configured_shops": sorted(mapping.keys()),
        "listener_running": reply_listener_running,
        "listener_message": reply_listener_message
    }


# ============================================================
# IMPORT API
# ============================================================

@app.post("/api/import")
async def import_excel(
    file: UploadFile = File(...),
    images: list[UploadFile] = File(default=[])
):

    original_filename = Path(
        file.filename or "upload.xlsx"
    ).name

    extension = Path(original_filename).suffix.lower()

    if extension not in ALLOWED_EXCEL_EXTENSIONS:

        raise HTTPException(
            status_code=400,
            detail="Only .xlsx and .xlsm Excel files are supported."
        )

    content = await file.read()

    if not content:

        raise HTTPException(
            status_code=400,
            detail="Uploaded Excel file is empty."
        )

    if len(content) > MAX_EXCEL_SIZE:

        raise HTTPException(
            status_code=413,
            detail="Excel file exceeds the 25 MB limit."
        )

    stored_name = (
        f"{uuid.uuid4().hex}_{safe_filename(original_filename)}"
    )

    excel_path = UPLOAD_DIR / stored_name

    try:

        excel_path.write_bytes(content)
        records = read_excel(excel_path)

    except Exception as exc:

        excel_path.unlink(missing_ok=True)

        raise HTTPException(
            status_code=400,
            detail=str(exc)
        )

    finally:
        await file.close()

    saved_images = []
    image_errors = []

    for image in images:

        image_name = Path(
            image.filename or "image"
        ).name

        image_name = safe_filename(image_name)
        image_extension = Path(image_name).suffix.lower()

        if image_extension not in ALLOWED_IMAGE_EXTENSIONS:

            image_errors.append(
                f"{image_name}: unsupported image format"
            )

            await image.close()
            continue

        image_content = await image.read()

        if len(image_content) > MAX_IMAGE_SIZE:

            image_errors.append(
                f"{image_name}: exceeds 10 MB"
            )

            await image.close()
            continue

        if not image_content:

            await image.close()
            continue

        destination = IMAGE_DIR / image_name

        try:

            # Preserve existing images instead of overwriting them.
            if destination.exists():

                image_errors.append(
                    f"{image_name}: already exists; existing image preserved"
                )

            else:

                destination.write_bytes(image_content)
                saved_images.append(image_name)

        except OSError as exc:

            image_errors.append(
                f"{image_name}: {str(exc)}"
            )

        finally:
            await image.close()

    batch_id = uuid.uuid4().hex

    total_discrepancy = round(
        sum(record["discrepancy"] for record in records),
        2
    )

    try:

        with db_connection() as conn:

            conn.execute("""
                INSERT INTO batches (
                    id,
                    filename,
                    created_at,
                    total_accounts,
                    total_discrepancy
                )
                VALUES (?, ?, ?, ?, ?)
            """, (
                batch_id,
                original_filename,
                utc_iso(),
                len(records),
                total_discrepancy
            ))

            for record in records:

                conn.execute("""
                    INSERT INTO records (
                        batch_id,
                        shop,
                        account,
                        r_bal,
                        a_bal,
                        discrepancy
                    )
                    VALUES (?, ?, ?, ?, ?, ?)
                """, (
                    batch_id,
                    record["shop"],
                    record["account"],
                    record["r_bal"],
                    record["a_bal"],
                    record["discrepancy"]
                ))

    except Exception:

        excel_path.unlink(missing_ok=True)

        logger.exception(
            "Excel database import failed"
        )

        raise

    return {
        "success": True,
        "batch_id": batch_id,
        "filename": original_filename,
        "total_accounts": len(records),
        "total_discrepancy": total_discrepancy,
        "shops": sorted({
            record["shop"] for record in records
        }),
        "unmapped_shops": get_unmapped_shops(records),
        "saved_images": saved_images,
        "image_errors": image_errors
    }


# ============================================================
# LATEST REPORT API
# ============================================================

@app.get("/api/latest")
async def latest_batch():

    with db_connection() as conn:

        row = conn.execute("""
            SELECT *
            FROM batches
            ORDER BY created_at DESC
            LIMIT 1
        """).fetchone()

    if not row:

        return {
            "success": True,
            "batch": None,
            "records": [],
            "groups": {},
            "unmapped_shops": []
        }

    batch = dict(row)
    records = get_batch_records(batch["id"])

    return {
        "success": True,
        "batch": batch,
        "records": records,
        "groups": group_records(records),
        "unmapped_shops": get_unmapped_shops(records)
    }


# ============================================================
# BATCH DETAILS API
# ============================================================

@app.get("/api/batch/{batch_id}")
async def batch_details(batch_id: str):

    batch = get_batch(batch_id)

    if not batch:

        raise HTTPException(
            status_code=404,
            detail="Batch not found."
        )

    records = get_batch_records(batch_id)

    return {
        "success": True,
        "batch": batch,
        "records": records,
        "groups": group_records(records),
        "unmapped_shops": get_unmapped_shops(records)
    }


# ============================================================
# SEND TELEGRAM REPORTS API
# ============================================================

@app.post("/api/send/{batch_id}")
async def send_reports(
    batch_id: str,
    payload: dict = Body(default={})
):

    if not BOT_TOKEN:

        raise HTTPException(
            status_code=500,
            detail="Telegram bot token is not configured."
        )

    batch = get_batch(batch_id)

    if not batch:

        raise HTTPException(
            status_code=404,
            detail="Batch not found."
        )

    records = get_batch_records(batch_id)
    grouped = group_records(records)

    requested_shops = payload.get("shops", [])
    message_template = payload.get("message_template")
    if message_template is not None and not isinstance(message_template, str):
        raise HTTPException(status_code=400, detail="message_template must be text.")
    if isinstance(message_template, str) and len(message_template) > 3000:
        raise HTTPException(status_code=400, detail="Message template is too long (maximum 3000 characters).")

    if not isinstance(requested_shops, list):

        raise HTTPException(
            status_code=400,
            detail="shops must be a list."
        )

    selected_shops = sorted({
        str(shop).strip().upper()
        for shop in requested_shops
        if str(shop).strip()
    })

    if not selected_shops:

        raise HTTPException(
            status_code=400,
            detail="Select at least one shop."
        )

    mapping = load_group_chat_ids()

    results = []
    account_results = []
    errors = []
    sent_shops = []
    failed_shops = []
    partial_shops = []

    for shop in selected_shops:

        if shop not in grouped:

            failed_shops.append(shop)

            error = "Shop not found in this batch."

            errors.append({
                "shop": shop,
                "error": error
            })

            results.append({
                "shop": shop,
                "success": False,
                "telegram_group": shop,
                "chat_id": None,
                "message_ids": [],
                "error": error
            })
            for record in grouped.get(shop, []):
                account_results.append({"shop": shop, "account": record.get("account"), "status": "failed", "chat_id": None, "reason": error})

            continue

        chat_id = mapping.get(shop)

        if not chat_id:

            failed_shops.append(shop)

            error = "Telegram group ID is not configured."

            errors.append({
                "shop": shop,
                "error": error
            })

            results.append({
                "shop": shop,
                "success": False,
                "telegram_group": shop,
                "chat_id": None,
                "message_ids": [],
                "error": error
            })
            for record in grouped[shop]:
                account_results.append({"shop": shop, "account": record.get("account"), "status": "skipped", "chat_id": None, "reason": error})

            continue

        sent_message_ids = []
        photo_errors = []
        report_error = None

        try:

            messages = split_telegram_report(
                shop,
                grouped[shop],
                message_template=message_template
            )

            for message in messages:

                result = await telegram_send_message(
                    chat_id,
                    message
                )

                message_id = (
                    result.get("result", {}).get("message_id")
                )

                if not message_id:

                    raise RuntimeError(
                        "Telegram did not return a message ID."
                    )

                sent_message_ids.append(int(message_id))

        except asyncio.CancelledError:
            raise

        except Exception as exc:

            report_error = str(exc)

            logger.exception(
                "Report delivery failed for shop %s",
                shop
            )

        # Register all successfully delivered text parts.
        if sent_message_ids:

            try:

                save_report_reminder(
                    batch_id,
                    shop,
                    chat_id,
                    sent_message_ids
                )

            except Exception as exc:

                logger.exception(
                    "Reminder tracking failed for shop %s",
                    shop
                )

                errors.append({
                    "shop": shop,
                    "error": (
                        "Report sent, but reminder tracking failed: "
                        + str(exc)
                    )
                })

        # Send images only after the complete text report succeeds.
        if not report_error:

            for record in grouped[shop]:

                for image_path in find_account_images(
                    record["account"]
                ):

                    try:

                        await telegram_send_photo(
                            chat_id,
                            image_path
                        )

                    except asyncio.CancelledError:
                        raise

                    except Exception as exc:

                        photo_errors.append({
                            "account": record["account"],
                            "error": str(exc)
                        })

                        logger.exception(
                            "Image sending failed for %s",
                            record["account"]
                        )

        if report_error:

            if sent_message_ids:
                partial_shops.append(shop)

            else:
                failed_shops.append(shop)

            errors.append({
                "shop": shop,
                "error": report_error,
                "sent_message_ids": sent_message_ids
            })

            results.append({
                "shop": shop,
                "success": False,
                "partial": bool(sent_message_ids),
                "telegram_group": shop,
                "chat_id": str(chat_id),
                "message_ids": sent_message_ids,
                "message_parts_sent": len(sent_message_ids),
                "images_failed": photo_errors,
                "error": report_error
            })
            account_status = "partial" if sent_message_ids else "failed"
            for record in grouped[shop]:
                account_results.append({"shop": shop, "account": record.get("account"), "status": account_status, "chat_id": str(chat_id), "message_ids": sent_message_ids, "reason": report_error})

            continue

        sent_shops.append(shop)

        results.append({
            "shop": shop,
            "success": True,
            "telegram_group": shop,
            "chat_id": str(chat_id),
            "message_id": (
                sent_message_ids[0]
                if sent_message_ids else None
            ),
            "message_ids": sent_message_ids,
            "message_parts": len(sent_message_ids),
            "images_failed": photo_errors,
            "image_failure_count": len(photo_errors)
        })
        failed_image_accounts = {item.get("account") for item in photo_errors}
        for record in grouped[shop]:
            account_results.append({
                "shop": shop,
                "account": record.get("account"),
                "status": "sent_with_image_failure" if record.get("account") in failed_image_accounts else "sent",
                "chat_id": str(chat_id),
                "message_ids": sent_message_ids,
                "reason": "; ".join(item.get("error", "") for item in photo_errors if item.get("account") == record.get("account")) or None
            })

        for photo_error in photo_errors:

            errors.append({
                "shop": shop,
                "account": photo_error["account"],
                "error": photo_error["error"]
            })

    if partial_shops:

        delivery_status = "partial"

    elif sent_shops and failed_shops:

        delivery_status = "partial"

    elif sent_shops:

        delivery_status = "sent"

    else:

        delivery_status = "failed"

    return {
        "success": bool(sent_shops or partial_shops),
        "delivery_status": delivery_status,
        "message": (
            "Reports sent successfully."
            if delivery_status == "sent"
            else (
                "Some reports were sent completely or partially. "
                "Check the delivery details."
                if delivery_status == "partial"
                else "No reports were confirmed as sent."
            )
        ),
        "requested_shops": requested_shops,
        "selected_shops": selected_shops,
        "mapping_file": "unknown_cash_in/group_chat_ids.json",
        "group_results": results,
        "account_results": account_results,
        "sent_shops": sent_shops,
        "failed_shops": failed_shops,
        "partial_shops": partial_shops,
        "results": results,
        "errors": errors
    }


# ============================================================
# REMINDERS API
# ============================================================

@app.get("/api/reminders")
async def reminders_list():

    with db_connection() as conn:

        rows = conn.execute("""
            SELECT *
            FROM reminders
            ORDER BY sent_at DESC
            LIMIT 500
        """).fetchall()

    return {
        "success": True,
        "reminders": [dict(row) for row in rows]
    }


# ============================================================
# HISTORY API
# ============================================================

@app.get("/api/history")
async def history():

    with db_connection() as conn:

        rows = conn.execute("""
            SELECT
                b.*,
                COUNT(r.id) AS record_count
            FROM batches b
            LEFT JOIN records r
                ON r.batch_id=b.id
            GROUP BY b.id
            ORDER BY b.created_at DESC
            LIMIT 200
        """).fetchall()

    return {
        "success": True,
        "history": [dict(row) for row in rows]
    }


# ============================================================
# DELETE HISTORY API
# ============================================================

@app.delete("/api/history/{batch_id}")
async def delete_history(batch_id: str):

    batch = get_batch(batch_id)

    if not batch:

        raise HTTPException(
            status_code=404,
            detail="Batch not found."
        )

    original_filename = batch["filename"]
    safe_original_name = safe_filename(original_filename)

    try:

        with db_connection() as conn:

            # Delete child records before the batch.
            conn.execute("""
                DELETE FROM report_message_links
                WHERE reminder_id IN (
                    SELECT id
                    FROM reminders
                    WHERE batch_id=?
                )
            """, (batch_id,))

            conn.execute("""
                DELETE FROM reminders
                WHERE batch_id=?
            """, (batch_id,))

            conn.execute("""
                DELETE FROM records
                WHERE batch_id=?
            """, (batch_id,))

            cursor = conn.execute("""
                DELETE FROM batches
                WHERE id=?
            """, (batch_id,))

            if cursor.rowcount == 0:

                raise HTTPException(
                    status_code=404,
                    detail="Batch not found."
                )

        deleted_files = []

        for path in UPLOAD_DIR.iterdir():

            if (
                path.is_file()
                and path.name.endswith("_" + safe_original_name)
            ):

                try:

                    path.unlink()
                    deleted_files.append(path.name)

                except OSError:

                    logger.exception(
                        "Could not delete uploaded file: %s",
                        path
                    )

        return {
            "success": True,
            "message": "Batch deleted successfully.",
            "batch_id": batch_id,
            "deleted_files": deleted_files
        }

    except HTTPException:
        raise

    except Exception as exc:

        logger.exception(
            "Failed to delete batch %s",
            batch_id
        )

        raise HTTPException(
            status_code=500,
            detail=f"Failed to delete batch: {str(exc)}"
        )


# ============================================================
# HEALTH CHECK
# ============================================================

@app.get("/api/health")
async def health():

    return {
        "success": True,
        "application": "Unknown Cash In",
        "telegram_configured": bool(BOT_TOKEN),
        "listener_running": reply_listener_running,
        "time": utc_iso()
    }


# ============================================================
# ROOT-MANAGED BACKGROUND TASKS
# ============================================================

async def ensure_background_tasks():
    """Start only the Unknown Cash In reminder worker and HTTP client.

    Telegram getUpdates is owned exclusively by the root application.
    """
    global reminder_task, telegram_http
    global reply_listener_running, reply_listener_message
    async with background_lock:
        initialize_database()
        if telegram_http is None:
            telegram_http = httpx.AsyncClient(
                timeout=httpx.Timeout(45, connect=15),
                limits=httpx.Limits(max_connections=20, max_keepalive_connections=10),
            )
        if reminder_task is None or reminder_task.done():
            reminder_task = asyncio.create_task(
                reminder_worker(), name="unknown-cash-in-reminder-worker"
            )
        reply_listener_running = bool(BOT_TOKEN)
        reply_listener_message = (
            "Listening through shared Telegram poller" if BOT_TOKEN
            else "Bot token is missing"
        )


async def shutdown_background_tasks():
    global reminder_task, telegram_http, reply_listener_running
    async with background_lock:
        task = reminder_task
        if task is not None:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            reminder_task = None
        if telegram_http is not None:
            await telegram_http.aclose()
            telegram_http = None
        reply_listener_running = False


@app.on_event("startup")
async def startup_event():
    # Mounted sub-app startup is intentionally not relied upon; root lifespan
    # calls ensure_background_tasks() explicitly.
    initialize_database()


@app.on_event("shutdown")
async def shutdown_event():
    await shutdown_background_tasks()
