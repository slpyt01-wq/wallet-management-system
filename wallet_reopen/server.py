
import asyncio
import json
import logging
import math
import os
import re
import sqlite3

from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import httpx
from dotenv import load_dotenv
from fastapi import (
    FastAPI,
    File,
    Form,
    HTTPException,
    Request,
    UploadFile,
)
from fastapi.responses import FileResponse
from openpyxl import load_workbook


# ============================================================
# CONFIGURATION
# ============================================================

BASE_DIR = Path(__file__).resolve().parent
ROOT_DIR = BASE_DIR.parent

load_dotenv(ROOT_DIR / ".env", override=False)

DATA_DIR = Path(os.getenv("WALLET_DATA_DIR", "/data" if os.getenv("RAILWAY_ENVIRONMENT") else str(ROOT_DIR / "data"))).resolve()
MODULE_DATA_DIR = DATA_DIR / "wallet_reopen"
MODULE_DATA_DIR.mkdir(parents=True, exist_ok=True)
DB_PATH = MODULE_DATA_DIR / "wallet_monitor.db"
INDEX_FILE = BASE_DIR / "index.html"

ROOT_BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
MODULE_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()

if (
    ROOT_BOT_TOKEN
    and MODULE_BOT_TOKEN
    and ROOT_BOT_TOKEN != MODULE_BOT_TOKEN
):
    raise RuntimeError(
        "Telegram token mismatch. BOT_TOKEN and "
        "TELEGRAM_BOT_TOKEN must contain the same token."
    )

BOT_TOKEN = MODULE_BOT_TOKEN or ROOT_BOT_TOKEN

FOLLOWUP_MINUTES = 60
SCHEDULER_INTERVAL = 15
STALE_SENDING_MINUTES = 10

TELEGRAM_MESSAGE_LIMIT = 4096
SAFE_MESSAGE_LIMIT = 4000

TELEGRAM_API = (
    f"https://api.telegram.org/bot{BOT_TOKEN}"
    if BOT_TOKEN else ""
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)

logger = logging.getLogger("wallet_reopen")

app = FastAPI(
    title="Wallet Reopen Monitor",
    version="2.4.1",
)


# ============================================================
# TIME HELPERS
# ============================================================

def utc_now():
    return datetime.now(timezone.utc)


def utc_iso(value=None):
    return (value or utc_now()).isoformat()


def parse_datetime(value):
    if not value:
        return None

    try:
        result = datetime.fromisoformat(str(value))

        if result.tzinfo is None:
            result = result.replace(tzinfo=timezone.utc)

        return result.astimezone(timezone.utc)

    except (ValueError, TypeError):
        return None


# ============================================================
# TELEGRAM GROUP MAPPING
# ============================================================

def load_group_chat_ids():
    mapping_file = MODULE_DATA_DIR / "group_chat_ids.json"

    try:
        if mapping_file.exists():
            data = json.loads(
                mapping_file.read_text(encoding="utf-8")
            )
        else:
            data = json.loads(
                os.getenv("GROUP_CHAT_IDS_JSON", "{}")
            )

        if not isinstance(data, dict):
            logger.error(
                "Telegram group mapping must be a JSON object."
            )
            return {}

        mapping = {}

        for key, value in data.items():
            group_name = str(key).strip().upper()
            chat_id = str(value).strip()

            if group_name and chat_id:
                mapping[group_name] = chat_id

        return mapping

    except (json.JSONDecodeError, OSError):
        logger.exception(
            "Unable to load Telegram group mappings."
        )
        return {}


GROUP_CHAT_IDS = load_group_chat_ids()


# ============================================================
# DATABASE
# ============================================================

@contextmanager
def db_connect():
    con = sqlite3.connect(
        str(DB_PATH),
        timeout=30,
    )

    con.row_factory = sqlite3.Row

    try:
        con.execute("PRAGMA busy_timeout = 30000")
        con.execute("PRAGMA foreign_keys = ON")

        yield con

        con.commit()

    except Exception:
        con.rollback()
        raise

    finally:
        con.close()


def initialize_database():
    DB_PATH.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with db_connect() as con:

        con.execute("PRAGMA journal_mode = WAL")

        con.execute("""
            CREATE TABLE IF NOT EXISTS account_state (
                group_name TEXT NOT NULL,
                wallet_name TEXT NOT NULL,
                last_balance REAL NOT NULL,
                below_notified INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (group_name, wallet_name)
            )
        """)

        con.execute("""
            CREATE TABLE IF NOT EXISTS reopen_tracker (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                telegram_group TEXT NOT NULL,
                chat_id TEXT NOT NULL,
                wallets_json TEXT NOT NULL,
                message TEXT NOT NULL,
                telegram_message_id INTEGER,
                followup_message_id INTEGER,
                sent_at TEXT NOT NULL,
                followup_due_at TEXT NOT NULL,
                followup_sent_at TEXT,
                replied_at TEXT,
                completed_at TEXT,
                status TEXT NOT NULL DEFAULT 'pending',
                last_error TEXT,
                created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)

        con.execute("""
            CREATE INDEX IF NOT EXISTS idx_reopen_due
            ON reopen_tracker(status, followup_due_at)
        """)

        con.execute("""
            CREATE INDEX IF NOT EXISTS idx_reopen_chat_message
            ON reopen_tracker(chat_id, telegram_message_id)
        """)

        con.execute("""
            CREATE INDEX IF NOT EXISTS idx_reopen_followup_message
            ON reopen_tracker(chat_id, followup_message_id)
        """)

        # Root server owns Telegram polling.
        con.execute("""
            CREATE TABLE IF NOT EXISTS wallet_send_reports (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                file_name TEXT,
                created_at TEXT NOT NULL,
                report_json TEXT NOT NULL
            )
        """)

        con.execute("""
            CREATE TABLE IF NOT EXISTS telegram_poll_state (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                update_offset INTEGER NOT NULL DEFAULT 0
            )
        """)

        con.execute("""
            INSERT OR IGNORE INTO telegram_poll_state (
                id, update_offset
            ) VALUES (1, 0)
        """)

        # Migrate existing databases safely.
        columns = {
            row["name"]
            for row in con.execute(
                "PRAGMA table_info(reopen_tracker)"
            ).fetchall()
        }

        if "followup_started_at" not in columns:
            con.execute("""
                ALTER TABLE reopen_tracker
                ADD COLUMN followup_started_at TEXT
            """)

    logger.info(
        "Wallet Reopen database initialized: %s",
        DB_PATH,
    )


initialize_database()


# ============================================================
# BACKGROUND TASK MANAGEMENT
# ============================================================

scheduler_task = None
background_lock = asyncio.Lock()
send_lock = asyncio.Lock()


async def ensure_background_tasks():
    """
    Root server calls this function.

    This module starts only its follow-up scheduler.
    Telegram getUpdates polling belongs to the root server.
    """

    global scheduler_task

    async with background_lock:

        if not BOT_TOKEN:
            logger.warning(
                "Follow-up scheduler not started: "
                "Telegram bot token is missing."
            )
            return

        if (
            scheduler_task is None
            or scheduler_task.done()
        ):
            scheduler_task = asyncio.create_task(
                followup_scheduler(),
                name="wallet-reopen-followup-scheduler",
            )

            logger.info(
                "Wallet follow-up scheduler started."
            )


async def shutdown_background_tasks():
    global scheduler_task

    async with background_lock:

        task = scheduler_task

        if task is not None:

            if not task.done():
                task.cancel()

                await asyncio.gather(
                    task,
                    return_exceptions=True,
                )

            scheduler_task = None

    logger.info(
        "Wallet Reopen background tasks stopped."
    )


# ============================================================
# TELEGRAM API
# ============================================================

async def telegram_api(
    method,
    payload=None,
    timeout=35,
    max_attempts=3,
):
    """
    sendMessage is not automatically retried after a network
    error or timeout because Telegram may already have delivered it.

    HTTP 429 is retried using Telegram retry_after.
    Other API errors are treated as failures.
    """

    if not BOT_TOKEN:
        raise RuntimeError(
            "Telegram bot token is missing in the .env file."
        )

    url = f"{TELEGRAM_API}/{method}"
    last_error = None

    async with httpx.AsyncClient(
        timeout=timeout,
    ) as client:

        for attempt in range(1, max_attempts + 1):

            try:

                response = await client.post(
                    url,
                    json=payload or {},
                )

                try:
                    data = response.json()
                except ValueError as exc:
                    raise RuntimeError(
                        "Telegram returned invalid JSON "
                        f"(HTTP {response.status_code})."
                    ) from exc

                if not isinstance(data, dict):
                    raise RuntimeError(
                        "Telegram returned an invalid response."
                    )

                # Telegram rate limiting.
                if response.status_code == 429:

                    retry_after = (
                        data.get("parameters", {}).get(
                            "retry_after",
                            3,
                        )
                    )

                    try:
                        retry_after = int(retry_after)
                    except (TypeError, ValueError):
                        retry_after = 3

                    retry_after = max(
                        1,
                        min(retry_after, 60),
                    )

                    if attempt < max_attempts:
                        logger.warning(
                            "Telegram rate limit. "
                            "Retrying in %s seconds.",
                            retry_after,
                        )

                        await asyncio.sleep(retry_after)
                        continue

                    raise RuntimeError(
                        data.get(
                            "description",
                            "Telegram rate limit exceeded.",
                        )
                    )

                if (
                    response.status_code >= 400
                    or not data.get("ok")
                ):
                    raise RuntimeError(
                        data.get(
                            "description",
                            f"Telegram API error "
                            f"{response.status_code}",
                        )
                    )

                return data.get("result")

            except asyncio.CancelledError:
                raise

            except (
                httpx.TimeoutException,
                httpx.NetworkError,
            ) as exc:

                last_error = exc

                # Do not retry ambiguous sendMessage requests.
                if method == "sendMessage":
                    break

                if attempt >= max_attempts:
                    break

                delay = min(2 ** attempt, 8)

                logger.warning(
                    "Telegram %s network error. "
                    "Attempt %s/%s. Retrying in %s seconds.",
                    method,
                    attempt,
                    max_attempts,
                    delay,
                )

                await asyncio.sleep(delay)

            except RuntimeError:
                raise

    raise RuntimeError(
        f"Telegram {method} failed: {last_error}"
    )


async def telegram_send(chat_id, message, reply_to_message_id=None):
    message = str(message).strip()

    if not message:
        raise RuntimeError(
            "Telegram message cannot be empty."
        )

    if len(message) > TELEGRAM_MESSAGE_LIMIT:
        raise RuntimeError(
            "Telegram message exceeds the 4096-character limit."
        )

    result = await telegram_api(
        "sendMessage",
        {
            "chat_id": chat_id,
            "text": message,
            **({"reply_to_message_id": int(reply_to_message_id)} if reply_to_message_id else {}),
            "allow_sending_without_reply": True,
        },
        timeout=35,
        max_attempts=3,
    )

    if (
        not isinstance(result, dict)
        or result.get("message_id") is None
    ):
        raise RuntimeError(
            "Telegram did not return a valid message ID."
        )

    return result


# ============================================================
# MESSAGE FORMAT
# ============================================================

def make_wallet_message(wallet_names):
    wallet_lines = "\n".join(
        str(name).strip()
        for name in wallet_names
        if str(name).strip()
    )

    return (
        "Hi team,\n\n"
        "This wallet balance has already been reduced. "
        "Can we reopen this wallet?\n\n"
        f"{wallet_lines}\n\n"
        "Thank you."
    )


def split_wallet_messages(wallet_names):
    chunks = []
    current_wallets = []

    for wallet in wallet_names:

        wallet = str(wallet).strip()

        if not wallet:
            continue

        trial = current_wallets + [wallet]

        if (
            len(make_wallet_message(trial))
            > SAFE_MESSAGE_LIMIT
            and current_wallets
        ):
            chunks.append(current_wallets)
            current_wallets = [wallet]

        else:
            current_wallets = trial

        if (
            len(make_wallet_message(current_wallets))
            > TELEGRAM_MESSAGE_LIMIT
        ):
            raise ValueError(
                f"Wallet name is too long to send: {wallet}"
            )

    if current_wallets:
        chunks.append(current_wallets)

    return chunks


def split_wallet_items(items):
    """
    Split actual account records instead of matching wallet names.
    This prevents duplicate wallet names from causing incorrect
    notification-state updates.
    """

    chunks = []
    current_items = []

    for item in items:

        trial = current_items + [item]

        trial_names = [
            row["wallet"]
            for row in trial
        ]

        if (
            len(make_wallet_message(trial_names))
            > SAFE_MESSAGE_LIMIT
            and current_items
        ):
            chunks.append(current_items)
            current_items = [item]

        else:
            current_items = trial

        current_names = [
            row["wallet"]
            for row in current_items
        ]

        if (
            len(make_wallet_message(current_names))
            > TELEGRAM_MESSAGE_LIMIT
        ):
            raise ValueError(
                "Wallet name is too long to send: "
                + str(item["wallet"])
            )

    if current_items:
        chunks.append(current_items)

    return chunks


# ============================================================
# EXCEL HELPERS
# ============================================================

def normalize_header(value: Any) -> str:
    return str(value or "").strip().lower()


def parse_balance(value: Any) -> float:

    if value is None or str(value).strip() == "":
        raise ValueError("Empty balance")

    if isinstance(value, bool):
        raise ValueError("Invalid balance")

    if isinstance(value, (int, float)):
        result = float(value)

    else:
        cleaned = (
            str(value)
            .strip()
            .replace(",", "")
            .replace(" ", "")
        )

        if (
            cleaned.startswith("(")
            and cleaned.endswith(")")
        ):
            cleaned = "-" + cleaned[1:-1]

        result = float(cleaned)

    if not math.isfinite(result):
        raise ValueError("Invalid balance")

    return result


def wallet_only(account_value: Any) -> str:
    account = str(account_value or "").strip()

    if " - " in account:
        return account.split(" - ", 1)[1].strip()

    return account


def wallet_group_key(wallet_name: str) -> str:
    return (
        str(wallet_name or "")
        .strip()
        .split("-", 1)[0]
        .strip()
        .upper()
    )


def read_excel(upload: UploadFile):

    filename = (upload.filename or "").lower()

    if not filename.endswith((".xlsx", ".xlsm")):
        raise HTTPException(
            status_code=400,
            detail="Please upload an .xlsx or .xlsm Excel file.",
        )

    try:
        workbook = load_workbook(
            upload.file,
            data_only=True,
            read_only=True,
        )

    except Exception as exc:
        raise HTTPException(
            status_code=400,
            detail=f"Could not read Excel file: {exc}",
        ) from exc

    try:

        sheet = (
            workbook["BALANCE LIMIT"]
            if "BALANCE LIMIT" in workbook.sheetnames
            else workbook.active
        )

        iterator = sheet.iter_rows(values_only=True)
        headers = next(iterator, None)

        if not headers:
            raise HTTPException(
                status_code=400,
                detail="The Excel sheet is empty.",
            )

        header_map = {
            normalize_header(value): index
            for index, value in enumerate(headers)
            if value is not None
        }

        required = [
            "group",
            "account",
            "balance",
        ]

        missing = [
            name
            for name in required
            if name not in header_map
        ]

        if missing:
            raise HTTPException(
                status_code=400,
                detail=(
                    "Missing required Excel columns: "
                    + ", ".join(missing)
                ),
            )

        found = {}
        invalid_rows = []

        for excel_row_number, row in enumerate(iterator, start=2):

            try:

                group_name = str(
                    row[header_map["group"]] or ""
                ).strip()

                wallet_name = wallet_only(
                    row[header_map["account"]]
                )

                # Invalid or blank balances are treated as zero so the
                # identified wallet remains eligible for the normal group send.
                try:
                    balance = parse_balance(row[header_map["balance"]])
                except (ValueError, TypeError):
                    balance = 0.0

                if not group_name or not wallet_name:
                    route_group = wallet_group_key(wallet_name) if wallet_name else ""
                    invalid_rows.append({
                        "row": excel_row_number,
                        "values": [str(value) if value is not None else "" for value in row],
                        "group": group_name,
                        "wallet": wallet_name,
                        "route_group": route_group,
                        "sendable": bool(group_name and wallet_name and route_group),
                        "reason": "Missing group or account"
                    })
                    continue

                key = (
                    group_name,
                    wallet_name,
                )

                # Duplicate group + wallet rows count once.
                found[key] = {
                    "group": group_name,
                    "wallet": wallet_name,
                    "route_group": wallet_group_key(
                        wallet_name
                    ),
                    "balance": balance,
                }

            except (
                ValueError,
                IndexError,
                TypeError,
            ) as exc:
                # Keep account/group information from invalid rows.
                # If the account can be identified, it can still be
                # routed to Telegram even when (for example) balance
                # is blank or malformed.
                raw_group = ""
                raw_account = ""
                try:
                    raw_group = str(row[header_map["group"]] or "").strip()
                except (IndexError, TypeError):
                    pass
                try:
                    raw_account = wallet_only(row[header_map["account"]])
                except (IndexError, TypeError):
                    pass

                route_group = wallet_group_key(raw_account) if raw_account else ""
                invalid_rows.append({
                    "row": excel_row_number,
                    "values": [str(value) if value is not None else "" for value in row],
                    "group": raw_group,
                    "wallet": raw_account,
                    "route_group": route_group,
                    "sendable": bool(raw_group and raw_account and route_group),
                    "reason": str(exc) or "Invalid row data"
                })

        return list(found.values()), invalid_rows

    finally:
        workbook.close()


# ============================================================
# BALANCE NOTIFICATION STATE
# ============================================================

def get_candidate_rows(rows, threshold):

    """
    Every explicit Excel preview/send includes ALL rows below threshold.
    Notification history remains available for tracking and follow-ups, but
    it no longer suppresses a wallet from a newly uploaded workbook.
    """
    return [
        item
        for item in (rows or [])
        if item["balance"] < threshold
    ]


def save_balance_state(
    item,
    notified=None,
    threshold=10000,
):

    with db_connect() as con:

        existing = con.execute("""
            SELECT below_notified
            FROM account_state
            WHERE group_name = ?
              AND wallet_name = ?
        """, (
            item["group"],
            item["wallet"],
        )).fetchone()

        if item["balance"] >= threshold:
            state = 0

        elif notified is True:
            state = 1

        elif existing is not None:
            state = int(existing["below_notified"])

        else:
            state = 0

        con.execute("""
            INSERT INTO account_state (
                group_name,
                wallet_name,
                last_balance,
                below_notified,
                updated_at
            )
            VALUES (?, ?, ?, ?, CURRENT_TIMESTAMP)

            ON CONFLICT(group_name, wallet_name)
            DO UPDATE SET
                last_balance = excluded.last_balance,
                below_notified = excluded.below_notified,
                updated_at = CURRENT_TIMESTAMP
        """, (
            item["group"],
            item["wallet"],
            item["balance"],
            state,
        ))


def reset_reached_balances(rows, threshold):

    with db_connect() as con:

        for item in rows:

            if item["balance"] < threshold:
                continue

            con.execute("""
                INSERT INTO account_state (
                    group_name,
                    wallet_name,
                    last_balance,
                    below_notified,
                    updated_at
                )
                VALUES (?, ?, ?, 0, CURRENT_TIMESTAMP)

                ON CONFLICT(group_name, wallet_name)
                DO UPDATE SET
                    last_balance = excluded.last_balance,
                    below_notified = 0,
                    updated_at = CURRENT_TIMESTAMP
            """, (
                item["group"],
                item["wallet"],
                item["balance"],
            ))


# ============================================================
# ATOMIC SUCCESSFUL NOTIFICATION RECORD
# ============================================================

def record_successful_notification(
    telegram_group,
    chat_id,
    items,
    message,
    telegram_message_id,
    followup_minutes,
):
    """
    Saves the tracker and all corresponding account states
    in one SQLite transaction.
    """

    if telegram_message_id is None:
        raise ValueError(
            "Cannot create tracker without Telegram message ID."
        )

    if not items:
        raise ValueError(
            "Cannot create tracker without wallet records."
        )

    sent_time = utc_now()
    due_time = sent_time + timedelta(
        minutes=followup_minutes
    )

    wallets = [
        item["wallet"]
        for item in items
    ]

    with db_connect() as con:

        cursor = con.execute("""
            INSERT INTO reopen_tracker (
                telegram_group,
                chat_id,
                wallets_json,
                message,
                telegram_message_id,
                sent_at,
                followup_due_at,
                status
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, 'pending')
        """, (
            telegram_group,
            str(chat_id),
            json.dumps(
                wallets,
                ensure_ascii=False,
            ),
            message,
            int(telegram_message_id),
            utc_iso(sent_time),
            utc_iso(due_time),
        ))

        tracker_id = cursor.lastrowid

        for item in items:

            con.execute("""
                INSERT INTO account_state (
                    group_name,
                    wallet_name,
                    last_balance,
                    below_notified,
                    updated_at
                )
                VALUES (?, ?, ?, 1, CURRENT_TIMESTAMP)

                ON CONFLICT(group_name, wallet_name)
                DO UPDATE SET
                    last_balance = excluded.last_balance,
                    below_notified = 1,
                    updated_at = CURRENT_TIMESTAMP
            """, (
                item["group"],
                item["wallet"],
                item["balance"],
            ))

    return tracker_id


def best_effort_mark_notified(items):
    """
    If Telegram accepted a message but the tracker transaction
    failed, try to prevent duplicate notifications.

    The missing tracker must still be checked manually.
    """

    try:

        with db_connect() as con:

            for item in items:

                con.execute("""
                    INSERT INTO account_state (
                        group_name,
                        wallet_name,
                        last_balance,
                        below_notified,
                        updated_at
                    )
                    VALUES (?, ?, ?, 1, CURRENT_TIMESTAMP)

                    ON CONFLICT(group_name, wallet_name)
                    DO UPDATE SET
                        last_balance = excluded.last_balance,
                        below_notified = 1,
                        updated_at = CURRENT_TIMESTAMP
                """, (
                    item["group"],
                    item["wallet"],
                    item["balance"],
                ))

    except Exception:
        logger.exception(
            "Could not save fallback notification states."
        )


# ============================================================
# TRACKER STATUS
# ============================================================

def get_tracker_status(row):

    status = str(
        row["status"] or ""
    ).lower()

    if status == "pending":

        due_time = parse_datetime(
            row["followup_due_at"]
        )

        if due_time and utc_now() >= due_time:
            return "Follow-up Due"

        return "Pending"

    labels = {
        "sending": "Sending Follow-up",
        "followup_sent": "Follow-up Sent",
        "replied": "Agent Replied",
        "completed": "Completed",
        "followup_failed": "Follow-up Failed",
        "failed": "Failed",
        "send_failed": "Initial Send Failed",
    }

    return labels.get(
        status,
        status.replace("_", " ").title(),
    )


# ============================================================
# TELEGRAM REPLY HANDLER
# ROOT SERVER CALLS THIS FUNCTION
# ============================================================

def process_telegram_reply(message):
    """
    Called by the root server's shared Telegram update listener.

    This module does not run getUpdates itself.
    """

    if not isinstance(message, dict):
        return False

    sender = message.get("from") or {}

    if sender.get("is_bot"):
        return False

    reply = message.get("reply_to_message")

    if not isinstance(reply, dict):
        return False

    chat = message.get("chat") or {}

    reply_chat_id = chat.get("id")
    replied_message_id = reply.get("message_id")

    if (
        reply_chat_id is None
        or replied_message_id is None
    ):
        return False

    try:
        reply_chat_id = str(reply_chat_id)
        replied_message_id = int(replied_message_id)

    except (TypeError, ValueError):
        return False

    with db_connect() as con:

        record = con.execute("""
            SELECT id, status
            FROM reopen_tracker
            WHERE chat_id = ?
              AND (
                    telegram_message_id = ?
                    OR followup_message_id = ?
              )
            ORDER BY id DESC
            LIMIT 1
        """, (
            reply_chat_id,
            replied_message_id,
            replied_message_id,
        )).fetchone()

        if record is None:
            return False

        if record["status"] not in (
            "pending",
            "sending",
            "followup_sent",
        ):
            return False

        cur = con.execute("""
            UPDATE reopen_tracker
            SET
                status = 'replied',
                replied_at = ?,
                last_error = NULL
            WHERE id = ?
              AND status IN (
                    'pending',
                    'sending',
                    'followup_sent'
              )
        """, (
            utc_iso(),
            record["id"],
        ))

        changed = cur.rowcount == 1

    if changed:
        logger.info(
            "Agent replied to reopen request. Tracker ID: %s",
            record["id"],
        )

    return changed


# ============================================================
# RECOVER STALE FOLLOW-UP RECORDS
# ============================================================

def recover_stale_followups():

    cutoff = utc_iso(
        utc_now() - timedelta(
            minutes=STALE_SENDING_MINUTES
        )
    )

    with db_connect() as con:

        cur = con.execute("""
            UPDATE reopen_tracker
            SET
                status = 'followup_failed',
                last_error = ?,
                followup_started_at = NULL
            WHERE status = 'sending'
              AND (
                    followup_started_at IS NULL
                    OR followup_started_at <= ?
              )
        """, (
            "Follow-up process was interrupted. "
            "Check Telegram manually before retrying.",
            cutoff,
        ))

        if cur.rowcount:
            logger.warning(
                "Recovered %s stale follow-up records. "
                "Manual Telegram verification is required.",
                cur.rowcount,
            )


# ============================================================
# AUTOMATIC FOLLOW-UP SCHEDULER
# ============================================================

async def followup_scheduler():

    logger.info(
        "Automatic wallet follow-up scheduler is running."
    )

    while True:

        try:

            recover_stale_followups()

            now = utc_iso()

            # Reserve due records atomically.
            with db_connect() as con:

                con.execute("BEGIN IMMEDIATE")

                due_records = con.execute("""
                    SELECT *
                    FROM reopen_tracker
                    WHERE status = 'pending'
                      AND followup_due_at <= ?
                    ORDER BY followup_due_at ASC
                    LIMIT 20
                """, (now,)).fetchall()

                for record in due_records:

                    con.execute("""
                        UPDATE reopen_tracker
                        SET
                            status = 'sending',
                            followup_started_at = ?
                        WHERE id = ?
                          AND status = 'pending'
                    """, (
                        utc_iso(),
                        record["id"],
                    ))

            for record in due_records:

                try:

                    # Check that the record has not been replied
                    # to or completed after being selected.
                    with db_connect() as con:

                        current = con.execute("""
                            SELECT status
                            FROM reopen_tracker
                            WHERE id = ?
                        """, (
                            record["id"],
                        )).fetchone()

                    if (
                        not current
                        or current["status"] != "sending"
                    ):
                        continue

                    followup_text = (
                        "Hi team, any update on the wallet reopening "
                        "request above? Please let us know. Thank you."
                    )

                    result = await telegram_send(
                        record["chat_id"],
                        followup_text,
                        reply_to_message_id=record["telegram_message_id"],
                    )

                    followup_message_id = int(
                        result["message_id"]
                    )

                    # Preserve replies/completion received during send.
                    with db_connect() as con:

                        con.execute("""
                            UPDATE reopen_tracker
                            SET
                                status = CASE
                                    WHEN status = 'sending'
                                    THEN 'followup_sent'
                                    ELSE status
                                END,
                                followup_sent_at = ?,
                                followup_message_id = ?,
                                followup_started_at = NULL,
                                last_error = NULL
                            WHERE id = ?
                              AND status IN (
                                  'sending',
                                  'replied',
                                  'completed'
                              )
                        """, (
                            utc_iso(),
                            followup_message_id,
                            record["id"],
                        ))

                    logger.info(
                        "Follow-up sent. Tracker ID: %s",
                        record["id"],
                    )

                except asyncio.CancelledError:
                    raise

                except Exception as exc:

                    logger.exception(
                        "Follow-up failed for tracker ID %s",
                        record["id"],
                    )

                    with db_connect() as con:

                        con.execute("""
                            UPDATE reopen_tracker
                            SET
                                status = 'followup_failed',
                                last_error = ?,
                                followup_started_at = NULL
                            WHERE id = ?
                              AND status = 'sending'
                        """, (
                            str(exc)[:1000],
                            record["id"],
                        ))

        except asyncio.CancelledError:
            raise

        except Exception:
            logger.exception(
                "Follow-up scheduler encountered an error."
            )

        await asyncio.sleep(
            SCHEDULER_INTERVAL
        )


# ============================================================
# HOME
# ============================================================

@app.get("/")
async def home():

    await ensure_background_tasks()

    if not INDEX_FILE.exists():
        raise HTTPException(
            status_code=404,
            detail=(
                "index.html was not found in "
                "the wallet_reopen folder."
            ),
        )

    return FileResponse(
        INDEX_FILE,
        headers={
            "Cache-Control": "no-store",
        },
    )


# ============================================================
# HEALTH
# ============================================================

@app.get("/api/health")
async def health():

    await ensure_background_tasks()

    with db_connect() as con:

        pending = con.execute("""
            SELECT COUNT(*) AS total
            FROM reopen_tracker
            WHERE status = 'pending'
        """).fetchone()["total"]

        replied = con.execute("""
            SELECT COUNT(*) AS total
            FROM reopen_tracker
            WHERE status = 'replied'
        """).fetchone()["total"]

        failed = con.execute("""
            SELECT COUNT(*) AS total
            FROM reopen_tracker
            WHERE status = 'followup_failed'
        """).fetchone()["total"]

        completed = con.execute("""
            SELECT COUNT(*) AS total
            FROM reopen_tracker
            WHERE status = 'completed'
        """).fetchone()["total"]

        sending = con.execute("""
            SELECT COUNT(*) AS total
            FROM reopen_tracker
            WHERE status = 'sending'
        """).fetchone()["total"]

    return {
        "ok": True,
        "version": "2.4.1",
        "telegram_configured": bool(BOT_TOKEN),
        "telegram_polling": "HANDLED BY ROOT SERVER",
        "shared_reply_handler_available": True,
        "groups_configured": len(GROUP_CHAT_IDS),
        "followup_minutes": FOLLOWUP_MINUTES,
        "scheduler_running": (
            scheduler_task is not None
            and not scheduler_task.done()
        ),
        "reply_listener_running": False,
        "pending_followups": pending,
        "agent_replies": replied,
        "failed_followups": failed,
        "completed": completed,
        "currently_sending": sending,
    }


# ============================================================
# GROUPS
# ============================================================

@app.get("/api/groups")
async def groups():

    await ensure_background_tasks()

    return {
        "groups": sorted(
            GROUP_CHAT_IDS.keys()
        ),
        "configured": bool(BOT_TOKEN),
    }


# ============================================================
# EXCEL PREVIEW
# ============================================================

@app.post("/api/preview")
async def preview(
    file: UploadFile = File(...),
    threshold: float = Form(10000),
):

    await ensure_background_tasks()

    if (
        not math.isfinite(threshold)
        or threshold < 0
    ):
        raise HTTPException(
            status_code=400,
            detail="Invalid balance threshold.",
        )

    rows, invalid = read_excel(file)

    below = [
        item
        for item in rows
        if item["balance"] < threshold
    ]

    candidates = get_candidate_rows(
        rows,
        threshold,
    )

    mapped = [
        item
        for item in candidates
        if item["route_group"] in GROUP_CHAT_IDS
    ]

    unmapped = sorted({
        item["route_group"]
        for item in below
        if item["route_group"] not in GROUP_CHAT_IDS
    })

    candidate_output = []

    for item in candidates:

        is_mapped = (
            item["route_group"] in GROUP_CHAT_IDS
        )

        candidate_output.append({
            "group": item["group"],
            "telegram_group": item["route_group"],
            "wallet": item["wallet"],
            "balance": item["balance"],
            "mapped": is_mapped,
        })

    for item in invalid:
        if item.get("sendable"):
            is_mapped = item.get("route_group") in GROUP_CHAT_IDS
            candidate_output.append({
                "group": item.get("group", ""),
                "telegram_group": item.get("route_group", ""),
                "wallet": item.get("wallet", ""),
                "balance": None,
                "mapped": is_mapped,
                "invalid": True,
                "invalid_reason": item.get("reason", "Invalid row data"),
                "excel_row": item.get("row"),
            })

    return {
        "total_accounts": len(rows),
        "below_threshold": len(below),
        "new_notifications": len(mapped) + sum(
            1 for item in invalid
            if item.get("sendable") and item.get("route_group") in GROUP_CHAT_IDS
        ),
        "sendable_invalid_rows": sum(1 for item in invalid if item.get("sendable")),
        "unmapped_groups": unmapped,
        "invalid_rows": len(invalid),
        "invalid_row_details": invalid,
        "threshold": threshold,
        "candidates": candidate_output,
        "mapped_candidates": [
            item
            for item in candidate_output
            if item["mapped"]
        ],
        "unmapped_candidates": [
            item
            for item in candidate_output
            if not item["mapped"]
        ],
    }


# ============================================================
# AUTOMATIC EXCEL SEND
# ============================================================

async def perform_send_notifications(
    file,
    threshold,
    followup_minutes,
):

    if not BOT_TOKEN:
        raise HTTPException(
            status_code=400,
            detail="Telegram bot token is not configured.",
        )

    if (
        not math.isfinite(threshold)
        or threshold < 0
    ):
        raise HTTPException(
            status_code=400,
            detail="Invalid balance threshold.",
        )

    if not 1 <= followup_minutes <= 10080:
        raise HTTPException(
            status_code=400,
            detail=(
                "Follow-up time must be between "
                "1 and 10080 minutes."
            ),
        )

    rows, invalid = read_excel(file)

    sent = []
    failed = []
    skipped = []

    # Reset notification state when balance reaches threshold.
    reset_reached_balances(
        rows,
        threshold,
    )

    candidates = get_candidate_rows(
        rows,
        threshold,
    )

    grouped = defaultdict(list)

    candidate_keys = {(item["group"], item["wallet"]) for item in candidates}
    for item in rows:
        if (item["group"], item["wallet"]) not in candidate_keys:
            skipped.append({
                "wallet": item["wallet"],
                "telegram_group": item.get("route_group") or item.get("group"),
                "chat_id": GROUP_CHAT_IDS.get(item.get("route_group")),
                "status": "SKIPPED",
                "reason": f"Balance is at or above the {threshold:g} threshold, or this account is not currently eligible for a reopen alert.",
            })

    for item in candidates:
        grouped[item["route_group"]].append(item)

    for telegram_group, items in grouped.items():

        chat_id = GROUP_CHAT_IDS.get(
            telegram_group
        )

        if not chat_id:

            for item in items:

                skipped.append({
                    "wallet": item["wallet"],
                    "status": "SKIPPED",
                    "telegram_group": telegram_group,
                    "chat_id": None,
                    "reason": "No Telegram Chat ID configured",
                })

            continue

        try:
            chunks = split_wallet_items(items)

        except ValueError as exc:

            failed.append({
                "telegram_group": telegram_group,
                "chat_id": str(chat_id),
                "wallets": [item["wallet"] for item in items],
                "reason": str(exc),
            })

            continue

        for chunk_items in chunks:

            wallet_chunk = [
                item["wallet"]
                for item in chunk_items
            ]

            message = make_wallet_message(
                wallet_chunk
            )

            try:

                result = await telegram_send(
                    chat_id,
                    message,
                )

                message_id = int(
                    result["message_id"]
                )

            except asyncio.CancelledError:
                raise

            except Exception as exc:

                logger.exception(
                    "Telegram send failed for group %s.",
                    telegram_group,
                )

                failed.append({
                    "status": "FAILED",
                    "telegram_group": telegram_group,
                    "chat_id": str(chat_id),
                    "wallets": wallet_chunk,
                    "reason": str(exc),
                })

                continue

            # Telegram accepted the message. Save the tracker
            # and account states together in one transaction.
            try:

                tracker_id = record_successful_notification(
                    telegram_group=telegram_group,
                    chat_id=chat_id,
                    items=chunk_items,
                    message=message,
                    telegram_message_id=message_id,
                    followup_minutes=followup_minutes,
                )

                for item in chunk_items:

                    sent.append({
                        "wallet": item["wallet"],
                        "status": "SENT",
                        "telegram_group": telegram_group,
                        "chat_id": str(chat_id),
                        "telegram_message_id": message_id,
                        "tracker_id": tracker_id,
                        "message": message,
                    })

            except Exception as exc:

                logger.exception(
                    "Telegram accepted message for %s, "
                    "but tracker/state database save failed.",
                    telegram_group,
                )

                best_effort_mark_notified(
                    chunk_items
                )

                failed.append({
                    "telegram_group": telegram_group,
                    "chat_id": str(chat_id),
                    "wallets": wallet_chunk,
                    "reason": (
                        "Telegram message was sent, but the "
                        "tracker could not be saved. "
                        "Check Telegram and the tracker manually. "
                        + str(exc)
                    ),
                })

    # Invalid Excel rows are also sent when their group and account
    # fields are present. They are sent as a separate clearly-labelled
    # Telegram message and are not added to balance follow-up tracking,
    # because their balance value could not be validated.
    invalid_grouped = defaultdict(list)
    for item in invalid:
        if item.get("sendable"):
            invalid_grouped[item["route_group"]].append(item)
        else:
            skipped.append({
                "wallet": item.get("wallet") or "Unknown account",
                "telegram_group": item.get("route_group") or "Unknown group",
                "reason": (
                    "Invalid row cannot be routed: missing group/account "
                    "or account prefix. " + str(item.get("reason", ""))
                ).strip(),
            })

    invalid_sent = []
    for telegram_group, invalid_items in invalid_grouped.items():
        chat_id = GROUP_CHAT_IDS.get(telegram_group)
        if not chat_id:
            for item in invalid_items:
                skipped.append({
                    "wallet": item.get("wallet"),
                    "telegram_group": telegram_group,
                    "chat_id": None,
                    "reason": "No Telegram Chat ID configured for invalid Excel row",
                })
            continue

        lines = [
            "Hi team,",
            "",
            "Please also check these accounts from invalid Excel rows.",
            "The Excel balance data is invalid, but the account details are included for verification.",
            "",
        ]
        for item in invalid_items:
            lines.append(
                f"Row {item.get('row')}: {item.get('wallet')} "
                f"(Group: {item.get('group') or '-'}) - "
                f"Issue: {item.get('reason') or 'Invalid row data'}"
            )
        lines.extend(["", "Thank you."])

        # Split at row boundaries to respect Telegram's message limit.
        chunks = []
        current_lines = lines[:5]
        for line in lines[5:-2]:
            trial = current_lines + [line]
            if len("\n".join(trial + ["", "Thank you."])) > SAFE_MESSAGE_LIMIT and len(current_lines) > 5:
                chunks.append("\n".join(current_lines + ["", "Thank you."]))
                current_lines = lines[:5] + [line]
            else:
                current_lines = trial
        if len(current_lines) > 5:
            chunks.append("\n".join(current_lines + ["", "Thank you."]))

        for message in chunks:
            try:
                result = await telegram_send(chat_id, message)
                msg_id = int(result["message_id"])
                invalid_sent.append({
                    "telegram_group": telegram_group,
                    "chat_id": str(chat_id),
                    "row_count": sum(1 for item in invalid_items if f"Row {item.get('row')}:" in message),
                    "message_id": msg_id,
                    "rows": [item.get("row") for item in invalid_items if f"Row {item.get('row')}:" in message],
                    "wallets": [item.get("wallet") for item in invalid_items if f"Row {item.get('row')}:" in message],
                })
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.exception("Telegram invalid-row send failed for %s", telegram_group)
                failed.append({
                    "status": "FAILED",
                    "telegram_group": telegram_group,
                    "chat_id": str(chat_id),
                    "wallets": [item.get("wallet") for item in invalid_items],
                    "reason": "Invalid-row Telegram message failed: " + str(exc),
                })

    invalid_row_results = []
    for invalid_item in invalid:
        row_no = invalid_item.get("row")
        wallet = invalid_item.get("wallet") or "Unknown account"
        group = invalid_item.get("route_group") or invalid_item.get("group") or "Unknown group"
        chat_id = GROUP_CHAT_IDS.get(group)
        sent_match = next((entry for entry in invalid_sent if row_no in (entry.get("rows") or [])), None)
        failed_match = next((entry for entry in failed if wallet in (entry.get("wallets") or []) and entry.get("telegram_group") == group), None)
        skipped_match = next((entry for entry in skipped if entry.get("wallet") == wallet and entry.get("telegram_group") == group), None)
        if sent_match:
            invalid_row_results.append({"excel_row": row_no, "account": wallet, "telegram_group": group, "chat_id": chat_id, "status": "SENT", "telegram_message_id": sent_match.get("message_id"), "reason": invalid_item.get("reason")})
        elif failed_match:
            invalid_row_results.append({"excel_row": row_no, "account": wallet, "telegram_group": group, "chat_id": chat_id, "status": "FAILED", "reason": failed_match.get("reason")})
        else:
            invalid_row_results.append({"excel_row": row_no, "account": wallet, "telegram_group": group, "chat_id": chat_id, "status": "SKIPPED", "reason": (skipped_match or {}).get("reason") or invalid_item.get("reason")})

    account_results = []
    for item in sent:
        account_results.append({"account": item.get("wallet"), "status": "SENT", "telegram_group": item.get("telegram_group"), "chat_id": item.get("chat_id"), "telegram_message_id": item.get("telegram_message_id"), "reason": "Delivered successfully"})
    for item in failed:
        wallets = item.get("wallets") or ["Unknown account"]
        for wallet in wallets:
            account_results.append({"account": wallet, "status": "FAILED", "telegram_group": item.get("telegram_group"), "chat_id": item.get("chat_id"), "reason": item.get("reason")})
    for item in skipped:
        account_results.append({"account": item.get("wallet") or item.get("account") or "Unknown account", "status": "SKIPPED", "telegram_group": item.get("telegram_group"), "chat_id": item.get("chat_id"), "reason": item.get("reason")})
    for item in invalid_row_results:
        account_results.append({"account": item.get("account"), "excel_row": item.get("excel_row"), "status": item.get("status"), "telegram_group": item.get("telegram_group"), "chat_id": item.get("chat_id"), "telegram_message_id": item.get("telegram_message_id"), "reason": item.get("reason")})

    report = {
        "file_name": getattr(file, "filename", None),
        "account_results": account_results,
        "invalid_row_results": invalid_row_results,
        "group_mapping_file": "wallet_reopen/group_chat_ids.json",
        "sent_count": sum(1 for item in account_results if item.get("status") == "SENT"),
        "sent_group_count": len({item["telegram_group"] for item in sent} | {item["telegram_group"] for item in invalid_sent}),
        "invalid_sent": invalid_sent,
        "invalid_sent_count": sum(item.get("row_count", 0) for item in invalid_sent),
        "failed_count": sum(1 for item in account_results if item.get("status") == "FAILED"),
        "skipped_count": sum(1 for item in account_results if item.get("status") == "SKIPPED"),
        "sent": sent,
        "failed": failed,
        "skipped": skipped,
        "invalid_rows": len(invalid),
        "invalid_row_details": invalid,
        "followup_minutes": followup_minutes,
        "total_valid_accounts": len(rows),
        "total_excel_rows_reviewed": len(rows) + len(invalid),
        "missing_group_mappings": sorted({
            str(item.get("route_group") or item.get("group") or "Unknown")
            for item in skipped if not item.get("chat_id")
        }),
    }
    report["totals"] = {
        "sent": report["sent_count"],
        "failed": report["failed_count"],
        "skipped": report["skipped_count"],
        "invalid": report["invalid_rows"],
        "total_accounts_and_invalid_rows": report["total_excel_rows_reviewed"],
    }
    with db_connect() as con:
        cursor = con.execute(
            "INSERT INTO wallet_send_reports (file_name, created_at, report_json) VALUES (?, ?, ?)",
            (report["file_name"], datetime.now(timezone.utc).isoformat(timespec="seconds"), json.dumps(report, ensure_ascii=False)),
        )
        report["report_id"] = cursor.lastrowid
        con.execute(
            "UPDATE wallet_send_reports SET report_json=? WHERE id=?",
            (json.dumps(report, ensure_ascii=False), report["report_id"]),
        )
    return report


@app.post("/api/send")
async def send_notifications(
    file: UploadFile = File(...),
    threshold: float = Form(10000),
    followup_minutes: int = Form(FOLLOWUP_MINUTES),
):

    await ensure_background_tasks()

    async with send_lock:

        return await perform_send_notifications(
            file=file,
            threshold=threshold,
            followup_minutes=followup_minutes,
        )


# ============================================================
# WEBSITE DELIVERY REPORT HISTORY
# ============================================================

@app.get("/api/send-reports")
async def wallet_send_reports():
    with db_connect() as con:
        rows = con.execute(
            "SELECT id, file_name, created_at, report_json FROM wallet_send_reports ORDER BY id DESC LIMIT 100"
        ).fetchall()
    history = []
    for row in rows:
        try:
            report = json.loads(row["report_json"])
        except (TypeError, json.JSONDecodeError):
            report = {}
        history.append({"report_id": row["id"], "file_name": row["file_name"], "created_at": row["created_at"], "report": report})
    return {"total": len(history), "history": history}


@app.delete("/api/send-reports/{report_id}")
async def delete_wallet_send_report(report_id: int):
    with db_connect() as con:
        cursor = con.execute(
            "DELETE FROM wallet_send_reports WHERE id=?",
            (report_id,),
        )
        if cursor.rowcount != 1:
            raise HTTPException(status_code=404, detail="Delivery report not found.")
    return {"ok": True, "message": "Delivery report permanently deleted."}


@app.get("/api/send-reports/{report_id}")
async def wallet_send_report_detail(report_id: int):
    with db_connect() as con:
        row = con.execute("SELECT report_json FROM wallet_send_reports WHERE id=?", (report_id,)).fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="Delivery report not found.")
    return json.loads(row["report_json"])


# ============================================================
# TRACKER LIST
# ============================================================

@app.get("/api/reopen/tracker")
async def reopen_tracker():

    await ensure_background_tasks()

    with db_connect() as con:

        rows = con.execute("""
            SELECT *
            FROM reopen_tracker
            ORDER BY id DESC
            LIMIT 500
        """).fetchall()

    records = []

    for row in rows:

        try:

            wallets = json.loads(
                row["wallets_json"]
            )

            if not isinstance(wallets, list):
                wallets = []

        except (
            json.JSONDecodeError,
            TypeError,
        ):
            wallets = []

        records.append({
            "id": row["id"],
            "telegram_group": row["telegram_group"],
            "wallets": wallets,
            "message": row["message"],
            "sent_at": row["sent_at"],
            "followup_due_at": row["followup_due_at"],
            "followup_sent_at": row["followup_sent_at"],
            "replied_at": row["replied_at"],
            "completed_at": row["completed_at"],
            "status": get_tracker_status(row),
            "status_code": row["status"],
            "last_error": row["last_error"],
        })

    return {
        "total": len(records),
        "records": records,
    }


@app.delete("/api/reopen/tracker/{tracker_id}")
async def delete_reopen_tracker_entry(tracker_id: int):
    with db_connect() as con:
        cursor = con.execute(
            "DELETE FROM reopen_tracker WHERE id=?",
            (tracker_id,),
        )
        if cursor.rowcount != 1:
            raise HTTPException(status_code=404, detail="Tracker record not found.")
    return {"ok": True, "message": "Tracker entry permanently deleted."}


@app.delete("/api/reopen/tracker")
async def clear_reopen_tracker():
    """Permanently clear all follow-up tracker records."""
    with db_connect() as con:
        con.execute("DELETE FROM reopen_tracker")
        con.execute("DELETE FROM sqlite_sequence WHERE name='reopen_tracker'")
    return {"ok": True, "message": "All tracker data permanently deleted."}


# ============================================================
# MARK TRACKER COMPLETED
# ============================================================

@app.post("/api/reopen/tracker/{tracker_id}/complete")
async def complete_tracker(tracker_id: int):

    await ensure_background_tasks()

    with db_connect() as con:

        con.execute("BEGIN IMMEDIATE")

        row = con.execute("""
            SELECT id, status
            FROM reopen_tracker
            WHERE id = ?
        """, (
            tracker_id,
        )).fetchone()

        if row is None:
            raise HTTPException(
                status_code=404,
                detail="Tracker record not found.",
            )

        if row["status"] == "sending":
            raise HTTPException(
                status_code=409,
                detail="Follow-up is currently being sent.",
            )

        if row["status"] == "completed":
            return {
                "ok": True,
                "message": "Already completed.",
            }

        cur = con.execute("""
            UPDATE reopen_tracker
            SET
                status = 'completed',
                completed_at = ?,
                last_error = NULL
            WHERE id = ?
              AND status != 'sending'
        """, (
            utc_iso(),
            tracker_id,
        ))

        if cur.rowcount != 1:
            raise HTTPException(
                status_code=409,
                detail=(
                    "Tracker status changed. "
                    "Refresh and try again."
                ),
            )

    return {
        "ok": True,
        "message": "Tracker marked as completed.",
    }



# ============================================================
# WALLET-AWARE MANUAL TELEGRAM SEND
# Extracts wallet IDs, routes each wallet by prefix, and sends a
# separate message to each matching Telegram destination.
# ============================================================

WALLET_ID_PATTERN = re.compile(
    r"(?<![A-Z0-9])([A-Z0-9]+-[A-Z0-9]+-\d+)(?![A-Z0-9])",
    re.IGNORECASE,
)


@app.post("/api/broadcast-wallets")
async def broadcast_wallets(request: Request):

    await ensure_background_tasks()

    if not BOT_TOKEN:
        raise HTTPException(
            status_code=400,
            detail="Telegram bot token is not configured.",
        )

    try:
        body = await request.json()
    except Exception:
        raise HTTPException(
            status_code=400,
            detail="Invalid request. Please enter the message and wallet IDs.",
        )

    if not isinstance(body, dict):
        raise HTTPException(
            status_code=400,
            detail="Invalid request body.",
        )

    raw_message = str(body.get("message", "")).strip()
    if not raw_message:
        raise HTTPException(
            status_code=400,
            detail="Please enter a message and wallet IDs.",
        )

    wallet_matches = []
    seen_wallets = set()
    for match in WALLET_ID_PATTERN.finditer(raw_message):
        wallet = match.group(1).upper()
        if wallet not in seen_wallets:
            seen_wallets.add(wallet)
            wallet_matches.append(wallet)

    if not wallet_matches:
        raise HTTPException(
            status_code=400,
            detail="No wallet IDs found. Use a format such as RACHANA-NG-154.",
        )

    # Remove wallet IDs from the body to preserve the user's intro text.
    intro = WALLET_ID_PATTERN.sub("", raw_message).strip()
    intro = re.sub(r"\n[ \t]*\n[ \t]*\n+", "\n\n", intro).strip()

    grouped = defaultdict(list)
    unmapped = []
    for wallet in wallet_matches:
        group_key = wallet_group_key(wallet)
        chat_id = GROUP_CHAT_IDS.get(group_key)
        if not chat_id:
            unmapped.append({
                "wallet": wallet,
                "group": group_key,
            })
            continue
        grouped[str(chat_id)].append(wallet)

    sent = []
    failed = []
    skipped = [
        {
            "wallet": item["wallet"],
            "telegram_group": item["group"],
            "chat_id": None,
            "reason": "No Telegram Chat ID configured for this wallet prefix.",
        }
        for item in unmapped
    ]
    for chat_id, wallets in grouped.items():
        group_names = sorted({
            wallet_group_key(wallet)
            for wallet in wallets
        })
        message = (
            (intro + "\n" if intro else "")
            + "\n".join(wallets)
        )
        if len(message) > TELEGRAM_MESSAGE_LIMIT:
            failed.append({
                "groups": group_names,
                "chat_id": str(chat_id),
                "wallets": wallets,
                "reason": "Telegram message exceeds 4096 characters.",
            })
            continue

        try:
            telegram_result = await telegram_send(chat_id, message)
            sent.append({
                "groups": group_names,
                "chat_id": str(chat_id),
                "wallets": wallets,
                "message_id": telegram_result.get("message_id"),
            })
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.exception(
                "Wallet-aware manual Telegram send failed for %s.",
                group_names,
            )
            failed.append({
                "groups": group_names,
                "chat_id": str(chat_id),
                "wallets": wallets,
                "reason": str(exc),
            })

    return {
        "wallet_count": len(wallet_matches),
        "destination_count": len(grouped),
        "sent_count": len(sent),
        "failed_count": len(failed),
        "skipped_count": len(skipped),
        "sent": sent,
        "failed": failed,
        "skipped": skipped,
        "unmapped": unmapped,
        "group_mapping_file": "wallet_reopen/group_chat_ids.json",
    }


# ============================================================
# MANUAL TELEGRAM BROADCAST
# Supports JSON and FormData.
# ============================================================

@app.post("/api/broadcast")
async def broadcast_message(request: Request):

    await ensure_background_tasks()

    if not BOT_TOKEN:
        raise HTTPException(
            status_code=400,
            detail="Telegram bot token is not configured.",
        )

    content_type = request.headers.get(
        "content-type",
        "",
    ).lower()

    if "application/json" in content_type:

        try:
            body = await request.json()

        except Exception:
            raise HTTPException(
                status_code=400,
                detail="Invalid JSON request.",
            )

        if not isinstance(body, dict):
            raise HTTPException(
                status_code=400,
                detail="Invalid JSON request body.",
            )

        message = str(
            body.get("message", "")
        ).strip()

        selected = body.get(
            "groups",
            body.get("group_keys", []),
        )

        if isinstance(selected, str):

            try:
                selected = json.loads(selected)

            except json.JSONDecodeError:
                raise HTTPException(
                    status_code=400,
                    detail="Invalid selected group list.",
                )

    else:

        try:
            form = await request.form()

        except Exception:
            raise HTTPException(
                status_code=400,
                detail="Invalid form request.",
            )

        message = str(
            form.get("message", "")
        ).strip()

        raw_groups = form.get(
            "group_keys",
            form.get("groups", "[]"),
        )

        try:

            selected = (
                json.loads(raw_groups)
                if isinstance(raw_groups, str)
                else raw_groups
            )

        except json.JSONDecodeError:
            raise HTTPException(
                status_code=400,
                detail="Invalid selected group list.",
            )

    if not message:
        raise HTTPException(
            status_code=400,
            detail="Please write a message before sending.",
        )

    if len(message) > TELEGRAM_MESSAGE_LIMIT:
        raise HTTPException(
            status_code=400,
            detail=(
                "Telegram messages must be "
                "4096 characters or fewer."
            ),
        )

    if (
        not isinstance(selected, list)
        or not selected
    ):
        raise HTTPException(
            status_code=400,
            detail="Select at least one Telegram group.",
        )

    normalized_groups = list(dict.fromkeys(
        str(key).strip().upper()
        for key in selected
        if str(key).strip()
    ))

    if not normalized_groups:
        raise HTTPException(
            status_code=400,
            detail="Select at least one valid Telegram group.",
        )

    destinations = {}
    unknown = []

    for key in normalized_groups:

        chat_id = GROUP_CHAT_IDS.get(key)

        if not chat_id:
            unknown.append(key)

        else:
            destinations.setdefault(
                chat_id,
                [],
            ).append(key)

    if unknown:
        raise HTTPException(
            status_code=400,
            detail=(
                "Unknown/unconfigured groups: "
                + ", ".join(unknown)
            ),
        )

    sent = []
    failed = []

    for chat_id, keys in destinations.items():

        try:

            await telegram_send(
                chat_id,
                message,
            )

            sent.append({
                "groups": keys,
                "chat_id": str(chat_id),
            })

        except asyncio.CancelledError:
            raise

        except Exception as exc:

            logger.exception(
                "Telegram broadcast failed for groups: %s",
                keys,
            )

            failed.append({
                "groups": keys,
                "chat_id": str(chat_id),
                "reason": str(exc),
            })

    return {
        "selected_group_count": len(normalized_groups),
        "destination_count": len(destinations),
        "sent_count": len(sent),
        "failed_count": len(failed),
        "sent": sent,
        "failed": failed,
    }


# ============================================================
# REOPEN STATUS
# ============================================================

@app.get("/api/reopen/status")
async def reopen_status():

    await ensure_background_tasks()

    return {
        "ok": True,
        "version": "2.4.1",
        "followup_minutes": FOLLOWUP_MINUTES,
        "scheduler_running": (
            scheduler_task is not None
            and not scheduler_task.done()
        ),
        "reply_listener_running": False,
        "reply_handler_mode": "ROOT_SHARED_TELEGRAM_LISTENER",
        "shared_reply_handler_available": True,
    }


# ============================================================
# STARTUP / SHUTDOWN SUPPORT
# ============================================================

@app.on_event("startup")
async def wallet_reopen_startup():

    await ensure_background_tasks()

    logger.info(
        "Wallet Reopen Monitor started."
    )


@app.on_event("shutdown")
async def wallet_reopen_shutdown():

    await shutdown_background_tasks()

    logger.info(
        "Wallet Reopen Monitor stopped."
    )
