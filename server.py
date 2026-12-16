
import asyncio
import inspect
import json
import logging
import os
import shutil
import sqlite3
from contextlib import asynccontextmanager
from pathlib import Path

import httpx
from dotenv import load_dotenv
from fastapi import FastAPI
from fastapi.responses import HTMLResponse


# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)

logger = logging.getLogger("wallet_management")


# ============================================================
# ENVIRONMENT
# ============================================================

BASE_DIR = Path(__file__).resolve().parent
ENV_FILE = BASE_DIR / ".env"

load_dotenv(ENV_FILE)

logger.info("Environment file loaded: %s", ENV_FILE)

# Railway persistent storage. Source files in the deployment package are used
# only for first-time migration; existing /data files are never overwritten.
DATA_DIR = Path(os.getenv("WALLET_DATA_DIR", "/data" if os.getenv("RAILWAY_ENVIRONMENT") else str(BASE_DIR / "data"))).resolve()
DATA_DIR.mkdir(parents=True, exist_ok=True)

def migrate_file_once(source: Path, destination: Path):
    if source.is_file() and not destination.exists():
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source, destination)
        logger.info("Migrated initial data file: %s", destination.name)

def migrate_directory_once(source: Path, destination: Path):
    if source.is_dir() and not destination.exists():
        shutil.copytree(source, destination)
        logger.info("Migrated initial data directory: %s", destination.name)

# Copy databases and Telegram mappings before importing modules (their DB
# initialization runs during import). This preserves uploaded records/config.
migrate_file_once(BASE_DIR / "telegram_shared_state.db", DATA_DIR / "telegram_shared_state.db")
for module_name, files in {
    "settlement_portal": ("settlement_portal.db", "groups_agent.json", "groups_personal.json"),
    "wallet_reopen": ("wallet_monitor.db", "group_chat_ids.json"),
    "unknown_cash_in": ("unknown_cash_in.db", "group_chat_ids.json", "wallet_monitor.db"),
}.items():
    source_dir = BASE_DIR / module_name
    target_dir = DATA_DIR / module_name
    for filename in files:
        migrate_file_once(source_dir / filename, target_dir / filename)
    if module_name == "unknown_cash_in":
        migrate_directory_once(source_dir / "uploads", target_dir / "uploads")
        migrate_directory_once(source_dir / "account_images", target_dir / "account_images")


# ============================================================
# TELEGRAM CONFIGURATION
# ============================================================

SETTLEMENT_BOT_TOKEN = os.getenv("BOT_TOKEN", "").strip()
WALLET_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()

if (
    SETTLEMENT_BOT_TOKEN
    and WALLET_BOT_TOKEN
    and SETTLEMENT_BOT_TOKEN != WALLET_BOT_TOKEN
):
    raise RuntimeError(
        "Telegram token configuration conflict. "
        "BOT_TOKEN and TELEGRAM_BOT_TOKEN must contain "
        "the same bot token."
    )

TELEGRAM_BOT_TOKEN = (
    SETTLEMENT_BOT_TOKEN or WALLET_BOT_TOKEN
)

TELEGRAM_API_BASE = (
    f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}"
    if TELEGRAM_BOT_TOKEN
    else ""
)

TELEGRAM_POLL_TIMEOUT = 30
TELEGRAM_RETRY_DELAY = 5
TELEGRAM_CONFLICT_DELAY = 15
TELEGRAM_AUTH_DELAY = 60

SHARED_STATE_DB = DATA_DIR / "telegram_shared_state.db"


# ============================================================
# IMPORT APPLICATION MODULES
# ============================================================

try:
    from settlement_portal import server as settlement_module
    from wallet_reopen import server as wallet_module
    from unknown_cash_in import server as unknown_module

except Exception:
    logger.exception("Failed to import application modules.")
    raise


settlement_app = settlement_module.app
wallet_reopen_app = wallet_module.app
unknown_cash_in_app = unknown_module.app


# ============================================================
# VALIDATE MODULES
# ============================================================

if not isinstance(settlement_app, FastAPI):
    raise RuntimeError(
        "settlement_portal.server.app must be a FastAPI application."
    )

if not isinstance(wallet_reopen_app, FastAPI):
    raise RuntimeError(
        "wallet_reopen.server.app must be a FastAPI application."
    )

if not isinstance(unknown_cash_in_app, FastAPI):
    raise RuntimeError(
        "unknown_cash_in.server.app must be a FastAPI application."
    )


def validate_callable(module, function_name, module_name):
    function = getattr(module, function_name, None)

    if not callable(function):
        raise RuntimeError(
            f"{module_name} is missing {function_name}()."
        )

    return function


settlement_reply_handler = validate_callable(
    settlement_module,
    "mark_settlement_answered",
    "Settlement Portal",
)

wallet_reply_handler = validate_callable(
    wallet_module,
    "process_telegram_reply",
    "Wallet Reopen Monitor",
)

unknown_reply_handler = validate_callable(
    unknown_module,
    "process_telegram_reply",
    "Unknown Cash In",
)

settlement_start = validate_callable(
    settlement_module,
    "ensure_background_tasks",
    "Settlement Portal",
)

wallet_start = validate_callable(
    wallet_module,
    "ensure_background_tasks",
    "Wallet Reopen Monitor",
)

settlement_stop = validate_callable(
    settlement_module,
    "shutdown_background_tasks",
    "Settlement Portal",
)

wallet_stop = validate_callable(
    wallet_module,
    "shutdown_background_tasks",
    "Wallet Reopen Monitor",
)

unknown_start = validate_callable(
    unknown_module,
    "ensure_background_tasks",
    "Unknown Cash In",
)

unknown_stop = validate_callable(
    unknown_module,
    "shutdown_background_tasks",
    "Unknown Cash In",
)


# ============================================================
# SHARED TELEGRAM STATE DATABASE
# ============================================================

def shared_db_connect():
    connection = sqlite3.connect(
        str(SHARED_STATE_DB),
        timeout=30,
    )

    connection.execute("PRAGMA busy_timeout = 30000")
    return connection


def initialize_shared_state():
    SHARED_STATE_DB.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    connection = shared_db_connect()

    try:
        connection.execute("""
            CREATE TABLE IF NOT EXISTS telegram_shared_state (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                update_offset INTEGER NOT NULL DEFAULT 0,
                updated_at TEXT DEFAULT CURRENT_TIMESTAMP
            )
        """)

        connection.execute("""
            INSERT OR IGNORE INTO telegram_shared_state (
                id,
                update_offset
            )
            VALUES (1, 0)
        """)

        connection.commit()

        logger.info("Shared Telegram state database initialized.")

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()


def get_shared_offset():
    connection = shared_db_connect()

    try:
        row = connection.execute("""
            SELECT update_offset
            FROM telegram_shared_state
            WHERE id = 1
        """).fetchone()

        return int(row[0]) if row else 0

    finally:
        connection.close()


def save_shared_offset(offset):
    connection = shared_db_connect()

    try:
        connection.execute("""
            UPDATE telegram_shared_state
            SET
                update_offset = ?,
                updated_at = CURRENT_TIMESTAMP
            WHERE id = 1
        """, (int(offset),))

        connection.commit()

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()


# ============================================================
# TELEGRAM UPDATE DISPATCHER
# ============================================================

async def dispatch_telegram_update(update):
    """
    Dispatch one update to both application modules.

    The update offset is saved only after both handlers
    finish successfully.
    """

    if not isinstance(update, dict):
        return

    message = (
        update.get("message")
        or update.get("edited_message")
    )

    if not isinstance(message, dict):
        return

    handlers = [
        ("Settlement Portal", settlement_reply_handler),
        ("Wallet Reopen Monitor", wallet_reply_handler),
        ("Unknown Cash In", unknown_reply_handler),
    ]

    for module_name, handler in handlers:
        try:
            result = handler(message)

            if inspect.isawaitable(result):
                await result

            logger.debug(
                "Update %s processed by %s.",
                update.get("update_id"),
                module_name,
            )

        except asyncio.CancelledError:
            raise

        except Exception as exc:
            logger.exception(
                "Update %s failed in %s.",
                update.get("update_id"),
                module_name,
            )

            raise RuntimeError(
                f"{module_name} failed to process "
                f"Telegram update {update.get('update_id')}."
            ) from exc


# ============================================================
# TELEGRAM POLLING WORKER
# ============================================================

shared_telegram_task = None
telegram_process_lock_handle = None


def acquire_telegram_process_lock():
    """Permit one poller process per combined-app installation."""
    global telegram_process_lock_handle
    if telegram_process_lock_handle is not None:
        return True
    lock_path = DATA_DIR / ".telegram_poller.lock"
    handle = open(lock_path, "a+b")
    try:
        if os.name == "nt":
            import msvcrt
            if lock_path.stat().st_size == 0:
                handle.write(b"0")
                handle.flush()
            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        handle.close()
        logger.error(
            "Telegram polling NOT started: another Wallet Management "
            "process owns this installation's poller lock. Use one server "
            "process and start Uvicorn with --workers 1."
        )
        return False
    telegram_process_lock_handle = handle
    logger.info("Telegram poller process lock acquired.")
    return True


def release_telegram_process_lock():
    global telegram_process_lock_handle
    handle = telegram_process_lock_handle
    if handle is None:
        return
    try:
        handle.seek(0)
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    except OSError:
        logger.exception("Could not release Telegram poller process lock.")
    finally:
        handle.close()
        telegram_process_lock_handle = None


async def telegram_shared_polling_worker():
    """
    The only getUpdates worker in the project.

    Do not run getUpdates workers inside either submodule.
    """

    if not TELEGRAM_BOT_TOKEN:
        logger.warning(
            "Telegram polling disabled: bot token is missing."
        )
        return

    initialize_shared_state()
    offset = get_shared_offset()

    logger.info(
        "Shared Telegram polling started. Offset: %s",
        offset,
    )

    timeout = httpx.Timeout(
        connect=15,
        read=TELEGRAM_POLL_TIMEOUT + 15,
        write=15,
        pool=15,
    )

    limits = httpx.Limits(
        max_connections=5,
        max_keepalive_connections=2,
    )

    async with httpx.AsyncClient(
        timeout=timeout,
        limits=limits,
    ) as client:

        while True:
            try:
                response = await client.get(
                    f"{TELEGRAM_API_BASE}/getUpdates",
                    params={
                        "offset": offset,
                        "timeout": TELEGRAM_POLL_TIMEOUT,
                        "allowed_updates": json.dumps([
                            "message",
                            "edited_message",
                        ]),
                    },
                )

                # Handle Telegram HTTP errors separately.
                if response.status_code == 409:
                    logger.error(
                        "Telegram 409 Conflict. Another getUpdates poller "
                        "or an active webhook is using this bot token. "
                        "Response: %s. Stop all older standalone apps, "
                        "other server windows and duplicate deployments, "
                        "then run this combined app once with --workers 1.",
                        response.text[:1000],
                    )
                    await asyncio.sleep(TELEGRAM_CONFLICT_DELAY)
                    continue

                if response.status_code == 401:
                    logger.error(
                        "Telegram 401 Unauthorized. "
                        "Check the bot token in .env."
                    )
                    await asyncio.sleep(TELEGRAM_AUTH_DELAY)
                    continue

                if response.status_code == 429:
                    try:
                        error_data = response.json()
                    except ValueError:
                        error_data = {}

                    retry_after = (
                        error_data.get("parameters", {}).get(
                            "retry_after",
                            TELEGRAM_RETRY_DELAY,
                        )
                    )

                    try:
                        retry_after = int(retry_after)
                    except (TypeError, ValueError):
                        retry_after = TELEGRAM_RETRY_DELAY

                    retry_after = max(1, min(retry_after, 60))

                    logger.warning(
                        "Telegram rate limit. Retrying in %s seconds.",
                        retry_after,
                    )

                    await asyncio.sleep(retry_after)
                    continue

                response.raise_for_status()

                try:
                    data = response.json()
                except ValueError as exc:
                    raise RuntimeError(
                        "Telegram returned invalid JSON."
                    ) from exc

                if not isinstance(data, dict):
                    raise RuntimeError(
                        "Telegram returned an invalid response."
                    )

                if not data.get("ok"):
                    raise RuntimeError(
                        data.get(
                            "description",
                            "Telegram getUpdates failed.",
                        )
                    )

                updates = data.get("result", [])

                if not isinstance(updates, list):
                    raise RuntimeError(
                        "Telegram returned an invalid updates list."
                    )

                if not updates:
                    continue

                for update in updates:
                    if not isinstance(update, dict):
                        logger.warning(
                            "Skipping malformed Telegram update."
                        )
                        continue

                    update_id = update.get("update_id")

                    if update_id is None:
                        logger.warning(
                            "Skipping update without update_id."
                        )
                        continue

                    try:
                        update_id = int(update_id)

                    except (TypeError, ValueError):
                        logger.warning(
                            "Skipping update with invalid update_id."
                        )
                        continue

                    try:
                        await dispatch_telegram_update(update)

                        next_offset = update_id + 1

                        # Save offset only after both handlers succeed.
                        save_shared_offset(next_offset)
                        offset = next_offset

                        logger.debug(
                            "Telegram update %s completed. "
                            "Next offset: %s",
                            update_id,
                            offset,
                        )

                    except asyncio.CancelledError:
                        raise

                    except Exception:
                        logger.exception(
                            "Failed to process Telegram update %s. "
                            "Offset was not advanced.",
                            update_id,
                        )

                        # Stop processing later updates in this batch.
                        await asyncio.sleep(TELEGRAM_RETRY_DELAY)
                        break

            except asyncio.CancelledError:
                logger.info(
                    "Shared Telegram polling cancelled."
                )
                raise

            except httpx.HTTPStatusError as exc:
                logger.error(
                    "Telegram HTTP error: %s",
                    exc.response.status_code,
                )
                await asyncio.sleep(TELEGRAM_RETRY_DELAY)

            except (
                httpx.TimeoutException,
                httpx.NetworkError,
            ):
                logger.exception(
                    "Telegram network or timeout error."
                )
                await asyncio.sleep(TELEGRAM_RETRY_DELAY)

            except Exception:
                logger.exception(
                    "Shared Telegram polling error."
                )
                await asyncio.sleep(TELEGRAM_RETRY_DELAY)


# ============================================================
# SHARED TELEGRAM TASK MANAGEMENT
# ============================================================

def start_shared_telegram_worker():
    global shared_telegram_task

    if not TELEGRAM_BOT_TOKEN:
        logger.warning(
            "Shared Telegram worker not started: "
            "bot token is missing."
        )
        return

    if not acquire_telegram_process_lock():
        return

    if (
        shared_telegram_task is not None
        and not shared_telegram_task.done()
    ):
        logger.info(
            "Shared Telegram worker is already running."
        )
        return

    shared_telegram_task = asyncio.create_task(
        telegram_shared_polling_worker(),
        name="wallet-management-telegram-poller",
    )

    logger.info("Shared Telegram worker created.")


async def stop_shared_telegram_worker():
    global shared_telegram_task

    task = shared_telegram_task

    if task is None:
        release_telegram_process_lock()
        return

    if not task.done():
        task.cancel()

        await asyncio.gather(
            task,
            return_exceptions=True,
        )

    shared_telegram_task = None
    release_telegram_process_lock()

    logger.info("Shared Telegram worker stopped.")


# ============================================================
# MODULE LIFECYCLE
# ============================================================

async def call_module_function(function, module_name):
    result = function()

    if inspect.isawaitable(result):
        await result

    logger.info(
        "%s lifecycle function completed.",
        module_name,
    )


# ============================================================
# ROOT DASHBOARD HTML
# ============================================================

DASHBOARD_HTML = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><link rel="icon" type="image/svg+xml" href="data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCA2NCA2NCI+PGRlZnM+PGxpbmVhckdyYWRpZW50IGlkPSJnIiB4MT0iMCIgeTE9IjAiIHgyPSIxIiB5Mj0iMSI+PHN0b3Agc3RvcC1jb2xvcj0iIzM5NzhlNiIvPjxzdG9wIG9mZnNldD0iMSIgc3RvcC1jb2xvcj0iIzE4YTZhNiIvPjwvbGluZWFyR3JhZGllbnQ+PC9kZWZzPjxyZWN0IHdpZHRoPSI2NCIgaGVpZ2h0PSI2NCIgcng9IjE1IiBmaWxsPSJ1cmwoI2cpIi8+PHBhdGggZD0iTTE0IDE4aDhsNyAyMyA3LTIzaDdsNyAyMyA3LTIzaDhMNTMgNDhoLThsLTctMjEtNyAyMWgtOHoiIGZpbGw9IndoaXRlIi8+PC9zdmc+">
<meta name="theme-color" content="#10172a"><title>Wallet Management System</title>
<style>
:root{--bg:#f4f6fc;--panel:#fff;--text:#182238;--muted:#71809a;--line:#e5eaf4;--shadow:0 18px 50px #263c6814;--nav:#111a31}
*{box-sizing:border-box}body{margin:0;background:radial-gradient(circle at 85% 0,#dce7ff 0,transparent 28%),var(--bg);color:var(--text);font:14px/1.5 Inter,ui-sans-serif,system-ui,Segoe UI,sans-serif}
.layout{min-height:100vh;display:grid;grid-template-columns:260px 1fr}.sidebar{background:linear-gradient(180deg,#111a31,#1c2850);color:#fff;padding:26px 18px;display:flex;flex-direction:column;gap:26px}
.brand{display:flex;align-items:center;gap:12px;padding:4px 8px}.logo{width:44px;height:44px;border-radius:15px;display:grid;place-items:center;background:linear-gradient(135deg,#7c6cff,#32b7d7);font-weight:900;font-size:17px;box-shadow:0 9px 22px #5e6fff55}.brand strong{display:block;font-size:14px}.brand small{color:#aebbe0;font-size:10px;letter-spacing:1.4px}
.nav-label{padding:0 12px;color:#8190b8;font-size:10px;letter-spacing:1.5px;font-weight:800}.nav{display:grid;gap:7px}.nav a{display:flex;align-items:center;gap:12px;padding:12px;border-radius:12px;text-decoration:none;color:#c6d0ea;font-weight:650;transition:.2s}.nav a:hover,.nav a.active{background:#ffffff17;color:#fff}.nav .ico{width:25px;text-align:center;font-size:18px}.side-foot{margin-top:auto;color:#8d9bbd;font-size:11px;padding:10px}
main{padding:34px clamp(18px,4vw,54px);max-width:1600px;width:100%;margin:auto}.top{display:flex;justify-content:space-between;align-items:center;gap:15px;flex-wrap:wrap}.eyebrow{color:#6878df;font-size:11px;letter-spacing:1.7px;font-weight:850}.top h1{margin:5px 0;font-size:clamp(25px,3vw,34px);letter-spacing:-1px}.sub{color:var(--muted);margin:0}.actions{display:flex;gap:9px;align-items:center}.pill{border:1px solid var(--line);background:var(--panel);padding:9px 13px;border-radius:30px;color:var(--muted);font-size:12px}.theme{cursor:pointer;border:0;border-radius:11px;padding:10px 13px;background:#e8ebff;color:#4e59bb;font-weight:750}
.hero{margin:28px 0 22px;padding:26px 28px;border-radius:22px;background:linear-gradient(112deg,#4e60d9,#7864e8 55%,#31a9c6);color:white;box-shadow:0 20px 45px #5b65d633;position:relative;overflow:hidden}.hero:after{content:'✦';position:absolute;font-size:150px;right:7%;top:-44px;color:#ffffff18}.hero h2{font-size:22px;margin:0 0 7px}.hero p{margin:0;color:#e4e8ff;max-width:650px}
.cards{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:17px}.card{position:relative;display:flex;flex-direction:column;min-height:240px;padding:23px;border:1px solid var(--line);border-radius:18px;background:var(--panel);box-shadow:var(--shadow);text-decoration:none;color:inherit;transition:transform .2s,box-shadow .2s,border-color .2s;overflow:hidden}.card:hover{transform:translateY(-4px);box-shadow:0 22px 45px #263c6822;border-color:#b9c7ff}.card:before{content:'';position:absolute;inset:0 0 auto;height:4px;background:var(--accent)}.card:nth-child(1){--accent:linear-gradient(90deg,#5376ee,#9b72f4)}.card:nth-child(2){--accent:linear-gradient(90deg,#17b99a,#56c8d6)}.card:nth-child(3){--accent:linear-gradient(90deg,#f2a33c,#ef6d91)}.card-icon{width:49px;height:49px;border-radius:15px;display:grid;place-items:center;font-size:24px;background:var(--iconbg);margin-bottom:18px}.card:nth-child(1) .card-icon{--iconbg:#eef0ff}.card:nth-child(2) .card-icon{--iconbg:#e5faf5}.card:nth-child(3) .card-icon{--iconbg:#fff1e8}.card h3{font-size:17px;margin:0 0 7px}.card p{color:var(--muted);margin:0 0 20px;line-height:1.65}.go{margin-top:auto;font-weight:800;color:#5968d8}.statusbar{margin-top:22px;display:flex;align-items:center;gap:9px;color:var(--muted);font-size:12px}.dot{width:8px;height:8px;border-radius:50%;background:#e7a43c}.dot.online{background:#16b88c;box-shadow:0 0 0 4px #16b88c1c}.foot{margin-top:35px;color:#9aa5b8;font-size:11px}
body.dark{--bg:#0b1222;--panel:#131e33;--text:#edf2ff;--muted:#9aa9c2;--line:#263752;--shadow:0 18px 50px #0003;background:radial-gradient(circle at 85% 0,#24345c 0,transparent 28%),var(--bg)}body.dark .theme{background:#26365a;color:#dce5ff}body.dark .card:nth-child(1) .card-icon{--iconbg:#252b53}body.dark .card:nth-child(2) .card-icon{--iconbg:#173c3c}body.dark .card:nth-child(3) .card-icon{--iconbg:#49302d}
@media(max-width:950px){.layout{grid-template-columns:1fr}.sidebar{padding:14px 16px;gap:12px}.brand{padding:2px}.nav-label,.side-foot{display:none}.nav{grid-template-columns:repeat(3,minmax(0,1fr))}.nav a{justify-content:center;padding:10px 5px;font-size:11px}.nav .ico{width:auto}.cards{grid-template-columns:1fr 1fr}}
@media(max-width:600px){main{padding:23px 15px}.cards{grid-template-columns:1fr}.card{min-height:200px}.nav a{flex-direction:column;gap:4px}.nav .ico{font-size:17px}}

.home-datetime{display:flex;align-items:center;gap:10px;flex-wrap:wrap;margin-top:13px;color:var(--muted);font-size:13px}
.home-datetime strong{font-size:17px;letter-spacing:.4px;color:var(--text);font-variant-numeric:tabular-nums}
.datetime-sep{opacity:.5}.timezone-label{font-size:10px;letter-spacing:.8px;text-transform:uppercase;border:1px solid var(--line);padding:4px 8px;border-radius:20px}
</style></head><body><div class="layout"><aside class="sidebar"><div class="brand"><div class="logo">WM</div><div><strong>Wallet Management</strong><small>OPERATIONS SUITE</small></div></div><div class="nav-label">WORKSPACE</div><nav class="nav"><a class="active" href="/"><span class="ico">⌂</span>Overview</a><a href="/settlement/"><span class="ico">▤</span>Settlement</a><a href="/wallet-reopen/"><span class="ico">◈</span>Wallet Reopen</a><a href="/unknown-cash-in/"><span class="ico">⇄</span>Unknown Cash In</a></nav><div class="side-foot">Unified operations workspace<br>Version 3.0 · Internal use</div></aside>
<main><header class="top"><div><div class="eyebrow">OPERATIONS OVERVIEW</div><h1 id="homeGreeting">Good day, Team 👋</h1><p class="sub">Manage settlement, wallet reopening and unknown cash-in from one place.</p><div class="home-datetime"><span id="homeDate">Loading date…</span><span class="datetime-sep">•</span><strong id="homeTime">--:--:--</strong><span class="timezone-label">Sri Lanka time</span></div></div><div class="actions"><span class="pill" id="systemStatus">Checking system...</span><button class="theme" id="themeBtn" type="button">☾ Theme</button></div></header>
<section class="hero"><h2>Everything connected. One workspace.</h2><p>Choose a module below. Your existing records, workflows, reports and Telegram automation remain in their respective modules.</p></section>
<section class="cards"><a class="card" href="/settlement/"><div class="card-icon">📊</div><h3>Settlement Request Portal</h3><p>Agent and Personal settlement datasets, Excel uploads, previews, Telegram delivery and reply-based reminders.</p><span class="go">Open Settlement Portal →</span></a>
<a class="card" href="/wallet-reopen/"><div class="card-icon">👛</div><h3>Wallet Reopen Monitor</h3><p>Upload balance files, identify wallets below threshold, send grouped Telegram alerts and track follow-ups.</p><span class="go">Open Wallet Reopen →</span></a>
<a class="card" href="/unknown-cash-in/"><div class="card-icon">💸</div><h3>Unknown Cash In</h3><p>Import monitoring Excel files, review account discrepancies, send shop reports and track Telegram reminders.</p><span class="go">Open Unknown Cash In →</span></a></section>
<div class="statusbar"><span class="dot" id="healthDot"></span><span id="healthText">Checking application and Telegram status…</span></div><p class="foot">Wallet Management System · A single home for daily operations</p></main></div>
<script>
(function(){
 const greeting=document.getElementById('homeGreeting');
 const dateEl=document.getElementById('homeDate');
 const timeEl=document.getElementById('homeTime');
 function updateClock(){
   const now=new Date();
   const hour=now.getHours();
   const message=hour<12?'Good Morning, Team ☀️':hour<17?'Good Afternoon, Team 👋':'Good Evening, Team 🌙';
   if(greeting) greeting.textContent=message;
   if(dateEl) dateEl.textContent=new Intl.DateTimeFormat('en-GB',{weekday:'long',day:'2-digit',month:'long',year:'numeric',timeZone:'Asia/Colombo'}).format(now);
   if(timeEl) timeEl.textContent=new Intl.DateTimeFormat('en-GB',{hour:'2-digit',minute:'2-digit',second:'2-digit',hour12:true,timeZone:'Asia/Colombo'}).format(now);
 }
 updateClock();setInterval(updateClock,1000);
})();
const btn=document.getElementById('themeBtn');const saved=localStorage.getItem('wms-theme');if(saved==='dark')document.body.classList.add('dark');function paint(){btn.textContent=document.body.classList.contains('dark')?'☀ Light theme':'☾ Dark theme'}paint();btn.addEventListener('click',()=>{document.body.classList.toggle('dark');localStorage.setItem('wms-theme',document.body.classList.contains('dark')?'dark':'light');paint()});
(async()=>{try{const r=await fetch('/api/health',{cache:'no-store'});const d=await r.json();document.getElementById('healthDot').classList.toggle('online',!!d.ok);document.getElementById('systemStatus').textContent=d.ok?'● System online':'System issue';document.getElementById('healthText').textContent=d.ok?(d.telegram?.shared_poller_running?'System online · Shared Telegram listener running':'System online · Telegram listener status unavailable'):'System health check failed'}catch(e){document.getElementById('healthText').textContent='Unable to reach the application server';document.getElementById('systemStatus').textContent='Server offline'}})();
</script></body></html>"""


# ============================================================
# MODULE HEALTH
# ============================================================

def get_module_health(module, url):
    token = (
        getattr(module, "BOT_TOKEN", None)
        or getattr(module, "TELEGRAM_BOT_TOKEN", None)
        or ""
    )

    group_ids = getattr(
        module,
        "GROUP_CHAT_IDS",
        {},
    )

    if not isinstance(group_ids, dict):
        group_ids = {}

    return {
        "url": url,
        "telegram_configured": bool(token),
        "groups_configured": len(group_ids),
    }


# ============================================================
# ROOT LIFESPAN
# ============================================================

@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("======================================")
    logger.info("WALLET MANAGEMENT SYSTEM STARTING")
    logger.info("======================================")

    started_modules = []

    try:
        initialize_shared_state()

        # Start Settlement Portal scheduler.
        await call_module_function(
            settlement_start,
            "Settlement Portal",
        )
        started_modules.append(
            ("Settlement Portal", settlement_stop)
        )

        # Start Wallet Reopen scheduler.
        await call_module_function(
            wallet_start,
            "Wallet Reopen Monitor",
        )
        started_modules.append(
            ("Wallet Reopen Monitor", wallet_stop)
        )

        # Start Unknown Cash In reminder worker (no independent polling).
        await call_module_function(
            unknown_start,
            "Unknown Cash In",
        )
        started_modules.append(
            ("Unknown Cash In", unknown_stop)
        )

        # Start exactly one Telegram polling worker.
        start_shared_telegram_worker()

        logger.info(
            "Wallet Management System initialized successfully."
        )

        yield

    except Exception:
        logger.exception(
            "Application startup or runtime error."
        )
        raise

    finally:
        logger.info(
            "Wallet Management System shutdown started."
        )

        # Stop shared polling first.
        try:
            await stop_shared_telegram_worker()
        except Exception:
            logger.exception(
                "Failed to stop shared Telegram worker."
            )

        # Stop module schedulers in reverse startup order.
        for module_name, stop_function in reversed(started_modules):
            try:
                await call_module_function(
                    stop_function,
                    module_name,
                )
            except Exception:
                logger.exception(
                    "Failed to stop module: %s",
                    module_name,
                )

        logger.info(
            "Wallet Management System shutdown completed."
        )


# ============================================================
# MAIN FASTAPI APPLICATION
# ============================================================

app = FastAPI(
    title="Wallet Management System",
    description=(
        "Combined Settlement Portal and Wallet Reopen Monitor"
    ),
    version="2.4.0",
    lifespan=lifespan,
)


# ============================================================
# ROOT DASHBOARD
# ============================================================

@app.get(
    "/",
    response_class=HTMLResponse,
)
async def dashboard():
    return HTMLResponse(
        content=DASHBOARD_HTML,
        headers={
            "Cache-Control": "no-store",
        },
    )


# ============================================================
# ROOT HEALTH
# ============================================================

@app.get("/health")
async def health():
    return {
        "ok": True,
        "service": "Wallet Management System",
        "version": "3.0.0",
        "telegram_configured": bool(TELEGRAM_BOT_TOKEN),
        "telegram_shared_poller": bool(
            shared_telegram_task
            and not shared_telegram_task.done()
        ),
    }


# ============================================================
# COMBINED MODULE HEALTH
# ============================================================

@app.get("/api/health")
async def combined_health():
    return {
        "ok": True,
        "service": "Wallet Management System",
        "version": "3.0.0",
        "telegram": {
            "configured": bool(TELEGRAM_BOT_TOKEN),
            "shared_poller_running": bool(
                shared_telegram_task
                and not shared_telegram_task.done()
            ),
            "polling_mode": "SINGLE_ROOT_WORKER",
        },
        "modules": {
            "settlement": get_module_health(
                settlement_module,
                "/settlement/",
            ),
            "wallet_reopen": get_module_health(
                wallet_module,
                "/wallet-reopen/",
            ),
            "unknown_cash_in": get_module_health(
                unknown_module,
                "/unknown-cash-in/",
            ),
        },
    }


# ============================================================
# MOUNT SUB-APPLICATIONS
# ============================================================

app.mount(
    "/settlement",
    settlement_app,
)

app.mount(
    "/wallet-reopen",
    wallet_reopen_app,
)

app.mount(
    "/unknown-cash-in",
    unknown_cash_in_app,
)


# ============================================================
# ROUTE LOGGING
# ============================================================

logger.info("Registered application routes:")

for route in app.routes:
    path = getattr(route, "path", None)

    if path:
        logger.info("ROUTE: %s", path)

logger.info(
    "Wallet Management System configuration loaded."
)
