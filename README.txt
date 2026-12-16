WALLET MANAGEMENT SYSTEM — UNIFIED BUILD 3.0

MODULES
- Settlement Request Portal: /settlement/
- Wallet Reopen Monitor: /wallet-reopen/
- Unknown Cash In: /unknown-cash-in/
- Unified home dashboard: /

INSTALL (Windows)
1. Use Python 3.11+ (3.13 recommended).
2. Open CMD in this folder.
3. python -m pip install --upgrade pip
4. pip install -r requirements.txt
5. Copy .env.example to .env and enter your Telegram bot token, session secret and login credentials. Do not share .env.
6. Check each module's group mapping JSON. The Unknown Cash In mapping is in unknown_cash_in/group_chat_ids.json.
7. Run: python -m uvicorn server:app --host 0.0.0.0 --port 8000
8. Open http://127.0.0.1:8000

TELEGRAM ARCHITECTURE
The root application is the only getUpdates poller. It dispatches each Telegram reply to Settlement, Wallet Reopen and Unknown Cash In. Module-specific reminder/scheduler workers remain separate.

DATA
Existing module databases and uploaded files are retained in their module folders. Keep backups before deployment.

SECURITY
Do not share .env, Telegram bot tokens, login passwords or group mappings.
