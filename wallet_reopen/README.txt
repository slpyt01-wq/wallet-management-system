WALLET REOPEN MONITOR + CUSTOM TELEGRAM BROADCAST

FEATURE 1 - AUTOMATIC WALLET REOPEN ALERTS
- Every explicit Excel preview/send includes all rows below the threshold, even if
  those wallets were notified by a previous upload. Notification history is kept
  for follow-up tracking; it does not block a wallet from being sent again.
- Upload the Balance Limit Excel workbook.
- The app reads the BALANCE LIMIT sheet (or the active sheet) and requires Group, Account, Balance columns.
- Accounts with balances below the configured threshold (default 10,000) are considered.
- Wallet prefix routes to its Telegram Chat ID: for example YETI-BK-056 -> YETI.
- All qualifying wallets for the same Telegram destination are combined into ONE message.
- The message wording is:
  Hi team,

  This wallet balance has already been reduced. Can we reopen this wallet?

  Wallet: WALLET-NAME
  Wallet: WALLET-NAME

  Thank you.
- Successful notifications are remembered. If a balance returns to the threshold or above, the notification state resets.

FEATURE 2 - WALLET-AWARE MANUAL TELEGRAM SENDING
- Use section 5, "Manual Telegram Sending by Wallet Group".
- Type the message and paste wallet IDs into the same box.
- Wallet IDs such as RACHANA-NG-154 are automatically grouped by prefix.
- The system looks up each prefix in group_chat_ids.json and sends a separate
  message to each matching Telegram group, including only that group's wallets.
- Every wallet prefix must have a configured Telegram group mapping.
- This feature is independent from Excel notification history.

FEATURE 3 - MANUAL GROUP BROADCAST
- Write any announcement in the Custom Broadcast text box.
- Search for group names and select only the Telegram groups that should receive it.
- Select All selects all currently configured groups (or all search matches if a search is active).
- Clear Selection clears all groups matching the current search (or all groups if no search is active).
- Click Send to Selected Groups. The message is sent exactly as typed, once per unique Telegram chat destination.
- This manual broadcast is independent from Excel balance alerts and does not change wallet notification history.
- Telegram's message limit is 4096 characters.

INSTALLATION (WINDOWS)
1. Install Python 3.11+ (Python 3.13 is recommended for broad package compatibility).
2. Open CMD in this project folder.
3. Run: python -m pip install --upgrade pip
4. Run: pip install -r requirements.txt
5. Copy .env.example to .env and set TELEGRAM_BOT_TOKEN.
6. Put your complete wallet-prefix-to-chat-ID mapping in group_chat_ids.json.
   IMPORTANT: Keep your existing full group_chat_ids.json when updating this project.
   The JSON file included in this package contains only a few example entries.
7. Add the bot to every destination Telegram group and allow it to send messages.
8. Run: python -m uvicorn server:app --host 0.0.0.0 --port 8000
9. Open: http://127.0.0.1:8000

SECURITY
- Never share your .env file or Telegram bot token.
- Keep group_chat_ids.json private because it contains internal group identifiers.
- Manual broadcasts send immediately to the selected groups after confirmation.
