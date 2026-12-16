SETTLEMENT PORTAL - OPTION B (SEPARATE PERSISTENT DATASETS)

FILES
- server.py: FastAPI backend, login sessions, Telegram sending, SQLite dataset storage
- index.html: settlement dashboard and Excel import
- requirements.txt: Python packages
- .env.example: copy to .env and configure your private credentials
- groups_agent.json: Telegram shop-to-chat-ID mapping for Agent
- groups_personal.json: Telegram shop-to-chat-ID mapping for Personal

INSTALL / RUN (Windows)
1. Extract this ZIP into a NEW folder. Keep your existing project as a backup.
2. Open Command Prompt in the extracted folder.
3. Run:  py -m pip install -r requirements.txt
4. Copy .env.example to .env
5. Edit .env and set a new Telegram BOT_TOKEN, a long random SESSION_SECRET,
   AGENT_USERNAME, AGENT_PASSWORD, PERSONAL_USERNAME, PERSONAL_PASSWORD.
6. Put Agent Telegram mappings in groups_agent.json and Personal mappings in
   groups_personal.json. Keep the JSON format as {"SHOP NAME":"-1001234567890"}.
7. Run:  py -m uvicorn server:app --host 0.0.0.0 --port 8000
8. Open: http://127.0.0.1:8000

PERSISTENCE / CONCURRENT USE
- Uploaded Agent Excel data is saved in settlement_portal.db under role 'agent'.
- Uploaded Personal Excel data is saved separately under role 'personal'.
- Refreshing or reopening the page restores the correct role's latest saved data.
- A new upload replaces only that same role's dataset. It does not affect the other role.
- Back up settlement_portal.db regularly. It contains the saved datasets.
- Each staff member should use their own browser/device session. Do not share login
  credentials. Latest upload for a given role becomes that role's active dataset.
- For LAN use, allow port 8000 only on your trusted private network and Windows
  Private firewall profile. Do not expose this service directly to the public internet.

IMPORTANT SECURITY
- Never share your .env or Telegram bot token. If an old token was pasted into a chat
  or shared, revoke it with @BotFather and create a new one before using this package.
- Do not overwrite your existing group mapping files without backing them up first.
- Existing database data is not included in this ZIP. The database is created on first run.

SEND QUEUE CONTROLS
- Send to All Groups starts the settlement image queue.
- Stop Sending pauses after the current Telegram file request completes.
- Resume Sending continues from the next unsent image page.
- A Telegram request already in progress cannot be recalled; the controls stop
  subsequent file sends and do not resend completed pages.
