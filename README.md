# Telegram Video Forwarder

Admin-controlled Telegram userbot that forwards filtered videos from one or more sources into one destination. It supports history backfill and live polling.

## Setup

1. Copy `.env.example` to `.env` and fill in your Telegram API ID/hash, BotFather token, and admin Telegram ID(s). Keep `.env` and `data/` private.
2. Start with Docker Compose:

   ```sh
   cp .env.example .env
   # edit .env
   docker compose up -d --build
   docker compose logs -f
   ```

3. **Sign in the user account from a trusted interactive server terminal**, before starting the Compose bot: `docker compose run --rm --no-deps forwarder python bot.py --login`. Enter the phone number, then the login code and (if enabled) 2FA password only at the terminal prompts. The code/password are hidden as you type and never sent to the bot chat. After sign-in succeeds, start the service with `docker compose up -d --build`.
4. Set source and destination, then start:
   - `/setsource @channel` (resets that source's cursor), then optional `/addsource @another_channel`
   - `/setdest @destination`
   - `/begin`

The session and state are kept under `./data` by Compose. Back up that directory securely; it contains the Telethon user session, which grants account access. `/backup` exports configuration/state only and deliberately excludes credentials and the Telethon session.

The bot creates the session directory automatically. If you run the bot directly instead of Compose, use `python3 bot.py --login` once in your trusted terminal, then `python3 bot.py` to run it. If you see `sqlite3.OperationalError: unable to open database file`, run `mkdir -p data` from the project directory and check that the account running Python can write to it.

## Commands

- `/login` (chat status only; never sends a code), `/setsource`, `/addsource`, `/rmsource`, `/sources`, `/setdest`
- `/begin`, `/stop` (asks confirmation while running; use `/stop confirm`), `/restart`
- `/pause`, `/resume`, `/skip`, `/setdelay <seconds>`
- `/setstart <t.me message URL>`
- `/scan` — scans the **destination**; reports each video’s message ID, size, duration, dimensions and SHA-256 in a CSV; previews exact byte-for-byte copies, preserving the oldest
- `/scan confirm` — rechecks the candidate hashes then deletes only verified duplicate message IDs
- `/scan cancel` — discard scan preview
- `/setcaption <template>` with `{caption}`, `{source}`, `{source_id}`
- `/sync edits on|off`, `/sync deletes on|off`
- `/status`, `/stats`, `/health`, `/setlogchannel`, `/backup`, `/restore`

## Scan and deletion notes

`/scan` downloads each video temporarily to hash its full bytes, so it can be slow and uses bandwidth/disk I/O. Temporary files are removed after hashing. Only exact-byte matches count as duplicates; similar-looking or re-encoded files are not classified as duplicates. Deletion is never automatic: inspect the preview and run `/scan confirm`. Confirmation expires after one hour, requires the destination to remain unchanged, stops if forwarding is running, and re-hashes each candidate before deletion.

The user account needs permission to read source/destination history and delete messages in the destination. Telegram may restrict deletion in channels that the account does not own or moderate.

## Environment

See `.env.example` for filters, poll interval, live-mode toggle, timeouts, admin IDs and health endpoint settings. Docker publishes the health endpoint on `127.0.0.1:8080/health`, not on all host interfaces.
