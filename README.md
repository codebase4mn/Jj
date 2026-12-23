# Auto-send paid bot (Rust)

A Rust Telegram bot with saved-user tracking, configurable `/start` text, join-request greetings, owner-only broadcasts, and `/stats`. Run several bot tokens in one process. Each bot gets a separate MongoDB database and owner allowlist.

## Deployment

Deploy this repository with its **Dockerfile** (Koyeb, Render, or any Docker host). Add the environment variables below in your host's dashboard / service settings. Do not put bot tokens in source files or commit a `.env` file.

For local development, create a `.env` file in the project root (it is loaded automatically via `dotenvy`) and run:

```bash
cargo run
```

> `.env` is git-ignored. Never commit real tokens or `MONGO_URL` to git.

---

## Environment Variables — Complete Reference

The bot reads **all** configuration from environment variables. There are two mutually exclusive bot modes:

| Mode | When it is used | Variables |
|------|-----------------|-----------|
| **Multi-bot (recommended)** | `BOT_COUNT` is set to a positive integer (`1`, `2`, ...) | `BOT_COUNT` + `BOT_<n>_*` per bot |
| **Legacy single-bot** | `BOT_COUNT` is unset or `0` | `TOKEN`, `OWNER`, `STARTUP_CHAT_ID`, `DATABASE_NAME` |

**Precedence rule:** If `BOT_COUNT` is a positive number, the numbered `BOT_<n>_*` settings take precedence and the legacy `TOKEN` / `OWNER` / `STARTUP_CHAT_ID` / `DATABASE_NAME` variables are **ignored**.

### Summary table

| Variable | Mode | Required? | Default | Description |
|----------|------|-----------|---------|-------------|
| `MONGO_URL` | All | **Yes** | — | MongoDB connection string (shared by all bots) |
| `PORT` | All | No | `8000` | Port for the health-check HTTP server (`/` and `/health`) |
| `RUST_LOG` | All | No | `info` | Log level filter (e.g. `info`, `debug`, `warn`) |
| `BOT_COUNT` | Multi-bot | Yes* | `0` (legacy mode) | Number of bots to run. Must be a positive integer |
| `BOT_<n>_TOKEN` | Multi-bot | **Yes** (per bot) | — | Telegram bot token from BotFather |
| `BOT_<n>_OWNER_IDS` | Multi-bot | **Yes** (per bot) | — | Comma-separated owner Telegram user IDs |
| `BOT_<n>_STARTUP_CHAT_ID` | Multi-bot | No | First owner ID | Chat ID that receives the "BOT started successfully" message |
| `BOT_<n>_DATABASE` | Multi-bot | No | `autosend_bot_<n>` | MongoDB database name for that bot |
| `TOKEN` | Legacy | **Yes** | — | Telegram bot token from BotFather (single bot) |
| `OWNER` | Legacy | **Yes** | — | Comma-separated owner Telegram user IDs (single bot) |
| `STARTUP_CHAT_ID` | Legacy | No | First owner ID | Chat ID for the startup notification |
| `DATABASE_NAME` | Legacy | No | `autosend_bot_1` | MongoDB database name (single bot) |
| `BROADCAST_PER_SEC` | All | No | `10` | Max broadcast messages per second, **shared across all bots in the process** (1–30) |
| `BROADCAST_COOLDOWN_SECS` | All | No | `300` | Minimum seconds between new broadcasts; resumed broadcasts are never blocked (`0` = disable) |
| `BROADCAST_REST_EVERY` | All | No | `200` | Take a short rest pause after every N broadcast messages (`0` = never) |
| `BROADCAST_REST_MS` | All | No | `2000` | Base length of the rest pause in ms (randomized ±40%, cap 60000) |

`*` `BOT_COUNT` is only required if you want multi-bot mode. Leave it unset (or set to `0`) to use legacy single-bot mode.

> `<n>` is the 1-based bot index: `1`, `2`, `3`, ... up to `BOT_COUNT`.

---

### Common variables (used in every mode)

#### `MONGO_URL` — Required

MongoDB connection string. All configured bot databases are created inside this MongoDB deployment. Must be a valid MongoDB URI accepted by the MongoDB Rust driver.

```text
MONGO_URL=mongodb+srv://<username>:<password>@<cluster-host>/<db>?retryWrites=true&w=majority
```

- **Where to get it:** MongoDB Atlas (or your own MongoDB server).
- **Error if missing/invalid:** `Missing required environment variable MONGO_URL` / `Invalid MONGO_URL`.
- **Note:** One `MONGO_URL` is shared by all bots; each bot uses a different database inside it (see `BOT_<n>_DATABASE` / `DATABASE_NAME`).

#### `PORT` — Optional, default `8000`

Port the built-in health-check HTTP server listens on (`0.0.0.0:<PORT>`, routes `/` and `/health` return `Bot is running!`). Used by Koyeb / Render health checks.

```text
PORT=8000
```

- **Format:** Integer `0`–`65535` (parsed as `u16`). Invalid values fail startup with `PORT must be a valid port number`.
- **Dockerfile:** sets `ENV PORT=8000` by default; override it in your host dashboard if needed.

#### `RUST_LOG` — Optional, default `info`

Controls log verbosity via `tracing-subscriber`'s env filter.

```text
RUST_LOG=info
# or
RUST_LOG=debug
# or
RUST_LOG=warn
```

- **Common values:** `error`, `warn`, `info`, `debug`, `trace`. You can also use filters like `auto_send_paid_bot=debug`.
- **Default:** `info` when unset.

---

### Multi-bot mode (`BOT_COUNT` > 0)

Set `BOT_COUNT` to the number of bots, then provide a numbered group of variables for each bot.

#### `BOT_COUNT` — Required in this mode

```text
BOT_COUNT=2
```

- **Format:** Positive integer (`1`, `2`, ...). Parsed as `usize`; non-numeric values fail with `BOT_COUNT must be a positive integer`.
- **Behavior:** The bot loads exactly `BOT_COUNT` configs (`BOT_1_*` … `BOT_<BOT_COUNT>_*`) and starts one polling task per bot. Each bot runs independently with its own token, owners, and database.
- **Adding a bot later:** Increment `BOT_COUNT`, add the next `BOT_<n>_*` group, and restart/redeploy. No code change needed.

#### `BOT_<n>_TOKEN` — Required per bot

Telegram bot token issued by [@BotFather](https://t.me/BotFather).

```text
BOT_1_TOKEN=123456789:AAExampleTokenFromBotFather
BOT_2_TOKEN=987654321:AAAnotherTokenFromBotFather
```

- **Rules:** Must be unique per running instance. Do not reuse the same token in another service polling the same bot (Telegram allows only one `getUpdates` consumer per token).

#### `BOT_<n>_OWNER_IDS` — Required per bot

One or more Telegram user IDs allowed to use owner-only commands (`/setstart`, `/broadcast`, `/stats`), separated by commas.

```text
BOT_1_OWNER_IDS=1892771262,123456789
BOT_2_OWNER_IDS=9988776655
```

- **Format:** Comma-separated integers (`i64`). Whitespace around IDs is trimmed; empty entries are ignored.
- **Validation:** At least one valid ID is required, otherwise startup fails (`At least one owner ID is required` / `Invalid owner ID: ...`).
- **Where to find your ID:** Message [@userinfobot](https://t.me/userinfobot) or [@getmyid_bot](https://t.me/getmyid_bot).

#### `BOT_<n>_STARTUP_CHAT_ID` — Optional per bot

Chat ID that receives the startup/restart notification (`<Bot Name> ✅✅ BOT started successfully ✅✅`).

```text
BOT_1_STARTUP_CHAT_ID=1892771262
```

- **Format:** Single integer (`i64` Telegram chat ID). Invalid values fail with `STARTUP_CHAT_ID must be a Telegram chat ID`.
- **Default:** The first ID in `BOT_<n>_OWNER_IDS`. Only set this if you want the notification to go somewhere other than the first owner (e.g. a group chat the bot is in).

#### `BOT_<n>_DATABASE` — Optional per bot

MongoDB database name used to store that bot's saved users (`users` collection) and start text (`start_data` collection).

```text
BOT_1_DATABASE=databasename2
BOT_2_DATABASE=databasename3
```

- **Default:** `autosend_bot_<n>` (e.g. `autosend_bot_1`, `autosend_bot_2`).
- **Recommendation:** Give every bot a distinct database name to keep user lists and `/start` messages isolated.
- **Validation:** Must be non-empty and must not contain `/`, `\`, space, `"`, `$`, `.`, or NUL (`\0`), otherwise startup fails with `Invalid MongoDB database name: ...`.

---

### Legacy single-bot mode (`BOT_COUNT` unset or `0`)

Kept for backward compatibility. Use multi-bot mode for new deployments.

#### `TOKEN` — Required

Telegram bot token from BotFather (single bot).

```text
TOKEN=123456789:AAExampleTokenFromBotFather
```

#### `OWNER` — Required

Comma-separated owner Telegram user IDs (same format/rules as `BOT_<n>_OWNER_IDS`).

```text
OWNER=1892771262,123456789
```

#### `STARTUP_CHAT_ID` — Optional

Chat ID for the startup notification. Same format/rules as `BOT_<n>_STARTUP_CHAT_ID`.

```text
STARTUP_CHAT_ID=1892771262
```

- **Default:** The first ID in `OWNER`.

#### `DATABASE_NAME` — Optional

MongoDB database name for the single bot. Same validation rules as `BOT_<n>_DATABASE`.

```text
DATABASE_NAME=autosend_bot_1
```

- **Default:** `autosend_bot_1`.

---

### Examples

#### Multi-bot (2 bots) — recommended

```text
BOT_COUNT=2
BOT_1_TOKEN=<first bot token>
BOT_1_OWNER_IDS=1892771262,123456789
BOT_1_DATABASE=databasename2
BOT_2_TOKEN=<second bot token>
BOT_2_OWNER_IDS=9988776655
BOT_2_DATABASE=databasename3
MONGO_URL=<MongoDB connection string>
PORT=8000
RUST_LOG=info
```

#### Legacy single-bot

```text
TOKEN=<bot token>
OWNER=1892771262,123456789
DATABASE_NAME=autosend_bot_1
MONGO_URL=<MongoDB connection string>
```

#### Local `.env` file

Create `.env` in the project root (never commit it):

```text
BOT_COUNT=1
BOT_1_TOKEN=<bot token>
BOT_1_OWNER_IDS=1892771262
MONGO_URL=mongodb://localhost:27017
RUST_LOG=debug
```

Then run `cargo run`.

---

## Bot commands

- `/start` — sends the configured start text to the user.
- Reply to a plain-text message with `/setstart` — saves the start text (owners only).
- Reply to a message with `/broadcast` — copies it to saved users (owners only). Users who blocked the bot, deleted their account, or are otherwise unreachable (`bot was blocked`, `user is deactivated`, `chat not found`, etc.) are **automatically deleted** from the database during the broadcast, and the final report shows how many were removed.
- `/stats` — reports the saved-user count (owners only).

Users are added to that bot's database when they send a message or submit a join request. A bot token should be private and unique to one running bot instance; do not reuse it in another service polling the same bot.

### Anti-ban broadcast behavior

Large user lists get bots restricted mainly because of send *pattern*, not content. The broadcast implementation therefore:

- Sends at most **`BROADCAST_PER_SEC` messages per second process-wide** (default `10`; all bots in one process share the budget since they share one IP).
- Uses only **5 concurrent senders**.
- **Randomizes every inter-message gap** (0.7–1.3× the base interval) and **rests briefly after every `BROADCAST_REST_EVERY` messages** (`BROADCAST_REST_MS`, ±40%) — the send pattern never looks machine-regular.
- **Pauses the entire process** when Telegram returns `429` / `retry_after` instead of letting concurrent tasks keep hammering.
- Enforces a **`BROADCAST_COOLDOWN_SECS` cooldown** (default `300`) between new broadcasts for the same bot (resuming an interrupted broadcast is exempt).

If you still see `429 Too Many Requests` warnings in the logs, lower `BROADCAST_PER_SEC` (e.g. `6`) or `BROADCAST_REST_EVERY` (e.g. `100`). Raising `BROADCAST_PER_SEC` above Telegram's ~30 msg/sec ceiling is not advisable.

> **Honest caveat:** waiting and pacing reduce *rate-based* restrictions (429s, temporary flood limits). They do **nothing** against bans driven by users tapping "Report Spam" — those depend on who receives the message and what it says, not how slowly it was sent.
### Auto-send reliability

The automatic replies (the `/start` welcome and the join-request welcome) go through a retry path:

- **Up to 3 attempts per automatic message.** A Telegram `429` waits out `retry_after`; other transient failures (network blips, Telegram/Mongo hiccups) back off briefly (0.5s, 1s). Permanent user errors (user blocked the bot, deactivated account) are not retried.
- **MongoDB failures don't silently drop replies.** If saving the user fails, the error is logged and the reply is still sent. If loading the start text fails during `/start`, the user receives a short "temporary issue, try again" notice instead of silence. Join-request welcome failures are logged with the user ID.
- Failed automatic sends are logged like `Could not send join-request welcome message after retries` / `Could not handle Telegram update` — check the logs after an incident to see how many were dropped.
- **Start messages are cached** (5 minutes TTL) instead of hitting Mongo on every send; the cache is invalidated instantly on `/setstart`. If Mongo is unreachable, the bot serves the last-known start text rather than failing.
- **Nothing is lost on final failure.** A welcome that still fails after all retries is stored in the `pending_messages` Mongo collection. On every bot startup, a bounded sweep re-sends them (max 100 per boot, max 5 attempts each, 250ms apart) instead of dropping them. `/stats` shows the pending count (`⏳ Pending welcome retries`).

Honest limits: retries cover transient errors, not crashes. Update acknowledgements advance before handling, so if the process dies mid-update the message is lost before it can be queued. Senders blocked by the bot are permanently unreachable and correctly get nothing.
