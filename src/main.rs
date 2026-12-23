use anyhow::{anyhow, Context, Result};
use axum::{routing::get, Router};
use futures::{StreamExt, TryStreamExt};
use mongodb::{
    bson::{doc, Document},
    options::{ClientOptions, FindOptions, UpdateOptions},
    Client, Collection, Database,
};
use reqwest::Client as HttpClient;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    env,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, OnceLock,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::Mutex,
    time::{sleep, Instant},
};
use tracing::{error, info, warn};

// Anti-ban broadcast tuning.
//
// Telegram's hard limit is ~30 msg/sec overall and 1 msg/sec per chat, but
// spam *bans* (not just 429s) are triggered well below that by:
//   * sustained identical-message blasts to a large list,
//   * messaging blocked users,
//   * users tapping "Report Spam" (volume scales with list size),
//   * initiating DMs to users who never pressed /start.
// The old defaults (100 msgs / 4s = 25/sec, concurrency 10, per-bot) sat at
// the ceiling: any /start traffic, progress edits, or a second bot in the
// same process (BOT_COUNT > 1 shares one IP) pushed it over, and each of
// the 10 concurrent senders retried 429s independently so the flood never
// actually stopped.
//
// Safer defaults below: ~10 msg/sec *globally* (shared across all bots in
// this process) with randomized per-message spacing, concurrency 5, jitter
// between batches, a rest pause every BROADCAST_REST_EVERY messages, a
// process-wide pause when Telegram says retry_after, and a cooldown
// between broadcasts. Override with env:
//   BROADCAST_PER_SEC=8 BROADCAST_COOLDOWN_SECS=600
//   BROADCAST_REST_EVERY=200 BROADCAST_REST_MS=2000
//
// Note: waiting paces the *rate* (flood detection / 429s). It does NOT
// stop "Report Spam" bans — those come from recipients reporting the
// message, regardless of how slowly it was delivered.
const FETCH_BATCH_SIZE: usize = 100;
const SEND_CONCURRENCY: usize = 5;
const PROGRESS_EVERY: usize = 1000;

fn broadcast_per_sec() -> u64 {
    env::var("BROADCAST_PER_SEC")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|&n| n >= 1 && n <= 30)
        .unwrap_or(10)
}

fn broadcast_cooldown_secs() -> u64 {
    env::var("BROADCAST_COOLDOWN_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(300)
}

fn broadcast_rest_every() -> usize {
    env::var("BROADCAST_REST_EVERY")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(200) // 0 = never rest
}

fn broadcast_rest_ms() -> u64 {
    env::var("BROADCAST_REST_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .filter(|&n| n <= 60_000)
        .unwrap_or(2000) // base length of a rest pause; randomized ±40%
}

// Cheap xorshift64* PRNG (no extra crate) — good enough to break the
// exact, machine-regular send cadence that flood classifiers look for.
fn next_random() -> u64 {
    static STATE: AtomicU64 = AtomicU64::new(0);
    let mut x = STATE.load(Ordering::Relaxed);
    if x == 0 {
        x = (now_millis() as u64) | 1;
    }
    x ^= x >> 12;
    x ^= x << 25;
    x ^= x >> 27;
    STATE.store(x, Ordering::Relaxed);
    x.wrapping_mul(0x2545F4914F6CDD1D)
}

// Randomized inter-message gap: 0.7x..1.3x the base interval, so the
// average stays ~BROADCAST_PER_SEC but no two gaps are identical.
fn jittered_interval() -> Duration {
    let base_ms = 1000 / broadcast_per_sec().max(1);
    let factor = 70 + next_random() % 61; // 70..=130
    Duration::from_millis(base_ms * factor / 100)
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

// Process-wide send gate: all bots in this process share one IP, so the
// rate limit must be global, not per-bot. Each broadcast send reserves a
// slot 1000/per_sec ms apart; callers sleep until their slot.
fn send_gate() -> &'static Mutex<Instant> {
    static GATE: OnceLock<Mutex<Instant>> = OnceLock::new();
    GATE.get_or_init(|| Mutex::new(Instant::now()))
}

// Process-wide flood pause: set when any send gets a 429/retry_after so
// *all* concurrent senders stop, not just the one that was throttled.
fn flood_pause_until() -> &'static Mutex<Instant> {
    static PAUSE: OnceLock<Mutex<Instant>> = OnceLock::new();
    PAUSE.get_or_init(|| Mutex::new(Instant::now()))
}

async fn wait_for_send_slot() {
    // Respect a global flood pause first.
    loop {
        let wait = {
            let until = *flood_pause_until().lock().await;
            let now = Instant::now();
            if until > now { until - now } else { Duration::ZERO }
        };
        if wait.is_zero() { break; }
        sleep(wait).await;
    }
    let interval = jittered_interval();
    let wait = {
        let mut next = send_gate().lock().await;
        let now = Instant::now();
        if *next <= now {
            *next = now + interval;
            Duration::ZERO
        } else {
            let w = *next - now;
            *next += interval;
            w
        }
    };
    if !wait.is_zero() {
        sleep(wait).await;
    }
}

async fn pause_all_sends_for(secs: u64) {
    let mut until = flood_pause_until().lock().await;
    let candidate = Instant::now() + Duration::from_secs(secs.saturating_add(1));
    if candidate > *until {
        *until = candidate;
    }
}

// Tiny deterministic jitter (no extra crate): spreads batch boundaries so
// the send pattern doesn't look like a metronome to spam classifiers.
fn jitter_for(processed: usize) -> Duration {
    let ms = 150 + ((processed as u64).wrapping_mul(2654435761) % 650);
    Duration::from_millis(ms)
}

#[derive(Clone)]
struct BotConfig {
    name: String,
    token: String,
    owner_ids: Vec<i64>,
    startup_chat_id: i64,
    database_name: String,
    broadcast_in_progress: Arc<AtomicBool>,
}

#[derive(Clone)]
struct Telegram {
    token: String,
    http: HttpClient,
}

#[derive(Debug, Deserialize)]
struct ApiResponse {
    ok: bool,
    #[serde(default)]
    result: Value,
    #[serde(default)]
    description: String,
    #[serde(default)]
    parameters: Option<ApiParameters>,
}

#[derive(Debug, Deserialize)]
struct ApiParameters {
    retry_after: Option<u64>,
}

impl Telegram {
    fn new(token: String) -> Self {
        Self {
            token,
            http: HttpClient::builder()
                .timeout(Duration::from_secs(45))
                .build()
                .expect("valid reqwest client"),
        }
    }

    async fn call(&self, method: &str, params: Value) -> Result<Value> {
        let url = format!("https://api.telegram.org/bot{}/{method}", self.token);
        let response: ApiResponse = self
            .http
            .post(url)
            .json(&params)
            .send()
            .await
            .with_context(|| format!("Telegram {method} request failed"))?
            .json()
            .await
            .with_context(|| format!("Could not parse Telegram {method} response"))?;

        if !response.ok {
            let retry = response
                .parameters
                .and_then(|parameters| parameters.retry_after)
                .unwrap_or(0);
            return Err(anyhow!("Telegram {method}: {} (retry_after={retry})", response.description));
        }
        Ok(response.result)
    }

    async fn send_text(&self, chat_id: i64, text: &str) -> Result<()> {
        self.call(
            "sendMessage",
            json!({ "chat_id": chat_id, "text": text, "disable_web_page_preview": true }),
        )
        .await?;
        Ok(())
    }

    async fn send_copy(&self, chat_id: i64, from_chat_id: i64, message_id: i64) -> Result<()> {
        self.call(
            "copyMessage",
            json!({ "chat_id": chat_id, "from_chat_id": from_chat_id, "message_id": message_id }),
        )
        .await?;
        Ok(())
    }
}

fn parse_ids(value: &str) -> Result<Vec<i64>> {
    let ids: Vec<i64> = value
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .map(|part| part.parse::<i64>().with_context(|| format!("Invalid owner ID: {part}")))
        .collect::<Result<_>>()?;
    if ids.is_empty() {
        return Err(anyhow!("At least one owner ID is required"));
    }
    Ok(ids)
}

fn required_env(name: &str) -> Result<String> {
    env::var(name).with_context(|| format!("Missing required environment variable {name}"))
}

fn load_bot_configs() -> Result<Vec<BotConfig>> {
    let count = env::var("BOT_COUNT")
        .ok()
        .map(|v| v.parse::<usize>().context("BOT_COUNT must be a positive integer"))
        .transpose()?
        .unwrap_or(0);

    if count > 0 {
        let mut configs = Vec::with_capacity(count);
        for index in 1..=count {
            let prefix = format!("BOT_{index}");
            let token = required_env(&format!("{prefix}_TOKEN"))?;
            let owner_ids = parse_ids(&required_env(&format!("{prefix}_OWNER_IDS"))?)?;
            let startup_chat_id = env::var(format!("{prefix}_STARTUP_CHAT_ID"))
                .ok()
                .map(|v| v.parse::<i64>().context("STARTUP_CHAT_ID must be a Telegram chat ID"))
                .transpose()?
                .unwrap_or(owner_ids[0]);
            let database_name = env::var(format!("{prefix}_DATABASE"))
                .unwrap_or_else(|_| format!("autosend_bot_{index}"));
            validate_database_name(&database_name)?;
            configs.push(BotConfig {
                name: format!("bot-{index}"),
                token,
                owner_ids,
                startup_chat_id,
                database_name,
                broadcast_in_progress: Arc::new(AtomicBool::new(false)),
            });
        }
        return Ok(configs);
    }

    // Backward-compatible single-bot setup, using the existing TOKEN and OWNER variables.
    let token = required_env("TOKEN")?;
    let owner_ids = parse_ids(&required_env("OWNER")?)?;
    let startup_chat_id = env::var("STARTUP_CHAT_ID")
        .ok()
        .map(|v| v.parse::<i64>().context("STARTUP_CHAT_ID must be a Telegram chat ID"))
        .transpose()?
        .unwrap_or(owner_ids[0]);
    let database_name = env::var("DATABASE_NAME").unwrap_or_else(|_| "autosend_bot_1".to_owned());
    validate_database_name(&database_name)?;
    Ok(vec![BotConfig {
        name: "bot-1".to_owned(),
        token,
        owner_ids,
        startup_chat_id,
        database_name,
        broadcast_in_progress: Arc::new(AtomicBool::new(false)),
    }])
}

fn validate_database_name(name: &str) -> Result<()> {
    if name.is_empty()
        || name
            .chars()
            .any(|ch| matches!(ch, '/' | '\\' | ' ' | '"' | '$' | '.' | '\0'))
    {
        return Err(anyhow!("Invalid MongoDB database name: {name}"));
    }
    Ok(())
}

async fn create_database(mongo_uri: &str, database_name: &str) -> Result<Database> {
    let options = ClientOptions::parse(mongo_uri)
        .await
        .context("Invalid MONGO_URL")?;
    let client = Client::with_options(options).context("Could not create MongoDB client")?;
    Ok(client.database(database_name))
}

fn users(db: &Database) -> Collection<Document> {
    db.collection("users")
}

fn start_data(db: &Database) -> Collection<Document> {
    db.collection("start_data")
}

fn pending_messages(db: &Database) -> Collection<Document> {
    db.collection("pending_messages")
}

// Start-message cache. The text is identical for every recipient, so hitting
// Mongo on every /start and join-request welcome is wasteful and fragile.
// The entry is cached for START_MSG_TTL, invalidated immediately on /setstart,
// and a *stale* copy is served when Mongo is unreachable (better to resend
// an old welcome than none at all).
const START_MSG_TTL: Duration = Duration::from_secs(300);

struct StartMessageCache {
    text: Option<String>,
    loaded_at: Option<Instant>,
}

fn start_message_cache() -> &'static Mutex<StartMessageCache> {
    static CACHE: OnceLock<Mutex<StartMessageCache>> = OnceLock::new();
    CACHE.get_or_init(|| Mutex::new(StartMessageCache { text: None, loaded_at: None }))
}

async fn invalidate_start_message_cache() {
    let mut cache = start_message_cache().lock().await;
    cache.loaded_at = None;
}

async fn remember_user(db: &Database, user_id: i64, name: &str) -> Result<()> {
    users(db)
        .update_one(
            doc! { "_id": user_id },
            doc! { "$set": { "name": name } },
            UpdateOptions::builder().upsert(true).build(),
        )
        .await?;
    Ok(())
}

async fn start_message(db: &Database) -> Result<Option<String>> {
    {
        let cache = start_message_cache().lock().await;
        if let (Some(text), Some(ts)) = (&cache.text, cache.loaded_at) {
            if ts.elapsed() < START_MSG_TTL {
                return Ok(Some(text.clone()));
            }
        }
    }
    match start_data(db).find_one(doc! { "_id": "start_msg" }, None).await {
        Ok(data) => {
            let text = data.and_then(|doc| doc.get_str("text").ok().map(str::to_owned));
            let mut cache = start_message_cache().lock().await;
            cache.text = text.clone();
            cache.loaded_at = Some(Instant::now());
            Ok(text)
        }
        Err(error) => {
            // Mongo down: serve the last-known text rather than nothing.
            let stale = start_message_cache().lock().await.text.clone();
            match stale {
                Some(text) => Ok(Some(text)),
                None => Err(error.into()),
            }
        }
    }
}

fn user_name(user: &Value) -> String {
    user.get("first_name")
        .and_then(Value::as_str)
        .filter(|name| !name.is_empty())
        .or_else(|| user.get("username").and_then(Value::as_str))
        .unwrap_or("Unknown")
        .to_owned()
}

fn user_id(user: &Value) -> Option<i64> {
    user.get("id").and_then(Value::as_i64)
}

fn command_text(message: &Value) -> Option<(String, String)> {
    let text = message.get("text")?.as_str()?;
    let mut parts = text.splitn(2, char::is_whitespace);
    let command = parts.next()?.split('@').next()?.to_ascii_lowercase();
    Some((command, parts.next().unwrap_or("").trim().to_owned()))
}

async fn handle_message(
    telegram: &Telegram,
    db: &Database,
    config: &BotConfig,
    message: &Value,
) -> Result<()> {
    let chat_id = match message.pointer("/chat/id").and_then(Value::as_i64) {
        Some(id) => id,
        None => return Ok(()),
    };
    if let Some(user) = message.get("from") {
        if let Some(id) = user_id(user) {
            if let Err(error) = remember_user(db, id, &user_name(user)).await {
                // Best-effort: losing the DB write must not cost the user
                // their auto-reply.
                warn!(error = %error, "Could not save user; replying anyway");
            }
        }
    }

    let Some((command, _arguments)) = command_text(message) else {
        return Ok(());
    };
    let sender_id = message.pointer("/from/id").and_then(Value::as_i64);
    let is_owner = sender_id.map(|id| config.owner_ids.contains(&id)).unwrap_or(false);

    match command.as_str() {
        "/start" => match start_message(db).await {
            Ok(Some(text)) => {
                if let Err(error) = send_text_with_retry(&telegram, chat_id, &text).await {
                    queue_pending_message(&db, chat_id, "start", &error.to_string()).await;
                    return Err(error);
                }
            }
            Ok(None) => {
                send_text_with_retry(&telegram, chat_id, "❗️Start message not set yet.").await?;
            }
            Err(error) => {
                // Mongo hiccup: don't leave the user on read.
                error!(error = %error, "Could not load start message");
                let _ = send_text_with_retry(
                    &telegram,
                    chat_id,
                    "⚠️ Temporary issue on our side — please try again in a moment.",
                )
                .await;
            }
        },
        "/setstart" if is_owner => {
            let Some(reply) = message.get("reply_to_message") else {
                telegram.send_text(chat_id, "Reply to a plain-text message with /setstart.").await?;
                return Ok(());
            };
            let Some(text) = reply.get("text").and_then(Value::as_str) else {
                telegram.send_text(chat_id, "❗️Only plain text messages with links are supported.").await?;
                return Ok(());
            };
            start_data(db)
                .update_one(
                    doc! { "_id": "start_msg" },
                    doc! { "$set": { "type": "text", "text": text } },
                    UpdateOptions::builder().upsert(true).build(),
                )
                .await?;
            invalidate_start_message_cache().await;
            telegram.send_text(chat_id, "✅ Start message has been saved.").await?;
        }
        "/stats" if is_owner => {
            let total = users(db).count_documents(None, None).await?;
            let pending = pending_messages(db).count_documents(None, None).await.unwrap_or(0);
            telegram
                .send_text(chat_id, &format!("👥 Total saved users: {total}\n⏳ Pending welcome retries: {pending}"))
                .await?;
        }
        "/broadcast" if is_owner => {
            let Some(reply) = message.get("reply_to_message") else {
                telegram.send_text(chat_id, "Reply to a message with /broadcast to send it to saved users.").await?;
                return Ok(());
            };
            let Some(from_chat_id) = reply.pointer("/chat/id").and_then(Value::as_i64) else {
                telegram.send_text(chat_id, "Could not identify the replied-to message.").await?;
                return Ok(());
            };
            let Some(message_id) = reply.get("message_id").and_then(Value::as_i64) else {
                return Ok(());
            };
            if config
                .broadcast_in_progress
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
            {
                telegram
                    .send_text(chat_id, "⏳ A broadcast is already running for this bot.")
                    .await?;
                return Ok(());
            }
            let tg = telegram.clone();
            let database = db.clone();
            let flag = Arc::clone(&config.broadcast_in_progress);
            let bot_name = config.name.clone();
            tokio::spawn(async move {
                if let Err(err) = broadcast(&tg, &database, chat_id, from_chat_id, message_id).await {
                    error!(bot = %bot_name, error = %err, "Broadcast failed");
                    let _ = tg
                        .send_text(chat_id, &format!("❌ Broadcast failed: {err}"))
                        .await;
                }
                flag.store(false, Ordering::SeqCst);
            });
        }
        _ => {}
    }
    Ok(())
}

// Pending-message queue. Every automatic welcome that still fails after all
// in-process retries is stored in Mongo and re-sent by the startup sweep
// instead of being lost. Bounded: at most PENDING_SWEEP_LIMIT per boot,
// at most PENDING_MAX_ATTEMPTS sends per message.
async fn queue_pending_message(db: &Database, chat_id: i64, kind: &str, error: &str) {
    let _ = pending_messages(db)
        .insert_one(
            doc! { "chat_id": chat_id, "kind": kind, "error": error, "attempts": 0, "created_at": now_millis() },
            None,
        )
        .await;
}

const PENDING_SWEEP_LIMIT: i64 = 100;
const PENDING_MAX_ATTEMPTS: i64 = 5;

async fn retry_pending_messages(telegram: Telegram, db: Database) {
    let Ok(Some(text)) = start_message(&db).await else {
        return; // nothing configured to resend
    };
    let mut cursor = match pending_messages(&db)
        .find(doc! {}, FindOptions::builder().limit(PENDING_SWEEP_LIMIT).build())
        .await
    {
        Ok(cursor) => cursor,
        Err(error) => {
            warn!(error = %error, "Could not read pending messages");
            return;
        }
    };
    while let Ok(Some(doc)) = cursor.try_next().await {
        let Ok(oid) = doc.get_object_id("_id") else { continue };
        let Ok(chat_id) = doc.get_i64("chat_id") else { continue };
        let attempts = doc.get_i64("attempts").unwrap_or(0);
        match send_text_with_retry(&telegram, chat_id, &text).await {
            Ok(()) => {
                let _ = pending_messages(&db).delete_one(doc! { "_id": oid }, None).await;
                info!(chat_id, "Delivered queued welcome message");
            }
            Err(error) => {
                if attempts >= PENDING_MAX_ATTEMPTS {
                    // Give up — drop it so the queue doesn't grow forever.
                    warn!(chat_id, error = %error, "Dropping queued welcome message after too many attempts");
                    let _ = pending_messages(&db).delete_one(doc! { "_id": oid }, None).await;
                } else {
                    let _ = pending_messages(&db)
                        .update_one(doc! { "_id": oid }, doc! { "$inc": { "attempts": 1 } }, None)
                        .await;
                }
            }
        }
        // Sequential, gentle pace — this sweep must never stampede the API.
        sleep(Duration::from_millis(250)).await;
    }
}

fn is_permanent_user_error(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    lower.contains("bot was blocked")
        || lower.contains("user is deactivated")
        || lower.contains("chat not found")
        || lower.contains("bot was kicked")
        || lower.contains("bot is not a member")
}

enum SendOutcome {
    Sent,
    PermanentError(i64),
    Failed,
}

// Auto-send reliability: the welcome/start replies are the bot's core job,
// so a single transient failure (network blip, Mongo/Telegram 5xx) must not
// silently drop the message. Up to 3 attempts; permanent user errors stop
// immediately; Telegram 429s are waited out via retry_after; other errors
// use short linear backoff.
const AUTO_SEND_ATTEMPTS: u64 = 3;

async fn send_text_with_retry(telegram: &Telegram, chat_id: i64, text: &str) -> Result<()> {
    let mut attempt: u64 = 0;
    loop {
        attempt += 1;
        match telegram.send_text(chat_id, text).await {
            Ok(()) => return Ok(()),
            Err(error) => {
                let message = error.to_string();
                if is_permanent_user_error(&message) || attempt >= AUTO_SEND_ATTEMPTS {
                    return Err(error);
                }
                match parse_retry_after(&message) {
                    Some(seconds) => sleep(Duration::from_secs(seconds.saturating_add(1))).await,
                    None => sleep(Duration::from_millis(500 * attempt)).await,
                }
            }
        }
    }
}

fn parse_retry_after(text: &str) -> Option<u64> {
    // Telegram errors always include "retry_after=N" where N is 0 when no
    // flood limit applies — treat 0 as "no flood wait".
    text.split("retry_after=")
        .nth(1)
        .and_then(|value| value.split(')').next())
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|&seconds| seconds > 0)
}

async fn send_with_retry(
    telegram: &Telegram,
    target: i64,
    from_chat_id: i64,
    message_id: i64,
) -> SendOutcome {
    wait_for_send_slot().await;
    match telegram.send_copy(target, from_chat_id, message_id).await {
        Ok(()) => SendOutcome::Sent,
        Err(error) => {
            let text = error.to_string();
            if let Some(seconds) = parse_retry_after(&text) {
                // Pause *every* sender, not just this one — otherwise the
                // other 4 concurrent tasks keep hammering and Telegram
                // escalates a temporary 429 into a restriction.
                pause_all_sends_for(seconds).await;
                sleep(Duration::from_secs(seconds.saturating_add(1))).await;
                wait_for_send_slot().await;
                match telegram.send_copy(target, from_chat_id, message_id).await {
                    Ok(()) => SendOutcome::Sent,
                    Err(retry_error) => {
                        let retry_text = retry_error.to_string();
                        if let Some(s2) = parse_retry_after(&retry_text) {
                            pause_all_sends_for(s2).await;
                        }
                        if is_permanent_user_error(&retry_text) {
                            SendOutcome::PermanentError(target)
                        } else {
                            warn!(user_id = target, error = %retry_text, "Broadcast delivery failed");
                            SendOutcome::Failed
                        }
                    }
                }
            } else if is_permanent_user_error(&text) {
                SendOutcome::PermanentError(target)
            } else {
                warn!(user_id = target, error = %text, "Broadcast delivery failed");
                SendOutcome::Failed
            }
        }
    }
}

async fn broadcast(
    telegram: &Telegram,
    db: &Database,
    owner_chat_id: i64,
    from_chat_id: i64,
    message_id: i64,
) -> Result<()> {
    let total = users(db).estimated_document_count(None).await? as usize;

    // Resume from checkpoint if this exact broadcast was interrupted by a restart.
    let checkpoint = start_data(db)
        .find_one(doc! { "_id": "broadcast_checkpoint" }, None)
        .await?;
    let (mut last_id, mut sent, mut failed, mut deleted, mut processed, resumed) =
        if let Some(cp) = checkpoint {
            let cp_chat = cp.get_i64("from_chat_id").unwrap_or_default();
            let cp_msg = cp.get_i64("message_id").unwrap_or_default();
            if cp_chat == from_chat_id && cp_msg == message_id {
                (
                    cp.get_i64("last_id").unwrap_or(i64::MIN),
                    cp.get_i64("sent").unwrap_or(0) as usize,
                    cp.get_i64("failed").unwrap_or(0) as usize,
                    cp.get_i64("deleted").unwrap_or(0) as usize,
                    cp.get_i64("processed").unwrap_or(0) as usize,
                    true,
                )
            } else {
                (i64::MIN, 0usize, 0usize, 0usize, 0usize, false)
            }
        } else {
            (i64::MIN, 0usize, 0usize, 0usize, 0usize, false)
        };

    // Cooldown applies only to NEW broadcasts; resuming an interrupted
    // broadcast must not be blocked. Blasting the same list twice in quick
    // succession is the fastest way to collect "Report Spam" taps.
    let cooldown = broadcast_cooldown_secs();
    if cooldown > 0 && !resumed {
        if let Some(doc) = start_data(db)
            .find_one(doc! { "_id": "last_broadcast_at" }, None)
            .await?
        {
            let last = doc.get_i64("ts").unwrap_or(0);
            let elapsed = (now_millis() - last) / 1000;
            if elapsed >= 0 && (elapsed as u64) < cooldown {
                let _ = telegram
                    .send_text(
                        owner_chat_id,
                        &format!(
                            "⏳ Broadcast cooldown: last broadcast was {}s ago. Wait {}s before blasting again (set BROADCAST_COOLDOWN_SECS=0 to disable).",
                            elapsed,
                            cooldown - elapsed as u64
                        ),
                    )
                    .await;
                return Ok(());
            }
        }
        let _ = start_data(db)
            .update_one(
                doc! { "_id": "last_broadcast_at" },
                doc! { "$set": { "ts": now_millis() } },
                UpdateOptions::builder().upsert(true).build(),
            )
            .await;
    }

    let start_text = if resumed {
        format!("📢 Resuming broadcast from {processed}/{total}...\n✅ Sent: {sent}\n❌ Failed: {failed}\n🗑️ Deleted: {deleted}")
    } else {
        format!("📢 Broadcast started...\n✅ Sent: 0\n❌ Failed: 0\n🗑️ Deleted: 0\n⏳ Total: {total}")
    };
    let progress = telegram
        .call(
            "sendMessage",
            json!({ "chat_id": owner_chat_id, "text": start_text }),
        )
        .await?;
    let progress_id = progress.get("message_id").and_then(Value::as_i64);
    let mut last_progress_at = processed;
    let mut since_rest: usize = 0;

    let find_options = FindOptions::builder()
        .sort(doc! { "_id": 1 })
        .projection(doc! { "_id": 1 })
        .limit(FETCH_BATCH_SIZE as i64)
        .build();

    loop {
        let filter = if last_id == i64::MIN {
            doc! {}
        } else {
            doc! { "_id": { "$gt": last_id } }
        };

        let mut cursor = users(db).find(filter, find_options.clone()).await?;
        let mut batch_ids = Vec::with_capacity(FETCH_BATCH_SIZE);
        while let Some(user) = cursor.try_next().await? {
            if let Ok(id) = user.get_i64("_id") {
                batch_ids.push(id);
                last_id = id;
            }
        }

        if batch_ids.is_empty() {
            break;
        }
        let batch_len = batch_ids.len();

        let outcomes: Vec<SendOutcome> = futures::stream::iter(batch_ids)
            .map(|target| send_with_retry(telegram, target, from_chat_id, message_id))
            .buffer_unordered(SEND_CONCURRENCY)
            .collect()
            .await;

        let mut to_delete = Vec::new();
        for outcome in outcomes {
            match outcome {
                SendOutcome::Sent => sent += 1,
                SendOutcome::PermanentError(id) => to_delete.push(id),
                SendOutcome::Failed => failed += 1,
            }
        }

        if !to_delete.is_empty() {
            let delete_count = to_delete.len();
            match users(db)
                .delete_many(doc! { "_id": { "$in": to_delete } }, None)
                .await
            {
                Ok(res) => {
                    deleted += res.deleted_count as usize;
                    info!(count = res.deleted_count, "Bulk-removed blocked/deleted users from DB");
                }
                Err(delete_error) => {
                    failed += delete_count;
                    warn!(error = %delete_error, "Could not bulk-delete blocked/deleted users from DB");
                }
            }
        }

        processed += batch_len;

        // Rest pause: after every BROADCAST_REST_EVERY messages, take a
        // randomized breather (±40% of BROADCAST_REST_MS). Long unbroken
        // streams of identical-op messages are what flood detection flags;
        // a short rest resets that "sustained flood" scoring.
        let rest_every = broadcast_rest_every();
        since_rest += batch_len;
        if rest_every > 0 && since_rest >= rest_every {
            since_rest = 0;
            let rest_ms = broadcast_rest_ms() * (60 + next_random() % 81) / 100;
            sleep(Duration::from_millis(rest_ms)).await;
        }

        if processed - last_progress_at >= PROGRESS_EVERY {
            last_progress_at = processed;
            let _ = start_data(db)
                .update_one(
                    doc! { "_id": "broadcast_checkpoint" },
                    doc! {
                        "$set": {
                            "from_chat_id": from_chat_id,
                            "message_id": message_id,
                            "last_id": last_id,
                            "sent": sent as i64,
                            "failed": failed as i64,
                            "deleted": deleted as i64,
                            "processed": processed as i64,
                        }
                    },
                    UpdateOptions::builder().upsert(true).build(),
                )
                .await;

            if let Some(message_id) = progress_id {
                let _ = telegram
                    .call(
                        "editMessageText",
                        json!({ "chat_id": owner_chat_id, "message_id": message_id, "text": format!("📢 Broadcasting...\n✅ Sent: {sent}\n❌ Failed: {failed}\n🗑️ Deleted: {deleted}\n📦 Progress: {processed}/{total}") }),
                    )
                    .await;
            }
        }

        // Jittered pause between batches — the global send gate already
        // caps the rate at BROADCAST_PER_SEC, this just breaks the
        // perfectly-regular pattern.
        sleep(jitter_for(processed)).await;
    }

    let _ = start_data(db)
        .delete_one(doc! { "_id": "broadcast_checkpoint" }, None)
        .await;

    if let Some(message_id) = progress_id {
        let _ = telegram
            .call(
                "editMessageText",
                json!({ "chat_id": owner_chat_id, "message_id": message_id, "text": format!("✅ Broadcast complete!\n\n📬 Sent: {sent}\n❌ Failed: {failed}\n🗑️ Deleted (blocked/deleted): {deleted}\n👥 Total: {total}") }),
            )
            .await;
    }
    Ok(())
}

async fn handle_join_request(telegram: &Telegram, db: &Database, request: &Value) -> Result<()> {
    let Some(user) = request.get("from") else {
        return Ok(());
    };
    let Some(id) = user_id(user) else {
        return Ok(());
    };
    if let Err(error) = remember_user(db, id, &user_name(user)).await {
        warn!(user_id = id, error = %error, "Could not save join-request user");
    }
    match start_message(db).await {
        Ok(Some(text)) => {
            if let Err(error) = send_text_with_retry(&telegram, id, &text).await {
                queue_pending_message(&db, id, "join_request_welcome", &error.to_string()).await;
                warn!(user_id = id, error = %error, "Could not send join-request welcome message after retries; queued for startup sweep");
            }
        }
        Ok(None) => {} // no start text configured — nothing to send
        Err(error) => {
            error!(user_id = id, error = %error, "Could not load start message for join-request welcome");
        }
    }
    Ok(())
}

async fn run_bot(config: BotConfig, mongo_uri: String) -> Result<()> {
    let telegram = Telegram::new(config.token.clone());
    let db = create_database(&mongo_uri, &config.database_name).await?;
    let identity = telegram
        .call("getMe", json!({}))
        .await
        .with_context(|| {
            format!(
                "getMe failed for {} — the token in the environment is invalid or was revoked (check @BotFather); this bot stays disabled until the token is fixed",
                config.name
            )
        })?;
    let bot_name = identity.get("first_name").and_then(Value::as_str).unwrap_or("Bot");
    let bot_username = identity.get("username").and_then(Value::as_str).unwrap_or("unknown");
    info!(bot = %config.name, username = %bot_username, database = %config.database_name, "Bot connected");

    // Deliver any welcome messages that failed while the bot was down.
    tokio::spawn(retry_pending_messages(telegram.clone(), db.clone()));

    // Preserve the existing startup/restart notification destination: OWNER for the legacy
    // single-bot config, or the first configured owner for each multi-bot config.
    if let Err(error) = telegram
        .send_text(
            config.startup_chat_id,
            &format!("{bot_name} ✅✅ BOT started successfully ✅✅"),
        )
        .await
    {
        warn!(bot = %config.name, error = %error, "Startup notification could not be delivered");
    }

    let mut offset: i64 = 0;
    loop {
        let updates = match telegram
            .call(
                "getUpdates",
                json!({
                    "offset": offset,
                    "timeout": 30,
                    "allowed_updates": ["message", "chat_join_request"]
                }),
            )
            .await
        {
            Ok(Value::Array(updates)) => updates,
            Ok(_) => Vec::new(),
            Err(error) => {
                let message = error.to_string();
                if message.contains("Conflict") {
                    // Another instance is polling this token. Retrying every
                    // 3s forever only spams logs and hammers the API — back
                    // off hard and say what to do.
                    error!(
                        bot = %config.name,
                        error = %message,
                        "getUpdates Conflict: another instance is running with this token. Stop the duplicate deployment (check replica count / older service / local runs) — this bot receives nothing while they compete. Retrying in 30s"
                    );
                    sleep(Duration::from_secs(30)).await;
                } else {
                    error!(bot = %config.name, error = %message, "Polling failed; retrying shortly");
                    sleep(Duration::from_secs(3)).await;
                }
                continue;
            }
        };

        for update in updates {
            if let Some(update_id) = update.get("update_id").and_then(Value::as_i64) {
                offset = update_id + 1;
            }
            let result = if let Some(message) = update.get("message") {
                handle_message(&telegram, &db, &config, message).await
            } else if let Some(request) = update.get("chat_join_request") {
                handle_join_request(&telegram, &db, request).await
            } else {
                Ok(())
            };
            if let Err(error) = result {
                warn!(bot = %config.name, error = %error, "Could not handle Telegram update");
            }
        }
    }
}

async fn health() -> &'static str {
    "Bot is running!"
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(env::var("RUST_LOG").unwrap_or_else(|_| "info".to_owned()))
        .init();

    let mongo_uri = required_env("MONGO_URL")?;
    let configs = load_bot_configs()?;
    let port = env::var("PORT")
        .unwrap_or_else(|_| "8000".to_owned())
        .parse::<u16>()
        .context("PORT must be a valid port number")?;

    let _health_server = tokio::spawn(async move {
        let app = Router::new().route("/", get(health)).route("/health", get(health));
        let listener = tokio::net::TcpListener::bind(("0.0.0.0", port)).await?;
        info!(port, "Health check server listening");
        axum::serve(listener, app).await.context("Health server failed")
    });

    info!(bot_count = configs.len(), "Starting configured bots");
    for config in configs {
        let mongo_uri = mongo_uri.clone();
        let bot_name = config.name.clone();
        tokio::spawn(async move {
            if let Err(error) = run_bot(config, mongo_uri).await {
                error!(bot = %bot_name, error = %error, "Bot stopped unexpectedly");
            }
        });
    }

    futures::future::pending::<()>().await;
    Ok(())
}
