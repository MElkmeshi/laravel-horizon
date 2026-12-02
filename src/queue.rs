//! `RedisQueue`: the `redis` queue driver with Horizon's events, which records every job as it's
//! pushed, reserved and released.
//!
//! PHP Horizon replaces Laravel's Redis connector with its own `RedisQueue`, which extends
//! Laravel's. Laravel Rust's Redis driver isn't public, so this driver stores jobs exactly as it
//! does (the same keys and the same scripts, from Laravel Rust's `queue/redis.rs`, MIT), so
//! `queue:work`, `queue:clear` and queue sizes work unchanged, and adds Horizon's recording.

use std::sync::{LazyLock, Mutex, PoisonError};
use std::time::Duration;

use laravel::config::queue::{ConnectionConfig, RedisQueue};
use laravel::queue::{ConnectionDefinition, Driver, LEASE, QueueSizes, Reservation, ReservedJob};
use laravel::redis::client::Script;
use laravel::redis::client::aio::MultiplexedConnection;
use laravel::redis::{Commands as _, Connection, RedisManager};
use serde_json::Value;

use crate::config::HorizonConfig;
use crate::payload::JobPayload;
use crate::repositories::jobs::JobRepository;
use crate::repositories::tags::TagRepository;

const BULK_JOBS: usize = 1000;

const BLOCK_SLACK: Duration = Duration::from_secs(5);

const KEYS: &str = r"
local available, delayed, reserved = KEYS[1], KEYS[2], KEYS[3]
local payloads, attempts, notify = KEYS[4], KEYS[5], KEYS[6]
";

static PUSH: LazyLock<Script> = LazyLock::new(|| {
    script(
        r"
        local id = ARGV[1]
        redis.call('hset', payloads, id, ARGV[2])
        if ARGV[3] then
            redis.call('zadd', delayed, ARGV[3], id)
        else
            redis.call('rpush', available, id)
            redis.call('rpush', notify, 1)
        end
        ",
    )
});

static BULK: LazyLock<Script> = LazyLock::new(|| {
    script(
        r"
        for i = 1, #ARGV, 2 do
            redis.call('hset', payloads, ARGV[i], ARGV[i + 1])
            redis.call('rpush', available, ARGV[i])
            redis.call('rpush', notify, 1)
        end
        ",
    )
});

static SIZES: LazyLock<Script> = LazyLock::new(|| {
    script(
        r"
        local due = redis.call('zcount', delayed, '-inf', ARGV[1])
        local lapsed = redis.call('zcount', reserved, '-inf', ARGV[1])
        local first = redis.call('lindex', available, 0)
        return {
            redis.call('llen', available) + due + lapsed,
            redis.call('zcard', delayed) - due,
            redis.call('zcard', reserved) - lapsed,
            first and redis.call('hget', payloads, first) or false,
        }
        ",
    )
});

static RESERVE: LazyLock<Script> = LazyLock::new(|| {
    script(
        r"
        local due = redis.call('zrangebyscore', delayed, '-inf', ARGV[1], 'limit', 0, 100)
        if #due > 0 then
            redis.call('zremrangebyrank', delayed, 0, #due - 1)
            for _, id in ipairs(due) do
                redis.call('rpush', available, id)
                redis.call('rpush', notify, 1)
            end
        end

        local id = redis.call('zrangebyscore', reserved, '-inf', ARGV[1], 'limit', 0, 1)[1]
        if id then
            if ARGV[3] == '0' and redis.call('llen', available) > redis.call('llen', notify) then
                redis.call('rpush', notify, 1)
            end
        else
            id = redis.call('lpop', available)
            if not id then
                redis.call('del', notify)
                return false
            end
            if ARGV[3] ~= '0' then
                redis.call('lpop', notify)
            end
        end

        redis.call('zadd', reserved, ARGV[2], id)
        return {id, redis.call('hincrby', attempts, id, 1), redis.call('hget', payloads, id)}
        ",
    )
});

const OWNED: &str = r"
if redis.call('hget', attempts, ARGV[1]) ~= ARGV[2] or not redis.call('zscore', reserved, ARGV[1]) then
    return 0
end
";

static RENEW: LazyLock<Script> = LazyLock::new(|| {
    owned_script(
        r"
        redis.call('zadd', reserved, ARGV[3], ARGV[1])
        return 1
        ",
    )
});

static DELETE: LazyLock<Script> = LazyLock::new(|| {
    owned_script(
        r"
        redis.call('zrem', reserved, ARGV[1])
        redis.call('hdel', payloads, ARGV[1])
        redis.call('hdel', attempts, ARGV[1])
        return 1
        ",
    )
});

static RELEASE: LazyLock<Script> = LazyLock::new(|| {
    owned_script(
        r"
        redis.call('zrem', reserved, ARGV[1])
        if ARGV[3] then
            redis.call('zadd', delayed, ARGV[3], ARGV[1])
        else
            redis.call('rpush', available, ARGV[1])
            redis.call('rpush', notify, 1)
        end
        return 1
        ",
    )
});

static CLEAR: LazyLock<Script> = LazyLock::new(|| {
    script(
        r"
        local count = redis.call('llen', available) + redis.call('zcard', delayed) + redis.call('zcard', reserved)
        redis.call('del', available, delayed, reserved, payloads, attempts, notify)
        return count
        ",
    )
});

fn script(body: &str) -> Script {
    Script::new(&format!("{KEYS}{body}"))
}

fn owned_script(body: &str) -> Script {
    Script::new(&format!("{KEYS}{OWNED}{body}"))
}

/// Horizon's `redis` queue driver: Laravel Rust's Redis queue, recording each job in Horizon.
///
/// [`HorizonServiceProvider`](crate::HorizonServiceProvider) registers it as the `redis` driver,
/// so every connection configured with `RedisQueue` uses it.
pub struct HorizonRedisQueue {
    queue_connection: Connection,
    horizon_connection: Connection,
    name: String,
    connection: String,
    block_for: Option<Duration>,
    blocking: Mutex<Option<MultiplexedConnection>>,
    horizon: HorizonConfig,
    prefix: String,
}

impl HorizonRedisQueue {
    /// The driver for the connection `definition`, as the provider's factory builds it.
    ///
    /// # Errors
    ///
    /// Fails when the connection isn't a Redis connection, or a Redis connection it names isn't
    /// configured.
    pub fn new(
        redis: &RedisManager,
        definition: &ConnectionDefinition,
        horizon: HorizonConfig,
        prefix: String,
    ) -> laravel::Result<Self> {
        let config = match definition.config() {
            ConnectionConfig::Redis(config) => config.clone(),
            ConnectionConfig::Custom(_) => definition.settings::<RedisQueue>()?.clone(),
            other => {
                return Err(laravel::Error::msg(format!(
                    "queue connection `{}` uses the `{}` driver, not `redis`",
                    definition.name(),
                    other.driver()
                )));
            }
        };
        Self::from_config(
            definition.name(),
            &config,
            redis.connection(&config.connection)?,
            redis.connection(&horizon.use_connection)?,
            horizon,
            prefix,
        )
    }

    pub(crate) fn from_config(
        name: &str,
        config: &RedisQueue,
        queue_connection: Connection,
        horizon_connection: Connection,
        horizon: HorizonConfig,
        prefix: String,
    ) -> laravel::Result<Self> {
        Ok(Self {
            queue_connection,
            horizon_connection,
            name: name.to_owned(),
            connection: config.connection.clone(),
            block_for: config
                .block_for
                .map(Duration::from)
                .filter(|block_for| !block_for.is_zero()),
            blocking: Mutex::new(None),
            horizon,
            prefix,
        })
    }

    fn connection(&self) -> laravel::Result<Connection> {
        Ok(self.queue_connection.clone())
    }

    fn recorder(&self) -> laravel::Result<Recorder> {
        let store = crate::store::Store {
            connection: self.horizon_connection.clone(),
            prefix: self.prefix.clone(),
        };
        Ok(Recorder {
            jobs: JobRepository::with(store.clone(), self.horizon.trim),
            tags: TagRepository::with(store),
            connection: self.name.clone(),
        })
    }

    /// `JobPayload::prepare()` on a payload about to be pushed.
    fn prepare(&self, payload: String) -> JobPayload {
        let mut payload = JobPayload::new(payload);
        if !payload.decoded.is_empty() {
            payload.prepare(&self.horizon);
        }
        payload
    }

    async fn take(
        &self,
        connection: &Connection,
        queues: &[String],
        woken: Option<&str>,
    ) -> laravel::Result<Option<HorizonJob>> {
        for queue in queues {
            let now = unix_millis();
            let pop_notify = u8::from(woken != Some(key(queue, ":notify").as_str()));
            let reserved: Option<(String, u32, String)> = RESERVE
                .key(&keys(queue))
                .arg(now)
                .arg(now.saturating_add(millis(LEASE)))
                .arg(pop_notify)
                .invoke_async(&mut connection.clone())
                .await?;

            if let Some((id, attempts, payload)) = reserved {
                let recorder = self.recorder()?;
                let mut recorded = JobPayload::new(payload.clone());
                recorded.set([("attempts", Value::from(attempts))]);
                recorder.reserved(&recorded).await;
                return Ok(Some(HorizonJob {
                    connection: connection.clone(),
                    queue: queue.clone(),
                    id,
                    attempts,
                    payload,
                    recorder,
                }));
            }
        }

        Ok(None)
    }

    async fn wait(&self, queues: &[String], block_for: Duration) -> laravel::Result<Option<String>> {
        let taken = self.blocking.lock().unwrap_or_else(PoisonError::into_inner).take();
        let mut blocking = match taken {
            Some(blocking) => blocking,
            None => self.connection()?.dedicated().await?,
        };
        let notify: Vec<String> = queues.iter().map(|queue| key(queue, ":notify")).collect();

        let notified: Option<[String; 2]> =
            tokio::time::timeout(block_for + BLOCK_SLACK, blocking.blpop(notify, block_for.as_secs_f64()))
                .await
                .map_err(|_| {
                    laravel::Error::msg(format!(
                        "Redis connection `{}` didn't answer `BLPOP` in time",
                        self.connection
                    ))
                })??;
        *self.blocking.lock().unwrap_or_else(PoisonError::into_inner) = Some(blocking);

        Ok(notified.map(|[notify, _]| notify))
    }
}

impl Driver for HorizonRedisQueue {
    type Job = HorizonJob;

    async fn push(&self, queue: &str, payload: String, delay: Duration) -> laravel::Result<()> {
        let payload = self.prepare(payload);
        let mut push = PUSH.key(&keys(queue));
        push.arg(laravel::str::uuid7().to_string()).arg(&payload.value);
        if !delay.is_zero() {
            push.arg(unix_millis().saturating_add(millis(delay)));
        }
        let () = push.invoke_async(&mut self.connection()?).await?;
        self.recorder()?.pushed(queue, &payload).await;

        Ok(())
    }

    async fn reserve(&self, queues: &[String]) -> laravel::Result<Option<HorizonJob>> {
        if queues.is_empty() {
            return Ok(None);
        }
        let connection = self.connection()?;
        if let Some(job) = self.take(&connection, queues, None).await? {
            return Ok(Some(job));
        }

        let Some(block_for) = self.block_for else {
            return Ok(None);
        };
        let Some(notify) = self.wait(queues, block_for).await? else {
            return Ok(None);
        };

        let job = self.take(&connection, queues, Some(&notify)).await?;
        // A higher-priority queue won, so put the waited queue's token back...
        if job.as_ref().is_some_and(|job| key(&job.queue, ":notify") != notify) {
            let () = laravel::redis::client::cmd("RPUSH")
                .arg(notify)
                .arg(1)
                .query_async(&mut connection.clone())
                .await?;
        }

        Ok(job)
    }

    async fn clear(&self, queue: &str) -> laravel::Result<u64> {
        Ok(CLEAR.key(&keys(queue)).invoke_async(&mut self.connection()?).await?)
    }

    async fn bulk(&self, queue: &str, payloads: Vec<String>) -> laravel::Result<()> {
        let mut connection = self.connection()?;
        let keys = keys(queue);
        let payloads: Vec<JobPayload> = payloads.into_iter().map(|payload| self.prepare(payload)).collect();
        for chunk in payloads.chunks(BULK_JOBS) {
            let mut bulk = BULK.key(&keys);
            for payload in chunk {
                bulk.arg(laravel::str::uuid7().to_string()).arg(&payload.value);
            }
            let () = bulk.invoke_async(&mut connection).await?;
        }
        let recorder = self.recorder()?;
        for payload in &payloads {
            recorder.pushed(queue, payload).await;
        }

        Ok(())
    }

    async fn sizes(&self, queue: &str) -> laravel::Result<Option<QueueSizes>> {
        let (pending, delayed, reserved, first): (u64, u64, u64, Option<String>) = SIZES
            .key(&keys(queue))
            .arg(unix_millis())
            .invoke_async(&mut self.connection()?)
            .await?;

        Ok(Some(QueueSizes {
            pending,
            delayed,
            reserved,
            oldest_pending: first.as_deref().and_then(dispatched_at),
            approximate: false,
        }))
    }
}

fn dispatched_at(payload: &str) -> Option<laravel::time::Timestamp> {
    #[derive(serde::Deserialize)]
    struct Dispatched {
        dispatched_at: i64,
    }

    let dispatched: Dispatched = serde_json::from_str(payload).ok()?;
    laravel::time::Timestamp::from_second(dispatched.dispatched_at).ok()
}

/// Records what happens to jobs in Horizon. Recording never fails the queue operation: a failure
/// is logged, as the queue's job is already stored or reserved.
struct Recorder {
    jobs: JobRepository,
    tags: TagRepository,
    connection: String,
}

impl Recorder {
    /// `JobPushed` and `JobPending`: `StoreMonitoredTags` and `StoreJob`.
    async fn pushed(&self, queue: &str, payload: &JobPayload) {
        let result = async {
            self.jobs.pushed(&self.connection, queue, payload).await?;
            let monitored = self.tags.monitored(&payload.tags()).await?;
            self.tags.add(&payload.id(), &monitored).await
        }
        .await;
        log_failure("pushed", result);
    }

    /// `JobReserved`: `MarkJobAsReserved`.
    async fn reserved(&self, payload: &JobPayload) {
        log_failure("reserved", self.jobs.reserved(payload).await);
    }

    /// `JobReleased`: `MarkJobAsReleased`.
    async fn released(&self, payload: &JobPayload, delay: Duration) {
        log_failure("released", self.jobs.released(payload, delay.as_secs()).await);
    }
}

fn log_failure(event: &str, result: laravel::Result<()>) {
    if let Err(error) = result {
        tracing::warn!(error = %error, "Horizon couldn't record a {event} job");
    }
}

/// A job [`HorizonRedisQueue`] reserved for a worker.
pub struct HorizonJob {
    connection: Connection,
    queue: String,
    id: String,
    attempts: u32,
    payload: String,
    recorder: Recorder,
}

impl HorizonJob {
    async fn run_owned(&self, script: &Script, extra: Option<u64>) -> laravel::Result<Reservation> {
        let mut invocation = script.key(&keys(&self.queue));
        invocation.arg(&self.id).arg(self.attempts).arg(extra);
        let owned: bool = invocation.invoke_async(&mut self.connection.clone()).await?;

        Ok(if owned { Reservation::Held } else { Reservation::Lost })
    }
}

impl ReservedJob for HorizonJob {
    fn queue(&self) -> &str {
        &self.queue
    }

    fn payload(&self) -> &str {
        &self.payload
    }

    fn attempts(&self) -> u32 {
        self.attempts
    }

    async fn renew(&self) -> laravel::Result<Reservation> {
        self.run_owned(&RENEW, Some(unix_millis().saturating_add(millis(LEASE))))
            .await
    }

    async fn delete(&self) -> laravel::Result<Reservation> {
        self.run_owned(&DELETE, None).await
    }

    async fn release(&self, delay: Duration) -> laravel::Result<Reservation> {
        let available_at = (!delay.is_zero()).then(|| unix_millis().saturating_add(millis(delay)));
        let reservation = self.run_owned(&RELEASE, available_at).await?;
        if reservation == Reservation::Held {
            let mut payload = JobPayload::new(self.payload.clone());
            payload.set([("attempts", Value::from(self.attempts))]);
            self.recorder.released(&payload, delay).await;
        }
        Ok(reservation)
    }
}

fn keys(queue: &str) -> [String; 6] {
    ["", ":delayed", ":reserved", ":payloads", ":attempts", ":notify"].map(|suffix| key(queue, suffix))
}

fn key(queue: &str, suffix: &str) -> String {
    format!("queues:{{{queue}}}{suffix}")
}

fn unix_millis() -> u64 {
    u64::try_from(crate::store::timestamp().as_millisecond()).unwrap_or(0)
}

fn millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos().div_ceil(1_000_000)).unwrap_or(u64::MAX)
}
