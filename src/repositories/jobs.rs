//! `RedisJobRepository`: the recent, pending, completed, silenced, failed and monitored jobs.

use serde_json::{Map, Value, json};

use crate::config::Trim;
use crate::payload::JobPayload;
use crate::store::{Store, microtime, microtime_string, now};

/// The fields of a job's hash: `RedisJobRepository::$keys`.
pub const KEYS: [&str; 13] = [
    "id",
    "connection",
    "queue",
    "name",
    "status",
    "payload",
    "exception",
    "context",
    "failed_at",
    "completed_at",
    "retried_by",
    "reserved_at",
    "delay",
];

/// The purge script: `LuaScripts::purge()`.
const PURGE: &str = r"
local count = 0
local cursor = ARGV[3]
local scanner = redis.call('zscan', KEYS[1], cursor)
cursor = scanner[1]
for i = 1, #scanner[2], 2 do
    local jobid = scanner[2][i]
    local hashkey = ARGV[1] .. jobid
    local job = redis.call('hmget', hashkey, 'status', 'queue')
    if((job[1] == 'reserved' or job[1] == 'pending') and job[2] == ARGV[2]) then
        redis.call('zrem', KEYS[1], jobid)
        redis.call('zrem', KEYS[2], jobid)
        redis.call('del', hashkey)
        count = count + 1
    end
end
return {count, cursor}
";

/// A job as the repository returns it: its hash's fields, and its position in the list.
pub type JobRecord = Map<String, Value>;

/// `RedisJobRepository`, over Horizon's Redis connection.
#[derive(Debug, Clone)]
pub struct JobRepository {
    store: Store,
    trim: Trim,
}

impl JobRepository {
    /// The repository of the current application.
    ///
    /// # Errors
    ///
    /// Fails when Horizon's Redis connection isn't configured.
    pub fn current() -> laravel::Result<Self> {
        Ok(Self {
            store: Store::current()?,
            trim: crate::config::current().trim,
        })
    }

    pub(crate) const fn with(store: Store, trim: Trim) -> Self {
        Self { store, trim }
    }

    /// The number of recent jobs.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn total_recent(&self) -> laravel::Result<u64> {
        self.store.command("ZCARD", "recent_jobs").await
    }

    /// The number of failed jobs.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn total_failed(&self) -> laravel::Result<u64> {
        self.store.command("ZCARD", "failed_jobs").await
    }

    /// Fifty jobs of the list `kind` (`recent_jobs`, `pending_jobs`, `completed_jobs`,
    /// `silenced_jobs` or `failed_jobs`) after `after_index`: `getJobsByType()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn get_by_type(&self, kind: &str, after_index: Option<i64>) -> laravel::Result<Vec<JobRecord>> {
        let after = after_index.unwrap_or(-1);
        let ids: Vec<String> = self
            .store
            .command("ZRANGE", kind)
            .arg(after + 1)
            .arg(after + 50)
            .await?;
        self.get_jobs(&ids, after + 1).await
    }

    /// The number of jobs in the list `kind` within its trim window: `countJobsByType()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn count_by_type(&self, kind: &str) -> laravel::Result<u64> {
        let minutes = self.minutes_for(kind);
        let until = -(now() - i64::try_from(minutes).unwrap_or(i64::MAX / 120) * 60);
        self.store.command("ZCOUNT", kind).arg("-inf").arg(until).await
    }

    fn minutes_for(&self, kind: &str) -> u64 {
        match kind {
            "failed_jobs" => self.trim.failed,
            "recent_failed_jobs" => self.trim.recent_failed,
            "pending_jobs" => self.trim.pending,
            "completed_jobs" | "silenced_jobs" => self.trim.completed,
            _ => self.trim.recent,
        }
    }

    /// The jobs with `ids`, numbered from `index_from`: `getJobs()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn get_jobs(&self, ids: &[String], index_from: i64) -> laravel::Result<Vec<JobRecord>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let rows: Vec<Vec<Option<String>>> = self
            .store
            .pipeline(|pipe| {
                for id in ids {
                    pipe.cmd("HMGET", id).arg(&KEYS[..]);
                }
            })
            .await?;
        let mut index = index_from;
        Ok(rows
            .into_iter()
            .filter(|row| row.first().is_some_and(Option::is_some))
            .map(|row| {
                let mut job: JobRecord = KEYS
                    .iter()
                    .zip(row)
                    .map(|(key, value)| ((*key).to_owned(), value.map_or(Value::Null, Value::String)))
                    .collect();
                job.insert("index".to_owned(), json!(index));
                index += 1;
                job
            })
            .collect())
    }

    /// Records a pushed job as pending: `pushed()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn pushed(&self, connection: &str, queue: &str, payload: &JobPayload) -> laravel::Result<()> {
        let id = payload.id();
        let time = microtime_string();
        let score = -microtime();
        let expires = now() + self.seconds(self.trim.pending);
        let () = self
            .store
            .pipeline(|pipe| {
                pipe.cmd("ZADD", "recent_jobs").arg(score).arg(&id).ignore();
                pipe.cmd("ZADD", "pending_jobs").arg(score).arg(&id).ignore();
                pipe.cmd("HSET", &id)
                    .arg(("id", &id))
                    .arg(("connection", connection))
                    .arg(("queue", queue))
                    .arg(("name", payload.display_name()))
                    .arg(("status", "pending"))
                    .arg(("payload", &payload.value))
                    .arg(("created_at", &time))
                    .arg(("updated_at", &time))
                    .ignore();
                pipe.cmd("EXPIREAT", &id).arg(expires).ignore();
            })
            .await?;
        Ok(())
    }

    /// Marks a job as reserved: `reserved()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn reserved(&self, payload: &JobPayload) -> laravel::Result<()> {
        let time = microtime_string();
        let () = self
            .store
            .command("HSET", &payload.id())
            .arg(("status", "reserved"))
            .arg(("payload", &payload.value))
            .arg(("updated_at", &time))
            .arg(("reserved_at", &time))
            .await?;
        Ok(())
    }

    /// Marks a job as pending again after a release: `released()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn released(&self, payload: &JobPayload, delay: u64) -> laravel::Result<()> {
        let () = self
            .store
            .command("HSET", &payload.id())
            .arg(("status", "pending"))
            .arg(("payload", &payload.value))
            .arg(("updated_at", microtime_string()))
            .arg(("delay", delay))
            .await?;
        Ok(())
    }

    /// Records a completed job under a monitored tag: `remember()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn remember(&self, connection: &str, queue: &str, payload: &JobPayload) -> laravel::Result<()> {
        let id = payload.id();
        let expires = now() + self.seconds(self.trim.monitored);
        let score = -microtime();
        let () = self
            .store
            .pipeline(|pipe| {
                pipe.cmd("ZADD", "monitored_jobs").arg(score).arg(&id).ignore();
                pipe.cmd("HSET", &id)
                    .arg(("id", &id))
                    .arg(("connection", connection))
                    .arg(("queue", queue))
                    .arg(("name", payload.display_name()))
                    .arg(("status", "completed"))
                    .arg(("payload", &payload.value))
                    .arg(("completed_at", microtime_string()))
                    .ignore();
                pipe.cmd("EXPIREAT", &id).arg(expires).ignore();
            })
            .await?;
        Ok(())
    }

    /// Records a completed job: `completed()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn completed(&self, payload: &JobPayload, failed: bool, silenced: bool) -> laravel::Result<()> {
        if payload.is_retry() {
            self.update_retry_information_on_parent(payload, failed).await?;
        }
        let id = payload.id();
        let expires = now() + self.seconds(self.trim.completed);
        let score = -microtime();
        let () = self
            .store
            .pipeline(|pipe| {
                let list = if silenced { "silenced_jobs" } else { "completed_jobs" };
                pipe.cmd("ZADD", list).arg(score).arg(&id).ignore();
                pipe.cmd("ZREM", "pending_jobs").arg(&id).ignore();
                pipe.cmd("HSET", &id)
                    .arg(("status", "completed"))
                    .arg(("completed_at", microtime_string()))
                    .ignore();
                pipe.cmd("EXPIREAT", &id).arg(expires).ignore();
            })
            .await?;
        Ok(())
    }

    /// Sets the status of a retry on the failed job it retries: `updateRetryInformationOnParent()`.
    async fn update_retry_information_on_parent(&self, payload: &JobPayload, failed: bool) -> laravel::Result<()> {
        let Some(parent) = payload.retry_of() else {
            return Ok(());
        };
        let retries: Option<String> = self.store.command("HGET", &parent).arg("retried_by").await?;
        let Some(retries) = retries else {
            return Ok(());
        };
        let mut retries: Vec<Value> = serde_json::from_str(&retries).unwrap_or_default();
        let id = payload.id();
        for retry in &mut retries {
            if retry.get("id").and_then(Value::as_str) == Some(id.as_str())
                && let Some(retry) = retry.as_object_mut()
            {
                retry.insert(
                    "status".to_owned(),
                    Value::String(if failed { "failed" } else { "completed" }.to_owned()),
                );
            }
        }
        let () = self
            .store
            .command("HSET", &parent)
            .arg("retried_by")
            .arg(Value::from(retries).to_string())
            .await?;
        Ok(())
    }

    /// Lets monitored jobs expire in seven days: `deleteMonitored()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn delete_monitored(&self, ids: &[String]) -> laravel::Result<()> {
        if ids.is_empty() {
            return Ok(());
        }
        let expires = now() + 7 * 24 * 3600;
        let () = self
            .store
            .pipeline(|pipe| {
                for id in ids {
                    pipe.cmd("EXPIREAT", id).arg(expires).ignore();
                }
            })
            .await?;
        Ok(())
    }

    /// Removes the jobs older than their window from the recent, recently failed, pending,
    /// completed and silenced lists: `trimRecentJobs()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn trim_recent_jobs(&self) -> laravel::Result<()> {
        let lists = [
            ("recent_jobs", self.trim.recent),
            ("recent_failed_jobs", self.trim.recent_failed),
            ("pending_jobs", self.trim.pending),
            ("completed_jobs", self.trim.completed),
            ("silenced_jobs", self.trim.completed),
        ];
        let () = self
            .store
            .pipeline(|pipe| {
                for (list, minutes) in lists {
                    pipe.cmd("ZREMRANGEBYSCORE", list)
                        .arg(self.cutoff(minutes))
                        .arg("+inf")
                        .ignore();
                }
            })
            .await?;
        Ok(())
    }

    /// Trims the failed jobs: `trimFailedJobs()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn trim_failed_jobs(&self) -> laravel::Result<()> {
        let _: u64 = self
            .store
            .command("ZREMRANGEBYSCORE", "failed_jobs")
            .arg(self.cutoff(self.trim.failed))
            .arg("+inf")
            .await?;
        Ok(())
    }

    /// Trims the monitored jobs: `trimMonitoredJobs()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn trim_monitored_jobs(&self) -> laravel::Result<()> {
        let _: u64 = self
            .store
            .command("ZREMRANGEBYSCORE", "monitored_jobs")
            .arg(self.cutoff(self.trim.monitored))
            .arg("+inf")
            .await?;
        Ok(())
    }

    /// The failed job `id`, or `None` when it's missing or didn't fail: `findFailed()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn find_failed(&self, id: &str) -> laravel::Result<Option<JobRecord>> {
        let job = self.get_jobs(&[id.to_owned()], 0).await?.into_iter().next();
        Ok(job.filter(|job| job.get("status").and_then(Value::as_str) == Some("failed")))
    }

    /// Records a failed job: `failed()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn failed(
        &self,
        exception: &str,
        connection: &str,
        queue: &str,
        payload: &JobPayload,
    ) -> laravel::Result<()> {
        let id = payload.id();
        let expires = now() + self.seconds(self.trim.failed);
        let score = -microtime();
        let () = self
            .store
            .pipeline(|pipe| {
                pipe.cmd("ZADD", "failed_jobs").arg(score).arg(&id).ignore();
                pipe.cmd("ZADD", "recent_failed_jobs").arg(score).arg(&id).ignore();
                pipe.cmd("ZREM", "pending_jobs").arg(&id).ignore();
                pipe.cmd("ZREM", "completed_jobs").arg(&id).ignore();
                pipe.cmd("ZREM", "silenced_jobs").arg(&id).ignore();
                pipe.cmd("HSET", &id)
                    .arg(("id", &id))
                    .arg(("connection", connection))
                    .arg(("queue", queue))
                    .arg(("name", payload.display_name()))
                    .arg(("status", "failed"))
                    .arg(("payload", &payload.value))
                    .arg(("exception", exception))
                    .arg(("failed_at", microtime_string()))
                    .ignore();
                pipe.cmd("EXPIREAT", &id).arg(expires).ignore();
            })
            .await?;
        Ok(())
    }

    /// Adds a retry to the failed job `id`'s `retried_by`: `storeRetryReference()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn store_retry_reference(&self, id: &str, retry_id: &str) -> laravel::Result<()> {
        let retries: Option<String> = self.store.command("HGET", id).arg("retried_by").await?;
        let mut retries: Vec<Value> = retries
            .and_then(|retries| serde_json::from_str(&retries).ok())
            .unwrap_or_default();
        retries.push(json!({ "id": retry_id, "status": "pending", "retried_at": now() }));
        let () = self
            .store
            .command("HSET", id)
            .arg("retried_by")
            .arg(Value::from(retries).to_string())
            .await?;
        Ok(())
    }

    /// Deletes the failed job `id`, and returns how many keys were deleted: `deleteFailed()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn delete_failed(&self, id: &str) -> laravel::Result<u64> {
        let removed: u64 = self.store.command("ZREM", "failed_jobs").arg(id).await?;
        if removed != 1 {
            return Ok(0);
        }
        self.store.command("DEL", id).await
    }

    /// Deletes the pending and reserved jobs of `queue` from Horizon's lists: `purge()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn purge(&self, queue: &str) -> laravel::Result<u64> {
        let mut count = 0;
        let mut cursor = "0".to_owned();
        loop {
            let (purged, next): (u64, String) = self
                .store
                .connection
                .eval(PURGE)
                .key(self.store.key("recent_jobs"))
                .key(self.store.key("pending_jobs"))
                .arg(&self.store.prefix)
                .arg(queue)
                .arg(&cursor)
                .await?;
            count += purged;
            cursor = next;
            if cursor == "0" {
                return Ok(count);
            }
        }
    }

    /// The stored payload of the job `id`, if Horizon has it.
    pub(crate) async fn payload(&self, id: &str) -> laravel::Result<Option<JobPayload>> {
        let payload: Option<String> = self.store.command("HGET", id).arg("payload").await?;
        Ok(payload.map(JobPayload::new))
    }

    fn seconds(&self, minutes: u64) -> i64 {
        i64::try_from(minutes.saturating_mul(60)).unwrap_or(i64::MAX / 2)
    }

    fn cutoff(&self, minutes: u64) -> i64 {
        -(now() - self.seconds(minutes))
    }
}
