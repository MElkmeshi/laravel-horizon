//! `RedisMetricsRepository`: throughput and runtime per job and per queue, and their snapshots.

use serde_json::{Value, json};

use crate::config::TrimSnapshots;
use crate::store::{Store, now};

/// The metrics script: `LuaScripts::updateMetrics()`.
const UPDATE_METRICS: &str = r"
redis.call('hsetnx', KEYS[1], 'throughput', 0)
redis.call('sadd', KEYS[2], KEYS[1])
local hash = redis.call('hmget', KEYS[1], 'throughput', 'runtime')
local throughput = hash[1] + 1
local runtime = 0
if hash[2] then
    runtime = ((hash[1] * tonumber(hash[2])) + tonumber(ARGV[1])) / throughput
else
    runtime = tonumber(ARGV[1])
end
redis.call('hmset', KEYS[1], 'throughput', throughput, 'runtime', runtime)
";

/// `RedisMetricsRepository`, over Horizon's Redis connection.
#[derive(Debug, Clone)]
pub struct MetricsRepository {
    store: Store,
    trim: TrimSnapshots,
}

impl MetricsRepository {
    /// The repository of the current application.
    ///
    /// # Errors
    ///
    /// Fails when Horizon's Redis connection isn't configured.
    pub fn current() -> laravel::Result<Self> {
        Ok(Self {
            store: Store::current()?,
            trim: crate::config::current().trim_snapshots,
        })
    }

    /// The names of the jobs with metrics, sorted: `measuredJobs()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn measured_jobs(&self) -> laravel::Result<Vec<String>> {
        self.measured("measured_jobs", "job:").await
    }

    /// The queues with metrics, sorted: `measuredQueues()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn measured_queues(&self) -> laravel::Result<Vec<String>> {
        self.measured("measured_queues", "queue:").await
    }

    async fn measured(&self, set: &str, kind: &str) -> laravel::Result<Vec<String>> {
        let members: Vec<String> = self.store.command("SMEMBERS", set).await?;
        let mut names: Vec<String> = members
            .into_iter()
            .map(|member| match member.find(kind) {
                Some(position) => member[position + kind.len()..].to_owned(),
                None => member,
            })
            .collect();
        names.sort();
        Ok(names)
    }

    /// Jobs per minute since the last snapshot: `jobsProcessedPerMinute()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn jobs_processed_per_minute(&self) -> laravel::Result<f64> {
        let throughput = self.throughput().await? as f64;
        Ok((throughput / self.minutes_since_last_snapshot().await?).round())
    }

    /// The jobs processed on every queue since the last snapshot: `throughput()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn throughput(&self) -> laravel::Result<u64> {
        let mut total = 0;
        for queue in self.measured_queues().await? {
            total += self.throughput_for_queue(&queue).await?;
        }
        Ok(total)
    }

    /// `throughputForJob()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn throughput_for_job(&self, job: &str) -> laravel::Result<u64> {
        self.field_u64(&format!("job:{job}"), "throughput").await
    }

    /// `throughputForQueue()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn throughput_for_queue(&self, queue: &str) -> laravel::Result<u64> {
        self.field_u64(&format!("queue:{queue}"), "throughput").await
    }

    /// The average runtime of `job`, in milliseconds: `runtimeForJob()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn runtime_for_job(&self, job: &str) -> laravel::Result<f64> {
        self.field_f64(&format!("job:{job}"), "runtime").await
    }

    /// The average runtime of `queue`'s jobs, in milliseconds: `runtimeForQueue()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn runtime_for_queue(&self, queue: &str) -> laravel::Result<f64> {
        self.field_f64(&format!("queue:{queue}"), "runtime").await
    }

    async fn field(&self, key: &str, field: &str) -> laravel::Result<Option<String>> {
        self.store.command("HGET", key).arg(field).await
    }

    async fn field_u64(&self, key: &str, field: &str) -> laravel::Result<u64> {
        Ok(self
            .field(key, field)
            .await?
            .and_then(|value| value.parse::<f64>().ok())
            .map_or(0, |value| value as u64))
    }

    async fn field_f64(&self, key: &str, field: &str) -> laravel::Result<f64> {
        Ok(self
            .field(key, field)
            .await?
            .and_then(|value| value.parse().ok())
            .unwrap_or(0.0))
    }

    /// The queue whose latest snapshot has the longest runtime: `queueWithMaximumRuntime()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn queue_with_maximum_runtime(&self) -> laravel::Result<Option<String>> {
        self.queue_with_maximum("runtime").await
    }

    /// The queue whose latest snapshot has the highest throughput:
    /// `queueWithMaximumThroughput()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn queue_with_maximum_throughput(&self) -> laravel::Result<Option<String>> {
        self.queue_with_maximum("throughput").await
    }

    async fn queue_with_maximum(&self, field: &str) -> laravel::Result<Option<String>> {
        let mut scored = Vec::new();
        for queue in self.measured_queues().await? {
            let latest: Vec<String> = self
                .store
                .command("ZRANGE", &format!("snapshot:queue:{queue}"))
                .arg(-1)
                .arg(-1)
                .await?;
            let value = latest
                .first()
                .and_then(|snapshot| serde_json::from_str::<Value>(snapshot).ok())
                .and_then(|snapshot| number(snapshot.get(field)));
            scored.push((queue, value));
        }
        // `sortBy()->last()`: queues without a snapshot sort first, and the last of equal ones wins.
        scored.sort_by(|a, b| a.1.partial_cmp(&b.1).unwrap_or(std::cmp::Ordering::Equal));
        Ok(scored.pop().map(|(queue, _)| queue))
    }

    /// Records one run of `job` that took `runtime` milliseconds: `incrementJob()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn increment_job(&self, job: &str, runtime: f64) -> laravel::Result<()> {
        self.increment(&format!("job:{job}"), "measured_jobs", runtime).await
    }

    /// Records one run on `queue` that took `runtime` milliseconds: `incrementQueue()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn increment_queue(&self, queue: &str, runtime: f64) -> laravel::Result<()> {
        self.increment(&format!("queue:{queue}"), "measured_queues", runtime)
            .await
    }

    async fn increment(&self, key: &str, set: &str, runtime: f64) -> laravel::Result<()> {
        let () = self
            .store
            .connection
            .eval(UPDATE_METRICS)
            .key(self.store.key(key))
            .key(self.store.key(set))
            .arg(runtime.to_string())
            .await?;
        Ok(())
    }

    /// The snapshots of `job`: `snapshotsForJob()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn snapshots_for_job(&self, job: &str) -> laravel::Result<Vec<Value>> {
        self.snapshots_for(&format!("job:{job}")).await
    }

    /// The snapshots of `queue`: `snapshotsForQueue()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn snapshots_for_queue(&self, queue: &str) -> laravel::Result<Vec<Value>> {
        self.snapshots_for(&format!("queue:{queue}")).await
    }

    async fn snapshots_for(&self, key: &str) -> laravel::Result<Vec<Value>> {
        let snapshots: Vec<String> = self
            .store
            .command("ZRANGE", &format!("snapshot:{key}"))
            .arg(0)
            .arg(-1)
            .await?;
        Ok(snapshots
            .iter()
            .filter_map(|snapshot| serde_json::from_str(snapshot).ok())
            .collect())
    }

    /// Stores a snapshot of every job and queue, and starts their counts again: `snapshot()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn snapshot(&self) -> laravel::Result<()> {
        for job in self.measured_jobs().await? {
            let key = format!("job:{job}");
            let (throughput, runtime) = self.base_snapshot_data(&key).await?;
            let time = now();
            self.store_snapshot(
                &key,
                time,
                &json!({ "throughput": throughput, "runtime": runtime, "time": time }),
                self.trim.job,
            )
            .await?;
        }
        for queue in self.measured_queues().await? {
            let key = format!("queue:{queue}");
            let (throughput, runtime) = self.base_snapshot_data(&key).await?;
            let wait = crate::repositories::workload::WaitTimeCalculator::current()?
                .calculate_for(&queue)
                .await?;
            let time = now();
            self.store_snapshot(
                &key,
                time,
                &json!({ "throughput": throughput, "runtime": runtime, "wait": wait, "time": time }),
                self.trim.queue,
            )
            .await?;
        }
        self.store_snapshot_timestamp().await?;
        Ok(())
    }

    async fn store_snapshot(&self, key: &str, time: i64, snapshot: &Value, keep: u64) -> laravel::Result<()> {
        let key = format!("snapshot:{key}");
        let keep = i64::try_from(keep).unwrap_or(i64::MAX - 1);
        let () = self
            .store
            .pipeline(|pipe| {
                pipe.cmd("ZADD", &key).arg(time).arg(snapshot.to_string()).ignore();
                pipe.cmd("ZREMRANGEBYRANK", &key).arg(0).arg(-(1 + keep)).ignore();
            })
            .await?;
        Ok(())
    }

    /// Reads and deletes `key`'s counts: `baseSnapshotData()`.
    async fn base_snapshot_data(&self, key: &str) -> laravel::Result<(Value, Value)> {
        let full = self.store.key(key);
        let ((throughput, runtime), _deleted): ((Option<String>, Option<String>), u64) = self
            .store
            .connection
            .transaction(|transaction| {
                transaction.cmd("HMGET").arg(&full).arg("throughput").arg("runtime");
                transaction.cmd("DEL").arg(&full);
            })
            .await?;
        let as_value = |value: Option<String>| value.map_or(Value::Null, Value::String);
        Ok((as_value(throughput), as_value(runtime)))
    }

    async fn minutes_since_last_snapshot(&self) -> laravel::Result<f64> {
        let last: Option<String> = self.store.command("GET", "last_snapshot_at").await?;
        let last = match last.and_then(|last| last.parse::<i64>().ok()) {
            Some(last) => last,
            None => self.store_snapshot_timestamp().await?,
        };
        Ok(((now() - last) as f64 / 60.0).max(1.0))
    }

    async fn store_snapshot_timestamp(&self) -> laravel::Result<i64> {
        let time = now();
        let () = self.store.command("SET", "last_snapshot_at").arg(time).await?;
        Ok(time)
    }

    /// Deletes a key: `forget()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn forget(&self, key: &str) -> laravel::Result<()> {
        let _: u64 = self.store.command("DEL", key).await?;
        Ok(())
    }

    /// Deletes every metric and snapshot: `clear()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn clear(&self) -> laravel::Result<()> {
        for key in [
            "last_snapshot_at",
            "measured_jobs",
            "measured_queues",
            "metrics:snapshot",
        ] {
            self.forget(key).await?;
        }
        for pattern in ["queue:*", "job:*", "snapshot:*"] {
            let mut cursor = "0".to_owned();
            loop {
                let (next, keys): (String, Vec<String>) = self
                    .store
                    .connection
                    .command("SCAN")
                    .arg(&cursor)
                    .arg("MATCH")
                    .arg(self.store.key(pattern))
                    .await?;
                for key in keys {
                    let _: u64 = self.store.connection.command("DEL").arg(key).await?;
                }
                cursor = next;
                if cursor == "0" {
                    break;
                }
            }
        }
        Ok(())
    }
}

fn number(value: Option<&Value>) -> Option<f64> {
    match value? {
        Value::Number(number) => number.as_f64(),
        Value::String(text) => text.parse().ok(),
        _ => None,
    }
}
