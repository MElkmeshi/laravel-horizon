//! `WaitTimeCalculator` and `RedisWorkloadRepository`: how long each queue takes to clear, and
//! its length and processes.

use indexmap::IndexMap;
use serde_json::{Value, json};

use super::metrics::MetricsRepository;
use super::supervisors::{SupervisorRecord, SupervisorRepository};

/// The number of jobs ready to run on `queue`: `readyNow()`.
pub(crate) async fn ready_now(connection: &str, queue: &str) -> laravel::Result<u64> {
    Ok(laravel::queue::manager()
        .sizes(connection, queue)
        .await?
        .map_or(0, |sizes| sizes.pending))
}

/// `WaitTimeCalculator`.
#[derive(Debug, Clone)]
pub struct WaitTimeCalculator {
    supervisors: SupervisorRepository,
    metrics: MetricsRepository,
}

impl WaitTimeCalculator {
    /// The calculator of the current application.
    ///
    /// # Errors
    ///
    /// Fails when Horizon's Redis connection isn't configured.
    pub fn current() -> laravel::Result<Self> {
        Ok(Self {
            supervisors: SupervisorRepository::current()?,
            metrics: MetricsRepository::current()?,
        })
    }

    /// The seconds `queue` (a `connection:queue`) takes to clear: `calculateFor()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn calculate_for(&self, queue: &str) -> laravel::Result<f64> {
        Ok(self.calculate(Some(queue)).await?.into_values().next().unwrap_or(0.0))
    }

    /// The seconds each `connection:queue` the supervisors work takes to clear, longest first:
    /// `calculate()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn calculate(&self, queue: Option<&str>) -> laravel::Result<IndexMap<String, f64>> {
        let supervisors = self.supervisors.all().await?;
        self.calculate_with(&supervisors, queue).await
    }

    pub(crate) async fn calculate_with(
        &self,
        supervisors: &[SupervisorRecord],
        queue: Option<&str>,
    ) -> laravel::Result<IndexMap<String, f64>> {
        let mut names: Vec<String> = Vec::new();
        for supervisor in supervisors {
            for name in supervisor.processes.keys() {
                if !names.contains(name) {
                    names.push(name.clone());
                }
            }
        }
        if let Some(queue) = queue {
            names.retain(|name| name == queue);
        }
        let mut waits = Vec::new();
        for name in names {
            let total: u64 = supervisors
                .iter()
                .map(|supervisor| supervisor.processes.get(&name).copied().unwrap_or(0))
                .sum();
            let (connection, queue) = name.split_once(':').unwrap_or(("", name.as_str()));
            let wait = self.calculate_time_to_clear(connection, queue, total).await?;
            waits.push((name.clone(), wait));
        }
        // `sort()->reverse()`: the longest wait first.
        waits.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
        Ok(waits.into_iter().collect())
    }

    /// The seconds `queue` (one queue, or several separated by commas) takes to clear with
    /// `processes` processes: `calculateTimeToClear()`.
    ///
    /// # Errors
    ///
    /// Fails when Redis does.
    pub async fn calculate_time_to_clear(&self, connection: &str, queue: &str, processes: u64) -> laravel::Result<f64> {
        let mut time_to_clear = 0.0;
        for queue in queue.split(',') {
            time_to_clear += self.time_to_clear_for(connection, queue).await?;
        }
        Ok(if processes == 0 {
            (time_to_clear / 1000.0).round()
        } else {
            (time_to_clear / processes as f64 / 1000.0).round()
        })
    }

    async fn time_to_clear_for(&self, connection: &str, queue: &str) -> laravel::Result<f64> {
        let size = ready_now(connection, queue).await? as f64;
        Ok(size * self.metrics.runtime_for_queue(queue).await?)
    }
}

/// The current workload of every queue: `RedisWorkloadRepository::get()`, sorted by name as
/// `WorkloadController` returns it.
///
/// # Errors
///
/// Fails when Redis does.
pub async fn workload() -> laravel::Result<Vec<Value>> {
    let calculator = WaitTimeCalculator::current()?;
    let supervisors = calculator.supervisors.all().await?;
    let mut processes: IndexMap<String, u64> = IndexMap::new();
    for supervisor in &supervisors {
        for (queue, count) in &supervisor.processes {
            *processes.entry(queue.clone()).or_default() += count;
        }
    }
    let mut workload = Vec::new();
    for (queue, wait) in calculator.calculate_with(&supervisors, None).await? {
        let (connection, name) = queue.split_once(':').unwrap_or(("", queue.as_str()));
        let total = processes.get(&queue).copied().unwrap_or(0);
        let mut length = 0;
        let split_queues = if name.contains(',') {
            let mut split = serde_json::Map::new();
            let mut cumulative = 0.0;
            for part in name.split(',') {
                let size = ready_now(connection, part).await?;
                length += size;
                cumulative += calculator.calculate_time_to_clear(connection, part, total).await?;
                split.insert(
                    part.to_owned(),
                    json!({ "name": part, "length": size, "wait": cumulative }),
                );
            }
            Value::Object(split)
        } else {
            length = ready_now(connection, name).await?;
            Value::Null
        };
        workload.push(json!({
            "name": name,
            "length": length,
            "wait": wait,
            "processes": total,
            "split_queues": split_queues,
        }));
    }
    workload.sort_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
    Ok(workload)
}
