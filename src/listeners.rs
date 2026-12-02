//! The listeners on the worker's events: `MarkJobAsComplete`, `UpdateJobMetrics`,
//! `MarkJobAsFailed` and `StoreTagsForFailedJob`.

use laravel::event::Event;
use laravel::queue::events::{JobFailed, JobInfo, JobOutcome, JobProcessed};
use serde_json::json;

use crate::payload::JobPayload;
use crate::repositories::jobs::JobRepository;
use crate::repositories::metrics::MetricsRepository;
use crate::repositories::tags::TagRepository;

/// The job's payload as Horizon stored it, or one built from the event for a job pushed before
/// Horizon was installed.
async fn payload_of(jobs: &JobRepository, job: &JobInfo) -> laravel::Result<JobPayload> {
    let id = job.id.to_string();
    Ok(match jobs.payload(&id).await? {
        Some(payload) if !payload.decoded.is_empty() => payload,
        _ => JobPayload::new(json!({ "id": id, "displayName": job.name, "job": job.name, "tags": [] }).to_string()),
    })
}

/// `JobDeleted`: `MarkJobAsComplete` and `UpdateJobMetrics`. A job is deleted when it succeeds,
/// deletes itself, is debounced or lost its models.
pub(crate) async fn on_job_processed(event: Event<JobProcessed>) -> laravel::Result<()> {
    if !matches!(
        event.outcome,
        JobOutcome::Succeeded | JobOutcome::Deleted | JobOutcome::Debounced | JobOutcome::MissingModels
    ) || !crate::is_recording(&event.job.connection)
    {
        return Ok(());
    }
    let jobs = JobRepository::current()?;
    let tags = TagRepository::current()?;
    let payload = payload_of(&jobs, &event.job).await?;

    jobs.completed(&payload, false, payload.is_silenced()).await?;
    if !tags.monitored(&payload.tags()).await?.is_empty() {
        jobs.remember(&event.job.connection, &event.job.queue, &payload).await?;
    }

    let runtime = std::time::Duration::from(event.duration).as_secs_f64() * 1000.0;
    let metrics = MetricsRepository::current()?;
    metrics.increment_queue(&event.job.queue, runtime).await?;
    metrics.increment_job(&payload.display_name(), runtime).await?;
    Ok(())
}

/// `JobFailed`: `MarkJobAsFailed`, `StoreTagsForFailedJob`, and the failed retry's status on
/// the job it retried.
pub(crate) async fn on_job_failed(event: Event<JobFailed>) -> laravel::Result<()> {
    if !crate::is_recording(&event.job.connection) {
        return Ok(());
    }
    let jobs = JobRepository::current()?;
    let tags = TagRepository::current()?;
    let mut payload = payload_of(&jobs, &event.job).await?;
    payload.set([("attempts", json!(event.job.attempt))]);

    if payload.is_retry() {
        jobs.completed(&payload, true, false).await?;
    }
    jobs.failed(
        &format!("{:#}", event.error),
        &event.job.connection,
        &event.job.queue,
        &payload,
    )
    .await?;

    let failed_tags: Vec<String> = payload.tags().iter().map(|tag| format!("failed:{tag}")).collect();
    tags.add_temporary(crate::config::current().trim.failed, &payload.id(), &failed_tags)
        .await?;
    Ok(())
}
