//! The dashboard and its JSON API: `routes/web.php`, the controllers, and the `Authenticate`
//! middleware.

use std::sync::Arc;

use futures_util::future::BoxFuture;
use indexmap::IndexMap;
use laravel::http::{Middleware, Next, Request, Response};
use laravel::routing::{Params, Router};
use serde_json::{Map, Value, json};

use crate::config::{self, HorizonConfig};
use crate::options::ProvisioningPlan;
use crate::repositories::jobs::{JobRecord, JobRepository};
use crate::repositories::metrics::MetricsRepository;
use crate::repositories::supervisors::{MasterSupervisorRepository, SupervisorRepository};
use crate::repositories::tags::TagRepository;
use crate::repositories::workload::{WaitTimeCalculator, workload};

/// Decides who may open the dashboard: `Horizon::auth()`.
pub type AuthUsing = Arc<dyn Fn(&http::request::Parts) -> BoxFuture<'_, bool> + Send + Sync>;

/// The application's `auth()` callback, kept in its container so each application has its own.
#[derive(Clone)]
pub(crate) struct DashboardAuth(pub(crate) AuthUsing);

/// `Horizon::check()`: the `auth()` callback, or only in the `local` environment.
pub async fn check(request: &http::request::Parts) -> bool {
    match laravel::resolve::<DashboardAuth>().await {
        Ok(auth) => (auth.0)(request).await,
        Err(_) => laravel::config().app.env.is_local(),
    }
}

/// `Horizon::cspNonce()`: sets the Content Security Policy nonce that the dashboard's `<style>`,
/// `<script>` and stylesheet `<link>` tags carry, for the current request.
///
/// It sets the request's [`laravel::view::use_csp_nonce`], which the dashboard reads, so an
/// application whose CSP middleware already calls that (such as laravel-csp's) doesn't need it.
/// Without a nonce, the tags have no `nonce` attribute. An empty string clears the nonce.
///
/// # Panics
///
/// Panics outside of the application.
#[track_caller]
pub fn csp_nonce(nonce: impl Into<String>) {
    laravel::view::use_csp_nonce(nonce);
}

/// ` nonce="..."` with the request's CSP nonce, or nothing: `Horizon::$nonceAttribute`.
fn nonce_attribute() -> String {
    laravel::view::csp_nonce()
        .map(|nonce| format!(" nonce=\"{}\"", escape(&nonce)))
        .unwrap_or_default()
}

/// `Authenticate`: a `403` unless [`check`] allows the request.
#[derive(Debug, Clone, Copy, Default)]
pub struct Authenticate;

impl Middleware for Authenticate {
    async fn handle(&self, request: Request, next: Next) -> laravel::Result<Response> {
        let (parts, body) = request.into_http().into_parts();
        if !check(&parts).await {
            return Err(laravel::abort(403));
        }
        Ok(next
            .run(Request::from_http(http::Request::from_parts(parts, body)))
            .await)
    }
}

/// Registers the dashboard's routes under `path`, on `domain` when set.
pub fn routes(router: &mut Router, config: &HorizonConfig) {
    let prefix = format!("/{}", config.path.trim_matches('/'));
    let register = |route: &mut Router| {
        route.get("/api/stats", stats);
        route.get("/api/workload", workload_index);
        route.get("/api/masters", masters);
        route.get("/api/monitoring", monitoring_index);
        route.post("/api/monitoring", monitoring_store);
        route.get("/api/monitoring/{tag}", monitoring_paginate);
        route.delete("/api/monitoring/{tag}", monitoring_destroy);
        route.get("/api/metrics/jobs", job_metrics_index);
        route.get("/api/metrics/jobs/{id}", job_metrics_show);
        route.get("/api/metrics/queues", queue_metrics_index);
        route.get("/api/metrics/queues/{id}", queue_metrics_show);
        route.get("/api/jobs/pending", pending_jobs);
        route.get("/api/jobs/completed", completed_jobs);
        route.get("/api/jobs/silenced", silenced_jobs);
        route.get("/api/jobs/failed", failed_jobs);
        route.get("/api/jobs/failed/{id}", failed_job);
        route.post("/api/jobs/retry/{id}", retry);
        route.get("/api/jobs/{id}", job);
        route.get("/", home);
        route.get("/{*view}", home);
    };
    match config.domain.as_deref().filter(|domain| !domain.is_empty()) {
        Some(domain) => router
            .domain(domain)
            .prefix(&prefix)
            .middleware(Authenticate)
            .group(register),
        None => router.prefix(&prefix).middleware(Authenticate).group(register),
    }
}

fn json_response(value: &Value) -> Response {
    let mut response = Response::new(value.to_string());
    response.headers_mut().insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json"),
    );
    response
}

fn empty_response() -> Response {
    Response::new(String::new())
}

fn query(request: &Request) -> IndexMap<String, String> {
    request
        .uri()
        .query()
        .map(|query| form_urlencoded::parse(query.as_bytes()).into_owned().collect())
        .unwrap_or_default()
}

fn query_int(query: &IndexMap<String, String>, key: &str) -> Option<i64> {
    query
        .get(key)
        .filter(|value| !value.is_empty())
        .and_then(|value| value.parse().ok())
}

/// `Horizon::css()`, `Horizon::js()` and `scriptVariables()` on the `layout` view.
fn layout(config: &HorizonConfig) -> String {
    let nonce = nonce_attribute();
    let css = format!(
        "<style data-scheme=\"light\"{nonce}>{}</style>\n<style data-scheme=\"dark\"{nonce}>{}</style>\n<style{nonce}>{}</style>",
        include_str!("../resources/dist/styles.css"),
        include_str!("../resources/dist/styles-dark.css"),
        include_str!("../resources/dist/app.css"),
    );
    let variables = json!({ "path": config.path, "proxy_path": "" });
    let js = format!(
        "<script type=\"module\"{nonce}>\n    window.Horizon = {};\n    {}\n</script>",
        variables.to_string().replace("</", "<\\/"),
        include_str!("../resources/dist/app.js")
            .replace("\r\n", "\n")
            .replace('\r', "\n"),
    );
    let name = config
        .name
        .as_deref()
        .filter(|name| !name.is_empty())
        .map(|name| format!(" - {}", escape(name)))
        .unwrap_or_default();
    include_str!("../resources/layout.html")
        .replace("__HORIZON_NONCE__", &nonce)
        .replace(
            "__HORIZON_CSRF__",
            &escape(&laravel::session::csrf_token().unwrap_or_default()),
        )
        .replace("__HORIZON_NAME__", &name)
        .replace("__HORIZON_CSS__", &css)
        .replace("__HORIZON_JS__", &js)
}

fn escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#039;")
}

/// `GET /horizon/{view?}`: `HomeController::index()`.
async fn home() -> laravel::Result<Response> {
    let mut response = Response::new(layout(&config::current()));
    response.headers_mut().insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("text/html; charset=UTF-8"),
    );
    Ok(response)
}

/// `DashboardStatsController::index()`.
async fn stats() -> laravel::Result<Response> {
    let config = config::current();
    let jobs = JobRepository::current()?;
    let metrics = MetricsRepository::current()?;
    let masters = MasterSupervisorRepository::current()?.all().await?;
    let supervisors = SupervisorRepository::current()?.all().await?;
    let processes: u64 = supervisors
        .iter()
        .map(|supervisor| supervisor.processes.values().sum::<u64>())
        .sum();
    let paused = masters.iter().filter(|master| master.status == "paused").count();
    let status = if masters.is_empty() {
        "inactive"
    } else if paused == masters.len() {
        "paused"
    } else {
        "running"
    };
    let wait: Map<String, Value> = WaitTimeCalculator::current()?
        .calculate(None)
        .await?
        .into_iter()
        .take(1)
        .map(|(queue, wait)| (queue, json!(wait)))
        .collect();
    Ok(json_response(&json!({
        "failedJobs": jobs.count_by_type("recent_failed_jobs").await?,
        "jobsPerMinute": metrics.jobs_processed_per_minute().await?,
        "pausedMasters": paused,
        "periods": {
            "failedJobs": config.trim.recent_failed,
            "recentJobs": config.trim.recent,
        },
        "processes": processes,
        "queueWithMaxRuntime": metrics.queue_with_maximum_runtime().await?,
        "queueWithMaxThroughput": metrics.queue_with_maximum_throughput().await?,
        "recentJobs": jobs.count_by_type("recent_jobs").await?,
        "status": status,
        "wait": if wait.is_empty() { json!([]) } else { Value::Object(wait) },
    })))
}

/// `WorkloadController::index()`.
async fn workload_index() -> laravel::Result<Response> {
    Ok(json_response(&Value::from(workload().await?)))
}

/// `MasterSupervisorController::index()`: the running masters, each with its supervisors and the
/// plan's supervisors that don't run as `inactive`.
async fn masters() -> laravel::Result<Response> {
    let config = config::current();
    let mut masters = MasterSupervisorRepository::current()?.all().await?;
    masters.sort_by(|a, b| a.name.cmp(&b.name));
    let mut supervisors = SupervisorRepository::current()?.all().await?;
    supervisors.sort_by(|a, b| a.name.cmp(&b.name));
    let app_env = laravel::config().app.env.to_string();
    let mut result = Map::new();
    for master in masters {
        let mut list: Vec<Value> = supervisors
            .iter()
            .filter(|supervisor| supervisor.master == master.name)
            .map(|supervisor| serde_json::to_value(supervisor).unwrap_or(Value::Null))
            .collect();
        let environment = master
            .environment
            .clone()
            .filter(|environment| !environment.is_empty())
            .or_else(|| config.env.clone())
            .unwrap_or_else(|| app_env.clone());
        let plan = ProvisioningPlan::get(&master.name, &config);
        if let Some(planned) = plan.plan.get(&environment) {
            for (key, options) in planned {
                let name = format!("{}:{key}", master.name);
                if list.iter().any(|supervisor| supervisor["name"] == name.as_str()) {
                    continue;
                }
                list.push(json!({
                    "name": name,
                    "master": master.name,
                    "status": "inactive",
                    "processes": [],
                    "options": {
                        "queue": options.queue.clone().unwrap_or_default().join(","),
                        "balance": options.balance.map(crate::config::Balance::as_str),
                    },
                }));
            }
        }
        let mut value = serde_json::to_value(&master).unwrap_or(Value::Null);
        value["supervisors"] = Value::from(list);
        result.insert(master.name.clone(), value);
    }
    Ok(json_response(&if result.is_empty() {
        json!([])
    } else {
        Value::Object(result)
    }))
}

/// `MonitoringController::index()`.
async fn monitoring_index() -> laravel::Result<Response> {
    let tags = TagRepository::current()?;
    let mut monitoring = tags.monitoring().await?;
    monitoring.sort();
    let mut result = Vec::new();
    for tag in monitoring {
        let count = tags.count(&tag).await? + tags.count(&format!("failed:{tag}")).await?;
        result.push(json!({ "tag": tag, "count": count }));
    }
    Ok(json_response(&Value::from(result)))
}

/// `MonitoringController::store()`: the `MonitorTag` job, run at once.
async fn monitoring_store(request: Request) -> laravel::Result<Response> {
    // `$request->tag`: the body's field, or else the query string's.
    let params: Map<String, Value> = crate::query_input::input(&request).unwrap_or_default();
    if let Some(tag) = params.get("tag").and_then(Value::as_str).filter(|tag| !tag.is_empty()) {
        TagRepository::current()?.monitor(tag).await?;
    }
    Ok(empty_response())
}

/// `MonitoringController::paginate()`.
async fn monitoring_paginate(Params(tag): Params<String>, request: Request) -> laravel::Result<Response> {
    let query = query(&request);
    let tag = query.get("tag").cloned().unwrap_or(tag);
    let starting_at = query_int(&query, "starting_at").unwrap_or(0);
    let limit = query_int(&query, "limit").unwrap_or(25);
    let tags = TagRepository::current()?;
    let ids: Vec<String> = tags.paginate(&tag, starting_at, limit).await?.into_values().collect();
    let jobs = JobRepository::current()?.get_jobs(&ids, starting_at).await?;
    Ok(json_response(&json!({
        "jobs": jobs.into_iter().map(decode).collect::<Vec<_>>(),
        "total": tags.count(&tag).await?,
    })))
}

/// `MonitoringController::destroy()`: the `StopMonitoringTag` job, run at once.
async fn monitoring_destroy(Params(tag): Params<String>) -> laravel::Result<Response> {
    stop_monitoring(&tag).await?;
    Ok(empty_response())
}

/// `StopMonitoringTag::handle()`.
pub(crate) async fn stop_monitoring(tag: &str) -> laravel::Result<()> {
    let jobs = JobRepository::current()?;
    let tags = TagRepository::current()?;
    tags.stop_monitoring(tag).await?;
    let mut monitored = tags.paginate(tag, 0, 25).await?;
    while !monitored.is_empty() {
        let ids: Vec<String> = monitored.values().cloned().collect();
        jobs.delete_monitored(&ids).await?;
        let offset = monitored.keys().last().copied().unwrap_or(0) + 1;
        monitored = tags.paginate(tag, offset, 25).await?;
    }
    tags.forget(tag).await
}

/// `JobMetricsController::index()`.
async fn job_metrics_index() -> laravel::Result<Response> {
    Ok(json_response(&Value::from(
        MetricsRepository::current()?.measured_jobs().await?,
    )))
}

/// `JobMetricsController::show()`.
async fn job_metrics_show(Params(id): Params<String>) -> laravel::Result<Response> {
    let snapshots = MetricsRepository::current()?.snapshots_for_job(&id).await?;
    Ok(json_response(&Value::from(
        snapshots.into_iter().map(round_snapshot).collect::<Vec<_>>(),
    )))
}

/// `QueueMetricsController::index()`.
async fn queue_metrics_index() -> laravel::Result<Response> {
    Ok(json_response(&Value::from(
        MetricsRepository::current()?.measured_queues().await?,
    )))
}

/// `QueueMetricsController::show()`.
async fn queue_metrics_show(Params(id): Params<String>) -> laravel::Result<Response> {
    let snapshots = MetricsRepository::current()?.snapshots_for_queue(&id).await?;
    Ok(json_response(&Value::from(
        snapshots.into_iter().map(round_snapshot).collect::<Vec<_>>(),
    )))
}

/// The runtime in seconds to three places, and the throughput as an integer.
fn round_snapshot(mut snapshot: Value) -> Value {
    let number = |value: &Value| match value {
        Value::Number(number) => number.as_f64().unwrap_or(0.0),
        Value::String(text) => text.parse().unwrap_or(0.0),
        _ => 0.0,
    };
    let runtime = (number(&snapshot["runtime"]) / 1000.0 * 1000.0).round() / 1000.0;
    let throughput = number(&snapshot["throughput"]) as i64;
    if let Some(object) = snapshot.as_object_mut() {
        object.insert("runtime".to_owned(), json!(runtime));
        object.insert("throughput".to_owned(), json!(throughput));
    }
    snapshot
}

/// The job with its payload decoded.
fn decode(mut job: JobRecord) -> Value {
    if let Some(Value::String(payload)) = job.get("payload") {
        let decoded = serde_json::from_str(payload).unwrap_or(Value::Null);
        job.insert("payload".to_owned(), decoded);
    }
    Value::Object(job)
}

/// A failed job with its payload, context and retries decoded: `FailedJobsController::decode()`.
fn decode_failed(job: JobRecord) -> Value {
    let mut job = decode(job);
    let context = match &job["context"] {
        Value::String(context) => serde_json::from_str(context).unwrap_or(Value::Null),
        _ => Value::Null,
    };
    job["context"] = context;
    let mut retries: Vec<Value> = match &job["retried_by"] {
        Value::String(retries) => serde_json::from_str(retries).unwrap_or_default(),
        _ => Vec::new(),
    };
    retries.sort_by(|a, b| {
        b["retried_at"]
            .as_i64()
            .unwrap_or(0)
            .cmp(&a["retried_at"].as_i64().unwrap_or(0))
    });
    job["retried_by"] = Value::from(retries);
    job
}

async fn listed(kind: &str, request: &Request, default_start: i64) -> laravel::Result<Response> {
    let query = query(request);
    let jobs = JobRepository::current()?;
    let after = query_int(&query, "starting_at").unwrap_or(default_start);
    let list = jobs.get_by_type(kind, Some(after)).await?;
    Ok(json_response(&json!({
        "jobs": list.into_iter().map(decode).collect::<Vec<_>>(),
        "total": jobs.count_by_type(kind).await?,
    })))
}

/// `PendingJobsController::index()`.
async fn pending_jobs(request: Request) -> laravel::Result<Response> {
    listed("pending_jobs", &request, -1).await
}

/// `CompletedJobsController::index()`.
async fn completed_jobs(request: Request) -> laravel::Result<Response> {
    listed("completed_jobs", &request, -1).await
}

/// `SilencedJobsController::index()`.
async fn silenced_jobs(request: Request) -> laravel::Result<Response> {
    listed("silenced_jobs", &request, -1).await
}

/// `FailedJobsController::index()`.
async fn failed_jobs(request: Request) -> laravel::Result<Response> {
    let query = query(&request);
    let jobs = JobRepository::current()?;
    let starting_at = query_int(&query, "starting_at").filter(|start| *start != 0);
    let (list, total) = match query.get("tag").filter(|tag| !tag.is_empty()) {
        Some(tag) => {
            let tags = TagRepository::current()?;
            let failed_tag = format!("failed:{tag}");
            let ids: Vec<String> = tags
                .paginate(&failed_tag, starting_at.unwrap_or(-1) + 1, 50)
                .await?
                .into_values()
                .collect();
            let list = jobs
                .get_jobs(&ids, query_int(&query, "starting_at").unwrap_or(0))
                .await?;
            (list, tags.count(&failed_tag).await?)
        }
        None => (
            jobs.get_by_type("failed_jobs", Some(starting_at.unwrap_or(-1))).await?,
            jobs.count_by_type("failed_jobs").await?,
        ),
    };
    Ok(json_response(&json!({
        "jobs": list.into_iter().map(decode_failed).collect::<Vec<_>>(),
        "total": total,
    })))
}

/// `FailedJobsController::show()`.
async fn failed_job(Params(id): Params<String>) -> laravel::Result<Response> {
    let job = JobRepository::current()?.get_jobs(&[id], 0).await?.into_iter().next();
    Ok(json_response(&job.map_or_else(|| json!([]), decode_failed)))
}

/// `JobsController::show()`.
async fn job(Params(id): Params<String>) -> laravel::Result<Response> {
    let job = JobRepository::current()?.get_jobs(&[id], 0).await?.into_iter().next();
    Ok(json_response(&job.map_or_else(|| json!([]), decode)))
}

/// `RetryController::store()`: the `RetryFailedJob` job, run at once.
async fn retry(Params(id): Params<String>) -> laravel::Result<Response> {
    crate::retry_failed_job(&id).await?;
    Ok(empty_response())
}
