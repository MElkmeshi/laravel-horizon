//! `JobPayload` and `Tags`: what Horizon adds to a job's payload when it's pushed, and reads back.

use std::sync::{Arc, OnceLock, RwLock};

use serde_json::{Map, Value};

use crate::config::HorizonConfig;

/// Finds the tags of a job from its name and its data: `Tags::for()`.
pub type TagsUsing = Arc<dyn Fn(&str, &Value) -> Vec<String> + Send + Sync>;

static TAGGERS: OnceLock<RwLock<Vec<TagsUsing>>> = OnceLock::new();

fn taggers() -> &'static RwLock<Vec<TagsUsing>> {
    TAGGERS.get_or_init(RwLock::default)
}

static SILENCED_JOBS: OnceLock<RwLock<Vec<String>>> = OnceLock::new();

fn silenced_jobs() -> &'static RwLock<Vec<String>> {
    SILENCED_JOBS.get_or_init(RwLock::default)
}

/// Silences jobs by name, as `silenced` does, for the whole process: a package can call it at
/// any time, whatever the order of the providers, as PHP packages push to `horizon.silenced` in
/// their `boot`. Horizon checks these names alongside `HorizonConfig::silenced`.
///
/// ```
/// laravel_horizon::silence_jobs(["my_package::HeartbeatJob"]);
///
/// assert!(laravel_horizon::silenced_job_names().contains(&"my_package::HeartbeatJob".to_owned()));
/// ```
pub fn silence_jobs<S: Into<String>>(names: impl IntoIterator<Item = S>) {
    let mut silenced = silenced_jobs()
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for name in names {
        let name = name.into();
        if !silenced.contains(&name) {
            silenced.push(name);
        }
    }
}

/// The job names [`silence_jobs`] silenced.
pub fn silenced_job_names() -> Vec<String> {
    silenced_jobs()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

fn is_silenced_job(name: &str) -> bool {
    silenced_jobs()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .iter()
        .any(|silenced| silenced == name)
}

pub(crate) fn add_tagger(tagger: TagsUsing) {
    taggers()
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .push(tagger);
}

/// A job's payload, decoded: `JobPayload`.
#[derive(Debug, Clone, PartialEq)]
pub struct JobPayload {
    /// The payload as JSON text.
    pub value: String,
    /// The decoded payload.
    pub decoded: Map<String, Value>,
}

impl JobPayload {
    /// Decodes `value`. A payload that isn't a JSON object decodes as an empty object.
    #[must_use]
    pub fn new(value: impl Into<String>) -> Self {
        let value = value.into();
        let decoded = match serde_json::from_str(&value) {
            Ok(Value::Object(decoded)) => decoded,
            _ => Map::new(),
        };
        Self { value, decoded }
    }

    /// The job's ID: `uuid`, or `id`.
    #[must_use]
    pub fn id(&self) -> String {
        ["uuid", "id"]
            .iter()
            .find_map(|key| match self.decoded.get(*key) {
                Some(Value::String(id)) => Some(id.clone()),
                Some(Value::Number(id)) => Some(id.to_string()),
                _ => None,
            })
            .unwrap_or_default()
    }

    /// The job's tags.
    #[must_use]
    pub fn tags(&self) -> Vec<String> {
        string_list(self.decoded.get("tags"))
    }

    /// Whether the job is a retry of a failed job.
    #[must_use]
    pub fn is_retry(&self) -> bool {
        self.retry_of().is_some()
    }

    /// The ID of the failed job this job retries.
    #[must_use]
    pub fn retry_of(&self) -> Option<String> {
        self.decoded.get("retry_of").and_then(Value::as_str).map(str::to_owned)
    }

    /// Whether the job is silenced.
    #[must_use]
    pub fn is_silenced(&self) -> bool {
        self.decoded.get("silenced").and_then(Value::as_bool).unwrap_or(false)
    }

    /// The name Horizon shows for the job: `displayName`.
    #[must_use]
    pub fn display_name(&self) -> String {
        ["displayName", "display_name", "job"]
            .iter()
            .find_map(|key| self.decoded.get(*key).and_then(Value::as_str))
            .unwrap_or_default()
            .to_owned()
    }

    /// Sets `values` and encodes the payload again: `set()`.
    pub fn set(&mut self, values: impl IntoIterator<Item = (&'static str, Value)>) -> &mut Self {
        for (key, value) in values {
            self.decoded.insert(key.to_owned(), value);
        }
        self.value = Value::Object(self.decoded.clone()).to_string();
        self
    }

    /// Adds `type`, `tags`, `silenced`, `pushedAt` and `displayName`: `prepare()`.
    pub fn prepare(&mut self, config: &HorizonConfig) -> &mut Self {
        let name = self.display_name();
        let data = self.decoded.get("data").cloned().unwrap_or(Value::Null);
        let mut tags = self.tags();
        for tagger in taggers()
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
        {
            for tag in tagger(&name, &data) {
                if !tags.contains(&tag) {
                    tags.push(tag);
                }
            }
        }
        let silenced = config.silenced.contains(&name)
            || is_silenced_job(&name)
            || tags.iter().any(|tag| config.silenced_tags.contains(tag));
        self.set([
            ("type", Value::String("job".to_owned())),
            ("displayName", Value::String(name)),
            ("tags", Value::from(tags)),
            ("silenced", Value::Bool(silenced)),
            ("pushedAt", Value::String(crate::store::microtime_string())),
        ])
    }
}

fn string_list(value: Option<&Value>) -> Vec<String> {
    value
        .and_then(Value::as_array)
        .map(|tags| {
            tags.iter()
                .filter_map(|tag| match tag {
                    Value::String(tag) => Some(tag.clone()),
                    Value::Null => None,
                    other => Some(other.to_string()),
                })
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn silences_the_jobs_of_the_registry() {
        let mut payload = JobPayload::new(json!({ "id": "a", "job": "registry::Silenced", "data": {} }).to_string());
        payload.prepare(&HorizonConfig::default());
        assert_eq!(payload.decoded["silenced"], false);

        silence_jobs(["registry::Silenced"]);
        silence_jobs(["registry::Silenced".to_owned()]);
        assert_eq!(
            silenced_job_names()
                .iter()
                .filter(|name| *name == "registry::Silenced")
                .count(),
            1
        );

        let mut payload = JobPayload::new(json!({ "id": "b", "job": "registry::Silenced", "data": {} }).to_string());
        payload.prepare(&HorizonConfig::default());
        assert_eq!(payload.decoded["silenced"], true);

        let mut other = JobPayload::new(json!({ "id": "c", "job": "registry::Other", "data": {} }).to_string());
        other.prepare(&HorizonConfig::default());
        assert_eq!(other.decoded["silenced"], false);
    }

    #[test]
    fn prepares_the_payload() {
        let config = HorizonConfig {
            silenced: vec!["app::jobs::Quiet".to_owned()],
            ..HorizonConfig::default()
        };
        let mut payload = JobPayload::new(json!({ "id": "abc", "job": "app::jobs::Quiet", "data": {} }).to_string());
        payload.prepare(&config);
        assert_eq!(payload.id(), "abc");
        assert_eq!(payload.display_name(), "app::jobs::Quiet");
        assert!(payload.is_silenced());
        assert_eq!(payload.decoded["type"], "job");
        assert!(payload.decoded["pushedAt"].as_str().unwrap().contains('.'));
        let reparsed = JobPayload::new(payload.value.clone());
        assert_eq!(reparsed.decoded, payload.decoded);
    }

    #[test]
    fn reads_retries_and_tags() {
        let payload = JobPayload::new(json!({ "id": "b", "retry_of": "a", "tags": ["first", 2] }).to_string());
        assert!(payload.is_retry());
        assert_eq!(payload.retry_of().as_deref(), Some("a"));
        assert_eq!(payload.tags(), ["first", "2"]);
        assert!(!JobPayload::new("not json").is_retry());
    }
}
