//! The service provider: `HorizonServiceProvider` and `HorizonApplicationServiceProvider`.

use std::sync::Arc;

use laravel::config::{Config, Env};
use laravel::container::Registrar;
use laravel::event::Event;
use laravel::foundation::ServiceProvider;
use laravel::queue::events::{JobFailed, JobProcessed};
use laravel::redis::RedisManager;
use serde_json::Value;

use crate::config::HorizonConfig;
use crate::queue::HorizonRedisQueue;
use crate::supervisor::Spawner;

type Setting = Arc<dyn Fn(&mut HorizonConfig) + Send + Sync>;

/// Registers the [`HorizonConfig`] section, Horizon's `redis` queue driver, the listeners that
/// record jobs and metrics, the dashboard and the `horizon` commands:
///
/// ```ignore
/// Application::configure()
///     .with_providers(|providers| {
///         providers.add(
///             HorizonServiceProvider::new()
///                 .auth(|request| Box::pin(async move { request.headers.contains_key("x-admin") })),
///         );
///     })
/// ```
#[derive(Clone, Default)]
pub struct HorizonServiceProvider {
    settings: Vec<Setting>,
    auth: Option<crate::http::AuthUsing>,
    tags: Vec<crate::payload::TagsUsing>,
    spawner: Option<Spawner>,
}

impl HorizonServiceProvider {
    /// Creates the provider.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Who may open the dashboard: `Horizon::auth()`. Without it, only the `local` environment
    /// may.
    #[must_use]
    pub fn auth(
        mut self,
        auth: impl Fn(&http::request::Parts) -> futures_util::future::BoxFuture<'_, bool> + Send + Sync + 'static,
    ) -> Self {
        self.auth = Some(Arc::new(auth));
        self
    }

    /// Adds tags to jobs as they're pushed, from the job's name and data: a job's `tags()`
    /// method in PHP.
    #[must_use]
    pub fn tags(mut self, tags: impl Fn(&str, &Value) -> Vec<String> + Send + Sync + 'static) -> Self {
        self.tags.push(Arc::new(tags));
        self
    }

    /// Changes the settings: `config/horizon.php`.
    #[must_use]
    pub fn configure(mut self, setting: impl Fn(&mut HorizonConfig) + Send + Sync + 'static) -> Self {
        self.settings.push(Arc::new(setting));
        self
    }

    /// Starts worker processes with `spawner` instead of the application's binary running
    /// `queue:work`: `WorkerCommandString::$command`.
    #[must_use]
    pub fn spawn_workers_with(mut self, spawner: Spawner) -> Self {
        self.spawner = Some(spawner);
        self
    }
}

impl ServiceProvider for HorizonServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.discover(env!("CARGO_CRATE_NAME"), env);
        let section = config.section_mut::<HorizonConfig>();
        for setting in &self.settings {
            setting(section);
        }
    }

    fn register(&self, app: &mut Registrar) {
        app.discover(env!("CARGO_CRATE_NAME"));
        if let Some(auth) = &self.auth {
            crate::http::set_auth_using(auth.clone());
        }
        for tags in &self.tags {
            crate::payload::add_tagger(tags.clone());
        }
        if let Some(spawner) = &self.spawner {
            crate::set_spawner(spawner.clone());
        }
        let config = app.config().section::<HorizonConfig>().clone();
        let prefix = config.key_prefix(&app.config().app.name);

        let driver_config = config.clone();
        app.queue().extend("redis", move |app, definition| {
            let config = driver_config.clone();
            let prefix = prefix.clone();
            async move {
                let redis = app.resolve::<RedisManager>().await?;
                HorizonRedisQueue::new(&redis, &definition, config, prefix)
            }
        });

        app.events()
            .listen(async |event: Event<JobProcessed>| crate::listeners::on_job_processed(event).await)
            .listen(async |event: Event<JobFailed>| crate::listeners::on_job_failed(event).await);

        app.routing().web(move |route| crate::http::routes(route, &config));
    }
}
