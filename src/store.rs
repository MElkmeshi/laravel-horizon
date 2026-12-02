//! The Redis connection Horizon keeps its data on: the `horizon` connection PHP configures from
//! `config('horizon.use')`, with every key under `config('horizon.prefix')`.

use laravel::redis::Connection;
use laravel::redis::client::FromRedisValue;

use crate::config::HorizonConfig;

/// A handle on Horizon's Redis connection, which puts its prefix before every key.
#[derive(Clone, Debug)]
pub(crate) struct Store {
    pub(crate) connection: Connection,
    pub(crate) prefix: String,
}

impl Store {
    /// The store of the current application.
    pub(crate) fn current() -> laravel::Result<Self> {
        let config = crate::config::current();
        Self::of(&config, &crate::config::prefix())
    }

    pub(crate) fn of(config: &HorizonConfig, prefix: &str) -> laravel::Result<Self> {
        Ok(Self {
            connection: laravel::redis::connection(&config.use_connection)?,
            prefix: prefix.to_owned(),
        })
    }

    pub(crate) fn key(&self, key: &str) -> String {
        format!("{}{key}", self.prefix)
    }

    /// Starts the command `name` on `key`, prefixed.
    pub(crate) fn command<T>(&self, name: &str, key: &str) -> laravel::redis::PendingCommand<T> {
        self.connection.command::<T>(name).arg(self.key(key))
    }

    /// Sends the commands `build` adds in one round trip.
    pub(crate) async fn pipeline<T: FromRedisValue>(&self, build: impl FnOnce(&mut Pipe<'_>)) -> laravel::Result<T> {
        let prefix = self.prefix.clone();
        self.connection
            .pipeline(|pipeline| {
                let mut pipe = Pipe {
                    pipeline,
                    prefix: &prefix,
                };
                build(&mut pipe);
            })
            .await
    }
}

/// A pipeline whose commands put Horizon's prefix before their first key.
pub(crate) struct Pipe<'a> {
    pipeline: &'a mut laravel::redis::client::Pipeline,
    prefix: &'a str,
}

impl Pipe<'_> {
    /// Adds `name key args...`, whose result is kept.
    pub(crate) fn cmd(&mut self, name: &str, key: &str) -> &mut laravel::redis::client::Pipeline {
        self.pipeline.cmd(name).arg(format!("{}{key}", self.prefix))
    }
}

/// `microtime(true)` as PHP writes it into Redis.
pub(crate) fn microtime() -> f64 {
    timestamp().as_microsecond() as f64 / 1_000_000.0
}

/// [`microtime`] as a string with four decimals, as PHP's float to string gives it.
pub(crate) fn microtime_string() -> String {
    format!("{:.4}", microtime())
}

/// Seconds since the Unix epoch.
pub(crate) fn now() -> i64 {
    timestamp().as_second()
}

/// The application's clock, which tests may travel, or the system's outside an application.
pub(crate) fn timestamp() -> laravel::time::Timestamp {
    if laravel::context::Context::current().is_some() {
        laravel::now().timestamp()
    } else {
        laravel::time::Timestamp::now()
    }
}
