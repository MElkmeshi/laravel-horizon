//! The package's settings: `config/horizon.php`.

use indexmap::IndexMap;
use laravel::config::Section;
use laravel::str::Str as _;
use serde::Serialize;

/// The package's settings: `config/horizon.php`, with the same environment variables and
/// defaults.
///
/// Change them in `src/app.rs`, as `config.section_mut::<HorizonConfig>()`:
///
/// ```ignore
/// use laravel_horizon::{Balance, HorizonConfig, SupervisorConfig};
///
/// Application::configure().with_config(|config, _| {
///     config
///         .section_mut::<HorizonConfig>()
///         .environment("production", [("supervisor-1", SupervisorConfig::new().max_processes(10))]);
/// })
/// ```
#[derive(Debug, Clone, Section)]
pub struct HorizonConfig {
    /// The name shown in the dashboard's title: `name`, `HORIZON_NAME`.
    #[env("HORIZON_NAME")]
    pub name: Option<String>,

    /// The subdomain the dashboard answers on: `domain`, `HORIZON_DOMAIN`.
    #[env("HORIZON_DOMAIN")]
    pub domain: Option<String>,

    /// The dashboard's path: `path`, `HORIZON_PATH`.
    #[env("HORIZON_PATH", default = "horizon")]
    pub path: String,

    /// The Redis connection Horizon keeps its data on: `use`.
    #[section(default = "default".to_owned())]
    pub use_connection: String,

    /// The prefix of every key Horizon stores: `prefix`, `HORIZON_PREFIX`. `None` uses the
    /// application's name as a slug with `_horizon:` after it, as PHP does.
    #[env("HORIZON_PREFIX")]
    pub prefix: Option<String>,

    /// The environment whose supervisors `horizon` starts: `env`, `HORIZON_ENV`. `None` uses the
    /// application's environment.
    #[env("HORIZON_ENV")]
    pub env: Option<String>,

    /// The seconds of waiting, per `connection:queue`, that count as a long wait: `waits`.
    #[section(default = IndexMap::from([("redis:default".to_owned(), 60)]))]
    pub waits: IndexMap<String, u64>,

    /// How many minutes Horizon keeps each list of jobs: `trim`.
    #[section(default = Trim::default())]
    pub trim: Trim,

    /// The names of the jobs that don't show among completed jobs: `silenced`.
    #[section(default = Vec::new())]
    pub silenced: Vec<String>,

    /// The tags whose jobs don't show among completed jobs: `silenced_tags`.
    #[section(default = Vec::new())]
    pub silenced_tags: Vec<String>,

    /// How many metric snapshots Horizon keeps per job and per queue:
    /// `metrics.trim_snapshots`.
    #[section(default = TrimSnapshots::default())]
    pub trim_snapshots: TrimSnapshots,

    /// How many seconds `horizon:snapshot` holds its lock: `metrics.snapshot_lock`.
    #[section(default = 300)]
    pub snapshot_lock: u64,

    /// Terminate the master supervisor without waiting for its workers: `fast_termination`.
    #[section(default = false)]
    pub fast_termination: bool,

    /// The megabytes the master supervisor may use before it restarts: `memory_limit`.
    #[section(default = 64)]
    pub memory_limit: u64,

    /// The settings each environment's supervisors start from: `defaults`.
    #[section(default = default_supervisors())]
    pub defaults: IndexMap<String, SupervisorConfig>,

    /// The supervisors of each environment, by environment pattern: `environments`.
    #[section(default = default_environments())]
    pub environments: IndexMap<String, IndexMap<String, SupervisorConfig>>,
}

impl HorizonConfig {
    /// Sets the supervisors of `environment`, replacing any it had.
    pub fn environment<S: Into<String>>(
        &mut self,
        environment: impl Into<String>,
        supervisors: impl IntoIterator<Item = (S, SupervisorConfig)>,
    ) -> &mut Self {
        self.environments.insert(
            environment.into(),
            supervisors
                .into_iter()
                .map(|(name, options)| (name.into(), options))
                .collect(),
        );
        self
    }

    /// Sets the defaults of the supervisor `name`, replacing any it had.
    pub fn default_supervisor(&mut self, name: impl Into<String>, options: SupervisorConfig) -> &mut Self {
        self.defaults.insert(name.into(), options);
        self
    }

    /// The prefix of Horizon's keys: `HORIZON_PREFIX`, or the application's name as a slug with
    /// `_horizon:` after it. An empty prefix is `horizon:`, as `Horizon::use()` makes it.
    #[must_use]
    pub fn key_prefix(&self, app_name: &str) -> String {
        let prefix = self.prefix.clone().unwrap_or_else(|| {
            let name = if app_name.is_empty() { "laravel" } else { app_name };
            format!("{}_horizon:", name.slug_with("_"))
        });
        if prefix.is_empty() {
            "horizon:".to_owned()
        } else {
            prefix
        }
    }
}

/// How many minutes Horizon keeps each list of jobs: `trim`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct Trim {
    /// `trim.recent`.
    pub recent: u64,
    /// `trim.pending`.
    pub pending: u64,
    /// `trim.completed`, which silenced jobs use too.
    pub completed: u64,
    /// `trim.recent_failed`.
    pub recent_failed: u64,
    /// `trim.failed`.
    pub failed: u64,
    /// `trim.monitored`.
    pub monitored: u64,
}

impl Default for Trim {
    fn default() -> Self {
        Self {
            recent: 60,
            pending: 60,
            completed: 60,
            recent_failed: 10080,
            failed: 10080,
            monitored: 10080,
        }
    }
}

/// How many metric snapshots Horizon keeps: `metrics.trim_snapshots`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct TrimSnapshots {
    /// `trim_snapshots.job`.
    pub job: u64,
    /// `trim_snapshots.queue`.
    pub queue: u64,
}

impl Default for TrimSnapshots {
    fn default() -> Self {
        Self { job: 24, queue: 24 }
    }
}

/// How a supervisor shares its processes among its queues: the `balance` option.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Balance {
    /// `false`: one pool of processes works every queue in order.
    #[default]
    Off,
    /// `simple`: the processes are split evenly among the queues.
    Simple,
    /// `auto`: the processes move to the queues with the most work.
    Auto,
}

impl Balance {
    /// The option's value as PHP stores it: `off`, `simple` or `auto`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::Simple => "simple",
            Self::Auto => "auto",
        }
    }
}

/// How `auto` balancing measures a queue's work: the `autoScalingStrategy` option.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AutoScalingStrategy {
    /// `time`: by the time the queue's jobs take to clear.
    #[default]
    Time,
    /// `size`: by the number of jobs on the queue.
    Size,
    /// `log`: by the logarithm of the number of jobs on the queue.
    Log,
}

impl AutoScalingStrategy {
    /// The option's value as PHP stores it.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Time => "time",
            Self::Size => "size",
            Self::Log => "log",
        }
    }
}

/// One supervisor's options in `defaults` or `environments`. Options left `None` come from the
/// supervisor's defaults, as `array_replace_recursive` does in PHP.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SupervisorConfig {
    /// `connection`: the queue connection.
    pub connection: Option<String>,
    /// `queue`: the queues, in priority order.
    pub queue: Option<Vec<String>>,
    /// `balance`: `simple`, `auto` or `false`.
    pub balance: Option<Balance>,
    /// `autoScalingStrategy`.
    pub auto_scaling_strategy: Option<AutoScalingStrategy>,
    /// `minProcesses`.
    pub min_processes: Option<u32>,
    /// `maxProcesses`.
    pub max_processes: Option<u32>,
    /// `balanceMaxShift`.
    pub balance_max_shift: Option<u32>,
    /// `balanceCooldown`, in seconds.
    pub balance_cooldown: Option<u64>,
    /// `maxTime`, in seconds; 0 is no limit.
    pub max_time: Option<u64>,
    /// `maxJobs`; 0 is no limit.
    pub max_jobs: Option<u64>,
    /// `memory`, in megabytes.
    pub memory: Option<u64>,
    /// `tries`.
    pub tries: Option<u32>,
    /// `timeout`, in seconds.
    pub timeout: Option<u64>,
    /// `sleep`, in seconds.
    pub sleep: Option<u64>,
    /// `nice`.
    pub nice: Option<i32>,
}

macro_rules! setters {
    ($($(#[$doc:meta])* $name:ident: $type:ty),* $(,)?) => {
        $(
            $(#[$doc])*
            #[must_use]
            pub fn $name(mut self, value: $type) -> Self {
                self.$name = Some(value);
                self
            }
        )*
    };
}

impl SupervisorConfig {
    /// Options that set nothing, so every option comes from the defaults.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets `connection`.
    #[must_use]
    pub fn connection(mut self, connection: impl Into<String>) -> Self {
        self.connection = Some(connection.into());
        self
    }

    /// Sets `queue`.
    #[must_use]
    pub fn queue<S: Into<String>>(mut self, queues: impl IntoIterator<Item = S>) -> Self {
        self.queue = Some(queues.into_iter().map(Into::into).collect());
        self
    }

    setters! {
        /// Sets `balance`.
        balance: Balance,
        /// Sets `autoScalingStrategy`.
        auto_scaling_strategy: AutoScalingStrategy,
        /// Sets `minProcesses`.
        min_processes: u32,
        /// Sets `maxProcesses`.
        max_processes: u32,
        /// Sets `balanceMaxShift`.
        balance_max_shift: u32,
        /// Sets `balanceCooldown`, in seconds.
        balance_cooldown: u64,
        /// Sets `maxTime`, in seconds.
        max_time: u64,
        /// Sets `maxJobs`.
        max_jobs: u64,
        /// Sets `memory`, in megabytes.
        memory: u64,
        /// Sets `tries`.
        tries: u32,
        /// Sets `timeout`, in seconds.
        timeout: u64,
        /// Sets `sleep`, in seconds.
        sleep: u64,
        /// Sets `nice`.
        nice: i32,
    }

    /// These options, with each one left `None` taken from `defaults`.
    #[must_use]
    pub fn merged_over(&self, defaults: &Self) -> Self {
        macro_rules! pick {
            ($($field:ident),*) => {
                Self { $($field: self.$field.clone().or_else(|| defaults.$field.clone())),* }
            };
        }
        pick!(
            connection,
            queue,
            balance,
            auto_scaling_strategy,
            min_processes,
            max_processes,
            balance_max_shift,
            balance_cooldown,
            max_time,
            max_jobs,
            memory,
            tries,
            timeout,
            sleep,
            nice
        )
    }
}

fn default_supervisors() -> IndexMap<String, SupervisorConfig> {
    IndexMap::from([(
        "supervisor-1".to_owned(),
        SupervisorConfig::new()
            .connection("redis")
            .queue(["default"])
            .balance(Balance::Auto)
            .auto_scaling_strategy(AutoScalingStrategy::Time)
            .max_processes(1)
            .max_time(0)
            .max_jobs(0)
            .memory(128)
            .tries(1)
            .timeout(60)
            .nice(0),
    )])
}

fn default_environments() -> IndexMap<String, IndexMap<String, SupervisorConfig>> {
    IndexMap::from([
        (
            "production".to_owned(),
            IndexMap::from([(
                "supervisor-1".to_owned(),
                SupervisorConfig::new()
                    .max_processes(10)
                    .balance_max_shift(1)
                    .balance_cooldown(3),
            )]),
        ),
        (
            "local".to_owned(),
            IndexMap::from([("supervisor-1".to_owned(), SupervisorConfig::new().max_processes(3))]),
        ),
    ])
}

/// The application's settings, or the defaults outside an application.
pub(crate) fn current() -> HorizonConfig {
    if laravel::context::Context::current().is_none() {
        return HorizonConfig::default();
    }

    laravel::config().get::<HorizonConfig>().cloned().unwrap_or_default()
}

/// The prefix of Horizon's keys in the current application.
pub(crate) fn prefix() -> String {
    let name = if laravel::context::Context::current().is_some() {
        laravel::config().app.name.clone()
    } else {
        String::new()
    };
    current().key_prefix(&name)
}
