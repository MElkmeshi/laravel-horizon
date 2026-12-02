//! `SupervisorOptions` and `ProvisioningPlan`: a supervisor's settings, and the supervisors an
//! environment starts.

use indexmap::IndexMap;
use serde_json::{Value, json};

use crate::config::{AutoScalingStrategy, Balance, HorizonConfig, SupervisorConfig};

/// A supervisor's settings: `SupervisorOptions`.
#[derive(Debug, Clone, PartialEq)]
pub struct SupervisorOptions {
    /// `{master}:{supervisor}`.
    pub name: String,
    /// The queue connection.
    pub connection: String,
    /// The queues, comma separated, in priority order.
    pub queue: String,
    /// `balance`.
    pub balance: Balance,
    /// `autoScalingStrategy`.
    pub auto_scaling_strategy: AutoScalingStrategy,
    /// `maxProcesses`.
    pub max_processes: u32,
    /// `minProcesses`.
    pub min_processes: u32,
    /// `balanceCooldown`, in seconds.
    pub balance_cooldown: u64,
    /// `balanceMaxShift`.
    pub balance_max_shift: u32,
    /// `maxTime`, in seconds; 0 is no limit.
    pub max_time: u64,
    /// `maxJobs`; 0 is no limit.
    pub max_jobs: u64,
    /// `memory`, in megabytes.
    pub memory: u64,
    /// `timeout`, in seconds.
    pub timeout: u64,
    /// `sleep`, in seconds.
    pub sleep: u64,
    /// `maxTries`, from the `tries` option.
    pub max_tries: u32,
    /// `nice`.
    pub nice: i32,
}

impl SupervisorOptions {
    /// Options with PHP's defaults: one process, `balance` off, 128 MB, a 60 second timeout.
    #[must_use]
    pub fn new(name: impl Into<String>, connection: impl Into<String>, queue: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            connection: connection.into(),
            queue: queue.into(),
            balance: Balance::Off,
            auto_scaling_strategy: AutoScalingStrategy::Time,
            max_processes: 1,
            min_processes: 1,
            balance_cooldown: 3,
            balance_max_shift: 1,
            max_time: 0,
            max_jobs: 0,
            memory: 128,
            timeout: 60,
            sleep: 3,
            max_tries: 0,
            nice: 0,
        }
    }

    /// A copy working only `queue`: `withQueue()`.
    #[must_use]
    pub fn with_queue(&self, queue: &str) -> Self {
        Self {
            queue: queue.to_owned(),
            ..self.clone()
        }
    }

    /// Whether the supervisor keeps a pool per queue: `balancing()`.
    #[must_use]
    pub fn balancing(&self) -> bool {
        matches!(self.balance, Balance::Simple | Balance::Auto)
    }

    /// Whether the pools follow the work: `autoScaling()`.
    #[must_use]
    pub fn auto_scaling(&self) -> bool {
        self.balance != Balance::Simple
    }

    /// The queues, in priority order.
    #[must_use]
    pub fn queues(&self) -> Vec<String> {
        self.queue
            .split(',')
            .filter(|queue| !queue.is_empty())
            .map(str::to_owned)
            .collect()
    }

    /// `toArray()`, as the dashboard reads it.
    #[must_use]
    pub fn to_json(&self) -> Value {
        json!({
            "balance": self.balance.as_str(),
            "connection": self.connection,
            "queue": self.queue,
            "backoff": 0,
            "force": false,
            "maxProcesses": self.max_processes,
            "minProcesses": self.min_processes,
            "maxTries": self.max_tries,
            "maxTime": self.max_time,
            "maxJobs": self.max_jobs,
            "memory": self.memory,
            "nice": self.nice,
            "name": self.name,
            "workersName": "default",
            "sleep": self.sleep,
            "timeout": self.timeout,
            "balanceCooldown": self.balance_cooldown,
            "balanceMaxShift": self.balance_max_shift,
            "parentId": std::process::id(),
            "rest": 0,
            "autoScalingStrategy": self.auto_scaling_strategy.as_str(),
            "json": false,
        })
    }

    /// The options of `supervisor` under `master`, from a merged [`SupervisorConfig`]:
    /// `ProvisioningPlan::convert()`.
    ///
    /// # Errors
    ///
    /// Fails when `minProcesses` is below 1, as PHP does.
    pub fn from_config(
        master: &str,
        supervisor: &str,
        config: &SupervisorConfig,
        default_queue: impl FnOnce(&str) -> String,
    ) -> laravel::Result<Self> {
        if config.min_processes.is_some_and(|min| min < 1) {
            return Err(laravel::Error::msg(format!(
                "The value of [{supervisor}.minProcesses] must be greater than 0."
            )));
        }
        let connection = config.connection.clone().unwrap_or_else(|| "redis".to_owned());
        let queue = match &config.queue {
            Some(queues) if !queues.is_empty() => queues.join(","),
            _ => default_queue(&connection),
        };
        let mut options = Self::new(format!("{master}:{supervisor}"), connection, queue);
        macro_rules! set {
            ($($field:ident => $target:ident),*) => {
                $(if let Some(value) = config.$field.clone() {
                    options.$target = value;
                })*
            };
        }
        set!(
            balance => balance,
            auto_scaling_strategy => auto_scaling_strategy,
            min_processes => min_processes,
            max_processes => max_processes,
            balance_cooldown => balance_cooldown,
            balance_max_shift => balance_max_shift,
            max_time => max_time,
            max_jobs => max_jobs,
            memory => memory,
            timeout => timeout,
            sleep => sleep,
            tries => max_tries,
            nice => nice
        );
        Ok(options)
    }
}

/// The supervisors each environment starts: `ProvisioningPlan`.
#[derive(Debug, Clone)]
pub struct ProvisioningPlan {
    /// The master supervisor's name.
    pub master: String,
    /// Each environment's supervisors, with the defaults applied.
    pub plan: IndexMap<String, IndexMap<String, SupervisorConfig>>,
}

impl ProvisioningPlan {
    /// The plan of `config` for the master supervisor `master`: `ProvisioningPlan::get()`.
    #[must_use]
    pub fn get(master: &str, config: &HorizonConfig) -> Self {
        let plan = config
            .environments
            .iter()
            .map(|(environment, supervisors)| {
                let supervisors = supervisors
                    .iter()
                    .map(|(name, options)| {
                        let merged = config
                            .defaults
                            .get(name)
                            .map_or_else(|| options.clone(), |defaults| options.merged_over(defaults));
                        (name.clone(), merged)
                    })
                    .collect();
                (environment.clone(), supervisors)
            })
            .collect();
        Self {
            master: master.to_owned(),
            plan,
        }
    }

    /// The environments the plan has.
    #[must_use]
    pub fn environments(&self) -> Vec<String> {
        self.plan.keys().cloned().collect()
    }

    /// The supervisors of the first environment pattern that matches `environment`, as
    /// `deploy()` picks them with `Str::is()`.
    #[must_use]
    pub fn supervisors_for(&self, environment: &str) -> Option<&IndexMap<String, SupervisorConfig>> {
        self.plan
            .iter()
            .find(|(pattern, _)| str_is(pattern, environment))
            .map(|(_, supervisors)| supervisors)
    }

    /// The options of the supervisors `deploy()` starts in `environment`: those with
    /// `maxProcesses` above 0.
    ///
    /// # Errors
    ///
    /// Fails when a supervisor's `minProcesses` is below 1.
    pub fn deploy(
        &self,
        environment: &str,
        default_queue: impl Fn(&str) -> String,
    ) -> laravel::Result<Vec<SupervisorOptions>> {
        let Some(supervisors) = self.supervisors_for(environment) else {
            return Ok(Vec::new());
        };
        let mut deployed = Vec::new();
        for (name, config) in supervisors {
            let options = SupervisorOptions::from_config(&self.master, name, config, &default_queue)?;
            if options.max_processes > 0 {
                deployed.push(options);
            }
        }
        Ok(deployed)
    }
}

/// `Str::is()`: whether `value` matches `pattern`, where `*` matches anything.
pub(crate) fn str_is(pattern: &str, value: &str) -> bool {
    if pattern == value {
        return true;
    }
    let parts: Vec<&str> = pattern.split('*').collect();
    if parts.len() == 1 {
        return false;
    }
    let mut rest = value;
    for (index, part) in parts.iter().enumerate() {
        if index == 0 {
            let Some(stripped) = rest.strip_prefix(part) else {
                return false;
            };
            rest = stripped;
        } else if index == parts.len() - 1 {
            return rest.ends_with(part);
        } else if let Some(position) = rest.find(part) {
            rest = &rest[position + part.len()..];
        } else {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn str_is_matches_wildcards() {
        assert!(str_is("production", "production"));
        assert!(str_is("prod*", "production"));
        assert!(str_is("*", "local"));
        assert!(str_is("*-staging", "eu-staging"));
        assert!(!str_is("prod*", "local"));
        assert!(!str_is("production", "prod"));
    }

    #[test]
    fn the_plan_applies_the_defaults() {
        let config = HorizonConfig::default();
        let plan = ProvisioningPlan::get("host-abcd", &config);
        let deployed = plan.deploy("production", |_| "default".to_owned()).unwrap();
        assert_eq!(deployed.len(), 1);
        let options = &deployed[0];
        assert_eq!(options.name, "host-abcd:supervisor-1");
        assert_eq!(options.connection, "redis");
        assert_eq!(options.queue, "default");
        assert_eq!(options.balance, Balance::Auto);
        assert_eq!(options.max_processes, 10);
        assert_eq!(options.min_processes, 1);
        assert_eq!(options.max_tries, 1);
        assert_eq!(options.memory, 128);
        assert!(plan.deploy("staging", |_| "default".to_owned()).unwrap().is_empty());
    }

    #[test]
    fn min_processes_must_be_positive() {
        let mut config = HorizonConfig::default();
        config.environment("local", [("supervisor-1", SupervisorConfig::new().min_processes(0))]);
        let plan = ProvisioningPlan::get("host", &config);
        let error = plan.deploy("local", |_| "default".to_owned()).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("The value of [supervisor-1.minProcesses] must be greater than 0.")
        );
    }

    #[test]
    fn supervisors_without_processes_are_not_deployed() {
        let mut config = HorizonConfig::default();
        config.environment("local", [("supervisor-1", SupervisorConfig::new().max_processes(0))]);
        let plan = ProvisioningPlan::get("host", &config);
        assert!(plan.deploy("local", |_| "default".to_owned()).unwrap().is_empty());
    }
}
