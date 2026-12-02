//! The `horizon` commands: `horizon`, `horizon:status`, `horizon:pause`, `horizon:continue`,
//! `horizon:terminate`, `horizon:clear`, `horizon:snapshot`, `horizon:list` and
//! `horizon:clear-metrics`.

use std::time::Duration;

use laravel::console::{Console, command};

use crate::repositories::jobs::JobRepository;
use crate::repositories::metrics::MetricsRepository;
use crate::repositories::supervisors::{MasterRecord, MasterSupervisorRepository};
use crate::supervisor::{self, MasterSupervisor, Signal, send_signal};

const TERMINATE_WAIT: &str = "horizon:terminate:wait";

/// Start a master supervisor in the foreground
#[command("horizon", long_running)]
pub async fn horizon(
    /// The environment name
    #[arg(long)]
    environment: Option<String>,
    console: &mut Console,
) -> laravel::Result<u8> {
    let masters = MasterSupervisorRepository::current()?;
    if masters.find(&supervisor::name()).await?.is_some() {
        console.warn("A master supervisor is already running on this machine.");
        return Ok(0);
    }
    let config = crate::config::current();
    let environment = environment
        .or_else(|| config.env.clone())
        .unwrap_or_else(|| laravel::config().app.env.as_str().to_owned());

    let mut master = MasterSupervisor::new(environment, crate::spawner());
    master.deploy(&config)?;
    console.info("Horizon started successfully.");

    run(&mut master, &config, console).await
}

/// The master's loop, until a signal or the memory limit stops it: `monitor()` and
/// `ListensForSignals`.
#[cfg(unix)]
async fn run(
    master: &mut MasterSupervisor,
    config: &crate::HorizonConfig,
    console: &mut Console,
) -> laravel::Result<u8> {
    use tokio::signal::unix::{SignalKind, signal};

    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    let mut restart = signal(SignalKind::user_defined1())?;
    let mut pause = signal(SignalKind::user_defined2())?;
    let mut resume = signal(SignalKind::from_raw(libc::SIGCONT))?;
    master.persist().await?;
    let mut ticker = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            _ = interrupt.recv() => {
                console.info("Shutting down.");
                return finish(master, config, 0).await;
            }
            _ = terminate.recv() => return finish(master, config, 0).await,
            _ = restart.recv() => master.restart(),
            _ = pause.recv() => master.pause(),
            _ = resume.recv() => master.resume(),
            _ = ticker.tick() => match master.loop_once(config).await {
                Ok(Some(status)) => return finish(master, config, status).await,
                Ok(None) => {}
                Err(error) => {
                    console.error(format!("Horizon's loop failed: {error}"));
                    tracing::error!(error = %error, "Horizon's loop failed");
                }
            },
        }
    }
}

#[cfg(not(unix))]
async fn run(
    _master: &mut MasterSupervisor,
    _config: &crate::HorizonConfig,
    console: &mut Console,
) -> laravel::Result<u8> {
    console.error("Horizon needs a Unix system: it manages its workers with signals.");
    Ok(1)
}

/// `terminate()`: waits for the workers unless `fast_termination` is on and
/// `horizon:terminate --wait` didn't ask to.
async fn finish(master: &mut MasterSupervisor, config: &crate::HorizonConfig, status: u8) -> laravel::Result<u8> {
    let wait = if config.fast_termination {
        let wait = laravel::cache::get::<bool>(TERMINATE_WAIT)
            .await
            .ok()
            .flatten()
            .unwrap_or(false);
        let _ = laravel::cache::forget(TERMINATE_WAIT).await;
        wait
    } else {
        true
    };
    master.terminate(wait).await?;
    Ok(status)
}

/// The masters on this machine: those whose name starts with the hostname's slug.
async fn local_masters() -> laravel::Result<Vec<MasterRecord>> {
    let basename = supervisor::basename();
    Ok(MasterSupervisorRepository::current()?
        .all()
        .await?
        .into_iter()
        .filter(|master| master.name.starts_with(&basename))
        .collect())
}

async fn signal_masters(console: &mut Console, signal: Signal, name: &str, none: &str) -> laravel::Result<()> {
    let masters = local_masters().await?;
    if masters.is_empty() {
        console.info(none);
        return Ok(());
    }
    console.info(format!("Sending {name} signal to processes."));
    for master in masters {
        let delivered = master.pid.parse().is_ok_and(|pid| send_signal(pid, signal));
        if delivered {
            console.success(format!("Process: {}", master.pid));
        } else {
            console.error(format!(
                "Failed to kill process: {} ({})",
                master.pid,
                std::io::Error::last_os_error()
            ));
        }
    }
    console.new_line();
    Ok(())
}

/// Get the current status of Horizon
#[command("horizon:status")]
pub async fn status(console: &mut Console) -> laravel::Result<u8> {
    let masters = MasterSupervisorRepository::current()?.all().await?;
    if masters.is_empty() {
        console.error("Horizon is inactive.");
        return Ok(2);
    }
    if masters.iter().any(|master| master.status == "paused") {
        console.warn("Horizon is paused.");
        return Ok(1);
    }
    console.info("Horizon is running.");
    Ok(0)
}

/// Pause the master supervisor
#[command("horizon:pause")]
pub async fn pause(console: &mut Console) -> laravel::Result<()> {
    signal_masters(console, Signal::Pause, "USR2", "No processes to pause.").await
}

/// Instruct the master supervisor to continue processing jobs
#[command("horizon:continue")]
pub async fn resume(console: &mut Console) -> laravel::Result<()> {
    signal_masters(console, Signal::Continue, "CONT", "No processes to continue.").await
}

/// Terminate the master supervisor so it can be restarted
#[command("horizon:terminate")]
pub async fn terminate(
    /// Wait for all workers to terminate
    #[arg(long)]
    wait: bool,
    console: &mut Console,
) -> laravel::Result<()> {
    let forever = laravel::time::SignedDuration::from_hours(10 * 365 * 24);
    if crate::config::current().fast_termination {
        laravel::cache::put(TERMINATE_WAIT, wait, forever).await?;
    }
    signal_masters(console, Signal::Terminate, "TERM", "No processes to terminate.").await?;
    // What `queue:restart` stores, so plain `queue:work` workers restart too...
    laravel::cache::put("laravel:queue-restart", laravel::str::uuid7().to_string(), forever).await?;
    Ok(())
}

/// Delete all of the jobs from the specified queue
#[command("horizon:clear")]
pub async fn clear(
    /// The name of the queue connection
    connection: Option<String>,
    /// The name of the queue to clear
    #[arg(long)]
    queue: Option<String>,
    /// Force the operation to run when in production
    #[arg(long)]
    force: bool,
    console: &mut Console,
) -> laravel::Result<u8> {
    if laravel::config().app.env.is_production()
        && !force
        && !console
            .confirm("Are you sure you want to run this command?")
            .default(false)
            .await?
    {
        return Ok(1);
    }
    let config = crate::config::current();
    let connection = connection.unwrap_or_else(|| {
        config
            .defaults
            .values()
            .next()
            .and_then(|supervisor| supervisor.connection.clone())
            .unwrap_or_else(|| "redis".to_owned())
    });
    let queue = queue.unwrap_or_else(|| supervisor::default_queue(&connection));
    JobRepository::current()?.purge(&queue).await?;
    let count = crate::clear_queue(&connection, &queue).await?;
    console.info(format!("Cleared {count} jobs from the [{queue}] queue."));
    Ok(0)
}

/// Store a snapshot of the queue metrics
#[command("horizon:snapshot")]
pub async fn snapshot(console: &mut Console) -> laravel::Result<()> {
    let seconds = crate::config::current().snapshot_lock.saturating_sub(30).max(1);
    let store = crate::store::Store::current()?;
    let acquired: Option<String> = store
        .command("SET", "metrics:snapshot")
        .arg(1)
        .arg("EX")
        .arg(seconds)
        .arg("NX")
        .await?;
    if acquired.is_some() {
        MetricsRepository::current()?.snapshot().await?;
        console.info("Metrics snapshot stored successfully.");
    }
    Ok(())
}

/// List all of the deployed machines
#[command("horizon:list")]
pub async fn list(console: &mut Console) -> laravel::Result<()> {
    let masters = MasterSupervisorRepository::current()?.all().await?;
    if masters.is_empty() {
        console.info("No machines are running.");
        return Ok(());
    }
    console.new_line();
    console.table(
        ["Name", "PID", "Supervisors", "Status"],
        masters.into_iter().map(|master| {
            let supervisors = if master.supervisors.is_empty() {
                "None".to_owned()
            } else {
                master
                    .supervisors
                    .iter()
                    .map(|supervisor| supervisor.split_once(':').map_or(supervisor.as_str(), |(_, name)| name))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            [master.name, master.pid, supervisors, master.status]
        }),
    );
    console.new_line();
    Ok(())
}

/// Delete metrics for all jobs and queues
#[command("horizon:clear-metrics")]
pub async fn clear_metrics(console: &mut Console) -> laravel::Result<()> {
    MetricsRepository::current()?.clear().await?;
    console.info("Metrics cleared successfully.");
    Ok(())
}
