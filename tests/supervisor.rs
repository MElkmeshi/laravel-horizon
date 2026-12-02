//! A port of `SupervisorTest`, `AutoScalerTest` and `ProcessPoolTest` where they map: pools,
//! scaling, balancing and pausing, with fake worker processes.

use std::io;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use indexmap::IndexMap;
use laravel_horizon::supervisor::{AutoScaler, QueueLoad, Spawner, Supervisor, WorkerHandle};
use laravel_horizon::{AutoScalingStrategy, Balance, SupervisorOptions};

/// A fake worker that runs until it's terminated.
struct FakeWorker {
    running: Arc<AtomicBool>,
}

impl WorkerHandle for FakeWorker {
    fn pid(&self) -> Option<u32> {
        Some(1)
    }

    fn is_running(&mut self) -> bool {
        self.running.load(Ordering::SeqCst)
    }

    fn exited_successfully(&mut self) -> Option<bool> {
        (!self.is_running()).then_some(true)
    }

    fn terminate(&mut self) {
        self.running.store(false, Ordering::SeqCst);
    }

    fn kill(&mut self) {
        self.running.store(false, Ordering::SeqCst);
    }

    fn memory_usage(&self) -> Option<f64> {
        None
    }
}

#[derive(Clone, Default)]
struct Spawned {
    started: Arc<AtomicUsize>,
    queues: Arc<Mutex<Vec<String>>>,
}

fn spawner(spawned: &Spawned) -> Spawner {
    let spawned = spawned.clone();
    Arc::new(
        move |options: &SupervisorOptions| -> io::Result<Box<dyn WorkerHandle>> {
            spawned.started.fetch_add(1, Ordering::SeqCst);
            spawned.queues.lock().unwrap().push(options.queue.clone());
            Ok(Box::new(FakeWorker {
                running: Arc::new(AtomicBool::new(true)),
            }))
        },
    )
}

fn options(balance: Balance, queue: &str, max: u32) -> SupervisorOptions {
    let mut options = SupervisorOptions::new("host-abcd:supervisor-1", "redis", queue);
    options.balance = balance;
    options.max_processes = max;
    options
}

fn loads(entries: &[(&str, u64, f64)]) -> IndexMap<String, QueueLoad> {
    entries
        .iter()
        .map(|(queue, size, time)| {
            (
                (*queue).to_owned(),
                QueueLoad {
                    size: *size,
                    time: *time,
                },
            )
        })
        .collect()
}

#[test]
fn supervisor_without_balancing_has_one_pool_for_every_queue() {
    let spawned = Spawned::default();
    let mut supervisor = Supervisor::new(options(Balance::Off, "high,default", 3));
    assert_eq!(supervisor.pools.len(), 1);
    supervisor.scale(3, &spawner(&spawned));
    assert_eq!(supervisor.total_process_count(), 3);
    assert_eq!(*spawned.queues.lock().unwrap(), ["high,default"; 3]);
    let record = supervisor.record("host-abcd");
    assert_eq!(record.processes["redis:high,default"], 3);
    assert_eq!(record.status, "running");
    assert_eq!(record.options["balance"], "off");
}

#[test]
fn balancing_supervisor_has_a_pool_per_queue_and_scales_evenly() {
    let spawned = Spawned::default();
    let spawner = spawner(&spawned);
    let mut supervisor = Supervisor::new(options(Balance::Simple, "first,second", 4));
    assert_eq!(supervisor.pools.len(), 2);
    supervisor.scale(4, &spawner);
    assert_eq!(supervisor.pools[0].count(), 2);
    assert_eq!(supervisor.pools[1].count(), 2);

    // Scaling up above maxProcesses raises it, as PHP does...
    supervisor.scale(6, &spawner);
    assert_eq!(supervisor.options.max_processes, 6);
    assert_eq!(supervisor.total_process_count(), 6);

    // Scaling down terminates the oldest processes, which are pruned once they exit...
    supervisor.scale(2, &spawner);
    assert_eq!(supervisor.pools[0].count(), 1);
    supervisor.prune_terminating_processes();
    assert_eq!(supervisor.total_process_count(), 2);
}

#[test]
fn simple_balancing_splits_the_processes_evenly() {
    let supervisor = Supervisor::new(options(Balance::Simple, "first,second", 10));
    let workers =
        AutoScaler::number_of_workers_per_queue(&supervisor, &loads(&[("first", 20, 2000.0), ("second", 0, 0.0)]));
    assert_eq!(workers, [("first".to_owned(), 5.0), ("second".to_owned(), 5.0)]);
}

#[test]
fn auto_balancing_follows_the_time_to_clear() {
    let supervisor = Supervisor::new(options(Balance::Auto, "first,second", 10));
    let workers =
        AutoScaler::number_of_workers_per_queue(&supervisor, &loads(&[("first", 20, 2000.0), ("second", 10, 8000.0)]));
    assert_eq!(workers, [("first".to_owned(), 2.0), ("second".to_owned(), 8.0)]);
}

#[test]
fn auto_balancing_by_size_and_without_runtimes() {
    let mut by_size = options(Balance::Auto, "first,second", 10);
    by_size.auto_scaling_strategy = AutoScalingStrategy::Size;
    let supervisor = Supervisor::new(by_size);
    let workers =
        AutoScaler::number_of_workers_per_queue(&supervisor, &loads(&[("first", 30, 100.0), ("second", 10, 100.0)]));
    assert_eq!(workers, [("second".to_owned(), 2.5), ("first".to_owned(), 7.5)]);

    // Jobs without measured runtimes get every process, empty queues the minimum...
    let supervisor = Supervisor::new(options(Balance::Auto, "first,second", 10));
    let workers =
        AutoScaler::number_of_workers_per_queue(&supervisor, &loads(&[("first", 5, 0.0), ("second", 0, 0.0)]));
    assert_eq!(workers, [("second".to_owned(), 1.0), ("first".to_owned(), 10.0)]);
}

#[test]
fn scaling_without_balancing_follows_the_queue_size() {
    let supervisor = Supervisor::new(options(Balance::Off, "default", 5));
    let workers = AutoScaler::number_of_workers_per_queue(&supervisor, &loads(&[("default", 3, 30.0)]));
    assert_eq!(workers, [("default".to_owned(), 3.0)]);
    let workers = AutoScaler::number_of_workers_per_queue(&supervisor, &loads(&[("default", 100, 30.0)]));
    assert_eq!(workers, [("default".to_owned(), 5.0)]);
}

#[test]
fn the_auto_scaler_moves_at_most_balance_max_shift_per_loop() {
    let spawned = Spawned::default();
    let spawner = spawner(&spawned);
    let mut supervisor = Supervisor::new(options(Balance::Auto, "first,second", 10));
    supervisor.scale(2, &spawner);
    assert_eq!(supervisor.pools[0].count(), 1);

    let load = loads(&[("first", 20, 2000.0), ("second", 10, 8000.0)]);
    AutoScaler::scale(&mut supervisor, &load, &spawner);
    assert_eq!(supervisor.pools[0].count(), 2);
    assert_eq!(supervisor.pools[1].count(), 2);

    for _ in 0..10 {
        AutoScaler::scale(&mut supervisor, &load, &spawner);
        supervisor.prune_terminating_processes();
    }
    assert_eq!(supervisor.pools[0].count(), 2);
    assert_eq!(supervisor.pools[1].count(), 8);

    // With no work, the pools shrink to the minimum, one step at a time...
    let idle = loads(&[("first", 0, 0.0), ("second", 0, 0.0)]);
    AutoScaler::scale(&mut supervisor, &idle, &spawner);
    supervisor.prune_terminating_processes();
    assert_eq!(supervisor.pools[1].count(), 7);
    for _ in 0..10 {
        AutoScaler::scale(&mut supervisor, &idle, &spawner);
        supervisor.prune_terminating_processes();
    }
    assert_eq!(supervisor.pools[0].count(), 1);
    assert_eq!(supervisor.pools[1].count(), 1);
}

#[test]
fn pausing_stops_the_workers_and_continuing_starts_them_again() {
    let spawned = Spawned::default();
    let spawner = spawner(&spawned);
    let mut supervisor = Supervisor::new(options(Balance::Off, "default", 2));
    supervisor.scale(2, &spawner);
    assert_eq!(spawned.started.load(Ordering::SeqCst), 2);

    supervisor.pause();
    assert_eq!(supervisor.record("host").status, "paused");
    assert_eq!(supervisor.running_processes(), 0);
    // The pool keeps its size, so the dashboard still shows it...
    assert_eq!(supervisor.total_process_count(), 2);
    supervisor.pools[0].monitor(&spawner);
    assert_eq!(spawned.started.load(Ordering::SeqCst), 2);

    supervisor.resume();
    supervisor.pools[0].monitor(&spawner);
    assert_eq!(spawned.started.load(Ordering::SeqCst), 4);
    assert_eq!(supervisor.running_processes(), 2);

    supervisor.terminate();
    assert_eq!(supervisor.running_processes(), 0);
}
