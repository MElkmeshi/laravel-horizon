//! A small application to try Horizon with real worker processes:
//!
//! ```shell
//! REDIS_URL=redis://127.0.0.1:6379 cargo run --example horizon_demo -- demo:dispatch 20
//! REDIS_URL=redis://127.0.0.1:6379 cargo run --example horizon_demo -- horizon
//! ```

use std::process::ExitCode;

use laravel::Application;
use laravel::config::queue::FailedJobs;
use laravel::console::{Console, clap};
use laravel::queue::{Queueable, job};
use laravel_horizon::{Balance, HorizonServiceProvider, SupervisorConfig};

#[derive(Queueable)]
pub struct Resize {
    pub image: i64,
}

#[job]
impl Resize {
    async fn handle(self) -> laravel::Result<()> {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        Ok(())
    }
}

/// Push jobs onto the `images` and `default` queues.
#[derive(clap::Parser)]
#[command(name = "demo:dispatch")]
struct Dispatch {
    /// How many jobs to push.
    count: i64,
}

#[laravel::console::command]
impl Dispatch {
    async fn handle(self, console: &mut Console) -> laravel::Result<()> {
        for image in 0..self.count {
            let queue = if image % 2 == 0 { "images" } else { "default" };
            Resize { image }
                .dispatch()
                .on_connection("redis")
                .on_queue(queue)
                .await?;
        }
        console.success(format!("{} jobs pushed.", self.count));
        Ok(())
    }
}

fn main() -> ExitCode {
    Application::configure()
        .with_config(|config, _| {
            config.queue.failed = FailedJobs::Discard;
        })
        .with_commands(|commands, _| {
            commands.add::<Dispatch>();
        })
        .with_providers(|providers| {
            providers.add(HorizonServiceProvider::new().configure(|config| {
                config.environments.clear();
                config.environment(
                    "*",
                    [(
                        "supervisor-1",
                        SupervisorConfig::new()
                            .queue(["images", "default"])
                            .balance(Balance::Auto)
                            .min_processes(1)
                            .max_processes(4)
                            .balance_cooldown(1),
                    )],
                );
            }));
        })
        .run()
}
