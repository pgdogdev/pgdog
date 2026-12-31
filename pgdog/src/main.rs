//!
//! PgDog, modern PostgreSQL proxy, pooler and database sharder.
//!
//! (c) 2027 PgDog, Inc.
//! License: AGPL-3.0
//!
//!
#![allow(clippy::len_without_is_empty)]
#![allow(clippy::result_unit_err)]
#![deny(clippy::print_stdout)]
#![allow(clippy::enum_variant_names)]
#![warn(clippy::large_futures)]
#![warn(clippy::unnecessary_wraps)]
#![warn(clippy::clone_on_ref_ptr)]
#![warn(clippy::needless_pass_by_ref_mut)]

use std::process::exit;
use std::time::Duration;

use backend::databases;
use clap::Parser;
use cli::Commands;
use config::{config, load};
use frontend::client::query_engine::two_pc::Manager;
use frontend::listener::Listener;
use frontend::prepared_statements;
use logging::{bootstrap_logger, install_log_throttle};
use tokio::runtime::Builder;
use tracing::{error, info, warn};
use util::{pgdog_version, system::raise_nofile_limit};

use pgdog_config::{General, Memory};

#[macro_use]
extern crate derive_more;

mod admin;
pub(crate) mod allocator;
mod api;
mod auth;
mod backend;
mod cli;
mod config;
mod frontend;
mod healthcheck;
mod logging;
mod net;
mod parameters;
mod plugin;
mod state;
mod stats;
mod sync;
mod tasks;
#[cfg(test)]
mod test_utils;
mod unique_id;
mod util;

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) use logging::logger;

#[cfg(all(test, not(feature = "bench")))]
pub(crate) use allocator::GLOBAL;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    allocator::enable_jemalloc_background_thread();

    let args = cli::Cli::parse();
    let command = args.command.clone();

    // Overrides need to be applied before we launch
    // but after the config is applied.
    let mut overrides = config::Overrides::default();

    match command.as_ref() {
        Some(Commands::Hash { password }) => {
            cli::hash_password(password);
            exit(0);
        }

        Some(Commands::Run {
            overrides: run_overrides,
        }) => {
            overrides = run_overrides.clone();
        }

        _ => (),
    }

    bootstrap_logger(&args.config);
    let nofile = raise_nofile_limit();

    let config = match load(&args.config, &args.users) {
        Ok(config) => config,
        Err(err) => {
            if matches!(command.as_ref(), Some(Commands::Configcheck)) {
                error!("{}", err);
                exit(1);
            }
            return Err(Box::new(err));
        }
    };

    if matches!(command.as_ref(), Some(Commands::Configcheck)) {
        info!("✅ config valid");
        exit(0);
    }

    info!("🐕 PgDog {}", pgdog_version());
    info!("open file descriptor limit is {}", nofile);

    // Get databases from environment or from --database-url args.
    let config = if let Some(database_urls) = args.database_url {
        config::from_urls(&database_urls)?
    } else if let Ok(config) = config::from_env() {
        info!(
            "loaded {} databases from environment",
            config.config.databases.len()
        );
        config
    } else {
        config
    };

    // Apply config overrides passed via CLI.
    config::overrides(overrides);
    // Load plugins. This is sync, and executes every plugin's init method.
    plugin::load_from_config();

    // Build Tokio runtime.
    let runtime = build_runtime(&config.config.general, &config.config.memory)?;

    info!(
        "spawning {} threads (stack size: {}MiB)",
        config.config.general.workers,
        config.config.memory.stack_size / 1024 / 1024,
    );

    info!(
        "using \"{}\" unique 64-bit ID generator",
        config.config.general.unique_id_function
    );

    if let Err(err) = runtime.block_on(async move { pgdog(args.command).await }) {
        error!("PgDog stopped with an error: {err}");
        exit(1);
    }

    Ok(())
}

async fn pgdog(command: Option<Commands>) -> Result<(), Box<dyn std::error::Error>> {
    let mut signals = util::system::ShutdownSignal::new();

    // Preload TLS. Resulting primitives
    // are async, so doing this after Tokio launched seems prudent.
    net::tls::load()?;

    // Load databases and launch connection pools.
    databases::init();

    let general = &config().config.general;

    // Install the log throttle only once we launched all the essentials.
    install_log_throttle(general);

    // OpenMetrics server.
    if let Some(openmetrics_port) = general.openmetrics_port {
        let openmetrics_host = general.openmetrics_host.clone();
        tasks::spawn("openmetrics server", async move {
            stats::http_server::server(&openmetrics_host, openmetrics_port)
                .await
                .inspect_err(|error| {
                    error!("Metrics server failed due to: {error}");
                })
        });
    }

    // OTEL publisher.
    if config::config().config.otel.endpoint.is_some() {
        tasks::spawn("otel publisher", stats::otel_exporter::run());
    }

    // HTTP healthcheck server.
    if let Some(healthcheck_port) = general.healthcheck_port {
        tasks::spawn("http healthcheck server", async move {
            healthcheck::server(healthcheck_port)
                .await
                .inspect_err(|error| {
                    error!("Healthcheck server failed due to: {error}");
                })
        });
    }

    // Prepared statements maintenance loop.
    //
    // TODO: Move initialization into the static Lazy like we
    // do for other globals.
    prepared_statements::start_maintenance();

    // In dry run mode, we log a bunch info to stderr.
    if general.dry_run {
        stats::StatsLogger::new().spawn();
    }

    let run = async {
        match command {
            None | Some(Commands::Run { .. }) => {
                if config().config.general.dry_run {
                    warn!("dry run mode enabled");
                }

                if general.two_phase_commit {
                    if let Some(ref path) = general.two_phase_commit_wal_dir {
                        let checkpoint_interval =
                            Duration::from_millis(general.two_phase_commit_wal_checkpoint_interval);
                        let fsync_interval =
                            Duration::from_millis(general.two_phase_commit_wal_fsync_interval);
                        Manager::get()
                            .enable_wal(
                                path,
                                Some(checkpoint_interval),
                                general.two_phase_commit_wal_segment_size as usize,
                                fsync_interval,
                            )
                            .await?;
                    } else {
                        warn!("[2pc] wal disabled, 2pc will run without crash recovery")
                    }
                }

                let listener = Listener::new(format!("{}:{}", general.host, general.port));
                listener.listen().await?;
            }

            Some(ref command) => {
                if let Commands::DataSync { .. } = command {
                    info!("🔄 entering data sync mode");
                    cli::data_sync(command.clone()).await?;
                }

                if let Commands::SchemaSync { .. } = command {
                    info!("🔄 entering schema sync mode");
                    cli::schema_sync(command.clone()).await?;
                }

                if let Commands::Setup { database } = command {
                    info!("🔄 entering setup mode");
                    cli::setup(database).await?;
                }

                if let Commands::ReplicateAndCutover { .. } = command {
                    info!("🔄 entering test mode");
                    cli::replicate_and_cutover(command.clone()).await?;
                }

                if let Commands::Route { .. } = command {
                    cli::route(command.clone()).await?;
                }
            }
        }

        Ok(())
    };

    let shutting_down = frontend::comms::comms().shutting_down();

    // Run the main task and the tasks storage cleanup in parallel,
    // so the Postgres listener can still process admin requests during
    // shutdown, while the rest of the pooler is shutting down.
    let (main_task, _) = tokio::join!(
        // Main task.
        async {
            let outcome = run.await;
            // make sure to run the shutdown if task is called to stop the signal listener
            let comms = frontend::comms::comms();
            if !comms.shutting_down().is_cancelled() {
                comms.shutdown();
            }
            outcome
        },
        // Tasks storage cleanup.
        async {
            tokio::select! {
                signal = signals.recv() => {
                    info!("starting shutdown due to signal ({signal})");
                    frontend::comms::comms().shutdown();
                }
                _ = shutting_down.cancelled() => {}
            }
            // here, in parallel we can only shutdown tasks_storage
            // and other shutdown tasks could mess up with listener
            api::tasks_storage()
                .shutdown(general.shutdown_timeout())
                .await;
        },
    );

    // The following shutdown handler should be run in sequence
    // to not mess up with the inner shutdown execution.
    Manager::get().shutdown().await;
    databases::shutdown();
    tasks::shutdown().await;
    plugin::shutdown();

    info!("🐕 PgDog is shutting down");

    main_task
}

fn build_runtime(general: &General, memory: &Memory) -> std::io::Result<tokio::runtime::Runtime> {
    let mut builder = match general.workers {
        0 => Builder::new_current_thread(),
        workers => {
            let mut builder = Builder::new_multi_thread();
            builder.worker_threads(workers);

            if workers > 2 {
                info!("🚀 using alternative Tokio timer");
                builder.enable_alt_timer();
            }

            builder
        }
    };

    if general.background_workers > 0 {
        info!("enabling up to {} bg workers", general.background_workers);
        builder.max_blocking_threads(general.background_workers);
    } else {
        // Avoid CPU churning.
        builder.max_blocking_threads(1);
    }

    builder
        .enable_all()
        .thread_stack_size(memory.stack_size)
        .build()
}
