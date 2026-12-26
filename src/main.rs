use clap::{Parser, Subcommand};
use monsterdb::{
    config::{Config, NodeFile},
    server,
};
use std::path::PathBuf;
use tracing_subscriber::prelude::*;

// OpenRaft echoes one append failure from its heartbeat, replication and
// progress handlers. Keep other warnings from those modules intact.
struct PeerLogFilter;
impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for PeerLogFilter {
    fn event_enabled(
        &self,
        event: &tracing::Event<'_>,
        _: tracing_subscriber::layer::Context<'_, S>,
    ) -> bool {
        let meta = event.metadata();
        if *meta.level() != tracing::Level::WARN
            || !matches!(
                meta.target(),
                "openraft::replication"
                    | "openraft::engine::handler::replication_handler"
                    | "openraft::core::heartbeat::failure_log"
            )
        {
            return true;
        }
        let mut duplicate = false;
        event.record(
            &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                if field.name() == "message" {
                    duplicate = format!("{value:?}").contains("MonsterDB append RPC:");
                }
            },
        );
        !duplicate
    }
}

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Action,
}
#[derive(Subcommand)]
enum ConfigCommand {
    /// Print JSON Schema for editors and validation of YAML node files.
    Schema,
    /// Print a fresh, ready-to-use standalone YAML configuration.
    Defaults,
}

#[derive(Subcommand)]
enum Action {
    /// Inspect the YAML configuration format.
    Config {
        #[command(subcommand)]
        command: ConfigCommand,
    },
    /// Create a new standalone loopback node.yaml in a fresh directory.
    Init {
        #[arg(long, default_value = "monsterdb-local")]
        dir: PathBuf,
        #[arg(long, default_value = "lab")]
        database: String,
        /// HTTP, PostgreSQL, Raft and management use four consecutive ports.
        #[arg(long, default_value_t = 8086, value_parser = clap::value_parser!(u16).range(1..=65532))]
        base_port: u16,
    },
    /// Start a MonsterDB node. Bootstrap each fresh active-active writer once.
    /// In other modes bootstrap only node 1 of a fresh deployment.
    /// Standalone, local-pair and local-active-active support scoped LAN grants.
    /// A passive rejects writes. Both active-active writers accept eligible points.
    Serve {
        /// Local immutable Parquet archive directory, provisioned separately on each host.
        #[arg(long)]
        archive: Option<PathBuf>,
        /// Path to a YAML node file (.yaml or .yml).
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        bootstrap: bool,
    },
    /// Generate a random client credential. Store only its digest in the configuration.
    Token,
    /// Validate every segment and the logical catalog of an exported snapshot.
    Verify {
        #[arg(long)]
        backup: PathBuf,
    },
    /// Restore node 1 under a new identity, or restore each active-active writer from the same backup.
    Restore {
        /// Path to a YAML node file (.yaml or .yml).
        #[arg(long)]
        config: PathBuf,
        #[arg(long)]
        backup: PathBuf,
    },
    /// Verify a node configuration and TLS files without binding listeners.
    Validate {
        /// Path to a YAML node file (.yaml or .yml).
        #[arg(long)]
        config: PathBuf,
    },
}

fn main() -> anyhow::Result<()> {
    tracing_subscriber::registry()
        .with(PeerLogFilter)
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "monsterdb=info,openraft=warn".into()),
        )
        .with(tracing_subscriber::fmt::layer().with_ansi(false))
        .init();
    let cli = Cli::parse();
    match cli.command {
        Action::Config { command } => match command {
            ConfigCommand::Schema => print!("{}", NodeFile::schema()?),
            ConfigCommand::Defaults => print!("{}", NodeFile::standalone("lab", 8086)?.yaml()?),
        },
        Action::Init {
            dir,
            database,
            base_port,
        } => {
            let config = Config::init_local(&dir, &database, base_port)?;
            println!(
                "Created loopback-only single-node configuration for database and user {database}."
            );
            println!(
                "Start once with monsterdb serve --config \"{}\" --bootstrap",
                dir.join("node.yaml").display()
            );
            println!(
                "Omit --bootstrap on subsequent starts. Dashboard http://{}/ui/",
                config.admin
            );
        }
        Action::Serve {
            config,
            bootstrap,
            archive,
        } => {
            tracing::info!(
                "MonsterDB {} starting{}",
                env!("CARGO_PKG_VERSION"),
                if cfg!(debug_assertions) {
                    " (debug build, slower than a release build)"
                } else {
                    ""
                }
            );
            let cfg = Config::load(&config)?;
            if let Some(dir) = archive {
                tracing::info!("loading archive {}", dir.display());
                monsterdb::archive::install(&dir)?;
            }
            let mut first = bootstrap;
            loop {
                let restart = tokio::runtime::Builder::new_multi_thread()
                    .thread_stack_size(8 << 20)
                    .worker_threads(6)
                    .max_blocking_threads(48)
                    .enable_all()
                    .build()?
                    .block_on(server::serve(cfg.clone(), first))?;
                if !restart {
                    break;
                }
                first = false;
            }
        }
        Action::Token => {
            let (token, hash) = monsterdb::auth::generate();
            println!("{}", serde_json::json!({"token":token,"token_hash":hash}));
        }
        Action::Verify { backup } => monsterdb::backup::verify(&backup)?,
        Action::Restore { config, backup } => {
            monsterdb::backup::restore(Config::load(&config)?, &backup)?
        }
        Action::Validate { config } => {
            let c = Config::load(&config)?;
            let _ = monsterdb::tls::Channels::new(&c)?;
            println!(
                "Configuration valid for node {} in cluster {}",
                c.node_id, c.cluster_id
            );
        }
    }
    Ok(())
}
