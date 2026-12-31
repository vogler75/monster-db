use clap::{Parser, Subcommand};
use monsterdb::{
    config::{Config, NodeFile},
    server,
    transfer::client,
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

/// Never accept the password as an argument, which would keep it in the shell history.
fn read_password() -> anyhow::Result<String> {
    use std::io::IsTerminal;
    if std::io::stdin().is_terminal() {
        let secret = rpassword::prompt_password("Password: ")?;
        anyhow::ensure!(
            secret == rpassword::prompt_password("Repeat password: ")?,
            "the passwords differ"
        );
        return Ok(secret);
    }
    let mut line = String::new();
    std::io::stdin().read_line(&mut line)?;
    Ok(line.trim_end_matches(['\r', '\n']).to_owned())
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
    /// Set storage.external_dir in the YAML file to enable read-only external Parquet tables.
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
    /// Hash your own password for an account. Asks for it, or reads one line from standard input.
    Password,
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
    /// Export tables of a running server to Parquet files.
    Export(client::ExportArgs),
    /// Import Parquet files into tables of a running server. Creates a missing
    /// table from a file written by export.
    Import(client::ImportArgs),
    /// Verify node configuration, TLS files and optional MCP policy without binding ports.
    /// Plaintext LAN MCP requires allow_insecure_http: true, allowed_cidrs and token mode.
    /// Omit mcp.allowed_hosts to detect the hostname and local addresses automatically.
    /// MCP writes require auto_approve: true and explicit change scopes.
    Validate {
        /// Path to a YAML node file (.yaml or .yml).
        #[arg(long)]
        config: PathBuf,
    },
}

fn client_runtime() -> std::io::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
}

fn main() -> anyhow::Result<()> {
    tracing_subscriber::registry()
        .with(PeerLogFilter)
        .with(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "monsterdb=info,openraft=warn".into()),
        )
        // The MCP SDK traces complete request and result payloads, including
        // arbitrary client-provided IDs and cancellation reasons. Keep only
        // MonsterDB's metadata audit even when RUST_LOG includes rmcp=trace.
        .with(
            tracing_subscriber::fmt::layer()
                .with_ansi(false)
                .with_filter(tracing_subscriber::filter::filter_fn(|m| {
                    m.target() != "rmcp" && !m.target().starts_with("rmcp::")
                })),
        )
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
        Action::Password => {
            let secret = read_password()?;
            let hash = monsterdb::password::hash(secret.as_bytes())
                .map_err(|e| anyhow::anyhow!(e.message))?;
            if secret.len() < monsterdb::auth::TOKEN_LENGTH {
                eprintln!(
                    "This password has {} bytes. The server rejects it unless security.min_password_length allows that length. Short passwords are easy to guess.",
                    secret.len()
                );
            }
            println!("{}", serde_json::json!({"token_hash":hash}));
        }
        Action::Verify { backup } => monsterdb::backup::verify(&backup)?,
        Action::Restore { config, backup } => {
            monsterdb::backup::restore(Config::load(&config)?, &backup)?
        }
        Action::Export(args) => client_runtime()?.block_on(client::export(args))?,
        Action::Import(args) => client_runtime()?.block_on(client::import(args))?,
        Action::Validate { config } => {
            let c = Config::load(&config)?;
            let _ = monsterdb::tls::Channels::new(&c)?;
            if let Some(mcp) = &c.mcp {
                mcp.check_files()?;
            }
            println!(
                "Configuration valid for node {} in cluster {}",
                c.node_id, c.cluster_id
            );
        }
    }
    Ok(())
}
