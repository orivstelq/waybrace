use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand, ValueEnum, error::ErrorKind};
use serde_json::json;

use crate::{
    config, ledger,
    operations::{api, replay, top},
    server,
};
use clap::Args;
use tokio::time::Instant;

#[derive(Parser)]
#[command(version, disable_help_subcommand = true)]
#[command(about = "Waybrace gateway for explicitly configured LLM providers")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Validate a local configuration file
    CheckConfig {
        /// Path to the TOML configuration file
        #[arg(long, value_name = "PATH")]
        config: PathBuf,
        /// Output format
        #[arg(long, value_enum, default_value = "text")]
        output: Output,
    },
    /// Run the gateway on the configured data-plane listener
    Serve {
        /// Path to the TOML configuration file
        #[arg(long, value_name = "PATH")]
        config: PathBuf,
    },
    /// Manage persistent gateway credentials while the gateway is stopped
    Keys {
        #[arg(long, value_name = "PATH")]
        config: PathBuf,
        #[command(subcommand)]
        operation: KeysCommand,
    },
    /// Inspect budgets or reconcile liabilities while the gateway is stopped
    Ledger {
        #[arg(long, value_name = "PATH")]
        config: PathBuf,
        #[command(subcommand)]
        operation: LedgerCommand,
    },
    /// Read a sanitized request record from the live operational interface
    Inspect {
        request_id: String,
        #[arg(long, value_name = "PATH")]
        config: PathBuf,
        #[arg(long, value_enum, default_value = "text")]
        output: Output,
        /// Write a standalone complete replay record to stdout
        #[arg(long)]
        trace: bool,
    },
    /// Verify recorded routing decisions offline
    Replay {
        #[arg(value_name = "TRACE_FILE")]
        file: PathBuf,
        #[arg(long, value_enum, default_value = "text")]
        output: Output,
    },
    /// Attach a read-only terminal monitor to the running gateway
    Top {
        #[arg(long, value_name = "PATH")]
        config: PathBuf,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum Output {
    Text,
    Json,
}

#[derive(Args)]
struct Page {
    #[arg(long,default_value_t=50,value_parser=clap::value_parser!(u32).range(1..=200))]
    limit: u32,
    #[arg(long, default_value = "")]
    after: String,
    #[arg(long, value_enum, default_value = "text")]
    output: Output,
}

#[derive(Subcommand)]
enum KeysCommand {
    /// Issue a key and print its plaintext once
    Create {
        #[arg(long)]
        id: String,
        #[arg(long, required = true)]
        alias: Vec<String>,
    },
    /// Import static key digests and permissions without reactivating revoked keys
    Import,
    /// List key metadata without credentials
    List(Page),
    /// Revoke a key without removing its history
    Revoke {
        #[arg(long)]
        id: String,
    },
}

#[derive(Subcommand)]
enum LedgerCommand {
    /// Show the current window for the instance or a persistent key
    Summary {
        #[arg(long)]
        key: Option<String>,
        #[arg(long, value_enum, default_value = "text")]
        output: Output,
    },
    /// List dispatched or uncertain liabilities
    Unresolved(Page),
    /// Resolve a liability with an explicitly reviewed total charge
    Reconcile {
        #[arg(long)]
        attempt: String,
        #[arg(long,value_parser=clap::value_parser!(i64).range(0..))]
        charge_micro: i64,
        #[arg(long,value_parser=["provider-confirmed","invoice-reviewed","operator-waiver"])]
        reason: String,
    },
}

enum LocalCommand {
    Keys(KeysCommand),
    Ledger(LedgerCommand),
}

pub(crate) fn run() -> ExitCode {
    let command = match Cli::try_parse() {
        Ok(cli) => cli.command,
        Err(error) => return handle_cli_error(error),
    };
    match command {
        Command::CheckConfig { config, output } => check_config(&config, output),
        Command::Serve { config } => serve(&config),
        Command::Keys { config, operation } => local(&config, LocalCommand::Keys(operation)),
        Command::Ledger { config, operation } => local(&config, LocalCommand::Ledger(operation)),
        Command::Inspect {
            request_id,
            config,
            output,
            trace,
        } => operational(&config, |runtime, client| {
            let data = runtime.block_on(async {
                if trace {
                    serde_json::to_string(&client.export(&request_id).await?)
                        .map_err(|_| api::Error::Unavailable)
                } else {
                    let inspection = client.inspect(&request_id).await?;
                    render_local(&inspection, output).map_err(|_| api::Error::Unavailable)
                }
            });
            match data {
                Ok(data) => print_output(&data),
                Err(error) => local_error(&error),
            }
        }),
        Command::Replay { file, output } => {
            let result = replay::file(&file);
            let (status, code) = match &result {
                Ok(_) => ("ok", ExitCode::SUCCESS),
                Err(replay::VerifyError::Diverged(_)) => ("divergence", ExitCode::from(3)),
                Err(replay::VerifyError::Invalid) => ("invalid", ExitCode::FAILURE),
            };
            if matches!(output, Output::Json) {
                let value = match &result {
                    Ok(count) => json!({"status": status, "decisions": count}),
                    Err(replay::VerifyError::Diverged(index)) => {
                        json!({"status": status, "event": index})
                    }
                    Err(replay::VerifyError::Invalid) => json!({"status": status}),
                };
                if print_output(&value.to_string()) != ExitCode::SUCCESS {
                    return ExitCode::FAILURE;
                }
            } else {
                match result {
                    Ok(count) => {
                        return print_output(&format!("Verified {count} routing decisions."));
                    }
                    Err(error) => {
                        let _ = local_error(&error);
                    }
                }
            }
            code
        }
        Command::Top { config } => operational(&config, |runtime, client| {
            match runtime.block_on(top::run(client)) {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => local_error(&error),
            }
        }),
    }
}

fn print_output(data: &str) -> ExitCode {
    let mut stdout = io::stdout().lock();
    if writeln!(stdout, "{data}")
        .and_then(|()| stdout.flush())
        .is_ok()
    {
        ExitCode::SUCCESS
    } else {
        local_error(&"Cannot write command output.")
    }
}

fn operational(
    path: &std::path::Path,
    command: impl FnOnce(tokio::runtime::Runtime, api::Client) -> ExitCode,
) -> ExitCode {
    let config = match config::read(path) {
        Ok(config) => config,
        Err(error) => return local_error(&error),
    };
    let Some(settings) = config.telemetry.operations else {
        return local_error(&api::Error::Credential);
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(_) => return local_error(&api::Error::Unavailable),
    };
    let client = match api::Client::new(settings) {
        Ok(client) => client,
        Err(error) => return local_error(&error),
    };
    command(runtime, client)
}

fn check_config(path: &std::path::Path, output: Output) -> ExitCode {
    match config::read(path) {
        Ok(config) => {
            let listener = config.listener;
            let mut stdout = io::stdout().lock();
            let result = match output {
                Output::Text => writeln!(stdout, "Configuration valid (listener {listener})."),
                Output::Json => {
                    writeln!(stdout, "{}", json!({"status": "ok", "listener": listener}))
                }
            };
            if result.and_then(|()| stdout.flush()).is_ok() {
                ExitCode::SUCCESS
            } else {
                let _ = writeln!(io::stderr(), "Cannot write command output.");
                ExitCode::FAILURE
            }
        }
        Err(error) => {
            let mut stderr = io::stderr().lock();
            // Reporting a failure is best effort when the error stream is closed.
            let _ = match output {
                Output::Text => writeln!(stderr, "{error}"),
                Output::Json => writeln!(
                    stderr,
                    "{}",
                    json!({"status": "error", "code": error.code(), "message": error.to_string()})
                ),
            };
            ExitCode::FAILURE
        }
    }
}

fn serve(path: &std::path::Path) -> ExitCode {
    let config = match config::read(path) {
        Ok(config) => config,
        Err(error) => {
            let _ = writeln!(io::stderr(), "{error}");
            return ExitCode::FAILURE;
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(_) => {
            let _ = writeln!(io::stderr(), "Cannot initialize the gateway runtime.");
            return ExitCode::FAILURE;
        }
    };
    let result = runtime.block_on(server::serve(config));
    // Platform DNS calls cannot always be interrupted. Gateway shutdown
    // has already drained owned work; cap the remaining join of DNS workers.
    runtime.shutdown_timeout(std::time::Duration::from_millis(250));
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            let _ = writeln!(io::stderr(), "{error}");
            ExitCode::FAILURE
        }
    }
}

fn local(path: &std::path::Path, command: LocalCommand) -> ExitCode {
    let config = match config::read(path) {
        Ok(config) => config,
        Err(error) => return local_error(&error),
    };
    let runtime = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(_) => return local_error(&"Cannot initialize the ledger runtime."),
    };
    let result =
        runtime.block_on(async {
            let gateway = config.gateway.ok_or(ledger::Error::MissingConfig)?;
            let settings = config.ledger.ok_or(ledger::Error::MissingConfig)?;
            let database = match &command {
                LocalCommand::Keys(KeysCommand::List(_))
                | LocalCommand::Ledger(
                    LedgerCommand::Summary { .. } | LedgerCommand::Unresolved(_),
                ) => ledger::Ledger::open_read(settings).await?,
                _ => ledger::Ledger::open(settings).await?,
            };
            let deadline = Instant::now() + database.config.operation_timeout();
            let result = database
                .bounded(deadline, execute_local(&database, &gateway, command))
                .await;
            database.close().await;
            result
        });
    match result {
        Ok(response) => {
            let mut stdout = io::stdout().lock();
            if writeln!(stdout, "{response}")
                .and_then(|()| stdout.flush())
                .is_ok()
            {
                ExitCode::SUCCESS
            } else {
                local_error(&"Cannot write command output.")
            }
        }
        Err(error) => local_error(&error),
    }
}

fn local_error(error: &dyn std::fmt::Display) -> ExitCode {
    let _ = writeln!(io::stderr(), "{error}");
    ExitCode::FAILURE
}

async fn execute_local(
    database: &ledger::Ledger,
    gateway: &config::GatewayConfig,
    command: LocalCommand,
) -> Result<String, ledger::Error> {
    Ok(match command {
        LocalCommand::Keys(KeysCommand::Create { id, alias }) => {
            database.create_key(&id, alias, gateway).await?
        }
        LocalCommand::Keys(KeysCommand::Import) => {
            format!("Imported {} key(s).", database.import_keys(gateway).await?)
        }
        LocalCommand::Keys(KeysCommand::Revoke { id }) => {
            database.revoke(&id).await?;
            "Key revoked.".into()
        }
        LocalCommand::Keys(KeysCommand::List(page)) => render_local(
            &database.list_keys(&page.after, page.limit).await?,
            page.output,
        )?,
        LocalCommand::Ledger(LedgerCommand::Summary { key, output }) => render_local(
            &database
                .summary(key.as_deref(), ledger::unix_time())
                .await?,
            output,
        )?,
        LocalCommand::Ledger(LedgerCommand::Unresolved(page)) => render_local(
            &database.unresolved(&page.after, page.limit).await?,
            page.output,
        )?,
        LocalCommand::Ledger(LedgerCommand::Reconcile {
            attempt,
            charge_micro,
            reason,
        }) => {
            database
                .reconcile(&attempt, charge_micro, &reason, ledger::unix_time())
                .await?;
            "Liability reconciled.".into()
        }
    })
}

fn render_local(value: &impl serde::Serialize, output: Output) -> Result<String, ledger::Error> {
    match output {
        Output::Json => serde_json::to_string(value),
        Output::Text => serde_json::to_string_pretty(value),
    }
    .map_err(|_| ledger::Error::Invalid)
}

fn handle_cli_error(error: clap::Error) -> ExitCode {
    if matches!(
        error.kind(),
        ErrorKind::DisplayHelp | ErrorKind::DisplayVersion
    ) {
        return match error.print().and_then(|()| io::stdout().flush()) {
            Ok(()) => ExitCode::SUCCESS,
            Err(_) => {
                let _ = writeln!(io::stderr(), "Cannot write command output.");
                ExitCode::FAILURE
            }
        };
    }

    // Clap diagnostics can echo arbitrary arguments supplied by the caller.
    let message = match error.kind() {
        ErrorKind::MissingRequiredArgument => "Required argument or command is missing.",
        ErrorKind::UnknownArgument | ErrorKind::InvalidSubcommand => "Unknown argument or command.",
        ErrorKind::InvalidValue => "Invalid argument value.",
        _ => "Invalid command line.",
    };
    let _ = writeln!(io::stderr(), "{message} See waybrace --help.");
    ExitCode::from(2)
}
