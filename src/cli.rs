use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand, ValueEnum, error::ErrorKind};
use serde_json::json;

use crate::{config, server};

#[derive(Parser)]
#[command(version, disable_help_subcommand = true)]
#[command(about = "Waybrace gateway for explicitly configured local mocks")]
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
    /// Run the gateway on the configured loopback listener
    Serve {
        /// Path to the TOML configuration file
        #[arg(long, value_name = "PATH")]
        config: PathBuf,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum Output {
    Text,
    Json,
}

pub(crate) fn run() -> ExitCode {
    let command = match Cli::try_parse() {
        Ok(cli) => cli.command,
        Err(error) => return handle_cli_error(error),
    };
    match command {
        Command::CheckConfig { config, output } => check_config(&config, output),
        Command::Serve { config } => serve(&config),
    }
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
    match runtime.block_on(server::serve(config)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            let _ = writeln!(io::stderr(), "{error}");
            ExitCode::FAILURE
        }
    }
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
