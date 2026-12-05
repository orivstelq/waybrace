mod api_error;
mod auth;
mod chat;
mod cli;
mod config;
mod openai;
mod server;
mod sse;
mod transport;

fn main() -> std::process::ExitCode {
    cli::run()
}
