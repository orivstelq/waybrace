mod admission;
mod anthropic;
mod api_error;
mod auth;
mod breaker;
mod chat;
mod cli;
mod config;
mod destination;
mod downstream;
mod failure;
mod ledger;
mod ollama;
mod openai;
mod operations;
mod pricing;
mod provider;
mod routing;
mod server;
mod sse;
mod transport;

fn main() -> std::process::ExitCode {
    cli::run()
}
