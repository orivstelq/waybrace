use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use serde_json::{Value, json};
use tempfile::tempdir;

fn waybrace() -> Command {
    Command::new(env!("CARGO_BIN_EXE_waybrace"))
}

fn check_config(path: &Path, output: &str) -> Output {
    waybrace()
        .args(["check-config", "--config"])
        .arg(path)
        .args(["--output", output])
        .output()
        .unwrap()
}

#[test]
fn help_lists_only_implemented_commands_and_is_uncolored() {
    let output = waybrace()
        .arg("--help")
        .env("NO_COLOR", "1")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
    let help = String::from_utf8(output.stdout).unwrap();
    assert!(help.contains("check-config"));
    assert!(help.contains("serve"));
    assert!(help.contains("ledger"));
    assert!(help.contains("keys"));
    assert!(help.contains("--version"));
    assert!(!help.contains('\x1b'));
    for command in ["top", "inspect", "replay"] {
        assert!(!help.split_ascii_whitespace().any(|word| word == command));
    }

    let output = waybrace()
        .args(["check-config", "--help"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
    let help = String::from_utf8(output.stdout).unwrap();
    for option in ["--config", "--output", "text", "json"] {
        assert!(help.contains(option));
    }
}

#[test]
fn version_reports_package_version() {
    let output = waybrace().arg("--version").output().unwrap();
    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        format!("waybrace {}\n", env!("CARGO_PKG_VERSION"))
    );
}

#[test]
fn default_output_validates_minimal_config_and_prints_effective_default() {
    let directory = tempdir().unwrap();
    let path = directory.path().join("waybrace config.toml");
    fs::write(&path, "version = 1\n").unwrap();

    let output = waybrace()
        .args(["check-config", "--config"])
        .arg(&path)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
    assert_eq!(
        output.stdout,
        b"Configuration valid (listener 127.0.0.1:8080).\n"
    );
}

#[test]
fn json_success_reports_the_normalized_listener() {
    let directory = tempdir().unwrap();
    let path = directory.path().join("config.toml");
    fs::write(&path, "version = 1\nlistener = '[0:0:0:0:0:0:0:1]:9000'\n").unwrap();

    let output = check_config(&path, "json");
    assert_eq!(output.status.code(), Some(0));
    assert!(output.stderr.is_empty());
    assert!(output.stdout.ends_with(b"\n"));
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report, json!({"status": "ok", "listener": "[::1]:9000"}));
}

#[test]
fn missing_file_is_a_json_runtime_error_on_stderr() {
    let directory = tempdir().unwrap();
    let output = check_config(
        &directory.path().join("missing-sensitive-path.toml"),
        "json",
    );
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    assert!(output.stderr.ends_with(b"\n"));
    let report: Value = serde_json::from_slice(&output.stderr).unwrap();
    assert_eq!(
        report,
        json!({
            "status": "error",
            "code": "config_not_found",
            "message": "Configuration file not found."
        })
    );
}

#[test]
fn invalid_invocation_uses_exit_two_without_echoing_arguments() {
    for args in [
        vec![],
        vec!["check-config"],
        vec![
            "check-config",
            "--config",
            "unused.toml",
            "--output",
            "SENTINEL",
        ],
        vec!["SENTINEL"],
    ] {
        let output = waybrace().args(args).output().unwrap();
        assert_eq!(output.status.code(), Some(2));
        assert!(output.stdout.is_empty());
        let error = String::from_utf8(output.stderr).unwrap();
        assert!(error.contains("waybrace --help"));
        assert!(!error.contains("SENTINEL"));
    }
}

#[test]
fn content_errors_are_sanitized_in_both_formats() {
    let directory = tempdir().unwrap();
    let path = directory.path().join("SENTINEL.toml");
    for (document, code, message) in [
        (
            "version = 1\nlistener = 'SENTINEL",
            "config_invalid_document",
            "Invalid TOML or configuration fields near line 2.",
        ),
        (
            "version = 1\nSENTINEL = 'SENTINEL'\n",
            "config_invalid_document",
            "Invalid TOML or configuration fields near line 2.",
        ),
        (
            "version = 1\nlistener = 'SENTINEL'\n",
            "config_invalid_listener",
            "Listener must be a loopback IP socket address with a nonzero port.",
        ),
    ] {
        fs::write(&path, document).unwrap();
        for format in ["text", "json"] {
            let output = check_config(&path, format);
            assert_eq!(output.status.code(), Some(1));
            assert!(output.stdout.is_empty());
            assert!(!String::from_utf8_lossy(&output.stderr).contains("SENTINEL"));
            if format == "json" {
                let report: Value = serde_json::from_slice(&output.stderr).unwrap();
                assert_eq!(
                    report,
                    json!({"status": "error", "code": code, "message": message})
                );
            } else {
                assert_eq!(
                    String::from_utf8(output.stderr).unwrap(),
                    format!("{message}\n")
                );
            }
        }
    }
}

#[test]
fn rejects_non_regular_and_non_utf8_configuration() {
    let directory = tempdir().unwrap();
    let path = directory.path().join("invalid.toml");
    fs::write(&path, b"version = 1\n# \xFF\n").unwrap();
    for (path, code) in [
        (directory.path(), "config_not_regular_file"),
        (path.as_path(), "config_not_utf8"),
    ] {
        let output = check_config(path, "json");
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        let report: Value = serde_json::from_slice(&output.stderr).unwrap();
        assert_eq!(report["code"], code);
    }
}

#[test]
fn configuration_size_limit_is_enforced_at_the_boundary() {
    let directory = tempdir().unwrap();
    let path = directory.path().join("config.toml");
    let mut contents = b"version = 1\n#".to_vec();
    contents.resize(64 * 1024, b'a');
    fs::write(&path, &contents).unwrap();
    let output = check_config(&path, "text");
    assert_eq!(output.status.code(), Some(0), "{:?}", output.stderr);

    contents.push(b'a');
    fs::write(&path, &contents).unwrap();
    let output = check_config(&path, "json");
    assert_eq!(output.status.code(), Some(1));
    assert!(output.stdout.is_empty());
    let report: Value = serde_json::from_slice(&output.stderr).unwrap();
    assert_eq!(report["code"], "config_too_large");
}

#[test]
fn config_check_does_not_initialize_or_open_the_ledger() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("gateway.toml");
    std::fs::write(&path, include_str!("../waybrace.example.toml")).unwrap();
    assert!(check_config(&path, "json").status.success());
    assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
    let invalid = include_str!("../waybrace.example.toml").replace(
        "[ledger.pricing.openai.mock-text]",
        "[ledger.pricing.openai.sensitive-sentinel]",
    );
    std::fs::write(&path, invalid).unwrap();
    let output = check_config(&path, "json");
    assert_eq!(output.status.code(), Some(1));
    let error = String::from_utf8(output.stderr).unwrap();
    assert!(error.contains("config_invalid_ledger"));
    assert!(!error.contains("sensitive-sentinel"));
}
