use std::{
    io::{self, IsTerminal},
    time::Duration,
};

use crossterm::{
    cursor::Show,
    event::{self, Event, KeyCode, KeyEvent, KeyEventKind, KeyModifiers},
    execute,
    terminal::{EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode},
};
use ratatui::{
    Frame, Terminal,
    backend::CrosstermBackend,
    layout::{Constraint, Layout},
    style::{Color, Modifier, Style},
    widgets::{Paragraph, Row, Table, Tabs},
};
use tokio::time::{Instant, MissedTickBehavior, interval};

use super::{
    api::{Client, Snapshot},
    replay,
    store::Inspection,
};

#[derive(Debug, thiserror::Error)]
pub(crate) enum Error {
    #[error("The monitor requires an interactive terminal on stdin and stdout.")]
    Tty,
    #[error("Terminal input or output failed.")]
    Terminal,
}

struct TerminalMode;

impl TerminalMode {
    fn enter() -> Result<Self, Error> {
        let mode = Self;
        enable_raw_mode().map_err(|_| Error::Terminal)?;
        execute!(io::stdout(), EnterAlternateScreen).map_err(|_| Error::Terminal)?;
        Ok(mode)
    }
}

impl Drop for TerminalMode {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let _ = execute!(io::stdout(), LeaveAlternateScreen, Show);
    }
}

pub(crate) async fn run(client: Client) -> Result<(), Error> {
    if !io::stdin().is_terminal() || !io::stdout().is_terminal() {
        return Err(Error::Tty);
    }
    #[cfg(unix)]
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|_| Error::Terminal)?;
    let _mode = TerminalMode::enter()?;
    let mut terminal =
        Terminal::new(CrosstermBackend::new(io::stdout())).map_err(|_| Error::Terminal)?;
    let interrupt = async {
        #[cfg(unix)]
        tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = terminate.recv() => {} }
        #[cfg(not(unix))]
        let _ = tokio::signal::ctrl_c().await;
    };
    tokio::select! {
        _ = interrupt => Ok(()),
        result = monitor(&mut terminal, &client) => result,
    }
}

#[derive(Default)]
struct Monitor {
    view: usize,
    selected: usize,
    filter: String,
    editing: bool,
    snapshot: Option<Snapshot>,
    last_success: Option<Instant>,
    disconnected: bool,
    detail: Option<Inspection>,
    detail_failed: bool,
    detail_scroll: u16,
    rate: Option<f64>,
}

const VIEWS: [&str; 5] = ["Overview", "Upstreams", "Budget", "Recent", "Detail"];

enum Action {
    Quit,
    Inspect(String),
    Draw,
}

impl Monitor {
    fn recent(&self) -> impl Iterator<Item = &super::store::Recent> {
        self.snapshot
            .as_ref()
            .and_then(|s| s.recent.as_ref())
            .into_iter()
            .flatten()
            .filter(|record| {
                record.request_id.contains(&self.filter) || record.alias.contains(&self.filter)
            })
    }

    fn key(&mut self, key: KeyEvent) -> Action {
        if key.code == KeyCode::Char('c') && key.modifiers.contains(KeyModifiers::CONTROL) {
            return Action::Quit;
        }
        if self.editing {
            match key.code {
                KeyCode::Esc | KeyCode::Enter => self.editing = false,
                KeyCode::Backspace => {
                    self.filter.pop();
                }
                KeyCode::Char(c)
                    if self.filter.len() < 64 && c.is_ascii() && !c.is_ascii_control() =>
                {
                    self.filter.push(c)
                }
                _ => {}
            }
            self.selected = 0;
            return Action::Draw;
        }
        match key.code {
            KeyCode::Char('q') => return Action::Quit,
            KeyCode::Tab => self.view = (self.view + 1) % VIEWS.len(),
            KeyCode::BackTab => self.view = (self.view + VIEWS.len() - 1) % VIEWS.len(),
            KeyCode::Char('/') if self.view == 3 => self.editing = true,
            KeyCode::Down | KeyCode::Char('j') if self.view == 3 => {
                self.selected = (self.selected + 1).min(self.recent().count().saturating_sub(1));
            }
            KeyCode::Up | KeyCode::Char('k') if self.view == 3 => {
                self.selected = self.selected.saturating_sub(1)
            }
            KeyCode::Down | KeyCode::Char('j') if self.view == 4 => {
                self.detail_scroll = self.detail_scroll.saturating_add(1).min(192);
            }
            KeyCode::Up | KeyCode::Char('k') if self.view == 4 => {
                self.detail_scroll = self.detail_scroll.saturating_sub(1);
            }
            KeyCode::Enter if self.view == 3 => {
                let selected = self
                    .recent()
                    .nth(self.selected)
                    .map(|r| r.request_id.clone());
                if let Some(id) = selected {
                    self.view = 4;
                    self.detail_scroll = 0;
                    return Action::Inspect(id);
                }
            }
            _ => {}
        }
        Action::Draw
    }

    fn update(&mut self, snapshot: Snapshot, now: Instant) {
        self.rate = self
            .snapshot
            .as_ref()
            .zip(self.last_success)
            .and_then(|(prior, then)| {
                let elapsed = now.saturating_duration_since(then).as_secs_f64();
                if elapsed == 0.0 || prior.instance != snapshot.instance {
                    return None;
                }
                Some(
                    snapshot
                        .authenticated_requests
                        .checked_sub(prior.authenticated_requests)? as f64
                        / elapsed,
                )
            });
        self.snapshot = Some(snapshot);
        self.last_success = Some(now);
        self.disconnected = false;
        self.selected = self.selected.min(self.recent().count().saturating_sub(1));
    }
}

async fn monitor(
    terminal: &mut Terminal<CrosstermBackend<io::Stdout>>,
    client: &Client,
) -> Result<(), Error> {
    let mut monitor = Monitor::default();
    let color = std::env::var_os("NO_COLOR").is_none()
        && std::env::var_os("TERM").is_none_or(|v| v != "dumb");
    let mut updates = interval(client.refresh());
    updates.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut input = interval(Duration::from_millis(35));
    input.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut redraw = true;
    loop {
        if redraw {
            terminal
                .draw(|frame| render(frame, &monitor, color, Instant::now()))
                .map_err(|_| Error::Terminal)?;
            redraw = false;
        }
        tokio::select! {
            _ = updates.tick() => {
                match client.snapshot().await {
                    Ok(snapshot) => monitor.update(snapshot, Instant::now()),
                    Err(_) => monitor.disconnected = true,
                }
                redraw = true;
            },
            _ = input.tick() => {
                for _ in 0..16 {
                    if !event::poll(Duration::ZERO).map_err(|_| Error::Terminal)? { break; }
                    let event = event::read().map_err(|_| Error::Terminal)?;
                    if matches!(event, Event::Resize(..)) { redraw = true; }
                    if let Event::Key(key) = event && key.kind != KeyEventKind::Release {
                        redraw = true;
                        match monitor.key(key) {
                            Action::Quit => return Ok(()),
                            Action::Inspect(id) => {
                                let result = client.inspect(&id).await;
                                monitor.detail_failed = result.is_err();
                                monitor.detail = result.ok();
                            }
                            Action::Draw => {}
                        }
                    }
                }
            }
        }
    }
}

fn scalar(value: Option<f64>) -> String {
    value.map_or_else(|| "unavailable".into(), |value| format!("{value:.2}"))
}

fn safe(value: &str) -> &str {
    if value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:-/".contains(&b))
    {
        value
    } else {
        "unavailable"
    }
}

fn render(frame: &mut Frame, monitor: &Monitor, color: bool, now: Instant) {
    let area = frame.area();
    if area.width < 22 || area.height < 5 {
        frame.render_widget(Paragraph::new("Waybrace  q quit"), area);
        return;
    }
    let [tabs, state, body, footer] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Length(1),
        Constraint::Fill(1),
        Constraint::Length(1),
    ])
    .areas(area);
    let accent = if color {
        Style::default().fg(Color::Rgb(151, 181, 151))
    } else {
        Style::default()
    };
    let status = if monitor.disconnected {
        monitor.last_success.map_or_else(
            || "Disconnected · snapshot unavailable".into(),
            |then| {
                format!(
                    "Disconnected · stale {}s",
                    now.saturating_duration_since(then).as_secs()
                )
            },
        )
    } else if monitor.last_success.is_some() {
        "Connected".into()
    } else {
        "Connecting".into()
    };
    let state_style = if color && monitor.disconnected {
        Style::default().fg(Color::Yellow)
    } else {
        accent
    };
    frame.render_widget(
        Tabs::new(VIEWS)
            .select(monitor.view)
            .highlight_style(accent.add_modifier(Modifier::BOLD))
            .divider(" "),
        tabs,
    );
    frame.render_widget(Paragraph::new(status).style(state_style), state);
    let footer_text = if monitor.editing {
        format!("/{}  Enter apply  Esc close", monitor.filter)
    } else {
        "q quit  Tab views  j/k move  Enter detail  / filter".into()
    };
    frame.render_widget(Paragraph::new(footer_text), footer);
    let Some(s) = &monitor.snapshot else {
        frame.render_widget(Paragraph::new("Snapshot unavailable"), body);
        return;
    };
    match monitor.view {
        0 => {
            let drops = s
                .telemetry_dropped
                .values()
                .fold(0_u64, |a, b| a.saturating_add(*b));
            frame.render_widget(Paragraph::new(format!(
                "Instance       {}\nUptime         {}s\nAuthenticated  {}\nActive         {} requests  {} streams\nUpstream       {} dispatches  {} active\nRequest rate   {} /s\nMean latency   {} ms  ({} observations)\nRecord queue   {}\nTelemetry      {} drops",
                safe(&s.instance), s.uptime_ms / 1000, s.authenticated_requests, s.active_requests, s.active_streams,
                s.attempts, s.active_attempts, scalar(monitor.rate), scalar(s.request_latency.mean_ms),
                s.request_latency.observations, s.record_queue_depth.map_or_else(|| "disabled".into(), |n| n.to_string()), drops,
            )), body);
        }
        1 => {
            let rows = s.targets.iter().take(64).map(|t| {
                let stage = t.breaker.map_or("unavailable", |b| b.stage.code());
                let style = if color {
                    match stage {
                        "open" => Style::default().fg(Color::Red),
                        "half_open" => Style::default().fg(Color::Yellow),
                        "closed" => accent,
                        _ => Style::default(),
                    }
                } else {
                    Style::default()
                };
                Row::new([
                    safe(&t.name).to_owned(),
                    safe(&t.provider).to_owned(),
                    stage.into(),
                    format!("{}/{}", t.acquired, t.capacity),
                    scalar(t.first_event.mean_ms),
                    t.failures.to_string(),
                ])
                .style(style)
            });
            frame.render_widget(
                Table::new(
                    rows,
                    [
                        Constraint::Min(10),
                        Constraint::Length(9),
                        Constraint::Length(10),
                        Constraint::Length(7),
                        Constraint::Length(10),
                        Constraint::Length(8),
                    ],
                )
                .header(
                    Row::new([
                        "Target", "Protocol", "Breaker", "Slots", "First ms", "Failures",
                    ])
                    .style(accent),
                ),
                body,
            );
        }
        2 => {
            let text = s.budget.as_ref().map_or_else(|| "Budget unavailable".into(), |b| format!(
                "UTC day       {} (days since epoch)\nAmounts in microdollars\nLimit         {}\nSettled       {}\nReserved      {}\nUnresolved    {}\nAvailable     {}",
                b.day_utc, b.limit_micro, b.exposure.settled_micro, b.exposure.reserved_micro,
                b.exposure.unresolved_micro, b.remaining_micro));
            frame.render_widget(Paragraph::new(text), body);
        }
        3 => {
            if s.recent.is_none() {
                frame.render_widget(
                    Paragraph::new(if s.records_enabled {
                        "Recent records unavailable"
                    } else {
                        "Recording disabled"
                    }),
                    body,
                );
                return;
            }
            let visible = usize::from(body.height.saturating_sub(1)).max(1);
            let first = (monitor.selected + 1).saturating_sub(visible);
            let rows = monitor
                .recent()
                .enumerate()
                .skip(first)
                .take(visible)
                .map(|(i, r)| {
                    let style = if i == monitor.selected {
                        accent.add_modifier(Modifier::REVERSED)
                    } else {
                        Style::default()
                    };
                    Row::new([
                        r.captured_at.to_string(),
                        safe(&r.request_id).to_owned(),
                        r.target.as_deref().map_or("—", safe).into(),
                        r.ordinal.map_or_else(|| "—".into(), |n| n.to_string()),
                        r.delivery.as_deref().map_or("—", safe).into(),
                        r.accounting.as_deref().map_or("—", safe).into(),
                    ])
                    .style(style)
                });
            frame.render_widget(
                Table::new(
                    rows,
                    [
                        Constraint::Length(11),
                        Constraint::Min(18),
                        Constraint::Length(12),
                        Constraint::Length(3),
                        Constraint::Length(11),
                        Constraint::Length(11),
                    ],
                )
                .header(
                    Row::new([
                        "Epoch UTC",
                        "Request",
                        "Target",
                        "#",
                        "Delivery",
                        "Accounting",
                    ])
                    .style(accent),
                ),
                body,
            );
        }
        _ => {
            let text = monitor.detail.as_ref().map_or_else(
                || {
                    if monitor.detail_failed {
                        "Request detail unavailable".into()
                    } else {
                        "Select a recent request and press Enter".into()
                    }
                },
                |inspection| {
                    use std::fmt::Write;
                    let mut detail = format!("Trace  {}\n", safe(&inspection.trace_status));
                    if let Some(trace) = &inspection.trace {
                        let _ = writeln!(
                            detail,
                            "{}  {}\nHeaders {}  Delivery {}",
                            safe(&trace.request_id),
                            safe(&trace.alias),
                            trace
                                .http_status
                                .map_or_else(|| "—".into(), |n| n.to_string()),
                            trace
                                .delivery
                                .map_or("unavailable", |outcome| outcome.code())
                        );
                        for event in trace.events.iter().take(192) {
                            match event {
                                replay::Event::Decision { target, result, .. } => {
                                    let reason = match result {
                                        replay::Choice::Skip(
                                            crate::routing::Availability::Open,
                                        ) => " circuit_open",
                                        replay::Choice::Skip(
                                            crate::routing::Availability::Saturated,
                                        ) => " target_saturated",
                                        replay::Choice::Stop(kind) => kind.code(),
                                        _ => "",
                                    };
                                    let _ = writeln!(
                                        detail,
                                        "{}  {} {}",
                                        safe(target),
                                        result.code(),
                                        reason.trim()
                                    );
                                }
                                replay::Event::AttemptEnd {
                                    ordinal, outcome, ..
                                } => {
                                    let reason = match outcome {
                                        crate::breaker::Outcome::Succeeded => "succeeded",
                                        crate::breaker::Outcome::Failed(error) => error.kind.code(),
                                    };
                                    let _ = writeln!(detail, "attempt {ordinal}  {reason}");
                                }
                                _ => {}
                            }
                        }
                    }
                    for row in inspection.accounting.iter().take(16) {
                        let _ = writeln!(
                            detail,
                            "{} {}  {}  {}  reserve {}  charge {}",
                            row.ordinal,
                            safe(&row.target),
                            safe(&row.state),
                            safe(&row.evidence_kind),
                            row.reserved_micro,
                            row.charge_micro
                                .map_or_else(|| "—".into(), |value| value.to_string())
                        );
                    }
                    detail
                },
            );
            let max_scroll = u16::try_from(text.lines().count())
                .unwrap_or(u16::MAX)
                .saturating_sub(body.height);
            frame.render_widget(
                Paragraph::new(text).scroll((monitor.detail_scroll.min(max_scroll), 0)),
                body,
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::backend::TestBackend;
    use serde_json::json;

    fn snapshot() -> Snapshot {
        serde_json::from_value(json!({
            "version":1,"generated_at":3,"uptime_ms":4000,"instance":"test","authenticated_requests":4,
            "active_requests":1,"active_streams":1,"attempts":5,"active_attempts":1,
            "request_latency":{"observations":0},
            "budget":{"day_utc":334,"scope":"instance","limit_micro":45,"reserved_micro":6,"unresolved_micro":8,
                      "settled_micro":2,"remaining_micro":29,"exhausted":false},
            "recent":[{"request_id":"wb-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-0000000000000001","alias":"demo",
                      "captured_at":1,"complete":true,"delivery":"finished","ordinal":1,"target":"mock","accounting":"settled"}],
            "targets":[{"name":"mock","provider":"openai","capacity":4,"acquired":1,
                       "breaker":{"stage":"open","generation":1},"failures":2,"first_event":{"observations":0}}],
            "records_enabled":true,"record_queue_depth":0,"telemetry_dropped":{}
        })).unwrap()
    }

    fn screen(monitor: &Monitor, width: u16, height: u16, now: Instant) -> (String, bool) {
        let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
        terminal
            .draw(|frame| render(frame, monitor, false, now))
            .unwrap();
        let cells = &terminal.backend().buffer().content;
        (
            cells.iter().map(|cell| cell.symbol()).collect(),
            cells
                .iter()
                .all(|cell| cell.fg == Color::Reset && cell.bg == Color::Reset),
        )
    }

    #[test]
    fn monitor_renders_real_state_missing_values_and_monochrome() {
        let now = Instant::now();
        let mut screen_state = Monitor::default();
        assert!(
            screen(&screen_state, 100, 20, now)
                .0
                .contains("Snapshot unavailable")
        );
        screen_state.update(snapshot(), now);
        for (view, needle) in [
            "Authenticated",
            "openai",
            "Unresolved",
            "settled",
            "Select a recent request",
        ]
        .into_iter()
        .enumerate()
        {
            screen_state.view = view;
            let (text, monochrome) = screen(&screen_state, 110, 18, now);
            assert!(text.contains(needle));
            assert!(monochrome);
            assert!(!text.contains("TEST_SENTINEL"));
        }
        screen_state.disconnected = true;
        assert!(
            screen(&screen_state, 100, 15, now + Duration::from_secs(3))
                .0
                .contains("stale 3s")
        );
        assert!(screen(&screen_state, 18, 3, now).0.contains("q quit"));
    }

    #[test]
    fn monitor_navigation_and_filter_resolve_a_real_request() {
        let mut monitor = Monitor::default();
        let key = |code| KeyEvent::new(code, KeyModifiers::NONE);
        monitor.update(snapshot(), Instant::now());
        for _ in 0..3 {
            monitor.key(key(KeyCode::Tab));
        }
        monitor.key(key(KeyCode::Char('/')));
        monitor.key(key(KeyCode::Char('d')));
        monitor.key(key(KeyCode::Esc));
        monitor.key(key(KeyCode::Down));
        assert!(
            matches!(monitor.key(key(KeyCode::Enter)), Action::Inspect(id) if id.ends_with("0001"))
        );
        assert_eq!(monitor.view, 4);
        monitor.key(key(KeyCode::BackTab));
        assert_eq!(monitor.view, 3);
        assert!(matches!(monitor.key(key(KeyCode::Char('q'))), Action::Quit));
    }
}
