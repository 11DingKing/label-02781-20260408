use crate::server::SharedServerState;
use anyhow::Result;
use crossterm::{
    event::{self, Event, KeyCode, KeyEventKind},
    terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen},
    ExecutableCommand,
};
use ratatui::{
    backend::CrosstermBackend,
    layout::{Constraint, Direction, Layout, Rect},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Cell, Paragraph, Row, Table, Wrap},
    Frame, Terminal,
};
use std::io::stdout;
use tokio::time::{interval, Duration};

const ACCENT: Color = Color::Rgb(0, 188, 212);   // Cyan accent
const BG_DARK: Color = Color::Rgb(30, 30, 46);
const BG_CARD: Color = Color::Rgb(40, 42, 58);
const TEXT_PRIMARY: Color = Color::Rgb(205, 214, 244);
const TEXT_DIM: Color = Color::Rgb(127, 132, 156);
const GREEN: Color = Color::Rgb(166, 227, 161);
const RED: Color = Color::Rgb(243, 139, 168);
const YELLOW: Color = Color::Rgb(249, 226, 175);

pub async fn run_server_tui(state: SharedServerState, port: u16) -> Result<()> {
    enable_raw_mode()?;
    stdout().execute(EnterAlternateScreen)?;

    let backend = CrosstermBackend::new(stdout());
    let mut terminal = Terminal::new(backend)?;

    let mut tick = interval(Duration::from_millis(200));

    loop {
        {
            let s = state.lock().await;
            if !s.running {
                break;
            }
        }

        tick.tick().await;

        let state_snapshot = {
            let s = state.lock().await;
            (
                s.peers.values().cloned().collect::<Vec<_>>(),
                s.logs.clone(),
                s.traffic_per_min,
                s.peers.len(),
                s.total_bytes_in,
                s.total_bytes_out,
                s.relay_rate_limited,
                s.relay_dropped_bytes,
            )
        };

        terminal.draw(|f| {
            draw_server_ui(f, &state_snapshot, port);
        })?;

        // Handle input (non-blocking)
        if event::poll(Duration::from_millis(50))? {
            if let Event::Key(key) = event::read()? {
                if key.kind == KeyEventKind::Press {
                    match key.code {
                        KeyCode::Char('q') | KeyCode::Char('Q') => {
                            let mut s = state.lock().await;
                            s.running = false;
                            s.add_log("Server shutting down...");
                            break;
                        }
                        _ => {}
                    }
                }
            }
        }
    }

    disable_raw_mode()?;
    stdout().execute(LeaveAlternateScreen)?;
    Ok(())
}

type ServerSnapshot = (
    Vec<crate::server::ConnectedPeer>,
    Vec<String>,
    f64,
    usize,
    u64,
    u64,
    bool,  // rate_limited
    u64,   // dropped_bytes
);

fn draw_server_ui(f: &mut Frame, snapshot: &ServerSnapshot, port: u16) {
    let (peers, logs, traffic, peer_count, bytes_in, bytes_out, rate_limited, dropped_bytes) = snapshot;

    let size = f.area();

    // Background
    let bg_block = Block::default().style(Style::default().bg(BG_DARK));
    f.render_widget(bg_block, size);

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .margin(1)
        .constraints([
            Constraint::Length(3),  // Header
            Constraint::Min(8),    // Peer table
            Constraint::Min(8),    // Logs
            Constraint::Length(3), // Footer
        ])
        .split(size);

    // Header
    draw_server_header(f, chunks[0], port, *peer_count, *traffic);

    // Peer table
    draw_peer_table(f, chunks[1], peers);

    // Logs
    draw_logs(f, chunks[2], logs);

    // Footer
    draw_server_footer(f, chunks[3], *bytes_in, *bytes_out, *rate_limited, *dropped_bytes);
}

fn draw_server_header(f: &mut Frame, area: Rect, port: u16, count: usize, traffic: f64) {
    let header_text = vec![Line::from(vec![
        Span::styled("  P2P Punch Server v1.0  ", Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)),
        Span::styled(format!("  [Running :{port}]  "), Style::default().fg(GREEN)),
        Span::styled(
            format!("  Peers: {count}/{max}  ", max = crate::protocol::MAX_PEERS),
            Style::default().fg(TEXT_PRIMARY),
        ),
        Span::styled(
            format!("  Traffic: {traffic:.1} KB/min"),
            Style::default().fg(YELLOW),
        ),
    ])];

    let header = Paragraph::new(header_text).block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(ACCENT))
            .style(Style::default().bg(BG_CARD)),
    );
    f.render_widget(header, area);
}

fn draw_peer_table(f: &mut Frame, area: Rect, peers: &[crate::server::ConnectedPeer]) {
    let header_cells = ["Virtual IP", "Nickname", "Public Address", "Status", "Last Seen"]
        .iter()
        .map(|h| Cell::from(*h).style(Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)));
    let header = Row::new(header_cells).height(1);

    let rows: Vec<Row> = peers
        .iter()
        .map(|p| {
            let elapsed = p.last_heartbeat.elapsed().as_secs();
            let status_style = if elapsed < 60 {
                Style::default().fg(GREEN)
            } else {
                Style::default().fg(RED)
            };

            Row::new(vec![
                Cell::from(p.virtual_ip.clone()).style(Style::default().fg(TEXT_PRIMARY)),
                Cell::from(p.nickname.clone()).style(Style::default().fg(TEXT_PRIMARY)),
                Cell::from(p.public_addr.to_string()).style(Style::default().fg(TEXT_DIM)),
                Cell::from("Online").style(status_style),
                Cell::from(format!("{}s ago", elapsed)).style(Style::default().fg(TEXT_DIM)),
            ])
        })
        .collect();

    let table = Table::new(
        rows,
        [
            Constraint::Length(12),
            Constraint::Length(15),
            Constraint::Length(22),
            Constraint::Length(10),
            Constraint::Min(10),
        ],
    )
    .header(header)
    .block(
        Block::default()
            .title(Span::styled(
                " Online Peers ",
                Style::default().fg(ACCENT).add_modifier(Modifier::BOLD),
            ))
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Rgb(88, 91, 112)))
            .style(Style::default().bg(BG_CARD)),
    );

    f.render_widget(table, area);
}

fn draw_logs(f: &mut Frame, area: Rect, logs: &[String]) {
    let visible_count = (area.height as usize).saturating_sub(2);
    let start = logs.len().saturating_sub(visible_count);
    let visible_logs: Vec<Line> = logs[start..]
        .iter()
        .map(|l| {
            let style = if l.contains("error") || l.contains("Error") {
                Style::default().fg(RED)
            } else if l.contains("success") || l.contains("registered") {
                Style::default().fg(GREEN)
            } else if l.contains("Punch") {
                Style::default().fg(YELLOW)
            } else {
                Style::default().fg(TEXT_DIM)
            };
            Line::from(Span::styled(l.clone(), style))
        })
        .collect();

    let log_widget = Paragraph::new(visible_logs)
        .wrap(Wrap { trim: true })
        .block(
            Block::default()
                .title(Span::styled(
                    " Logs ",
                    Style::default().fg(ACCENT).add_modifier(Modifier::BOLD),
                ))
                .borders(Borders::ALL)
                .border_style(Style::default().fg(Color::Rgb(88, 91, 112)))
                .style(Style::default().bg(BG_CARD)),
        );

    f.render_widget(log_widget, area);
}

fn draw_server_footer(f: &mut Frame, area: Rect, bytes_in: u64, bytes_out: u64, rate_limited: bool, dropped_bytes: u64) {
    let rate_info = if rate_limited {
        Span::styled(
            format!("  [RELAY LIMITED: {:.1}KB dropped]", dropped_bytes as f64 / 1024.0),
            Style::default().fg(RED).add_modifier(Modifier::BOLD),
        )
    } else {
        Span::styled(
            "  [Relay: OK ≤512KB/min/peer]  [Signal: ≤3KB/min total]",
            Style::default().fg(GREEN),
        )
    };

    let footer_text = vec![Line::from(vec![
        Span::styled("  [Q]", Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)),
        Span::styled("uit  ", Style::default().fg(TEXT_DIM)),
        Span::styled("  │  ", Style::default().fg(Color::Rgb(88, 91, 112))),
        Span::styled(
            format!(
                "  IN: {:.1} KB  OUT: {:.1} KB  ",
                bytes_in as f64 / 1024.0,
                bytes_out as f64 / 1024.0
            ),
            Style::default().fg(TEXT_DIM),
        ),
        rate_info,
    ])];

    let footer = Paragraph::new(footer_text).block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Rgb(88, 91, 112)))
            .style(Style::default().bg(BG_CARD)),
    );
    f.render_widget(footer, area);
}
