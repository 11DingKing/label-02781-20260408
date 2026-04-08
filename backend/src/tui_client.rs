use crate::client::{ConnectionStatus, SharedClientState};
use crate::protocol::*;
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
use std::sync::Arc;
use tokio::net::UdpSocket;
use tokio::time::{interval, Duration};

const ACCENT: Color = Color::Rgb(0, 188, 212);
const BG_DARK: Color = Color::Rgb(30, 30, 46);
const BG_CARD: Color = Color::Rgb(40, 42, 58);
const TEXT_PRIMARY: Color = Color::Rgb(205, 214, 244);
const TEXT_DIM: Color = Color::Rgb(127, 132, 156);
const GREEN: Color = Color::Rgb(166, 227, 161);
const RED: Color = Color::Rgb(243, 139, 168);
const YELLOW: Color = Color::Rgb(249, 226, 175);
const BLUE: Color = Color::Rgb(137, 180, 250);

pub async fn run_client_tui(state: SharedClientState) -> Result<()> {
    enable_raw_mode()?;
    stdout().execute(EnterAlternateScreen)?;

    let backend = CrosstermBackend::new(stdout());
    let mut terminal = Terminal::new(backend)?;

    let mut tick = interval(Duration::from_millis(200));

    // Create a UDP socket for punch requests from TUI
    let punch_socket = Arc::new(UdpSocket::bind("0.0.0.0:0").await?);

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
                s.nickname.clone(),
                s.virtual_ip.clone(),
                s.status.clone(),
                s.sorted_peers().into_iter().cloned().collect::<Vec<_>>(),
                s.logs.clone(),
                s.traffic_per_min,
                s.total_bytes_in,
                s.total_bytes_out,
                s.selected_peer_idx,
                s.tun_enabled,
                s.relay_mode.clone(),
                s.relay_rate_limited,
                s.relay_dropped_bytes,
            )
        };

        terminal.draw(|f| {
            draw_client_ui(f, &state_snapshot);
        })?;

        if event::poll(Duration::from_millis(50))? {
            if let Event::Key(key) = event::read()? {
                if key.kind == KeyEventKind::Press {
                    match key.code {
                        KeyCode::Char('q') | KeyCode::Char('Q') => {
                            let mut s = state.lock().await;
                            s.running = false;
                            s.add_log("Disconnecting...");
                            break;
                        }
                        KeyCode::Up | KeyCode::Char('k') => {
                            let mut s = state.lock().await;
                            if s.selected_peer_idx > 0 {
                                s.selected_peer_idx -= 1;
                            }
                        }
                        KeyCode::Down | KeyCode::Char('j') => {
                            let mut s = state.lock().await;
                            let max = s.peers.len().saturating_sub(1);
                            if s.selected_peer_idx < max {
                                s.selected_peer_idx += 1;
                            }
                        }
                        KeyCode::Char('p') | KeyCode::Char('P') | KeyCode::Enter => {
                            // Punch selected peer
                            let (target_vip, server_addr, already_punched) = {
                                let mut s = state.lock().await;
                                let peers = s.sorted_peers();
                                if let Some(peer) = peers.get(s.selected_peer_idx) {
                                    if peer.punched {
                                        let nick = peer.nickname.clone();
                                        s.add_log(&format!(
                                            "Already punched with {}",
                                            nick
                                        ));
                                        (None, s.server_addr, true)
                                    } else {
                                        (Some(peer.virtual_ip.clone()), s.server_addr, false)
                                    }
                                } else {
                                    (None, s.server_addr, false)
                                }
                            };

                            if !already_punched {
                                if let Some(vip) = target_vip {
                                    let msg = encode_message(
                                        MsgType::PunchRequest,
                                        &Payload::PunchRequest {
                                            target_vip: vip.clone(),
                                        },
                                    )?;
                                    punch_socket.send_to(&msg, server_addr).await?;
                                    let mut s = state.lock().await;
                                    s.total_bytes_out += msg.len() as u64;
                                    s.add_log(&format!("Punch request sent for {}", vip));
                                }
                            }
                        }
                        KeyCode::Char('d') | KeyCode::Char('D') => {
                            // Disconnect from selected punched peer
                            let mut s = state.lock().await;
                            let idx = s.selected_peer_idx;
                            let sorted: Vec<String> = s.sorted_peers().iter().map(|p| p.virtual_ip.clone()).collect();
                            if let Some(vip) = sorted.get(idx) {
                                let vip = vip.clone();
                                let nick = s.peers.get(&vip).map(|p| p.nickname.clone()).unwrap_or_default();
                                if let Some(p) = s.peers.get_mut(&vip) {
                                    p.punched = false;
                                    p.public_addr = None;
                                    p.latency_ms = None;
                                }
                                s.add_log(&format!("Disconnected P2P with {}", nick));
                            }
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

type ClientSnapshot = (
    String,                              // nickname
    String,                              // virtual_ip
    ConnectionStatus,                    // status
    Vec<crate::client::RemotePeer>,      // peers
    Vec<String>,                         // logs
    f64,                                 // traffic_per_min
    u64,                                 // bytes_in
    u64,                                 // bytes_out
    usize,                               // selected_peer_idx
    bool,                                // tun_enabled
    std::collections::HashMap<String, bool>, // relay_mode
    bool,                                // rate_limited
    u64,                                 // dropped_bytes
);

fn draw_client_ui(f: &mut Frame, snapshot: &ClientSnapshot) {
    let (nickname, vip, status, peers, logs, traffic, bytes_in, bytes_out, selected_idx, tun_enabled, relay_mode, rate_limited, dropped_bytes) = snapshot;

    let size = f.area();

    let bg_block = Block::default().style(Style::default().bg(BG_DARK));
    f.render_widget(bg_block, size);

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .margin(1)
        .constraints([
            Constraint::Length(3),  // Header
            Constraint::Min(6),    // Peer list
            Constraint::Length(6), // Connections
            Constraint::Min(6),   // Logs
            Constraint::Length(3), // Footer
        ])
        .split(size);

    draw_client_header(f, chunks[0], nickname, vip, status, *tun_enabled);
    draw_client_peers(f, chunks[1], peers, *selected_idx, relay_mode);
    draw_connections(f, chunks[2], peers);
    draw_client_logs(f, chunks[3], logs);
    draw_client_footer(f, chunks[4], *traffic, *bytes_in, *bytes_out, *rate_limited, *dropped_bytes);
}

fn draw_client_header(f: &mut Frame, area: Rect, nickname: &str, vip: &str, status: &ConnectionStatus, tun_enabled: bool) {
    let status_color = match status {
        ConnectionStatus::Connected => GREEN,
        ConnectionStatus::Connecting => YELLOW,
        ConnectionStatus::Disconnected => TEXT_DIM,
        ConnectionStatus::Error(_) => RED,
    };

    let tun_status = if tun_enabled { "TUN:ON" } else { "TUN:OFF" };
    let tun_color = if tun_enabled { GREEN } else { RED };

    let header_text = vec![Line::from(vec![
        Span::styled(
            "  P2P Punch Client v1.0  ",
            Style::default().fg(ACCENT).add_modifier(Modifier::BOLD),
        ),
        Span::styled(
            format!("  [{}]  ", status),
            Style::default().fg(status_color),
        ),
        Span::styled(
            format!("  VIP: {}  ", if vip.is_empty() { "N/A" } else { vip }),
            Style::default().fg(TEXT_PRIMARY),
        ),
        Span::styled(
            format!("  Nick: {}  ", nickname),
            Style::default().fg(BLUE),
        ),
        Span::styled(
            format!("  [{}]  ", tun_status),
            Style::default().fg(tun_color),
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

fn draw_client_peers(f: &mut Frame, area: Rect, peers: &[crate::client::RemotePeer], selected: usize, relay_mode: &std::collections::HashMap<String, bool>) {
    let header_cells = ["#", "Nickname", "Virtual IP", "Status", "Mode"]
        .iter()
        .map(|h| Cell::from(*h).style(Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)));
    let header = Row::new(header_cells).height(1);

    let rows: Vec<Row> = peers
        .iter()
        .enumerate()
        .map(|(i, p)| {
            let (status_text, status_color) = if p.punched {
                ("Punched ✓", GREEN)
            } else {
                ("Online", YELLOW)
            };

            let is_relay = relay_mode.get(&p.virtual_ip).copied().unwrap_or(false);
            let mode_text = if p.punched {
                "P2P"
            } else if is_relay {
                "Relay"
            } else {
                "N/A"
            };
            let mode_color = if p.punched { GREEN } else if is_relay { YELLOW } else { TEXT_DIM };

            let row_style = if i == selected {
                Style::default().bg(Color::Rgb(55, 58, 78))
            } else {
                Style::default()
            };

            Row::new(vec![
                Cell::from(format!("[{}]", i + 1)).style(Style::default().fg(TEXT_DIM)),
                Cell::from(p.nickname.clone()).style(Style::default().fg(TEXT_PRIMARY)),
                Cell::from(p.virtual_ip.clone()).style(Style::default().fg(TEXT_PRIMARY)),
                Cell::from(status_text).style(Style::default().fg(status_color)),
                Cell::from(mode_text).style(Style::default().fg(mode_color)),
            ])
            .style(row_style)
        })
        .collect();

    let table = Table::new(
        rows,
        [
            Constraint::Length(5),
            Constraint::Length(15),
            Constraint::Length(14),
            Constraint::Length(12),
            Constraint::Min(8),
        ],
    )
    .header(header)
    .block(
        Block::default()
            .title(Span::styled(
                " Available Peers ",
                Style::default().fg(ACCENT).add_modifier(Modifier::BOLD),
            ))
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Rgb(88, 91, 112)))
            .style(Style::default().bg(BG_CARD)),
    );

    f.render_widget(table, area);
}

fn draw_connections(f: &mut Frame, area: Rect, peers: &[crate::client::RemotePeer]) {
    let punched: Vec<&crate::client::RemotePeer> = peers.iter().filter(|p| p.punched).collect();

    let lines: Vec<Line> = if punched.is_empty() {
        vec![Line::from(Span::styled(
            "  No active P2P connections",
            Style::default().fg(TEXT_DIM),
        ))]
    } else {
        punched
            .iter()
            .map(|p| {
                let latency = p
                    .latency_ms
                    .map(|l| format!("{}ms", l))
                    .unwrap_or_else(|| "N/A".to_string());
                let addr = p
                    .public_addr
                    .map(|a| a.to_string())
                    .unwrap_or_else(|| "unknown".to_string());

                Line::from(vec![
                    Span::styled("  ● ", Style::default().fg(GREEN)),
                    Span::styled(
                        format!("{} ", p.nickname),
                        Style::default().fg(TEXT_PRIMARY).add_modifier(Modifier::BOLD),
                    ),
                    Span::styled(
                        format!("({}) ", p.virtual_ip),
                        Style::default().fg(TEXT_DIM),
                    ),
                    Span::styled("- P2P Direct - ", Style::default().fg(BLUE)),
                    Span::styled(latency, Style::default().fg(YELLOW)),
                    Span::styled(format!("  [{}]", addr), Style::default().fg(TEXT_DIM)),
                ])
            })
            .collect()
    };

    let widget = Paragraph::new(lines).block(
        Block::default()
            .title(Span::styled(
                " Active Connections ",
                Style::default().fg(GREEN).add_modifier(Modifier::BOLD),
            ))
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Rgb(88, 91, 112)))
            .style(Style::default().bg(BG_CARD)),
    );

    f.render_widget(widget, area);
}

fn draw_client_logs(f: &mut Frame, area: Rect, logs: &[String]) {
    let visible_count = (area.height as usize).saturating_sub(2);
    let start = logs.len().saturating_sub(visible_count);
    let visible_logs: Vec<Line> = logs[start..]
        .iter()
        .map(|l| {
            let style = if l.contains("error") || l.contains("Error") || l.contains("failed") {
                Style::default().fg(RED)
            } else if l.contains("success") || l.contains("Registered") {
                Style::default().fg(GREEN)
            } else if l.contains("Punch") || l.contains("punch") {
                Style::default().fg(YELLOW)
            } else if l.contains("updated") {
                Style::default().fg(BLUE)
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

fn draw_client_footer(f: &mut Frame, area: Rect, traffic: f64, bytes_in: u64, bytes_out: u64, rate_limited: bool, dropped_bytes: u64) {
    let rate_info = if rate_limited {
        Span::styled(
            format!("  [RELAY LIMITED: {:.1}KB dropped]", dropped_bytes as f64 / 1024.0),
            Style::default().fg(RED).add_modifier(Modifier::BOLD),
        )
    } else {
        Span::styled(
            "  [Relay: OK ≤512KB/min]  [Signal: ≤3KB/min]",
            Style::default().fg(GREEN),
        )
    };

    let footer_text = vec![Line::from(vec![
        Span::styled("  [↑↓]", Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)),
        Span::styled("Select  ", Style::default().fg(TEXT_DIM)),
        Span::styled("[P]", Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)),
        Span::styled("unch  ", Style::default().fg(TEXT_DIM)),
        Span::styled("[D]", Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)),
        Span::styled("isconnect  ", Style::default().fg(TEXT_DIM)),
        Span::styled("[Q]", Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)),
        Span::styled("uit  ", Style::default().fg(TEXT_DIM)),
        Span::styled("  │  ", Style::default().fg(Color::Rgb(88, 91, 112))),
        Span::styled(
            format!(
                "TX: {:.1} KB/min  IN: {:.1}KB  OUT: {:.1}KB",
                traffic,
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
