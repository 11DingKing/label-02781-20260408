mod client;
mod protocol;
mod server;
mod tui_client;
mod tui_server;
mod tun_device;

use anyhow::Result;
use clap::{Parser, Subcommand};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::Mutex;

use crossterm::{
    event::{self, Event, KeyCode, KeyEventKind},
    terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen},
    ExecutableCommand,
};
use ratatui::{
    backend::CrosstermBackend,
    layout::{Constraint, Direction, Layout},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, Paragraph},
    Frame, Terminal,
};
use std::io::stdout;
use tokio::time::Duration;

const ACCENT: Color = Color::Rgb(0, 188, 212);
const BG_DARK: Color = Color::Rgb(30, 30, 46);
const BG_CARD: Color = Color::Rgb(40, 42, 58);
const TEXT_PRIMARY: Color = Color::Rgb(205, 214, 244);
const TEXT_DIM: Color = Color::Rgb(127, 132, 156);
const YELLOW: Color = Color::Rgb(249, 226, 175);
const RED: Color = Color::Rgb(243, 139, 168);

#[derive(Parser)]
#[command(
    name = "p2p-punch",
    version = "0.1.0",
    about = "P2P NAT Hole Punching Virtual LAN Tool"
)]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand)]
enum Commands {
    /// Run as relay server
    #[command(alias = "s")]
    Server {
        /// Port to listen on
        #[arg(short, long, default_value_t = protocol::DEFAULT_PORT)]
        port: u16,

        /// Disable TUI (headless mode for Docker / CI)
        #[arg(long, default_value_t = false)]
        no_tui: bool,

        /// Load demo peers with Chinese nicknames for testing
        #[arg(long, default_value_t = false)]
        demo: bool,
    },
    /// Run as client
    #[command(alias = "c")]
    Client {
        /// Server address (e.g., 1.2.3.4:9900)
        #[arg(short, long)]
        server: String,

        /// Your nickname
        #[arg(short, long, default_value = "Player")]
        nickname: String,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info"))
        .format_timestamp_secs()
        .init();

    let cli = Cli::parse();

    match cli.command {
        Some(Commands::Server { port, no_tui, demo }) => {
            run_server_mode(port, no_tui, demo).await?;
        }
        Some(Commands::Client { server, nickname }) => {
            run_client_mode(&server, &nickname).await?;
        }
        None => {
            // No subcommand: launch unified TUI mode selector
            run_mode_selector().await?;
        }
    }

    Ok(())
}

/// Unified TUI mode selector — allows switching between server/client within a single interface
async fn run_mode_selector() -> Result<()> {
    loop {
        let selection = show_mode_selection_screen().await?;
        match selection {
            ModeSelection::Server { port } => {
                run_server_mode(port, false, false).await?;
                // After server exits, loop back to mode selector
            }
            ModeSelection::Client { server_addr, nickname } => {
                run_client_mode(&server_addr, &nickname).await?;
                // After client exits, loop back to mode selector
            }
            ModeSelection::Quit => {
                break;
            }
        }
    }
    Ok(())
}

enum ModeSelection {
    Server { port: u16 },
    Client { server_addr: String, nickname: String },
    Quit,
}

#[derive(Clone, PartialEq)]
enum SelectorFocus {
    ModeChoice,     // choosing server vs client
    ServerPort,     // editing server port
    ClientServer,   // editing server address
    ClientNickname, // editing nickname
}

async fn show_mode_selection_screen() -> Result<ModeSelection> {
    enable_raw_mode()?;
    stdout().execute(EnterAlternateScreen)?;

    let backend = CrosstermBackend::new(stdout());
    let mut terminal = Terminal::new(backend)?;

    let mut selected_mode: usize = 0; // 0 = Server, 1 = Client
    let mut focus = SelectorFocus::ModeChoice;
    let mut server_port_input = "9900".to_string();
    let mut client_server_input = String::new();
    let mut client_nickname_input = "Player".to_string();
    let mut validation_error: Option<String> = None;

    let result = loop {
        terminal.draw(|f| {
            draw_mode_selector(
                f,
                selected_mode,
                &focus,
                &server_port_input,
                &client_server_input,
                &client_nickname_input,
                validation_error.as_deref(),
            );
        })?;

        if event::poll(Duration::from_millis(100))? {
            if let Event::Key(key) = event::read()? {
                if key.kind != KeyEventKind::Press {
                    continue;
                }
                // Clear validation error on any keypress
                validation_error = None;

                match (&focus, key.code) {
                    // Quit from mode choice
                    (SelectorFocus::ModeChoice, KeyCode::Char('q') | KeyCode::Char('Q') | KeyCode::Esc) => {
                        break ModeSelection::Quit;
                    }
                    // Navigate mode choice
                    (SelectorFocus::ModeChoice, KeyCode::Up | KeyCode::Char('k')) => {
                        selected_mode = 0;
                    }
                    (SelectorFocus::ModeChoice, KeyCode::Down | KeyCode::Char('j')) => {
                        selected_mode = 1;
                    }
                    (SelectorFocus::ModeChoice, KeyCode::Tab) => {
                        selected_mode = 1 - selected_mode;
                    }
                    // Confirm mode choice → move to parameter input
                    (SelectorFocus::ModeChoice, KeyCode::Enter) => {
                        if selected_mode == 0 {
                            focus = SelectorFocus::ServerPort;
                        } else {
                            focus = SelectorFocus::ClientServer;
                        }
                    }
                    // Server port input
                    (SelectorFocus::ServerPort, KeyCode::Esc) => {
                        focus = SelectorFocus::ModeChoice;
                    }
                    (SelectorFocus::ServerPort, KeyCode::Enter) => {
                        match server_port_input.parse::<u16>() {
                            Ok(port) if port > 0 => {
                                break ModeSelection::Server { port };
                            }
                            _ => {
                                validation_error = Some("Invalid port (1-65535)".to_string());
                            }
                        }
                    }
                    (SelectorFocus::ServerPort, KeyCode::Char(c)) if c.is_ascii_digit() => {
                        if server_port_input.len() < 5 {
                            server_port_input.push(c);
                        }
                    }
                    (SelectorFocus::ServerPort, KeyCode::Backspace) => {
                        server_port_input.pop();
                    }
                    // Client server address input
                    (SelectorFocus::ClientServer, KeyCode::Esc) => {
                        focus = SelectorFocus::ModeChoice;
                    }
                    (SelectorFocus::ClientServer, KeyCode::Enter | KeyCode::Tab) => {
                        if client_server_input.is_empty() {
                            validation_error = Some("Server address cannot be empty".to_string());
                        } else if let Err(e) = protocol::validate_server_addr(&client_server_input) {
                            validation_error = Some(e);
                        } else {
                            focus = SelectorFocus::ClientNickname;
                        }
                    }
                    (SelectorFocus::ClientServer, KeyCode::Char(c)) => {
                        client_server_input.push(c);
                    }
                    (SelectorFocus::ClientServer, KeyCode::Backspace) => {
                        client_server_input.pop();
                    }
                    // Client nickname input
                    (SelectorFocus::ClientNickname, KeyCode::Esc) => {
                        focus = SelectorFocus::ClientServer;
                    }
                    (SelectorFocus::ClientNickname, KeyCode::Enter) => {
                        let nickname = if client_nickname_input.trim().is_empty() {
                            "Player".to_string()
                        } else {
                            client_nickname_input.clone()
                        };
                        break ModeSelection::Client {
                            server_addr: client_server_input.clone(),
                            nickname,
                        };
                    }
                    (SelectorFocus::ClientNickname, KeyCode::Char(c)) => {
                        if client_nickname_input.len() < 20 {
                            client_nickname_input.push(c);
                        }
                    }
                    (SelectorFocus::ClientNickname, KeyCode::Backspace) => {
                        client_nickname_input.pop();
                    }
                    _ => {}
                }
            }
        }
    };

    disable_raw_mode()?;
    stdout().execute(LeaveAlternateScreen)?;
    Ok(result)
}

fn draw_mode_selector(
    f: &mut Frame,
    selected_mode: usize,
    focus: &SelectorFocus,
    server_port: &str,
    client_server: &str,
    client_nickname: &str,
    validation_error: Option<&str>,
) {
    let size = f.area();
    let bg = Block::default().style(Style::default().bg(BG_DARK));
    f.render_widget(bg, size);

    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .margin(2)
        .constraints([
            Constraint::Length(3),  // Title
            Constraint::Length(5),  // Mode buttons
            Constraint::Min(8),    // Parameters
            Constraint::Length(3), // Footer
        ])
        .split(size);

    // Title
    let title = Paragraph::new(Line::from(vec![
        Span::styled(
            "  P2P Punch v1.0  ",
            Style::default().fg(ACCENT).add_modifier(Modifier::BOLD),
        ),
        Span::styled(
            "  Select Mode  ",
            Style::default().fg(TEXT_PRIMARY),
        ),
    ]))
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(ACCENT))
            .style(Style::default().bg(BG_CARD)),
    );
    f.render_widget(title, chunks[0]);

    // Mode buttons
    let server_style = if selected_mode == 0 {
        Style::default().fg(BG_DARK).bg(ACCENT).add_modifier(Modifier::BOLD)
    } else {
        Style::default().fg(TEXT_DIM)
    };
    let client_style = if selected_mode == 1 {
        Style::default().fg(BG_DARK).bg(ACCENT).add_modifier(Modifier::BOLD)
    } else {
        Style::default().fg(TEXT_DIM)
    };

    let mode_lines = vec![
        Line::from(""),
        Line::from(vec![
            Span::styled("    [1] Server Mode    ", server_style),
            Span::raw("    "),
            Span::styled("    [2] Client Mode    ", client_style),
        ]),
        Line::from(""),
    ];
    let mode_widget = Paragraph::new(mode_lines).block(
        Block::default()
            .title(Span::styled(" Mode ", Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)))
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Rgb(88, 91, 112)))
            .style(Style::default().bg(BG_CARD)),
    );
    f.render_widget(mode_widget, chunks[1]);

    // Parameters area
    let mut param_lines = if *focus == SelectorFocus::ModeChoice {
        vec![
            Line::from(""),
            Line::from(Span::styled(
                "  Press Enter to configure the selected mode",
                Style::default().fg(TEXT_DIM),
            )),
        ]
    } else if *focus == SelectorFocus::ServerPort {
        let cursor = "█";
        vec![
            Line::from(""),
            Line::from(Span::styled(
                "  Server Port:",
                Style::default().fg(YELLOW).add_modifier(Modifier::BOLD),
            )),
            Line::from(vec![
                Span::styled("  > ", Style::default().fg(ACCENT)),
                Span::styled(server_port, Style::default().fg(TEXT_PRIMARY)),
                Span::styled(cursor, Style::default().fg(ACCENT)),
            ]),
            Line::from(""),
            Line::from(Span::styled(
                "  Press Enter to start server, Esc to go back",
                Style::default().fg(TEXT_DIM),
            )),
        ]
    } else if *focus == SelectorFocus::ClientServer {
        let cursor = "█";
        vec![
            Line::from(""),
            Line::from(Span::styled(
                "  Server Address (e.g. 1.2.3.4:9900):",
                Style::default().fg(YELLOW).add_modifier(Modifier::BOLD),
            )),
            Line::from(vec![
                Span::styled("  > ", Style::default().fg(ACCENT)),
                Span::styled(client_server, Style::default().fg(TEXT_PRIMARY)),
                Span::styled(cursor, Style::default().fg(ACCENT)),
            ]),
            Line::from(""),
            Line::from(Span::styled(
                "  Press Enter/Tab to continue, Esc to go back",
                Style::default().fg(TEXT_DIM),
            )),
        ]
    } else {
        // ClientNickname
        let cursor = "█";
        vec![
            Line::from(""),
            Line::from(Span::styled(
                "  Nickname:",
                Style::default().fg(YELLOW).add_modifier(Modifier::BOLD),
            )),
            Line::from(vec![
                Span::styled("  > ", Style::default().fg(ACCENT)),
                Span::styled(client_nickname, Style::default().fg(TEXT_PRIMARY)),
                Span::styled(cursor, Style::default().fg(ACCENT)),
            ]),
            Line::from(""),
            Line::from(Span::styled(
                "  Press Enter to connect, Esc to go back",
                Style::default().fg(TEXT_DIM),
            )),
        ]
    };

    // Show validation error if present
    if let Some(err) = validation_error {
        param_lines.push(Line::from(Span::styled(
            format!("  ⚠ {}", err),
            Style::default().fg(RED).add_modifier(Modifier::BOLD),
        )));
    }

    let params = Paragraph::new(param_lines).block(
        Block::default()
            .title(Span::styled(
                " Configuration ",
                Style::default().fg(ACCENT).add_modifier(Modifier::BOLD),
            ))
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Rgb(88, 91, 112)))
            .style(Style::default().bg(BG_CARD)),
    );
    f.render_widget(params, chunks[2]);

    // Footer
    let footer = Paragraph::new(Line::from(vec![
        Span::styled("  [↑↓/Tab]", Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)),
        Span::styled("Switch  ", Style::default().fg(TEXT_DIM)),
        Span::styled("[Enter]", Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)),
        Span::styled("Confirm  ", Style::default().fg(TEXT_DIM)),
        Span::styled("[Esc]", Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)),
        Span::styled("Back  ", Style::default().fg(TEXT_DIM)),
        Span::styled("[Q]", Style::default().fg(ACCENT).add_modifier(Modifier::BOLD)),
        Span::styled("uit  ", Style::default().fg(TEXT_DIM)),
    ]))
    .block(
        Block::default()
            .borders(Borders::ALL)
            .border_style(Style::default().fg(Color::Rgb(88, 91, 112)))
            .style(Style::default().bg(BG_CARD)),
    );
    f.render_widget(footer, chunks[3]);
}

async fn run_server_mode(port: u16, no_tui: bool, demo: bool) -> Result<()> {
    let state = Arc::new(Mutex::new(server::ServerState::new()));

    // 加载演示数据
    if demo {
        let mut s = state.lock().await;
        s.populate_demo_peers();
    }

    let state_net = state.clone();
    let net_handle = tokio::spawn(async move {
        if let Err(e) = server::run_server(port, state_net).await {
            eprintln!("Server error: {}", e);
        }
    });

    if no_tui {
        log::info!("Server running on 0.0.0.0:{} (headless, no TUI)", port);
        let _ = net_handle.await;
    } else {
        let state_tui = state.clone();
        tui_server::run_server_tui(state_tui, port).await?;

        {
            let mut s = state.lock().await;
            s.running = false;
        }
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), net_handle).await;
    }

    println!("Server stopped.");
    Ok(())
}

async fn run_client_mode(server_addr_str: &str, nickname: &str) -> Result<()> {
    let server_addr: SocketAddr = if server_addr_str.contains(':') {
        server_addr_str.parse()?
    } else {
        format!("{}:{}", server_addr_str, protocol::DEFAULT_PORT).parse()?
    };

    let state = Arc::new(Mutex::new(client::ClientState::new(
        nickname.to_string(),
        server_addr,
    )));

    let state_net = state.clone();
    let net_handle = tokio::spawn(async move {
        if let Err(e) = client::run_client(state_net).await {
            eprintln!("Client error: {}", e);
        }
    });

    let state_tui = state.clone();
    tui_client::run_client_tui(state_tui).await?;

    {
        let mut s = state.lock().await;
        s.running = false;
    }

    let _ = tokio::time::timeout(std::time::Duration::from_secs(2), net_handle).await;

    println!("Client disconnected.");
    Ok(())
}
