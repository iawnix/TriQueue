use crate::client;
use crate::model::{NodeInfo, Task, TaskId, TaskState};
use crate::output::format_bytes;
use crate::protocol::{Request, Response};
use anyhow::Result;
use crossterm::event::{self, Event, KeyCode, KeyEventKind};
use crossterm::execute;
use crossterm::terminal::{
    EnterAlternateScreen, LeaveAlternateScreen, disable_raw_mode, enable_raw_mode,
};
use ratatui::Terminal;
use ratatui::backend::CrosstermBackend;
use ratatui::layout::{Constraint, Direction, Layout, Rect};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{
    Block, Borders, Cell, Clear, Gauge, Paragraph, Row, Table, TableState, Wrap,
};
use std::io::stdout;
use std::time::Duration;

const CYAN: Color = Color::Rgb(93, 205, 220);
const GREEN: Color = Color::Rgb(151, 208, 109);
const YELLOW: Color = Color::Rgb(235, 196, 106);
const RED: Color = Color::Rgb(235, 112, 112);
const MUTED: Color = Color::Rgb(136, 145, 161);
const PANEL: Color = Color::Rgb(43, 49, 62);

struct App {
    tasks: Vec<Task>,
    nodes: Vec<NodeInfo>,
    table_state: TableState,
    message: String,
    current_user: Option<String>,
    mine_only: bool,
    active_only: bool,
    confirm_cancel: Option<TaskId>,
    show_detail: bool,
}

impl App {
    async fn refresh(&mut self) {
        let mut error_message = None;
        if self.current_user.is_none()
            && let Ok(Response::User(user)) = client::local(&Request::UserWhoami).await
        {
            self.current_user = Some(user.username);
        }
        let prev_selected_id = self.selected_id();
        match client::local(&Request::List {
            state: None,
            owner: None,
            mine: self.mine_only,
            active_only: self.active_only,
            limit: None,
        })
        .await
        {
            Ok(Response::Tasks(mut tasks)) => {
                tasks.sort_by(|left, right| {
                    state_rank(&left.state)
                        .cmp(&state_rank(&right.state))
                        .then_with(|| right.id.cmp(&left.id))
                });
                self.tasks = tasks;
            }
            Ok(_) => error_message = Some("unexpected task list response".into()),
            Err(error) => error_message = Some(format!("refresh failed: {error}")),
        }
        match client::local(&Request::Nodes).await {
            Ok(Response::Nodes(nodes)) => {
                self.nodes = nodes;
                self.nodes.sort_by(|left, right| left.name.cmp(&right.name));
            }
            Ok(_) => {
                if error_message.is_none() {
                    error_message = Some("unexpected node list response".into());
                }
            }
            Err(error) => {
                if error_message.is_none() {
                    error_message = Some(format!("refresh failed: {error}"));
                }
            }
        }
        if let Some(message) = error_message {
            self.message = message;
        } else if self.message == "connecting" || self.message.starts_with("refresh failed:") {
            self.message = "connected".into();
        }
        if self.tasks.is_empty() {
            self.table_state.select(None);
        } else if let Some(prev_id) = prev_selected_id
            && let Some(idx) = self.tasks.iter().position(|t| t.id == prev_id)
        {
            self.table_state.select(Some(idx));
        } else {
            let clamped = self
                .table_state
                .selected()
                .unwrap_or(0)
                .min(self.tasks.len() - 1);
            self.table_state.select(Some(clamped));
        }
    }

    fn selected_index(&self) -> Option<usize> {
        self.table_state
            .selected()
            .filter(|&idx| idx < self.tasks.len())
    }

    fn selected_task(&self) -> Option<&Task> {
        self.selected_index().and_then(|idx| self.tasks.get(idx))
    }

    fn selected_id(&self) -> Option<TaskId> {
        self.selected_task().map(|task| task.id)
    }
}

struct TerminalGuard {
    terminal: Terminal<CrosstermBackend<std::io::Stdout>>,
}

impl TerminalGuard {
    fn enter() -> Result<Self> {
        enable_raw_mode()?;
        let mut out = stdout();
        if let Err(error) = execute!(out, EnterAlternateScreen) {
            let _ = disable_raw_mode();
            return Err(error.into());
        }
        let backend = CrosstermBackend::new(out);
        match Terminal::new(backend) {
            Ok(terminal) => Ok(Self { terminal }),
            Err(error) => {
                let _ = disable_raw_mode();
                let _ = execute!(stdout(), LeaveAlternateScreen);
                Err(error.into())
            }
        }
    }
}

impl Drop for TerminalGuard {
    fn drop(&mut self) {
        let _ = disable_raw_mode();
        let _ = execute!(self.terminal.backend_mut(), LeaveAlternateScreen);
        let _ = self.terminal.show_cursor();
    }
}

pub async fn run() -> Result<()> {
    let mut guard = TerminalGuard::enter()?;
    let mut app = App {
        tasks: Vec::new(),
        nodes: Vec::new(),
        table_state: TableState::default(),
        message: "connecting".into(),
        current_user: None,
        mine_only: false,
        active_only: false,
        confirm_cancel: None,
        show_detail: false,
    };
    app.refresh().await;
    loop {
        guard.terminal.draw(|frame| draw(frame, &mut app))?;
        if event::poll(Duration::from_millis(800))? {
            if let Event::Key(key) = event::read()? {
                if key.kind != KeyEventKind::Press {
                    continue;
                }
                if let Some(pending_id) = app.confirm_cancel {
                    match key.code {
                        KeyCode::Char('y') | KeyCode::Char('Y') | KeyCode::Enter => {
                            app.confirm_cancel = None;
                            app.message = match client::local(&Request::Cancel { id: pending_id })
                                .await
                            {
                                Ok(Response::Task(task)) => {
                                    format!("cancel requested for #{} ({})", task.id, task.state)
                                }
                                Ok(_) => "unexpected response".into(),
                                Err(error) => error.to_string(),
                            };
                            app.refresh().await;
                        }
                        _ => {
                            app.confirm_cancel = None;
                            app.message = format!("cancel aborted for #{pending_id}");
                        }
                    }
                    continue;
                }
                if app.show_detail {
                    match key.code {
                        KeyCode::Esc | KeyCode::Enter | KeyCode::Char('d') | KeyCode::Char('q') => {
                            app.show_detail = false;
                        }
                        _ => {}
                    }
                    continue;
                }
                match key.code {
                    KeyCode::Char('q') | KeyCode::Esc => return Ok(()),
                    KeyCode::Char('r') => app.refresh().await,
                    KeyCode::Enter | KeyCode::Char('d') => {
                        if app.selected_task().is_some() {
                            app.show_detail = true;
                        }
                    }
                    KeyCode::Char('a') => {
                        app.active_only = !app.active_only;
                        app.message = if app.active_only {
                            "view: active tasks only".into()
                        } else {
                            "view: all tasks".into()
                        };
                        app.refresh().await;
                    }
                    KeyCode::Char('m') => {
                        app.mine_only = !app.mine_only;
                        app.message = if app.mine_only {
                            format!(
                                "filter: mine ({})",
                                app.current_user.as_deref().unwrap_or("unknown")
                            )
                        } else {
                            "filter: all users".into()
                        };
                        app.refresh().await;
                    }
                    KeyCode::Down | KeyCode::Char('j') => {
                        if !app.tasks.is_empty() {
                            let next =
                                (app.selected_index().unwrap_or(0) + 1).min(app.tasks.len() - 1);
                            app.table_state.select(Some(next));
                        }
                    }
                    KeyCode::Up | KeyCode::Char('k') => {
                        if !app.tasks.is_empty() {
                            let prev = app.selected_index().unwrap_or(0).saturating_sub(1);
                            app.table_state.select(Some(prev));
                        }
                    }
                    KeyCode::Char('c') => {
                        if let Some(id) = app.selected_id() {
                            app.confirm_cancel = Some(id);
                            app.message = format!(
                                "confirm cancel #{id}? press y/Enter to confirm, any other key to abort"
                            );
                        }
                    }
                    _ => {}
                }
            }
        } else {
            app.refresh().await;
        }
    }
}

fn draw(frame: &mut ratatui::Frame<'_>, app: &mut App) {
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(3),
            Constraint::Length(9),
            Constraint::Min(7),
            Constraint::Length(4),
        ])
        .split(frame.area());
    draw_header(frame, app, chunks[0]);
    draw_nodes(frame, app, chunks[1]);
    draw_tasks(frame, app, chunks[2]);
    draw_footer(frame, app, chunks[3]);
    if app.show_detail {
        draw_detail_modal(frame, app);
    }
}

fn draw_header(frame: &mut ratatui::Frame<'_>, app: &App, area: Rect) {
    let cpu_used: u32 = app.nodes.iter().map(|node| node.cpu_used).sum();
    let cpu_total: u32 = app.nodes.iter().map(|node| node.cpu_total).sum();
    let mem_used: u64 = app.nodes.iter().map(|node| node.memory_used).sum();
    let mem_total: u64 = app.nodes.iter().map(|node| node.memory_bytes).sum();
    let gpu_used: u32 = app.nodes.iter().map(|node| node.gpu_used).sum();
    let gpu_total: u32 = app.nodes.iter().map(|node| node.gpu_total).sum();
    let online = app.nodes.iter().filter(|node| node.online).count();
    let running = app
        .tasks
        .iter()
        .filter(|task| task.state == TaskState::Run)
        .count();
    let waiting = app
        .tasks
        .iter()
        .filter(|task| task.state == TaskState::Wait)
        .count();
    let failed = app
        .tasks
        .iter()
        .filter(|task| task.state == TaskState::Fail)
        .count();
    let line = Line::from(vec![
        Span::styled(
            " TRI ",
            Style::default()
                .fg(Color::Black)
                .bg(CYAN)
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled(
            "  QUEUE",
            Style::default().fg(CYAN).add_modifier(Modifier::BOLD),
        ),
        Span::styled(
            format!(
                "   {} nodes · {}/{} CPU · {}/{} GPU · {}/{} MEM",
                online,
                cpu_used,
                cpu_total,
                gpu_used,
                gpu_total,
                format_bytes(mem_used),
                format_bytes(mem_total)
            ),
            Style::default().fg(MUTED),
        ),
        Span::styled(
            format!(
                "   {} running  {} waiting  {} failed  {} total",
                running,
                waiting,
                failed,
                app.tasks.len()
            ),
            Style::default().fg(Color::White),
        ),
    ]);
    frame.render_widget(
        Paragraph::new(line).block(
            Block::default()
                .borders(Borders::BOTTOM)
                .border_style(Style::default().fg(MUTED)),
        ),
        area,
    );
}

fn draw_nodes(frame: &mut ratatui::Frame<'_>, app: &App, area: Rect) {
    let block = Block::default()
        .borders(Borders::TOP)
        .border_style(Style::default().fg(MUTED))
        .title(Span::styled(
            " NODES ",
            Style::default().fg(CYAN).add_modifier(Modifier::BOLD),
        ));
    let inner = block.inner(area);
    frame.render_widget(block, area);
    if app.nodes.is_empty() {
        frame.render_widget(
            Paragraph::new("waiting for node registration…").style(Style::default().fg(MUTED)),
            inner,
        );
        return;
    }
    let constraints = vec![Constraint::Ratio(1, app.nodes.len() as u32); app.nodes.len()];
    let cards = Layout::default()
        .direction(Direction::Horizontal)
        .constraints(constraints)
        .split(inner);
    for (node, card) in app.nodes.iter().zip(cards.iter()) {
        draw_node_card(frame, node, *card);
    }
}

fn draw_node_card(frame: &mut ratatui::Frame<'_>, node: &NodeInfo, area: Rect) {
    let border = if node.quarantined {
        YELLOW
    } else if node.online {
        GREEN
    } else {
        RED
    };
    let state = if node.quarantined {
        "● quarantined"
    } else if node.online {
        "● online"
    } else {
        "● offline"
    };
    let title = Line::from(vec![
        Span::styled(
            format!(" {} ", node.name),
            Style::default()
                .fg(Color::White)
                .add_modifier(Modifier::BOLD),
        ),
        Span::styled(state, Style::default().fg(border)),
    ]);
    let block = Block::default()
        .borders(Borders::LEFT | Borders::RIGHT)
        .border_style(Style::default().fg(PANEL))
        .title(title);
    let inner = block.inner(area);
    frame.render_widget(block, area);
    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Length(1),
            Constraint::Min(1),
        ])
        .split(inner);
    let cpu_ratio = ratio(node.cpu_used as u64, node.cpu_total as u64);
    let mem_ratio = ratio(node.memory_used, node.memory_bytes);
    frame.render_widget(
        Gauge::default()
            .ratio(cpu_ratio)
            .label(format!("CPU  {}/{}", node.cpu_used, node.cpu_total))
            .gauge_style(Style::default().fg(CYAN).bg(PANEL)),
        rows[0],
    );
    frame.render_widget(
        Gauge::default()
            .ratio(mem_ratio)
            .label(format!(
                "MEM  {}/{}",
                format_bytes(node.memory_used),
                format_bytes(node.memory_bytes)
            ))
            .gauge_style(Style::default().fg(YELLOW).bg(PANEL)),
        rows[1],
    );
    frame.render_widget(
        Paragraph::new(Line::from(vec![
            Span::styled(
                format!(
                    "  {} task{}",
                    node.running_tasks.len(),
                    if node.running_tasks.len() == 1 {
                        ""
                    } else {
                        "s"
                    }
                ),
                Style::default().fg(Color::White),
            ),
            Span::styled(format!("   {}", node.address), Style::default().fg(MUTED)),
        ])),
        rows[2],
    );
    if node.gpu_total > 0 {
        frame.render_widget(
            Paragraph::new(format!("GPU  {}/{}", node.gpu_used, node.gpu_total))
                .style(Style::default().fg(GREEN)),
            rows[3],
        );
    }
}

fn draw_tasks(frame: &mut ratatui::Frame<'_>, app: &mut App, area: Rect) {
    let rows = app.tasks.iter().map(|task| {
        Row::new(vec![
            Cell::from(task.id.to_string()).style(Style::default().fg(MUTED)),
            Cell::from(task.owner.clone().unwrap_or_else(|| "--".into())),
            Cell::from(state_label(&task.state)).style(task_style(&task.state)),
            Cell::from(task.node.clone().unwrap_or_else(|| "--".into())),
            Cell::from(task.spec.requested_cpu.to_string()),
            Cell::from(task.spec.requested_gpus.to_string()),
            Cell::from(format_bytes(task.spec.requested_mem_bytes)),
            Cell::from(crate::format_elapsed(
                task.started_at.as_deref(),
                task.finished_at.as_deref(),
            )),
            Cell::from(task.spec.name.clone()),
        ])
    });
    let scope = if app.active_only { "ACTIVE" } else { "ALL" };
    let queue_title = if app.mine_only {
        format!(
            " QUEUE ({scope} · MINE: {}) ",
            app.current_user.as_deref().unwrap_or("--")
        )
    } else {
        format!(" QUEUE ({scope}) ")
    };
    let table = Table::new(
        rows,
        [
            Constraint::Length(6),
            Constraint::Length(10),
            Constraint::Length(11),
            Constraint::Length(8),
            Constraint::Length(5),
            Constraint::Length(5),
            Constraint::Length(9),
            Constraint::Length(11),
            Constraint::Min(14),
        ],
    )
    .header(
        Row::new(vec![
            "ID", "USER", "STATE", "NODE", "CPU", "GPU", "MEM", "TIME", "JOB",
        ])
        .style(Style::default().fg(MUTED).add_modifier(Modifier::BOLD)),
    )
    .row_highlight_style(
        Style::default()
            .bg(Color::Rgb(55, 63, 78))
            .add_modifier(Modifier::BOLD),
    )
    .highlight_symbol("› ")
    .column_spacing(1)
    .block(
        Block::default()
            .borders(Borders::TOP)
            .border_style(Style::default().fg(MUTED))
            .title(Span::styled(
                queue_title,
                Style::default().fg(CYAN).add_modifier(Modifier::BOLD),
            )),
    );
    frame.render_stateful_widget(table, area, &mut app.table_state);
}

fn draw_footer(frame: &mut ratatui::Frame<'_>, app: &App, area: Rect) {
    let selected = app.selected_task();
    let detail = if let Some(pending_id) = app.confirm_cancel {
        Span::styled(
            format!("Confirm cancel task #{pending_id}? [y/Enter = confirm, n/Esc = abort]"),
            Style::default().fg(RED).add_modifier(Modifier::BOLD),
        )
    } else {
        Span::styled(
            selected.map_or_else(
                || "No jobs in queue".into(),
                |task| {
                    format!(
                        "Selected  #{}  {}  ·  {}  ·  {}",
                        task.id,
                        task.spec.name,
                        state_label(&task.state),
                        task.stdout_path
                    )
                },
            ),
            Style::default().fg(Color::White),
        )
    };
    let lines = vec![
        Line::from(detail),
        Line::from(vec![
            Span::styled(
                " ↑↓/jk ",
                Style::default().fg(YELLOW).add_modifier(Modifier::BOLD),
            ),
            Span::styled("select", Style::default().fg(MUTED)),
            Span::styled(
                "  Enter ",
                Style::default().fg(YELLOW).add_modifier(Modifier::BOLD),
            ),
            Span::styled("detail", Style::default().fg(MUTED)),
            Span::styled(
                "  c ",
                Style::default().fg(YELLOW).add_modifier(Modifier::BOLD),
            ),
            Span::styled("cancel", Style::default().fg(MUTED)),
            Span::styled(
                "  a ",
                Style::default().fg(YELLOW).add_modifier(Modifier::BOLD),
            ),
            Span::styled("active/all", Style::default().fg(MUTED)),
            Span::styled(
                "  m ",
                Style::default().fg(YELLOW).add_modifier(Modifier::BOLD),
            ),
            Span::styled("mine/all", Style::default().fg(MUTED)),
            Span::styled(
                "  r ",
                Style::default().fg(YELLOW).add_modifier(Modifier::BOLD),
            ),
            Span::styled("refresh", Style::default().fg(MUTED)),
            Span::styled(
                "  q ",
                Style::default().fg(YELLOW).add_modifier(Modifier::BOLD),
            ),
            Span::styled("quit", Style::default().fg(MUTED)),
            Span::styled(format!("    {}", app.message), Style::default().fg(MUTED)),
        ]),
    ];
    frame.render_widget(
        Paragraph::new(lines).block(
            Block::default()
                .borders(Borders::TOP)
                .border_style(Style::default().fg(MUTED)),
        ),
        area,
    );
}

fn draw_detail_modal(frame: &mut ratatui::Frame<'_>, app: &App) {
    let Some(task) = app.selected_task() else {
        return;
    };
    let area = frame.area();
    let popup_w = area.width.saturating_sub(8).clamp(40, 96);
    let popup_h = area.height.saturating_sub(6).clamp(12, 22);
    let popup = Rect {
        x: area.x + (area.width.saturating_sub(popup_w)) / 2,
        y: area.y + (area.height.saturating_sub(popup_h)) / 2,
        width: popup_w,
        height: popup_h,
    };
    let mut lines = vec![
        Line::from(format!(
            "Owner:    {}   State: {}   Attempt: {}",
            task.owner.as_deref().unwrap_or("--"),
            task.state,
            task.attempt
        )),
        Line::from(format!(
            "Node:     {}   CPUs: {}   GPUs: {}   Mem: {}",
            task.node.as_deref().unwrap_or("--"),
            task.assigned_cpus.as_deref().unwrap_or("--"),
            task.assigned_gpus.as_deref().unwrap_or("--"),
            format_bytes(task.spec.requested_mem_bytes),
        )),
        Line::from(format!(
            "Created:  {}   Started: {}   Finished: {}",
            crate::format_timestamp(Some(&task.created_at)),
            crate::format_timestamp(task.started_at.as_deref()),
            crate::format_timestamp(task.finished_at.as_deref()),
        )),
        Line::from(format!(
            "Exit:     {}   Reason: {}",
            task.exit_code
                .map_or_else(|| "--".into(), |c| c.to_string()),
            task.completion_reason.as_deref().unwrap_or("--"),
        )),
        Line::from(format!(
            "Command:  {}",
            crate::command_to_string(&task.spec.command)
        )),
        Line::from(format!("Stdout:   {}", task.stdout_path)),
        Line::from(format!("Stderr:   {}", task.stderr_path)),
    ];
    if let Some(error) = &task.error {
        lines.push(Line::from(Span::styled(
            format!("Error:    {error}"),
            Style::default().fg(RED).add_modifier(Modifier::BOLD),
        )));
    }
    lines.push(Line::from(""));
    lines.push(Line::from(Span::styled(
        "Press Esc / Enter / d to close",
        Style::default().fg(MUTED),
    )));
    frame.render_widget(Clear, popup);
    frame.render_widget(
        Paragraph::new(lines).wrap(Wrap { trim: false }).block(
            Block::default()
                .borders(Borders::ALL)
                .border_style(Style::default().fg(CYAN))
                .title(Span::styled(
                    format!(" TASK #{} ({}) ", task.id, task.spec.name),
                    Style::default().fg(CYAN).add_modifier(Modifier::BOLD),
                )),
        ),
        popup,
    );
}

fn state_rank(state: &TaskState) -> u8 {
    match state {
        TaskState::Unknown => 0,
        TaskState::Run => 0,
        TaskState::Wait => 1,
        TaskState::Fail => 2,
        TaskState::Lost => 3,
        TaskState::Cancel => 4,
        TaskState::Done => 5,
        TaskState::Blocked => 6,
        TaskState::TimedOut => 7,
    }
}
fn state_label(state: &TaskState) -> &'static str {
    match state {
        TaskState::Unknown => "? unknown",
        TaskState::Wait => "· wait",
        TaskState::Run => "▶ run",
        TaskState::Done => "✓ done",
        TaskState::Fail => "! fail",
        TaskState::Cancel => "× cancel",
        TaskState::Lost => "? lost",
        TaskState::Blocked => "! blocked",
        TaskState::TimedOut => "! timed out",
    }
}
fn task_style(state: &TaskState) -> Style {
    Style::default()
        .fg(match state {
            TaskState::Unknown => Color::Magenta,
            TaskState::Wait => YELLOW,
            TaskState::Run => CYAN,
            TaskState::Done => GREEN,
            TaskState::Fail => RED,
            TaskState::Cancel => MUTED,
            TaskState::Lost => Color::Magenta,
            TaskState::Blocked => YELLOW,
            TaskState::TimedOut => RED,
        })
        .add_modifier(Modifier::BOLD)
}
fn ratio(used: u64, total: u64) -> f64 {
    if total == 0 {
        0.0
    } else {
        (used as f64 / total as f64).clamp(0.0, 1.0)
    }
}
