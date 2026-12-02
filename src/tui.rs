use crate::client;
use crate::model::{NodeInfo, Task, TaskId, TaskState};
use crate::output::format_bytes;
use crate::protocol::{Request, Response};
use anyhow::Result;
use crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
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

/// Most recent tasks fetched in the "all" view; the active view is unbounded but small.
const HISTORY_LIMIT: usize = 500;
const REFRESH_INTERVAL: Duration = Duration::from_millis(1500);
const LOG_TAIL_BYTES: u64 = 256 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ViewFilter {
    mine_only: bool,
    active_only: bool,
}

/// One refresh result produced by the background fetcher.
struct Snapshot {
    filter: ViewFilter,
    current_user: Option<String>,
    tasks: Result<Vec<Task>, String>,
    nodes: Result<Vec<NodeInfo>, String>,
}

enum Overlay {
    None,
    Detail,
    Help,
    Log {
        task_id: TaskId,
        path: String,
        lines: Vec<String>,
        error: Option<String>,
    },
}

struct App {
    tasks: Vec<Task>,
    nodes: Vec<NodeInfo>,
    table_state: TableState,
    message: String,
    current_user: Option<String>,
    filter: ViewFilter,
    confirm_cancel: Option<TaskId>,
    overlay: Overlay,
    page_size: usize,
}

impl App {
    fn apply(&mut self, snapshot: Snapshot) {
        // Ignore results fetched for a filter the user has since changed.
        if snapshot.filter != self.filter {
            return;
        }
        if snapshot.current_user.is_some() {
            self.current_user = snapshot.current_user;
        }
        let prev_selected_id = self.selected_id();
        let mut error_message = None;
        match snapshot.tasks {
            Ok(mut tasks) => {
                tasks.sort_by(|left, right| {
                    state_rank(&left.state)
                        .cmp(&state_rank(&right.state))
                        .then_with(|| right.id.cmp(&left.id))
                });
                self.tasks = tasks;
            }
            Err(error) => error_message = Some(format!("refresh failed: {error}")),
        }
        match snapshot.nodes {
            Ok(mut nodes) => {
                nodes.sort_by(|left, right| left.name.cmp(&right.name));
                self.nodes = nodes;
            }
            Err(error) => {
                error_message.get_or_insert_with(|| format!("refresh failed: {error}"));
            }
        }
        if let Some(message) = error_message {
            self.message = message;
        } else if self.message == "connecting"
            || self.message == "refreshing…"
            || self.message.starts_with("refresh failed:")
        {
            self.message = "connected".into();
        }
        if self.tasks.is_empty() {
            self.table_state.select(None);
            if matches!(self.overlay, Overlay::Detail) {
                self.overlay = Overlay::None;
            }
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

    fn select_offset(&mut self, delta: isize) {
        if self.tasks.is_empty() {
            return;
        }
        let current = self.selected_index().unwrap_or(0) as isize;
        let last = self.tasks.len() as isize - 1;
        self.table_state
            .select(Some((current + delta).clamp(0, last) as usize));
    }
}

async fn fetch(filter: ViewFilter, need_user: bool) -> Snapshot {
    let current_user = if need_user {
        match client::local(&Request::UserWhoami).await {
            Ok(Response::User(user)) => Some(user.username),
            _ => None,
        }
    } else {
        None
    };
    let tasks = match client::local(&Request::List {
        state: None,
        owner: None,
        mine: filter.mine_only,
        active_only: filter.active_only,
        limit: (!filter.active_only).then_some(HISTORY_LIMIT),
    })
    .await
    {
        Ok(Response::Tasks(tasks)) => Ok(tasks),
        Ok(_) => Err("unexpected task list response".into()),
        Err(error) => Err(error.to_string()),
    };
    let nodes = match client::local(&Request::Nodes).await {
        Ok(Response::Nodes(nodes)) => Ok(nodes),
        Ok(_) => Err("unexpected node list response".into()),
        Err(error) => Err(error.to_string()),
    };
    Snapshot {
        filter,
        current_user,
        tasks,
        nodes,
    }
}

/// Fetch in the background so a slow or unreachable server never freezes the UI.
/// Refreshes on a timer and immediately whenever the filter changes or `r` is pressed.
fn spawn_fetcher(
    mut filter_rx: tokio::sync::watch::Receiver<ViewFilter>,
    kick: std::sync::Arc<tokio::sync::Notify>,
    tx: tokio::sync::mpsc::Sender<Snapshot>,
) {
    tokio::spawn(async move {
        let mut need_user = true;
        loop {
            let filter = *filter_rx.borrow_and_update();
            let snapshot = fetch(filter, need_user).await;
            if snapshot.current_user.is_some() {
                need_user = false;
            }
            if tx.send(snapshot).await.is_err() {
                return;
            }
            tokio::select! {
                _ = tokio::time::sleep(REFRESH_INTERVAL) => {}
                _ = kick.notified() => {}
                changed = filter_rx.changed() => {
                    if changed.is_err() {
                        return;
                    }
                }
            }
        }
    });
}

/// Last lines of a log file readable from this host.
fn read_log_tail(path: &str) -> Result<Vec<String>, String> {
    use std::io::{Read, Seek, SeekFrom};
    if path == "<hidden>" || path.is_empty() {
        return Err("log path is not visible to you".into());
    }
    let mut file = std::fs::File::open(path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            format!("{path} not found on this host (not written yet, or not on shared storage)")
        } else {
            format!("{path}: {error}")
        }
    })?;
    let len = file.metadata().map_err(|e| e.to_string())?.len();
    let start = len.saturating_sub(LOG_TAIL_BYTES);
    file.seek(SeekFrom::Start(start))
        .map_err(|e| e.to_string())?;
    let mut buf = Vec::new();
    file.take(LOG_TAIL_BYTES)
        .read_to_end(&mut buf)
        .map_err(|e| e.to_string())?;
    let text = String::from_utf8_lossy(&buf);
    let mut lines: Vec<String> = text.lines().map(str::to_owned).collect();
    if start > 0 && !lines.is_empty() {
        lines.remove(0); // partial first line
    }
    Ok(lines)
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

fn spawn_log_tail(
    task_id: TaskId,
    path: String,
    tx: tokio::sync::mpsc::Sender<(TaskId, Result<Vec<String>, String>)>,
) {
    tokio::task::spawn_blocking(move || {
        let result = read_log_tail(&path);
        let _ = tx.blocking_send((task_id, result));
    });
}

pub async fn run() -> Result<()> {
    let mut guard = TerminalGuard::enter()?;
    let mut app = App {
        tasks: Vec::new(),
        nodes: Vec::new(),
        table_state: TableState::default(),
        message: "connecting".into(),
        current_user: None,
        filter: ViewFilter {
            mine_only: false,
            active_only: true,
        },
        confirm_cancel: None,
        overlay: Overlay::None,
        page_size: 10,
    };
    let (filter_tx, filter_rx) = tokio::sync::watch::channel(app.filter);
    let kick = std::sync::Arc::new(tokio::sync::Notify::new());
    let (snapshot_tx, mut snapshot_rx) = tokio::sync::mpsc::channel(4);
    let (message_tx, mut message_rx) = tokio::sync::mpsc::channel::<String>(8);
    let (log_tx, mut log_rx) =
        tokio::sync::mpsc::channel::<(TaskId, Result<Vec<String>, String>)>(4);
    let (event_tx, mut event_rx) = tokio::sync::mpsc::channel::<Result<Event>>(32);
    let stop_events = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_events_flag = stop_events.clone();
    std::thread::spawn(move || {
        while !stop_events_flag.load(std::sync::atomic::Ordering::Relaxed) {
            match event::poll(Duration::from_millis(50)) {
                Ok(true) => {
                    let ev = event::read().map_err(anyhow::Error::from);
                    if event_tx.blocking_send(ev).is_err() {
                        break;
                    }
                }
                Ok(false) => {}
                Err(error) => {
                    let _ = event_tx.blocking_send(Err(error.into()));
                    break;
                }
            }
        }
    });
    struct StopGuard(std::sync::Arc<std::sync::atomic::AtomicBool>);
    impl Drop for StopGuard {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }
    let _stop_guard = StopGuard(stop_events);
    spawn_fetcher(filter_rx, kick.clone(), snapshot_tx);
    loop {
        guard.terminal.draw(|frame| draw(frame, &mut app))?;
        let key = tokio::select! {
            Some(snapshot) = snapshot_rx.recv() => {
                app.apply(snapshot);
                if let Overlay::Log { task_id, path, .. } = &app.overlay {
                    spawn_log_tail(*task_id, path.clone(), log_tx.clone());
                }
                continue;
            }
            Some(message) = message_rx.recv() => {
                app.message = message;
                continue;
            }
            Some((task_id, result)) = log_rx.recv() => {
                if let Overlay::Log {
                    task_id: current_id,
                    lines,
                    error,
                    ..
                } = &mut app.overlay
                    && *current_id == task_id
                {
                    match result {
                        Ok(tail) => {
                            *lines = tail;
                            *error = None;
                        }
                        Err(e) => *error = Some(e),
                    }
                }
                continue;
            }
            ev = event_rx.recv() => match ev {
                Some(Ok(Event::Key(key))) => key,
                Some(Ok(_)) => continue,
                Some(Err(error)) => return Err(error),
                None => return Ok(()),
            },
        };
        if key.kind != KeyEventKind::Press {
            continue;
        }
        if key.modifiers.contains(KeyModifiers::CONTROL) && key.code == KeyCode::Char('c') {
            return Ok(());
        }
        if let Some(pending_id) = app.confirm_cancel {
            app.confirm_cancel = None;
            if matches!(
                key.code,
                KeyCode::Char('y') | KeyCode::Char('Y') | KeyCode::Enter
            ) {
                app.message = format!("cancelling #{pending_id}…");
                let message_tx = message_tx.clone();
                let kick = kick.clone();
                tokio::spawn(async move {
                    let message = match client::local(&Request::Cancel { id: pending_id }).await {
                        Ok(Response::Task(task)) => {
                            format!("cancel requested for #{} ({})", task.id, task.state)
                        }
                        Ok(_) => "unexpected response".into(),
                        Err(error) => error.to_string(),
                    };
                    let _ = message_tx.send(message).await;
                    kick.notify_one();
                });
            } else {
                app.message = format!("cancel aborted for #{pending_id}");
            }
            continue;
        }
        match &app.overlay {
            Overlay::None => {}
            Overlay::Detail | Overlay::Help | Overlay::Log { .. } => {
                if matches!(
                    key.code,
                    KeyCode::Esc
                        | KeyCode::Enter
                        | KeyCode::Char('q')
                        | KeyCode::Char('d')
                        | KeyCode::Char('l')
                        | KeyCode::Char('?')
                ) {
                    app.overlay = Overlay::None;
                }
                continue;
            }
        }
        let page = app.page_size.max(1) as isize;
        match key.code {
            KeyCode::Char('q') | KeyCode::Esc => return Ok(()),
            KeyCode::Char('r') => {
                app.message = "refreshing…".into();
                kick.notify_one();
            }
            KeyCode::Char('?') => app.overlay = Overlay::Help,
            KeyCode::Enter | KeyCode::Char('d') => {
                if app.selected_task().is_some() {
                    app.overlay = Overlay::Detail;
                }
            }
            KeyCode::Char('l') => {
                if let Some(task) = app.selected_task() {
                    let task_id = task.id;
                    let path = task.stdout_path.clone();
                    app.overlay = Overlay::Log {
                        task_id,
                        path: path.clone(),
                        lines: Vec::new(),
                        error: Some("loading log…".into()),
                    };
                    spawn_log_tail(task_id, path, log_tx.clone());
                }
            }
            KeyCode::Char('a') => {
                app.filter.active_only = !app.filter.active_only;
                app.message = if app.filter.active_only {
                    "view: active tasks only".into()
                } else {
                    format!("view: all tasks (latest {HISTORY_LIMIT})")
                };
                let _ = filter_tx.send(app.filter);
            }
            KeyCode::Char('m') => {
                app.filter.mine_only = !app.filter.mine_only;
                app.message = if app.filter.mine_only {
                    format!(
                        "filter: mine ({})",
                        app.current_user.as_deref().unwrap_or("unknown")
                    )
                } else {
                    "filter: all users".into()
                };
                let _ = filter_tx.send(app.filter);
            }
            KeyCode::Down | KeyCode::Char('j') => app.select_offset(1),
            KeyCode::Up | KeyCode::Char('k') => app.select_offset(-1),
            KeyCode::PageDown => app.select_offset(page),
            KeyCode::PageUp => app.select_offset(-page),
            KeyCode::Home | KeyCode::Char('g') => app.select_offset(isize::MIN / 2),
            KeyCode::End | KeyCode::Char('G') => app.select_offset(isize::MAX / 2),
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
    match &app.overlay {
        Overlay::None => {}
        Overlay::Detail => draw_detail_modal(frame, app),
        Overlay::Help => draw_help_modal(frame),
        Overlay::Log {
            task_id,
            path,
            lines,
            error,
        } => draw_log_modal(frame, *task_id, path, lines, error.as_deref()),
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
    // Rows visible below the border and header line; used for PgUp/PgDn.
    app.page_size = area.height.saturating_sub(2) as usize;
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
    let scope = if app.filter.active_only {
        "ACTIVE"
    } else {
        "RECENT"
    };
    let queue_title = if app.filter.mine_only {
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
        Line::from(
            [
                key_hint(" ↑↓/jk ", "select"),
                key_hint("  Enter ", "detail"),
                key_hint("  l ", "log"),
                key_hint("  c ", "cancel"),
                key_hint("  a ", "active/recent"),
                key_hint("  m ", "mine/all"),
                key_hint("  ? ", "help"),
                key_hint("  q ", "quit"),
            ]
            .into_iter()
            .flatten()
            .chain(std::iter::once(Span::styled(
                format!("    {}", app.message),
                Style::default().fg(MUTED),
            )))
            .collect::<Vec<_>>(),
        ),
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
    let popup = centered(frame.area(), 96, 22);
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

fn key_hint(key: &'static str, label: &'static str) -> [Span<'static>; 2] {
    [
        Span::styled(
            key,
            Style::default().fg(YELLOW).add_modifier(Modifier::BOLD),
        ),
        Span::styled(label, Style::default().fg(MUTED)),
    ]
}

fn centered(area: Rect, max_w: u16, max_h: u16) -> Rect {
    let width = area.width.saturating_sub(4).min(max_w);
    let height = area.height.saturating_sub(2).min(max_h);
    Rect {
        x: area.x + area.width.saturating_sub(width) / 2,
        y: area.y + area.height.saturating_sub(height) / 2,
        width,
        height,
    }
}

fn draw_help_modal(frame: &mut ratatui::Frame<'_>) {
    let popup = centered(frame.area(), 60, 20);
    let rows = [
        ("↑ ↓ / j k", "move selection"),
        ("PgUp PgDn", "move one page"),
        ("Home End / g G", "first / last task"),
        ("Enter / d", "task details"),
        ("l", "follow the task's stdout log (this host)"),
        ("c", "cancel the selected task (asks to confirm)"),
        ("a", "toggle active tasks / recent history"),
        ("m", "toggle my tasks / all users"),
        ("r", "refresh now"),
        ("?", "this help"),
        ("q / Esc", "quit (or close a popup)"),
    ];
    let mut lines: Vec<Line> = rows
        .iter()
        .map(|(key, what)| {
            Line::from(vec![
                Span::styled(
                    format!(" {key:<16}"),
                    Style::default().fg(YELLOW).add_modifier(Modifier::BOLD),
                ),
                Span::raw(*what),
            ])
        })
        .collect();
    lines.push(Line::from(""));
    lines.push(Line::from(Span::styled(
        format!(
            " Refreshes every {:.1}s in the background.",
            REFRESH_INTERVAL.as_secs_f32()
        ),
        Style::default().fg(MUTED),
    )));
    frame.render_widget(Clear, popup);
    frame.render_widget(
        Paragraph::new(lines).block(
            Block::default()
                .borders(Borders::ALL)
                .border_style(Style::default().fg(CYAN))
                .title(Span::styled(
                    " KEYS ",
                    Style::default().fg(CYAN).add_modifier(Modifier::BOLD),
                )),
        ),
        popup,
    );
}

fn draw_log_modal(
    frame: &mut ratatui::Frame<'_>,
    task_id: TaskId,
    path: &str,
    lines: &[String],
    error: Option<&str>,
) {
    let area = frame.area();
    let popup = centered(area, area.width, area.height);
    let visible = popup.height.saturating_sub(2) as usize;
    let body: Vec<Line> = match error {
        Some(error) => vec![Line::from(Span::styled(
            error.to_owned(),
            Style::default().fg(RED),
        ))],
        None if lines.is_empty() => vec![Line::from(Span::styled(
            "(empty)",
            Style::default().fg(MUTED),
        ))],
        None => lines[lines.len().saturating_sub(visible)..]
            .iter()
            .map(|line| Line::from(line.as_str()))
            .collect(),
    };
    frame.render_widget(Clear, popup);
    frame.render_widget(
        Paragraph::new(body).wrap(Wrap { trim: false }).block(
            Block::default()
                .borders(Borders::ALL)
                .border_style(Style::default().fg(CYAN))
                .title(Span::styled(
                    format!(" LOG #{task_id} · {path} · following (Esc to close) "),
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn log_tail_reports_missing_and_hidden_paths_and_drops_partial_line() {
        assert!(
            read_log_tail("<hidden>")
                .unwrap_err()
                .contains("not visible")
        );
        assert!(
            read_log_tail("/nonexistent/tri-test.out")
                .unwrap_err()
                .contains("not found on this host")
        );
        let path = std::env::temp_dir().join(format!("tri-tui-tail-{}.out", std::process::id()));
        let mut content = String::from("first-partial-line-");
        content.push_str(&"x".repeat(LOG_TAIL_BYTES as usize));
        content.push_str("\nlast line\n");
        std::fs::write(&path, &content).unwrap();
        let lines = read_log_tail(path.to_str().unwrap()).unwrap();
        assert_eq!(lines, vec!["last line".to_owned()]);
        std::fs::remove_file(path).unwrap();
    }
}
