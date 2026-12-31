//! Drawing, in the yellow of the playground.

use ratatui::Frame;
use ratatui::layout::{Constraint, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, List, ListState, Paragraph, Wrap};

use super::app::{App, Mode, clean};

const YELLOW: Color = Color::Rgb(248, 194, 0);
const TEXT: Color = Color::Rgb(245, 242, 234);
const DIM: Color = Color::Rgb(189, 180, 160);
const LINE: Color = Color::Rgb(58, 51, 34);
const SELECTED: Color = Color::Rgb(46, 39, 20);
const ERROR: Color = Color::Rgb(255, 138, 128);

fn kind_color(kind: &str) -> Color {
    match kind {
        "string" => Color::Rgb(165, 214, 123),
        "hash" | "pathhash" => Color::Rgb(124, 199, 240),
        "list" | "stream" => Color::Rgb(255, 159, 90),
        "set" | "zset" => Color::Rgb(206, 160, 230),
        _ => YELLOW,
    }
}

fn frame_of(title: String, active: bool) -> Block<'static> {
    let color = if active { YELLOW } else { LINE };
    Block::bordered()
        .border_type(BorderType::Rounded)
        .border_style(Style::new().fg(color))
        .title(Span::styled(title, Style::new().fg(YELLOW).bold()))
}

pub fn draw(frame: &mut Frame, app: &App) {
    let [top, body, bottom, help] = Layout::vertical([
        Constraint::Length(1),
        Constraint::Min(3),
        Constraint::Length(3),
        Constraint::Length(1),
    ])
    .areas(frame.area());
    let [left, right] =
        Layout::horizontal([Constraint::Percentage(34), Constraint::Min(20)]).areas(body);

    let title = Line::from(vec![
        Span::styled(
            " mq-kv ",
            Style::new().bg(YELLOW).fg(Color::Rgb(35, 28, 0)).bold(),
        ),
        Span::styled(format!(" {}", app.status), Style::new().fg(DIM)),
    ]);
    frame.render_widget(title, top);

    let more = if app.more() { "+" } else { "" };
    let mut name = format!(" keys {}{more} ", app.keys.len());

    if !app.filter.is_empty() {
        name = format!(" keys {}{more} · {} ", app.keys.len(), clean(&app.filter));
    }

    let items = app.keys.iter().map(|key| {
        Line::from(vec![
            Span::styled(
                format!("{:<9}", key.kind),
                Style::new().fg(kind_color(&key.kind)),
            ),
            Span::styled(clean(&key.name), Style::new().fg(TEXT)),
        ])
    });
    let list = List::new(items)
        .block(frame_of(name, app.mode == Mode::Browse))
        .highlight_style(Style::new().bg(SELECTED).add_modifier(Modifier::BOLD))
        .highlight_symbol("▌");
    let mut state = ListState::default().with_selected(Some(app.selected));
    frame.render_stateful_widget(list, left, &mut state);

    let lines = app
        .detail
        .lines
        .iter()
        .enumerate()
        .skip(app.scroll)
        .map(|(number, line)| {
            let color = if line.starts_with("(error)") || app.detail.title == "error" {
                ERROR
            } else if number == 0 && !app.detail.title.starts_with('>') {
                DIM
            } else if line.starts_with('#') {
                YELLOW
            } else {
                TEXT
            };
            Line::styled(line.as_str(), Style::new().fg(color))
        });
    let detail = Paragraph::new(lines.collect::<Vec<_>>())
        .block(frame_of(format!(" {} ", app.detail.title), false))
        .wrap(Wrap { trim: false });
    frame.render_widget(detail, right);

    let (name, text) = match app.mode {
        Mode::Browse => (" command ", String::new()),
        Mode::Filter => (" filter ", app.input.clone()),
        Mode::Command => (" command ", app.input.clone()),
    };
    let typing = app.mode != Mode::Browse;
    let prompt = if typing {
        Line::from(vec![
            Span::styled("> ", Style::new().fg(YELLOW)),
            Span::styled(clean(&text), Style::new().fg(TEXT)),
            Span::styled("█", Style::new().fg(YELLOW)),
        ])
    } else {
        Line::styled("press : to run a command", Style::new().fg(DIM))
    };
    frame.render_widget(
        Paragraph::new(prompt).block(frame_of(name.into(), typing)),
        bottom,
    );

    let keys = match app.mode {
        Mode::Browse => " j/k move  d/u scroll  / filter  : command  r reload  q quit",
        Mode::Filter => " enter apply  esc cancel",
        Mode::Command => " enter run  ↑/↓ history  esc cancel",
    };
    frame.render_widget(Line::styled(keys, Style::new().fg(DIM)), help);
}
