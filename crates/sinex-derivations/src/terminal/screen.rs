//! Searchable row changes from a streaming terminal. A row carries its last
//! published text as it scrolls, so a viewport move alone publishes nothing.
use std::collections::{BTreeMap, BTreeSet};
use unicode_width::UnicodeWidthChar;
use vte::{Params, Parser, Perform};

pub(super) struct Change {
    pub(super) text: String,
    pub(super) parents: Vec<usize>,
}

pub(super) struct Screen {
    parser: Parser,
    terminal: Terminal,
}

impl Screen {
    pub(super) fn new(cols: usize, rows: usize) -> Self {
        Self {
            parser: Parser::new(),
            terminal: Terminal {
                cols: cols.max(1),
                rows: rows.max(1),
                wrap: true,
                ..Default::default()
            },
        }
    }

    pub(super) fn push(
        &mut self,
        index: usize,
        code: &str,
        data: &str,
    ) -> Result<Vec<Change>, String> {
        let term = &mut self.terminal;
        term.index = index;
        match code {
            "o" => {
                // vte dispatches UTF-8 C1 controls as individual execute
                // callbacks. Expand them to their equivalent ESC forms so
                // the parser also enters and leaves string states.
                let mut start = 0;
                for (offset, c) in data.match_indices(|c| ('\u{80}'..='\u{9f}').contains(&c)) {
                    self.parser.advance(term, &data.as_bytes()[start..offset]);
                    self.parser.advance(term, &[0x1b, c.as_bytes()[1] - 0x40]);
                    start = offset + c.len();
                }
                self.parser.advance(term, &data.as_bytes()[start..]);
            }
            "r" => {
                let (w, h) = data
                    .split_once('x')
                    .ok_or("resize needs columns and rows")?;
                let cols = w
                    .parse::<usize>()
                    .map_err(|error| format!("resize columns: {error}"))?;
                let rows = h
                    .parse::<usize>()
                    .map_err(|error| format!("resize rows: {error}"))?;
                if cols == 0 || rows == 0 {
                    return Err("resize dimensions must be positive".into());
                }
                term.cols = cols;
                term.rows = rows;
                term.active.resize(cols, rows);
                if let Some(main) = &mut term.main {
                    main.resize(cols, rows);
                }
            }
            // Input, markers and extensions are not display output.
            _ => return Ok(Vec::new()),
        }
        term.flush();
        Ok(std::mem::take(&mut term.changes))
    }
}

struct Glyph {
    text: String,
    width: usize,
    source: usize,
    accents: Vec<usize>,
}

#[derive(Default)]
struct Row {
    cells: BTreeMap<usize, Glyph>,
    previous: String,
    dirty: bool,
}

impl Row {
    fn erase(&mut self, start: usize, end: usize) {
        // Include a double-width glyph straddling the left edge.
        let start = start
            .checked_sub(1)
            .filter(|x| self.cells.get(x).is_some_and(|glyph| glyph.width == 2))
            .unwrap_or(start);
        while let Some((&x, _)) = self.cells.range(start..end).next() {
            self.cells.remove(&x);
            self.dirty = true;
        }
    }

    fn flush(&mut self, index: usize, changes: &mut Vec<Change>) {
        if !std::mem::take(&mut self.dirty) {
            return;
        }
        let mut text = String::new();
        let mut parents = BTreeSet::from([index]);
        let mut next = 0;
        let last = self
            .cells
            .iter()
            .rev()
            .find(|(_, glyph)| !glyph.text.trim().is_empty())
            .map(|(&x, _)| x);
        for (&x, glyph) in self.cells.iter().take_while(|(x, _)| Some(**x) <= last) {
            // An unpainted gap is one search separator regardless of its
            // coordinate extent. Literal spaces remain literal.
            if x > next && !text.is_empty() {
                text.push(' ');
            }
            text.push_str(&glyph.text);
            next = x.saturating_add(glyph.width);
            parents.insert(glyph.source);
            parents.extend(glyph.accents.iter().copied());
        }
        text.truncate(text.trim_end().len());
        if text != self.previous {
            self.previous.clone_from(&text);
            if !text.is_empty() {
                changes.push(Change {
                    text,
                    parents: parents.into_iter().collect(),
                });
            }
        }
    }
}

#[derive(Default)]
struct Buffer {
    lines: BTreeMap<usize, Row>,
    x: usize,
    y: usize,
    saved: (usize, usize),
    pending_wrap: bool,
    margins: Option<(usize, usize)>,
}

impl Buffer {
    fn resize(&mut self, cols: usize, rows: usize) {
        let offset = self.y.saturating_sub(rows - 1);
        self.y -= offset;
        self.x = self.x.min(cols - 1);
        self.pending_wrap = false;
        self.margins = None;
        self.lines = std::mem::take(&mut self.lines)
            .into_iter()
            .filter_map(|(y, mut row)| {
                let y = y.checked_sub(offset)?;
                row.erase(cols, usize::MAX);
                (y < rows).then_some((y, row))
            })
            .collect();
    }
}

#[derive(Default)]
struct Terminal {
    active: Buffer,
    main: Option<Buffer>,
    cols: usize,
    rows: usize,
    index: usize,
    changes: Vec<Change>,
    wrap: bool,
}

impl Terminal {
    fn flush(&mut self) {
        self.active.lines.retain(|_, row| {
            row.flush(self.index, &mut self.changes);
            !row.cells.is_empty()
        });
    }

    fn alternate(&mut self, enter: bool) {
        if enter == self.main.is_some() {
            return;
        }
        self.flush();
        if enter {
            self.main = Some(std::mem::take(&mut self.active));
        } else if let Some(main) = self.main.take() {
            self.active = main;
        }
    }

    fn region(&self) -> (usize, usize) {
        self.active.margins.unwrap_or((0, self.rows - 1))
    }

    fn scroll(&mut self, top: usize, bottom: usize, count: usize, up: bool) {
        let lines = &mut self.active.lines;
        let mut moved = lines.split_off(&top);
        lines.append(&mut moved.split_off(&(bottom + 1)));
        for (y, mut row) in moved {
            let to = if up {
                y.checked_sub(count)
            } else {
                y.checked_add(count)
            };
            if let Some(y) = to.filter(|y| (top..=bottom).contains(y)) {
                lines.insert(y, row);
            } else {
                row.flush(self.index, &mut self.changes);
            }
        }
    }

    fn line_feed(&mut self) {
        let (top, bottom) = self.region();
        self.active.pending_wrap = false;
        if self.active.y == bottom {
            self.scroll(top, bottom, 1, true);
        } else {
            self.active.y = (self.active.y + 1).min(self.rows - 1);
        }
    }

    fn position(&mut self, x: usize, y: usize) {
        self.active.pending_wrap = false;
        self.active.x = x.min(self.cols - 1);
        self.active.y = y.min(self.rows - 1);
    }

    fn erase_display(&mut self, mode: usize) {
        let (x, y) = (self.active.x, self.active.y);
        for (&line, row) in &mut self.active.lines {
            match mode {
                0 if line >= y => row.erase(if line == y { x } else { 0 }, self.cols),
                1 if line <= y => row.erase(0, if line == y { x + 1 } else { self.cols }),
                2 => row.erase(0, self.cols),
                _ => {}
            }
        }
    }
}

impl Perform for Terminal {
    fn print(&mut self, c: char) {
        let Some(width) = c.width() else { return };
        if width == 0 {
            let buf = &mut self.active;
            let end = buf.x + usize::from(buf.pending_wrap);
            if let Some(row) = buf.lines.get_mut(&buf.y)
                && let Some((&x, glyph)) = row.cells.range_mut(..end).next_back()
                && x + glyph.width == end
            {
                glyph.text.push(c);
                glyph.accents.push(self.index);
                row.dirty = true;
            }
            return;
        }
        let width = width.min(self.cols);
        if self.wrap && (self.active.pending_wrap || self.active.x > self.cols - width) {
            self.active.x = 0;
            self.line_feed();
        }
        let buf = &mut self.active;
        let x = buf.x.min(self.cols - width);
        let row = buf.lines.entry(buf.y).or_default();
        row.erase(x, x + width);
        row.cells.insert(
            x,
            Glyph {
                text: c.to_string(),
                width,
                source: self.index,
                accents: Vec::new(),
            },
        );
        row.dirty = true;
        buf.pending_wrap = self.wrap && x + width == self.cols;
        buf.x = (x + width).min(self.cols - 1);
    }

    fn execute(&mut self, byte: u8) {
        let (x, y) = (self.active.x, self.active.y);
        match byte {
            8 => self.position(x.saturating_sub(1), y),
            9 => self.position(x.saturating_add(8) & !7, y),
            10..=12 => self.line_feed(),
            13 => self.position(0, y),
            _ => {}
        }
    }

    fn esc_dispatch(&mut self, intermediates: &[u8], ignore: bool, byte: u8) {
        if ignore || !intermediates.is_empty() {
            return;
        }
        match byte {
            b'7' => self.active.saved = (self.active.x, self.active.y),
            b'8' => self.position(self.active.saved.0, self.active.saved.1),
            b'D' => self.line_feed(),
            b'E' => {
                self.active.x = 0;
                self.line_feed();
            }
            b'M' => {
                let (top, bottom) = self.region();
                if self.active.y == top {
                    self.scroll(top, bottom, 1, false);
                } else {
                    self.position(self.active.x, self.active.y.saturating_sub(1));
                }
            }
            b'c' => {
                self.flush();
                self.active = Buffer::default();
                self.main = None;
                self.wrap = true;
            }
            _ => {}
        }
    }

    fn csi_dispatch(&mut self, params: &Params, intermediates: &[u8], ignore: bool, action: char) {
        if ignore {
            return;
        }
        if intermediates == b"?" && matches!(action, 'h' | 'l') {
            for param in params.iter() {
                match param[0] {
                    47 | 1047 | 1049 => self.alternate(action == 'h'),
                    7 => self.wrap = action == 'h',
                    _ => {}
                }
            }
            return;
        }
        if !intermediates.is_empty() {
            return;
        }
        let mut args = params.iter().map(|p| usize::from(p[0]));
        let mode = args.next().unwrap_or(0);
        let n = mode.max(1);
        let second = args.next().unwrap_or(0);
        let (x, y) = (self.active.x, self.active.y);
        match action {
            'A' => self.position(x, y.saturating_sub(n)),
            'B' | 'e' => self.position(x, y.saturating_add(n)),
            'C' | 'a' => self.position(x.saturating_add(n), y),
            'D' => self.position(x.saturating_sub(n), y),
            'E' => self.position(0, y.saturating_add(n)),
            'F' => self.position(0, y.saturating_sub(n)),
            'G' | '`' => self.position(n - 1, y),
            'd' => self.position(x, n - 1),
            'H' | 'f' => self.position(second.saturating_sub(1), n - 1),
            's' => self.active.saved = (x, y),
            'u' => self.position(self.active.saved.0, self.active.saved.1),
            'J' => self.erase_display(mode),
            'K' | 'X' => {
                if let Some(row) = self.active.lines.get_mut(&y) {
                    match (action, mode) {
                        ('X', _) => row.erase(x, x.saturating_add(n)),
                        (_, 0) => row.erase(x, self.cols),
                        (_, 1) => row.erase(0, x + 1),
                        (_, 2) => row.erase(0, self.cols),
                        _ => {}
                    }
                }
            }
            'P' | '@' => {
                if let Some(row) = self.active.lines.get_mut(&y) {
                    let count = n.min(self.cols - x);
                    if action == 'P' {
                        row.erase(x, x + count);
                    } else {
                        row.erase(x, x);
                        row.erase(self.cols - count, self.cols);
                    }
                    for (col, glyph) in row.cells.split_off(&x) {
                        let dest = if action == 'P' {
                            col - count
                        } else {
                            col + count
                        };
                        row.cells.insert(dest, glyph);
                    }
                    row.dirty = true;
                }
            }
            'r' => {
                let bottom = if second == 0 { self.rows } else { second };
                if n < bottom && bottom <= self.rows {
                    self.active.margins = Some((n - 1, bottom - 1));
                    self.position(0, 0);
                }
            }
            'S' | 'T' | 'L' | 'M' => {
                let (top, bottom) = self.region();
                if matches!(action, 'S' | 'T') {
                    self.scroll(top, bottom, n, action == 'S');
                } else if (top..=bottom).contains(&y) {
                    self.scroll(y, bottom, n, action == 'M');
                    self.position(0, y);
                }
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests;
