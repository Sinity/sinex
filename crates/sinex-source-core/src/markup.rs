//! Markup text and character references shared by sources and documents.
const HTML_BLOCKS: &[&str] = &[
    "p",
    "div",
    "br",
    "li",
    "tr",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "pre",
    "blockquote",
    "section",
    "article",
    "table",
    "ul",
    "ol",
    "dt",
    "dd",
];

/// The text inside the first `<name>` element.
pub fn element_text(markup: &str, name: &str) -> Option<String> {
    let lower = markup.to_ascii_lowercase();
    let open = element_start(&lower, &format!("<{name}"))?;
    let start = open + tag_end(&markup[open..])? + 1;
    let end = start + element_start(&lower[start..], &format!("</{name}"))?;
    let text = decode(&markup[start..end]).trim().to_owned();
    (!text.is_empty()).then_some(text)
}

fn element_start(markup: &str, prefix: &str) -> Option<usize> {
    markup.match_indices(prefix).find_map(|(at, _)| {
        markup
            .as_bytes()
            .get(at + prefix.len())
            .filter(|byte| byte.is_ascii_whitespace() || matches!(**byte, b'>' | b'/'))
            .map(|_| at)
    })
}

fn tag_end(markup: &str) -> Option<usize> {
    let mut quote = None;
    markup.char_indices().find_map(|(index, ch)| {
        match (quote, ch) {
            (Some(open), ch) if ch == open => quote = None,
            (None, '\'' | '"') => quote = Some(ch),
            (None, '>') => return Some(index),
            _ => {}
        }
        None
    })
}

/// Markup as plain text: the text between tags, entities decoded, a line end
/// after each of the `blocks` elements, nothing inside the `dropped` ones,
/// blank lines dropped and runs of spaces collapsed.
pub fn text(markup: &str, blocks: &[&str], dropped: &[&str]) -> String {
    let mut reader = MarkupText::new(blocks, dropped);
    reader.feed(markup);
    reader.finish()
}

/// Reads markup given in pieces of any size. It keeps only the text it has
/// produced, a pending reference and the part of a tag's name that could
/// still match one of the named elements. A tag left open at the end gives
/// nothing.
pub struct MarkupText<'a> {
    blocks: &'a [&'a str],
    dropped: &'a [&'a str],
    /// The longest name among `blocks` and `dropped`; a longer tag name
    /// cannot match, so no more of it is kept.
    longest: usize,
    out: String,
    /// The element whose content is being dropped.
    skipping: Option<String>,
    state: State,
}

enum State {
    Text,
    Reference(PendingReference),
    /// After `<`: the first characters, until they show a comment or a tag.
    Open(String),
    Tag(Tag),
    /// Inside `<!-- … -->`: how many `-` were just read.
    Comment(usize),
}

/// Named references fit in the table's longest key. Numeric references
/// can have arbitrarily many leading zeroes, even across input pieces.
/// Count them so an invalid reference can still be emitted verbatim.
struct PendingReference {
    raw: String,
    extra_zeroes: usize,
}

impl PendingReference {
    fn push(&mut self, c: char) {
        if c == '0' && number(&self.raw).is_some_and(|(digits, _)| matches!(digits, "0" | "+0")) {
            self.extra_zeroes += 1;
        } else {
            self.raw.push(c);
        }
    }

    fn literal(self, out: &mut String) {
        if self.extra_zeroes == 0 {
            out.push_str(&self.raw);
        } else {
            let at = self.raw.find('0').expect("leading zero retained");
            out.push_str(&self.raw[..at]);
            out.extend(std::iter::repeat_n('0', self.extra_zeroes));
            out.push_str(&self.raw[at..]);
        }
    }
}

struct Tag {
    closing: bool,
    name: String,
    name_done: bool,
    quote: Option<char>,
    last: char,
}

impl<'a> MarkupText<'a> {
    pub fn new(blocks: &'a [&'a str], dropped: &'a [&'a str]) -> Self {
        let longest = blocks
            .iter()
            .chain(dropped)
            .map(|name| name.len())
            .max()
            .unwrap_or(0);
        MarkupText {
            blocks,
            dropped,
            longest,
            out: String::new(),
            skipping: None,
            state: State::Text,
        }
    }

    pub fn feed(&mut self, markup: &str) {
        for c in markup.chars() {
            self.char(c);
        }
    }

    pub fn finish(mut self) -> String {
        if let State::Reference(reference) = self.state {
            reference.literal(&mut self.out);
        }
        self.out
            .lines()
            .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
            .filter(|line| !line.is_empty())
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn text(&mut self, c: char) {
        if self.skipping.is_none() && c != '\0' {
            self.out.push(c);
        }
    }

    fn char(&mut self, c: char) {
        match std::mem::replace(&mut self.state, State::Text) {
            State::Text => match c {
                '<' => self.state = State::Open(String::new()),
                // Inside a dropped element nothing is written, references
                // included.
                '&' if self.skipping.is_none() => {
                    self.state = State::Reference(PendingReference {
                        raw: String::from("&"),
                        extra_zeroes: 0,
                    })
                }
                c => self.text(c),
            },
            State::Reference(mut reference) => match c {
                ';' => {
                    reference.raw.push(';');
                    if !push_reference(&mut self.out, &reference.raw) {
                        reference.literal(&mut self.out);
                    }
                }
                c if (c.is_ascii_alphanumeric() || matches!(c, '#' | '+'))
                    && reference.raw.len() < htmlize::ENTITY_MAX_LENGTH - 1 =>
                {
                    reference.push(c);
                    self.state = State::Reference(reference);
                }
                c => {
                    reference.literal(&mut self.out);
                    self.char(c);
                }
            },
            State::Open(mut start) => {
                start.push(c);
                if start == "!--" {
                    self.state = State::Comment(0);
                } else if "!--".starts_with(start.as_str()) {
                    self.state = State::Open(start);
                } else {
                    self.state = State::Tag(Tag {
                        closing: false,
                        name: String::new(),
                        name_done: false,
                        quote: None,
                        last: '<',
                    });
                    for c in start.chars() {
                        self.char(c);
                    }
                }
            }
            State::Comment(dashes) => {
                self.state = match c {
                    '-' => State::Comment(dashes + 1),
                    '>' if dashes >= 2 => State::Text,
                    _ => State::Comment(0),
                }
            }
            State::Tag(mut tag) => {
                match (tag.quote, c) {
                    (Some(open), c) if c == open => tag.quote = None,
                    (Some(_), _) => {}
                    (None, '\'' | '"') => tag.quote = Some(c),
                    (None, '>') => return self.tag(tag),
                    (None, c) => {
                        if !tag.name_done {
                            if c == '/' && tag.name.is_empty() {
                                tag.closing = true;
                            } else if c.is_whitespace() || c == '/' {
                                tag.name_done = !tag.name.is_empty() || c != '/';
                            } else if tag.name.len() <= self.longest {
                                tag.name.extend(c.to_lowercase());
                            }
                        }
                    }
                }
                if !c.is_whitespace() {
                    tag.last = c;
                }
                self.state = State::Tag(tag);
            }
        }
    }

    fn tag(&mut self, tag: Tag) {
        let self_closing = tag.last == '/';
        if let Some(open) = &self.skipping {
            if tag.closing && *open == tag.name {
                self.skipping = None;
            }
            return;
        }
        if !tag.closing && !self_closing && self.dropped.contains(&tag.name.as_str()) {
            self.skipping = Some(tag.name);
            return;
        }
        if self.blocks.contains(&tag.name.as_str()) {
            self.out.push('\n');
        }
    }
}

/// The digits and radix of a numeric reference, before its semicolon.
fn number(reference: &str) -> Option<(&str, u32)> {
    let digits = reference.strip_prefix("&#")?;
    Some(match digits.strip_prefix(['x', 'X']) {
        Some(hex) => (hex, 16),
        None => (digits, 10),
    })
}

/// Append a complete reference if recognized. Use only exact table keys so
/// a missing semicolon or a prefix of an unknown name stays literal.
fn push_reference(out: &mut String, reference: &str) -> bool {
    if let Some((digits, radix)) = number(&reference[..reference.len() - 1]) {
        let Some(c) = u32::from_str_radix(digits, radix)
            .ok()
            .and_then(char::from_u32)
        else {
            return false;
        };
        if c != '\0' {
            out.push(c);
        }
    } else if matches!(reference, "&nbsp;" | "&emsp;" | "&ensp;" | "&thinsp;") {
        out.push(' ');
    } else if let Some(bytes) = htmlize::ENTITIES.get(reference.as_bytes()) {
        out.push_str(std::str::from_utf8(bytes).expect("HTML entities expand to UTF-8"));
    } else {
        return false;
    }
    true
}

/// Text with semicolon-terminated numeric and named references decoded once.
pub fn decode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(amp) = rest.find('&') {
        out.push_str(&rest[..amp]);
        rest = &rest[amp..];
        let Some(semi) = rest[1..]
            .find(|c: char| c == ';' || c == '&' || c.is_whitespace())
            .map(|i| i + 1)
            .filter(|i| rest.as_bytes()[*i] == b';')
        else {
            out.push('&');
            rest = &rest[1..];
            continue;
        };
        let reference = &rest[..=semi];
        if !push_reference(&mut out, reference) {
            out.push_str(reference);
        }
        rest = &rest[semi + 1..];
    }
    out.push_str(rest);
    out.retain(|c| c != '\0');
    out
}

pub fn html_text(html: &str) -> String {
    text(html, HTML_BLOCKS, &["script", "style", "head"])
}

#[cfg(test)]
mod tests;
