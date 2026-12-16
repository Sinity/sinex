//! Terminal text extraction. Control strings can span multiple writes.
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub(crate) enum Escape {
    #[default]
    Text,
    Introducer,
    Csi,
    String {
        osc: bool,
        esc: bool,
    },
}

impl Escape {
    pub(crate) fn push(&mut self, data: &str, out: &mut String) {
        for c in data.chars() {
            *self = match (*self, c) {
                (_, '\u{18}' | '\u{1a}') => Self::Text,
                (Self::String { esc: true, .. }, '\\')
                | (Self::String { osc: true, .. }, '\u{7}')
                | (Self::String { .. }, '\u{9c}') => Self::Text,
                (Self::String { osc, .. }, _) => Self::String {
                    osc,
                    esc: c == '\u{1b}',
                },
                (_, '\u{1b}') => Self::Introducer,
                (Self::Introducer, '[') | (_, '\u{9b}') => Self::Csi,
                (Self::Introducer, ']' | 'P' | '_' | '^' | 'X')
                | (_, '\u{9d}' | '\u{90}' | '\u{9f}' | '\u{9e}' | '\u{98}') => Self::String {
                    osc: matches!(c, ']' | '\u{9d}'),
                    esc: false,
                },
                (Self::Introducer, ' '..='/') => Self::Introducer,
                (Self::Introducer, _) | (Self::Csi, '@'..='~') => Self::Text,
                (Self::Csi, _) => Self::Csi,
                (Self::Text, _) => {
                    if matches!(c, '\n' | '\t') || !c.is_control() {
                        out.push(c);
                    }
                    Self::Text
                }
            };
        }
    }
}

pub(crate) fn strip_escapes(data: &str, out: &mut String) {
    Escape::default().push(data, out);
}
