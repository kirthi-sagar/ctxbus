//! Deterministic human-readable output. Keep fenced payloads byte-for-byte intact.
pub fn sanitize(text: &str, multiline: bool) -> String {
    let mut out = String::new();
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        let control = match c {
            '\x1b' => chars.next(),
            '\u{9b}' => Some('['),
            '\u{9d}' | '\u{90}' | '\u{9f}' | '\u{9e}' => Some(']'),
            _ => {
                if multiline && matches!(c, '\n' | '\t')
                    || !c.is_control()
                        && !matches!(c,'\u{2028}'|'\u{2029}'|'\u{202a}'..='\u{202e}'|'\u{2066}'..='\u{2069}')
                {
                    out.push(c);
                }
                continue;
            }
        };
        match control {
            Some('[') => {
                chars.by_ref().find(|x| ('@'..='~').contains(x));
            }
            Some(']' | 'P' | '_' | '^' | 'X') => {
                while let Some(x) = chars.next() {
                    if matches!(x, '\x07' | '\u{9c}')
                        || (x == '\x1b' && chars.next_if_eq(&'\\').is_some())
                    {
                        break;
                    }
                }
            }
            Some(' '..='/') => {
                chars.by_ref().find(|x| ('0'..='~').contains(x));
            }
            _ => {}
        }
    }
    out
}
pub fn format_block(header: &str, body: &str) -> String {
    let line = sanitize(header, false);
    let longest = body.split(|c| c != '`').map(str::len).max().unwrap_or(0);
    let fence = "`".repeat(3.max(longest + 1));
    format!("{line}\n{fence}\n{body}\n{fence}")
}

/// Escape unsafe terminal characters without consuming any adjacent diff text.
/// In escaped mode double literal backslashes so escape markers are unambiguous.
pub fn review_text(text: &str) -> std::borrow::Cow<'_, str> {
    fn unsafe_char(c: char) -> bool {
        c != '\n'
            && (c.is_control()
                || matches!(c,'\u{061c}'|'\u{200e}'|'\u{200f}'|'\u{2028}'..='\u{202e}'|'\u{2066}'..='\u{206f}'))
    }
    if !text.chars().any(unsafe_char) {
        return std::borrow::Cow::Borrowed(text);
    }
    let mut out = String::new();
    for c in text.chars() {
        if unsafe_char(c) {
            out.extend(c.escape_unicode());
        } else if c == '\\' {
            out.push_str("\\\\");
        } else {
            out.push(c);
        }
    }
    std::borrow::Cow::Owned(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn diff_review_is_exact_or_reversibly_escaped() {
        let plain = "+hello 🙂 \\u{1b}\n";
        assert!(matches!(review_text(plain), std::borrow::Cow::Borrowed(_)));
        assert_eq!(
            review_text("+\x1b[31mred\r\t\u{202e}abc\u{2067}\\u{1b}\n"),
            "+\\u{1b}[31mred\\u{d}\\u{9}\\u{202e}abc\\u{2067}\\\\u{1b}\n"
        );
    }
}
