//! Deterministic human-readable output. Keep the payload byte-for-byte intact.
pub fn format_block(header: &str, body: &str) -> String {
    let mut line = String::new();
    let mut chars = header.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\x1b' => match chars.next() {
                Some('[') => {
                    chars.by_ref().find(|x| ('@'..='~').contains(x));
                }
                Some(']' | 'P' | '_' | '^') => {
                    while let Some(x) = chars.next() {
                        if x == '\x07' || (x == '\x1b' && chars.next_if_eq(&'\\').is_some()) {
                            break;
                        }
                    }
                }
                _ => {}
            },
            c if !c.is_control() && !matches!(c, '\u{2028}' | '\u{2029}') => line.push(c),
            _ => {}
        }
    }
    let longest = body.split(|c| c != '`').map(str::len).max().unwrap_or(0);
    let fence = "`".repeat(3.max(longest + 1));
    format!("{line}\n{fence}\n{body}\n{fence}")
}
