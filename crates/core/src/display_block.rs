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
