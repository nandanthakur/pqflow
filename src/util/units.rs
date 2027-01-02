//! Counts, sizes and times as pqflow prints them.

use std::time::Duration;

pub fn thousands(n: u64) -> String {
    let digits = n.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (i, ch) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(ch);
    }
    out
}

pub fn human_bytes(bytes: u64) -> String {
    const UNITS: [&str; 4] = ["KB", "MB", "GB", "TB"];
    if bytes < 1024 {
        return format!("{bytes} B");
    }
    let mut value = bytes as f64 / 1024.0;
    let mut unit = 0;
    while value >= 1024.0 && unit < UNITS.len() - 1 {
        value /= 1024.0;
        unit += 1;
    }
    format!("{value:.1} {}", UNITS[unit])
}

/// `90 seconds`, `10 minutes` or `2 hours`: a whole number above zero.
pub fn parse_duration(text: &str) -> Option<Duration> {
    let (n, unit) = text.split_once(' ')?;
    if !n.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let n: u64 = n.parse().ok().filter(|n| *n > 0)?;
    let seconds = match unit {
        "seconds" => 1,
        "minutes" => 60,
        "hours" => 3600,
        "second" if n == 1 => 1,
        "minute" if n == 1 => 60,
        "hour" if n == 1 => 3600,
        _ => return None,
    };
    n.checked_mul(seconds).map(Duration::from_secs)
}

/// `133ms` under a second, `1.23s` above.
pub fn duration(d: Duration) -> String {
    if d < Duration::from_secs(1) {
        format!("{}ms", d.as_millis())
    } else {
        format!("{:.2}s", d.as_secs_f64())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_duration_has_a_number_and_a_unit() {
        for (text, seconds) in [
            ("1 second", Some(1)),
            ("90 seconds", Some(90)),
            ("10 minutes", Some(600)),
            ("1 hour", Some(3600)),
            ("1 hours", Some(3600)),
            ("2 hour", None),
            ("0 minutes", None),
            ("-1 minutes", None),
            ("+1 minutes", None),
            ("10", None),
            ("10m", None),
            ("10 days", None),
            ("18446744073709551615 hours", None),
        ] {
            let found = parse_duration(text).map(|d| d.as_secs());
            assert_eq!(found, seconds, "{text}");
        }
    }
}
