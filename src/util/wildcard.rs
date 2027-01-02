//! Patterns for names, as in a shell: `*` is any text and `?` one character.

/// Whether `pattern` fits the file at `path`. A pattern with a `/` is for the whole path, and
/// its `*` stays in one folder. Any other is for the name of the file, in whichever folder it is.
pub(crate) fn fits(pattern: &str, path: &str) -> bool {
    if !pattern.contains('/') {
        return name_fits(pattern, path.rsplit('/').next().unwrap_or(path));
    }
    let (patterns, names) = (pattern.split('/'), path.split('/'));
    patterns.clone().count() == names.clone().count()
        && patterns
            .zip(names)
            .all(|(pattern, name)| name_fits(pattern, name))
}

fn name_fits(pattern: &str, name: &str) -> bool {
    let (pattern, name): (Vec<char>, Vec<char>) =
        (pattern.chars().collect(), name.chars().collect());
    let (mut p, mut n) = (0, 0);
    // Where the last `*` is, and up to where it has taken the name.
    let mut star: Option<(usize, usize)> = None;
    while n < name.len() {
        if pattern.get(p) == Some(&'*') {
            star = Some((p, n));
            p += 1;
        } else if pattern.get(p).is_some_and(|c| *c == '?' || *c == name[n]) {
            p += 1;
            n += 1;
        } else if let Some((at, taken)) = star {
            star = Some((at, taken + 1));
            p = at + 1;
            n = taken + 1;
        } else {
            return false;
        }
    }
    pattern[p..].iter().all(|c| *c == '*')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pattern_fits_a_name_or_a_path() {
        for (pattern, path, expected) in [
            ("*.txt", "a.txt", true),
            ("*.txt", "x/y/a.txt", true),
            ("*.txt", "a.txt.tmp", false),
            ("*.txt", "a.TXT", false),
            ("till-*-??.csv", "till-koe-01.csv", true),
            ("till-*-??.csv", "till-koe-1.csv", false),
            ("a*b*c", "axbxbxc", true),
            ("a*b*c", "axbxbx", false),
            ("*", "", true),
            ("?", "ü", true),
            ("x/*.csv", "x/a.csv", true),
            ("x/*.csv", "a.csv", false),
            ("x/*.csv", "x/y/a.csv", false),
            ("*/sales.csv", "berlin/sales.csv", true),
        ] {
            assert_eq!(fits(pattern, path), expected, "{pattern} {path}");
        }
    }
}
