//! C2.4-c1 / D49, D61: normative validation of a channel's exact name.
//!
//! Valid UTF-8 (guaranteed by `&str`), 1 to 255 bytes, case-sensitive, **no normalization**, rejection of the Unicode general
//! categories **Cc, Cf, Zl, Zp** per Unicode **16.0.0** (table frozen in `channel_name_data.rs`, generated from
//! `UnicodeData.txt` whose SHA256 is recorded). The version never changes with a dependency. To be called at creation or initial
//! resolution only, never per operation on a resolved identity.

use crate::channel_name_data::FORBIDDEN;

pub const UNICODE_VERSION: &str = "16.0.0";
pub const CHANNEL_NAME_MAX_BYTES: usize = 255;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NameError {
    Empty,
    TooLong { len: usize },
    Forbidden { code_point: u32, offset: usize },
}

impl std::fmt::Display for NameError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Empty => write!(f, "channel name is empty"),
            Self::TooLong { len } => write!(
                f,
                "channel name is {len} bytes (max {CHANNEL_NAME_MAX_BYTES})"
            ),
            Self::Forbidden { code_point, offset } => {
                write!(f, "channel name contains forbidden code point U+{code_point:04X} at byte {offset} (categories Cc, Cf, Zl, Zp)")
            }
        }
    }
}
impl std::error::Error for NameError {}

fn is_forbidden(cp: u32) -> bool {
    FORBIDDEN
        .binary_search_by(|&(a, b)| {
            if cp < a {
                std::cmp::Ordering::Greater
            } else if cp > b {
                std::cmp::Ordering::Less
            } else {
                std::cmp::Ordering::Equal
            }
        })
        .is_ok()
}

pub fn validate_channel_name(name: &str) -> Result<(), NameError> {
    if name.is_empty() {
        return Err(NameError::Empty);
    }
    if name.len() > CHANNEL_NAME_MAX_BYTES {
        return Err(NameError::TooLong { len: name.len() });
    }
    for (offset, c) in name.char_indices() {
        if is_forbidden(c as u32) {
            return Err(NameError::Forbidden {
                code_point: c as u32,
                offset,
            });
        }
    }
    Ok(())
}

/// Safe representation for a log: every non-printable-ASCII character is escaped as `\u{…}`.
pub fn escape_for_log(name: &str) -> String {
    let mut s = String::new();
    for c in name.chars() {
        if c.is_ascii_graphic() || c == ' ' {
            if c == '\\' {
                s.push_str("\\\\");
            } else {
                s.push(c);
            }
        } else {
            s.push_str(&format!("\\u{{{:X}}}", c as u32));
        }
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_matches_generated_totals() {
        let total: u32 = FORBIDDEN.iter().map(|&(a, b)| b - a + 1).sum();
        assert_eq!(
            total as usize,
            crate::channel_name_data::FORBIDDEN_CODE_POINTS
        );
        assert!(
            FORBIDDEN.windows(2).all(|w| w[0].1 < w[1].0),
            "ranges sorted and disjoint"
        );
        assert_eq!(crate::channel_name_data::UNICODE_UCD_SHA256.len(), 64);
    }

    #[test]
    fn lookup_agrees_with_a_naive_scan_on_every_scalar_value() {
        for cp in (0..=0x10FFFFu32).filter(|c| char::from_u32(*c).is_some()) {
            let naive = FORBIDDEN.iter().any(|&(a, b)| cp >= a && cp <= b);
            assert_eq!(is_forbidden(cp), naive, "U+{cp:04X}");
            let ch = char::from_u32(cp).unwrap().to_string();
            assert_eq!(validate_channel_name(&ch).is_err(), naive, "U+{cp:04X}");
        }
    }

    #[test]
    fn valid_names() {
        for n in [
            "q222",
            "q270",
            "Q222",
            "é",
            "e\u{301}",
            "日本語",
            "a b",
            " lead",
            "\u{1F600}",
            "\u{E000}",
            "\u{A0}",
            "\u{2000}",
            "\u{FFFF}",
        ] {
            assert_eq!(validate_channel_name(n), Ok(()), "{n:?}");
        }
        // no normalization: NFC and NFD are two distinct names, both valid
        assert_ne!("é", "e\u{301}");
    }

    #[test]
    fn forbidden_names() {
        assert_eq!(validate_channel_name(""), Err(NameError::Empty));
        for (n, cp) in [
            ("a\u{0}b", 0),
            ("a\nb", 10),
            ("a\u{7F}", 0x7F),
            ("a\u{85}", 0x85),
            ("a\u{AD}", 0xAD),
            ("a\u{200B}", 0x200B),
            ("a\u{200D}", 0x200D),
            ("a\u{2028}", 0x2028),
            ("a\u{2029}", 0x2029),
            ("\u{FEFF}a", 0xFEFF),
            ("a\u{E0001}", 0xE0001),
        ] {
            assert!(
                matches!(validate_channel_name(n), Err(NameError::Forbidden { code_point, .. }) if code_point == cp),
                "{n:?}"
            );
        }
        // range bounds: just before and just after are valid
        for n in [
            "\u{20}",
            "\u{A0}",
            "\u{AE}",
            "\u{2027}",
            "\u{202F}",
            "\u{205F}",
            "\u{2065}",
            "\u{E0000}",
            "\u{E0080}",
        ] {
            // U+2065 is unassigned (Cn): allowed
            assert_eq!(validate_channel_name(n), Ok(()), "{n:?}");
        }
    }

    #[test]
    fn length_limits_in_bytes() {
        assert_eq!(validate_channel_name(&"a".repeat(255)), Ok(()));
        assert_eq!(
            validate_channel_name(&"a".repeat(256)),
            Err(NameError::TooLong { len: 256 })
        );
        // 127 x "é" (2 bytes) = 254 bytes; 128 = 256
        assert_eq!(validate_channel_name(&"é".repeat(127)), Ok(()));
        assert_eq!(
            validate_channel_name(&"é".repeat(128)),
            Err(NameError::TooLong { len: 256 })
        );
        assert_eq!(
            validate_channel_name(&format!("{}日", "a".repeat(252))),
            Ok(())
        );
        assert!(validate_channel_name(&format!("{}日", "a".repeat(253))).is_err());
    }

    #[test]
    fn escaping() {
        assert_eq!(escape_for_log("a\u{202E}b\\"), "a\\u{202E}b\\\\");
        assert_eq!(escape_for_log("é"), "\\u{E9}");
    }
}
