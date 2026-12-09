use std::fmt::Write;

pub(crate) const MICROS_PER_DAY: i64 = 86_400_000_000;

const WHITESPACE: [char; 6] = [' ', '\t', '\n', '\x0b', '\x0c', '\r'];

// The proleptic Gregorian (year, month, day) `days` after 2000-01-01, PG's
// epoch, for any day count the server sends: chrono stops at year 262143, and
// SereneDB's dates reach millions of years.
pub(crate) fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let z = days + 10_957 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

// A time of day as PG prints it, with fractional seconds only when nonzero,
// trailing zeros trimmed; 24:00:00 stays 24:00:00.
pub(crate) fn format_time(micros: i64) -> String {
    format_time_fraction(micros / 1_000_000, micros % 1_000_000, 6)
}

pub(crate) fn format_time_fraction(secs: i64, fraction: i64, digits: usize) -> String {
    let base = format!("{:02}:{:02}:{:02}", secs / 3600, secs / 60 % 60, secs % 60);
    match fraction {
        0 => base,
        fraction => format!(
            "{base}.{}",
            format!("{fraction:0digits$}").trim_end_matches('0')
        ),
    }
}

pub(crate) fn utc_offset(seconds: i64) -> String {
    let sign = if seconds < 0 { '-' } else { '+' };
    let magnitude = seconds.abs();
    let (hours, minutes, seconds) = (magnitude / 3600, magnitude % 3600 / 60, magnitude % 60);
    if seconds != 0 {
        format!("{sign}{hours:02}:{minutes:02}:{seconds:02}")
    } else if minutes != 0 {
        format!("{sign}{hours:02}:{minutes:02}")
    } else {
        format!("{sign}{hours:02}")
    }
}

fn shortest_float_to_str(shortest: &str, fixed_below: i32) -> String {
    let (sign, unsigned) = match shortest.strip_prefix('-') {
        Some(unsigned) => ("-", unsigned),
        None => ("", shortest),
    };
    let (mantissa, shift) = match unsigned.split_once('e') {
        Some((mantissa, shift)) => (mantissa, shift.parse().expect("an integral exponent")),
        None => (unsigned, 0),
    };
    let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let all = format!("{int}{frac}");
    let significant = all.trim_start_matches('0');
    let exponent = shift + int.len() as i32 - 1 - (all.len() - significant.len()) as i32;
    let digits = significant.trim_end_matches('0');
    if digits.is_empty() {
        return format!("{sign}0");
    }
    if !(-4..fixed_below).contains(&exponent) {
        let (first, rest) = digits.split_at(1);
        let point = if rest.is_empty() { "" } else { "." };
        let exponent_sign = if exponent < 0 { '-' } else { '+' };
        return format!(
            "{sign}{first}{point}{rest}e{exponent_sign}{:02}",
            exponent.abs()
        );
    }
    if exponent < 0 {
        return format!("{sign}0.{}{digits}", "0".repeat((-exponent - 1) as usize));
    }
    let point = exponent as usize + 1;
    if digits.len() <= point {
        format!("{sign}{digits}{}", "0".repeat(point - digits.len()))
    } else {
        format!("{sign}{}.{}", &digits[..point], &digits[point..])
    }
}

fn special_float(value: f64) -> Option<String> {
    if value.is_nan() {
        Some("NaN".into())
    } else if value == f64::INFINITY {
        Some("Infinity".into())
    } else if value == f64::NEG_INFINITY {
        Some("-Infinity".into())
    } else {
        None
    }
}

pub(crate) fn float4out_to_str(value: f32) -> String {
    special_float(value.into())
        .unwrap_or_else(|| shortest_float_to_str(ryu::Buffer::new().format_finite(value), 6))
}

pub(crate) fn float8out_to_str(value: f64) -> String {
    special_float(value)
        .unwrap_or_else(|| shortest_float_to_str(ryu::Buffer::new().format_finite(value), 15))
}

pub(crate) fn hex(bytes: &[u8], upper: bool) -> String {
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut out, byte| {
            let _ = if upper {
                write!(out, "{byte:02X}")
            } else {
                write!(out, "{byte:02x}")
            };
            out
        })
}

pub(crate) fn push_array_element(out: &mut String, text: &str, delimiter: char) {
    let quoted = text.is_empty()
        || text.eq_ignore_ascii_case("null")
        || text.chars().any(|c| {
            matches!(c, '{' | '}' | '"' | '\\') || c == delimiter || WHITESPACE.contains(&c)
        });
    push_quoted(out, text, quoted, '\\');
}

pub(crate) fn push_record_field(out: &mut String, text: &str) {
    let quoted = text.is_empty()
        || text
            .chars()
            .any(|c| matches!(c, ',' | '(' | ')' | '"' | '\\') || WHITESPACE.contains(&c));
    push_quoted(out, text, quoted, '\0');
}

fn push_quoted(out: &mut String, text: &str, quoted: bool, escape: char) {
    if !quoted {
        out.push_str(text);
        return;
    }
    out.push('"');
    for c in text.chars() {
        if c == '"' || c == '\\' {
            out.push(if escape == '\0' { c } else { escape });
        }
        out.push(c);
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn floats_like_float4out_and_float8out() {
        assert_eq!(float4out_to_str(999999.0), "999999");
        assert_eq!(float4out_to_str(1e6), "1e+06");
        assert_eq!(float4out_to_str(1223768.0), "1.223768e+06");
        assert_eq!(float4out_to_str(123456.7), "123456.7");
        assert_eq!(float4out_to_str(0.0001), "0.0001");
        assert_eq!(float4out_to_str(0.00001), "1e-05");
        assert_eq!(float4out_to_str(3.4028235e38), "3.4028235e+38");
        assert_eq!(float4out_to_str(f32::NEG_INFINITY), "-Infinity");
        assert_eq!(float4out_to_str(1.0 + 1.0 / 256.0), "1.0039062");
        assert_eq!(float4out_to_str(2097152.0 + 0.25), "2.0971522e+06");
        assert_eq!(
            float8out_to_str(1125899906842624.0 + 0.25),
            "1.1258999068426242e+15"
        );
        assert_eq!(float8out_to_str(5e-324), "5e-324");
        assert_eq!(float8out_to_str(0.00012), "0.00012");
        assert_eq!(float8out_to_str(123.0), "123");
        assert_eq!(float8out_to_str(999999999999999.0), "999999999999999");
        assert_eq!(float8out_to_str(1e15), "1e+15");
        assert_eq!(
            float8out_to_str(1000000000000000.5),
            "1.0000000000000005e+15"
        );
        assert_eq!(float8out_to_str(0.1), "0.1");
        assert_eq!(float8out_to_str(1.5e-7), "1.5e-07");
        assert_eq!(float8out_to_str(-0.0), "-0");
        assert_eq!(
            float8out_to_str(1.7976931348623157e308),
            "1.7976931348623157e+308"
        );
        assert_eq!(float8out_to_str(f64::INFINITY), "Infinity");
        assert_eq!(float8out_to_str(f64::NAN), "NaN");
    }

    #[test]
    fn times_and_offsets() {
        assert_eq!(format_time(0), "00:00:00");
        assert_eq!(format_time(MICROS_PER_DAY), "24:00:00");
        assert_eq!(format_time(45_296_500_000), "12:34:56.5");
        assert_eq!(
            format_time_fraction(45_296, 123_456_789, 9),
            "12:34:56.123456789"
        );
        assert_eq!(utc_offset(0), "+00");
        assert_eq!(utc_offset(9000), "+02:30");
        assert_eq!(utc_offset(-3600), "-01");
        assert_eq!(utc_offset(-(3600 + 61)), "-01:01:01");
    }

    #[test]
    fn elements_and_fields() {
        let element = |text: &str, delimiter: char| {
            let mut out = String::new();
            push_array_element(&mut out, text, delimiter);
            out
        };
        assert_eq!(element("a", ','), "a");
        assert_eq!(element("", ','), "\"\"");
        assert_eq!(element("Null", ','), "\"Null\"");
        assert_eq!(element("a b", ','), "\"a b\"");
        assert_eq!(element("a\x0bb", ','), "\"a\x0bb\"");
        assert_eq!(element("x\"y\\z", ','), "\"x\\\"y\\\\z\"");
        assert_eq!(element("a,b", ':'), "a,b");
        assert_eq!(element("a:b", ':'), "\"a:b\"");
        let field = |text: &str| {
            let mut out = String::new();
            push_record_field(&mut out, text);
            out
        };
        assert_eq!(field("a"), "a");
        assert_eq!(field(""), "\"\"");
        assert_eq!(field("{1,2}"), "\"{1,2}\"");
        assert_eq!(field("{1}"), "{1}");
        assert_eq!(field("x\"y\\z"), "\"x\"\"y\\\\z\"");
    }
}
