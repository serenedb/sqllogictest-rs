use crate::ValueClass;

pub(crate) fn values_match(actual: &str, expected: &str, class: ValueClass) -> bool {
    match class {
        ValueClass::Integer => match (Decimal::parse(actual), Decimal::parse(expected)) {
            (Some(a), Some(e)) => a.round(0) == e.round(0),
            _ => false,
        },
        ValueClass::Decimal => match (Decimal::parse(actual), Decimal::parse(expected)) {
            (Some(a), Some(e)) => a == e,
            _ => false,
        },
        ValueClass::Float => match (parse_float(actual), parse_float(expected)) {
            (Some(a), Some(e)) => approx_equal(e, a),
            _ => false,
        },
        ValueClass::Boolean => match (parse_bool(actual), parse_bool(expected)) {
            (Some(a), Some(e)) => a == e,
            _ => false,
        },
        ValueClass::List | ValueClass::Other => false,
    }
}

pub(crate) fn render(value: &str, class: ValueClass, true_false: bool) -> String {
    if value == "NULL" || value == "(empty)" {
        return value.to_owned();
    }
    match class {
        ValueClass::Boolean => match parse_bool(value) {
            Some(b) if true_false => if b { "true" } else { "false" }.to_owned(),
            Some(b) => if b { "1" } else { "0" }.to_owned(),
            None => value.to_owned(),
        },
        ValueClass::Float => parse_float(value).map_or_else(|| value.to_owned(), format_double),
        ValueClass::List => render_list(value).unwrap_or_else(|| value.to_owned()),
        _ => value.to_owned(),
    }
}

fn approx_equal(l: f64, r: f64) -> bool {
    if l.is_nan() && r.is_nan() {
        return true;
    }
    if !l.is_finite() || !r.is_finite() {
        return l == r;
    }
    let epsilon = r.abs() * 0.01 + 0.00000001;
    (l - r).abs() <= epsilon
}

fn parse_bool(value: &str) -> Option<bool> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "t" | "1" => Some(true),
        "false" | "f" | "0" => Some(false),
        _ => None,
    }
}

fn parse_float(value: &str) -> Option<f64> {
    let value = value.trim();
    match value.to_ascii_lowercase().as_str() {
        "nan" | "-nan" => Some(f64::NAN),
        "inf" | "infinity" | "+inf" | "+infinity" => Some(f64::INFINITY),
        "-inf" | "-infinity" => Some(f64::NEG_INFINITY),
        _ => value.parse::<f64>().ok().filter(|v| v.is_finite()),
    }
}

fn format_double(value: f64) -> String {
    if value.is_nan() {
        return "nan".into();
    }
    if value.is_infinite() {
        return if value > 0.0 { "inf" } else { "-inf" }.into();
    }
    if value == 0.0 {
        return if value.is_sign_negative() {
            "-0.0"
        } else {
            "0.0"
        }
        .into();
    }
    let sci = format!("{value:e}");
    let (mantissa, exp) = sci.split_once('e').expect("{:e} always has an exponent");
    let exp: i32 = exp.parse().expect("{:e} always has a numeric exponent");
    let (sign, mantissa) = match mantissa.strip_prefix('-') {
        Some(m) => ("-", m),
        None => ("", mantissa),
    };
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    if !(-4..16).contains(&exp) {
        let mut out = format!("{sign}{}", &digits[..1]);
        if digits.len() > 1 {
            out.push('.');
            out.push_str(&digits[1..]);
        }
        let exp_sign = if exp < 0 { '-' } else { '+' };
        return format!("{out}e{exp_sign}{:02}", exp.abs());
    }
    let point = exp + 1;
    if point <= 0 {
        return format!("{sign}0.{}{digits}", "0".repeat((-point) as usize));
    }
    let point = point as usize;
    if digits.len() <= point {
        format!("{sign}{digits}{}.0", "0".repeat(point - digits.len()))
    } else {
        format!("{sign}{}.{}", &digits[..point], &digits[point..])
    }
}

fn render_list(value: &str) -> Option<String> {
    let mut chars = value.chars().peekable();
    let out = render_array(&mut chars)?;
    chars.next().is_none().then_some(out)
}

fn render_array(chars: &mut std::iter::Peekable<std::str::Chars<'_>>) -> Option<String> {
    if chars.next()? != '{' {
        return None;
    }
    let mut items = Vec::new();
    if chars.peek() == Some(&'}') {
        chars.next();
        return Some("[]".into());
    }
    loop {
        let item = match chars.peek()? {
            '{' => render_array(chars)?,
            '"' => {
                chars.next();
                let mut text = String::new();
                loop {
                    match chars.next()? {
                        '"' => break,
                        '\\' => text.push(chars.next()?),
                        c => text.push(c),
                    }
                }
                quote_list_string(&text)
            }
            _ => {
                let mut text = String::new();
                while let Some(&c) = chars.peek() {
                    if c == ',' || c == '}' {
                        break;
                    }
                    text.push(c);
                    chars.next();
                }
                if text == "NULL" {
                    text
                } else {
                    quote_list_string(&text)
                }
            }
        };
        items.push(item);
        match chars.next()? {
            ',' => continue,
            '}' => break,
            _ => return None,
        }
    }
    Some(format!("[{}]", items.join(", ")))
}

fn quote_list_string(text: &str) -> String {
    let needs_quotes = text.is_empty()
        || text.eq_ignore_ascii_case("null")
        || text.starts_with(char::is_whitespace)
        || text.ends_with(char::is_whitespace)
        || text.chars().any(|c| {
            matches!(
                c,
                ',' | '[' | ']' | '{' | '}' | '(' | ')' | '\'' | '"' | '\\' | ':'
            )
        });
    if needs_quotes {
        format!("'{}'", text.replace('\\', "\\\\").replace('\'', "\\'"))
    } else {
        text.to_owned()
    }
}

#[derive(Debug, PartialEq, Eq)]
struct Decimal {
    negative: bool,
    digits: Vec<u8>,
    exponent: i64,
}

impl Decimal {
    fn parse(text: &str) -> Option<Decimal> {
        let text = text.trim();
        let (negative, rest) = match text.as_bytes().first()? {
            b'-' => (true, &text[1..]),
            b'+' => (false, &text[1..]),
            _ => (false, text),
        };
        let (mantissa, exponent) = match rest.find(['e', 'E']) {
            Some(i) => (&rest[..i], rest[i + 1..].parse::<i64>().ok()?),
            None => (rest, 0),
        };
        let (int_part, frac_part) = match mantissa.split_once('.') {
            Some((i, f)) => (i, f),
            None => (mantissa, ""),
        };
        if int_part.is_empty() && frac_part.is_empty() {
            return None;
        }
        let mut digits = Vec::with_capacity(int_part.len() + frac_part.len());
        for c in int_part.bytes().chain(frac_part.bytes()) {
            if !c.is_ascii_digit() {
                return None;
            }
            digits.push(c - b'0');
        }
        Some(Decimal::normalized(
            negative,
            digits,
            exponent - frac_part.len() as i64,
        ))
    }

    fn normalized(negative: bool, mut digits: Vec<u8>, mut exponent: i64) -> Decimal {
        let leading = digits.iter().take_while(|d| **d == 0).count();
        digits.drain(..leading);
        while digits.last() == Some(&0) {
            digits.pop();
            exponent += 1;
        }
        if digits.is_empty() {
            return Decimal {
                negative: false,
                digits,
                exponent: 0,
            };
        }
        Decimal {
            negative,
            digits,
            exponent,
        }
    }

    fn round(&self, scale: i64) -> Decimal {
        if self.exponent >= -scale {
            return Decimal::normalized(self.negative, self.digits.clone(), self.exponent);
        }
        let drop = (-scale - self.exponent) as usize;
        if drop > self.digits.len() {
            return Decimal::normalized(false, Vec::new(), 0);
        }
        let keep = self.digits.len() - drop;
        let mut digits = self.digits[..keep].to_vec();
        if self.digits[keep] >= 5 {
            let mut i = digits.len();
            loop {
                if i == 0 {
                    digits.insert(0, 1);
                    break;
                }
                i -= 1;
                if digits[i] == 9 {
                    digits[i] = 0;
                } else {
                    digits[i] += 1;
                    break;
                }
            }
        }
        Decimal::normalized(self.negative, digits, -scale)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numbers_compare_by_value() {
        assert!(values_match("4950", "4950.000000", ValueClass::Integer));
        assert!(values_match("2", "1.5", ValueClass::Integer));
        assert!(values_match("-2", "-1.5", ValueClass::Integer));
        assert!(!values_match("100", "101", ValueClass::Integer));
        assert!(values_match("1.0", "1", ValueClass::Decimal));
        assert!(!values_match("0.333", "0.33", ValueClass::Decimal));
        assert!(values_match("36577", "36577.0", ValueClass::Float));
        assert!(values_match(
            "0.30000000000000004",
            "0.3",
            ValueClass::Float
        ));
        assert!(values_match("NaN", "nan", ValueClass::Float));
        assert!(values_match("-Infinity", "-inf", ValueClass::Float));
        assert!(!values_match("1", "1.1", ValueClass::Float));
        assert!(values_match("t", "1", ValueClass::Boolean));
        assert!(values_match("f", "false", ValueClass::Boolean));
        assert!(!values_match("t", "0", ValueClass::Boolean));
        assert!(!values_match("1", "1.0", ValueClass::Other));
        assert!(!values_match("NULL", "0", ValueClass::Integer));
    }

    #[test]
    fn values_render_as_duckdb_prints_them() {
        assert_eq!(
            render("1e+15", ValueClass::Float, false),
            "1000000000000000.0"
        );
        assert_eq!(render("1e+16", ValueClass::Float, false), "1e+16");
        assert_eq!(render("100", ValueClass::Float, false), "100.0");
        assert_eq!(render("1e-05", ValueClass::Float, false), "1e-05");
        assert_eq!(render("0.0001", ValueClass::Float, false), "0.0001");
        assert_eq!(render("-2.5", ValueClass::Float, false), "-2.5");
        assert_eq!(
            render("1.2345678901234568e+17", ValueClass::Float, false),
            "1.2345678901234568e+17"
        );
        assert_eq!(render("Infinity", ValueClass::Float, false), "inf");
        assert_eq!(render("t", ValueClass::Boolean, false), "1");
        assert_eq!(render("f", ValueClass::Boolean, true), "false");
        assert_eq!(
            render("{1,2,NULL}", ValueClass::List, false),
            "[1, 2, NULL]"
        );
        assert_eq!(
            render("{{1,2},{3}}", ValueClass::List, false),
            "[[1, 2], [3]]"
        );
        assert_eq!(
            render(r#"{a,"b c",NULL,"d,e","","NULL"}"#, ValueClass::List, false),
            "[a, b c, NULL, 'd,e', '', 'NULL']"
        );
        assert_eq!(render("{}", ValueClass::List, false), "[]");
        assert_eq!(render("NULL", ValueClass::List, false), "NULL");
    }
}
