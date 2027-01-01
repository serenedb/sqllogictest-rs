use std::collections::HashMap;
use std::fmt::Write;
use std::process::Command;
use std::time::Duration;

use async_trait::async_trait;
use futures::{pin_mut, StreamExt};
use pg_interval::Interval;
use postgres_types::{FromSql, Kind, PgLsn, ToSql, Type};
use sqllogictest::{DBOutput, DefaultColumnType};
use tokio_postgres::SimpleQueryMessage;

use crate::pg_text::{
    civil_from_days, float4out_to_str, float8out_to_str, format_time, hex, push_array_element,
    push_record_field, utc_offset, MICROS_PER_DAY,
};
use crate::postgres::error::PgDriverError;

use super::{column_type, describe, Extended, Postgres, Result};

// A value of any type as the server sent it: tokio-postgres asks for the binary format.
struct Raw<'a>(&'a [u8]);

impl<'a> FromSql<'a> for Raw<'a> {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Raw(raw))
    }

    fn accepts(_ty: &Type) -> bool {
        true
    }
}

#[derive(Default)]
struct ResultTexts {
    timestamps: HashMap<i64, String>,
    missing_timestamps: Vec<i64>,
    values: HashMap<Type, HashMap<Vec<u8>, Option<String>>>,
    types: HashMap<u32, Option<Type>>,
    pending: bool,
}

impl ResultTexts {
    fn timestamptz(&mut self, micros: i64) -> String {
        if let Some(text) = self.timestamps.get(&micros) {
            return text.clone();
        }
        let utc = format_timestamp(micros, "+00");
        if !matches!(micros, i64::MAX | i64::MIN) && !utc.ends_with(" BC") {
            self.missing_timestamps.push(micros);
            self.pending = true;
        }
        utc
    }

    fn server_value(&mut self, ty: &Type, raw: &[u8]) -> Option<String> {
        let size = if *ty == Type::INTERVAL { 16 } else { 4 };
        if raw.len() != size {
            return None;
        }
        let values = self.values.entry(ty.clone()).or_default();
        match values.get(raw) {
            Some(Some(text)) => return Some(text.clone()),
            Some(None) => {}
            None => {
                values.insert(raw.to_vec(), None);
            }
        }
        self.pending = true;
        Some(String::new())
    }

    // A field of a record names its type by OID only, and only the server knows the types that
    // tokio-postgres has no names for.
    fn type_of(&mut self, oid: u32) -> Option<Type> {
        let known = Type::from_oid(oid).or_else(|| self.types.entry(oid).or_default().clone());
        self.pending |= known.is_none();
        known
    }
}

// The text of a non-NULL value of type `ty` from its binary form, as the simple engine prints
// it: one decoder for top-level values, array elements, range bounds and record fields, so a
// type prints the same wherever it appears. None when the bytes are no value of the type, or
// the type's text is unknown here.
fn render(ty: &Type, raw: &[u8], texts: &mut ResultTexts) -> Option<String> {
    let text = match *ty {
        Type::BOOL => match raw {
            [0] => "f".into(),
            [_] => "t".into(),
            _ => return None,
        },
        Type::CHAR => match raw {
            [0] => String::new(),
            [byte @ 0x01..=0x7f] => char::from(*byte).to_string(),
            [byte] => format!("\\{byte:03o}"),
            _ => return None,
        },
        Type::INT2 => i16::from_be_bytes(raw.try_into().ok()?).to_string(),
        Type::INT4 => i32::from_be_bytes(raw.try_into().ok()?).to_string(),
        Type::INT8 => i64::from_be_bytes(raw.try_into().ok()?).to_string(),
        Type::OID | Type::XID | Type::CID => u32::from_be_bytes(raw.try_into().ok()?).to_string(),
        Type::XID8 => u64::from_be_bytes(raw.try_into().ok()?).to_string(),
        Type::FLOAT4 => float4out_to_str(f32::from_be_bytes(raw.try_into().ok()?)),
        Type::FLOAT8 => float8out_to_str(f64::from_be_bytes(raw.try_into().ok()?)),
        Type::NUMERIC => numeric_to_string(raw)?,
        Type::TEXT
        | Type::VARCHAR
        | Type::BPCHAR
        | Type::NAME
        | Type::JSON
        | Type::XML
        | Type::REFCURSOR
        | Type::UNKNOWN => std::str::from_utf8(raw).ok()?.into(),
        Type::JSONB => serde_json::Value::from_sql(ty, raw).ok()?.to_string(),
        // It assumes that 'BYTEA_OUTPUT' variable is set to 'hex' (default value)
        Type::BYTEA => format!("\\x{}", hex(raw, false)),
        // i32::MAX and i32::MIN days are ±infinity.
        Type::DATE => match i32::from_be_bytes(raw.try_into().ok()?) {
            i32::MAX => "infinity".into(),
            i32::MIN => "-infinity".into(),
            days => format_date(days.into()),
        },
        Type::TIME => format_time(read_micros(raw)?),
        Type::TIMETZ => render_timetz(raw)?,
        Type::TIMESTAMP => format_timestamp(read_micros(raw)?, ""),
        Type::TIMESTAMPTZ => texts.timestamptz(read_micros(raw)?),
        Type::INTERVAL
        | Type::REGTYPE
        | Type::REGPROC
        | Type::REGPROCEDURE
        | Type::REGOPER
        | Type::REGOPERATOR
        | Type::REGCLASS
        | Type::REGNAMESPACE
        | Type::REGROLE
        | Type::REGCONFIG
        | Type::REGDICTIONARY
        | Type::REGCOLLATION => texts.server_value(ty, raw)?,
        Type::UUID => {
            match <&[u8; 16]>::try_from(raw) {
                Ok(bytes) => bytes.iter().enumerate().fold(
                    String::with_capacity(36),
                    |mut out, (i, byte)| {
                        if matches!(i, 4 | 6 | 8 | 10) {
                            out.push('-');
                        }
                        let _ = write!(out, "{byte:02x}");
                        out
                    },
                ),
                Err(_) => std::str::from_utf8(raw).ok()?.into(),
            }
        }
        Type::BIT | Type::VARBIT => render_bits(raw)?,
        Type::INET | Type::CIDR => render_inet(raw)?,
        Type::MACADDR | Type::MACADDR8 => raw
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<Vec<_>>()
            .join(":"),
        Type::MONEY => render_money(i64::from_be_bytes(raw.try_into().ok()?)),
        Type::TID => {
            let (block, offset) = raw.split_at_checked(4)?;
            format!(
                "({},{})",
                u32::from_be_bytes(block.try_into().ok()?),
                u16::from_be_bytes(offset.try_into().ok()?)
            )
        }
        // int2vector and oidvector travel in the binary array format but print as
        // space-separated numbers.
        Type::INT2_VECTOR | Type::OID_VECTOR => {
            let element = if *ty == Type::INT2_VECTOR {
                Type::INT2
            } else {
                Type::OID
            };
            parse_array(raw)?
                .elements
                .into_iter()
                .map(|bytes| render(&element, bytes?, texts))
                .collect::<Option<Vec<_>>>()?
                .join(" ")
        }
        Type::PG_LSN => PgLsn::from_sql(ty, raw).ok()?.to_string(),
        Type::VOID => String::new(),
        Type::POINT
        | Type::LINE
        | Type::LSEG
        | Type::BOX
        | Type::PATH
        | Type::POLYGON
        | Type::CIRCLE => render_geometric(ty, raw)?,
        Type::RECORD => render_record_or_text(raw, texts)?,
        // tokio-postgres classifies RECORD_ARRAY as Kind::Pseudo, not Kind::Array(Record).
        Type::RECORD_ARRAY => match render_array(&Type::RECORD, raw, texts) {
            Some(text) => text,
            None => std::str::from_utf8(raw).ok()?.into(),
        },
        _ => match ty.kind() {
            // An enum label travels as its UTF-8 text in both formats.
            Kind::Enum(_) => std::str::from_utf8(raw).ok()?.into(),
            Kind::Composite(_) => render_record_or_text(raw, texts)?,
            Kind::Array(element) => render_array(element, raw, texts)?,
            Kind::Range(element) => render_range(element, raw, texts)?,
            Kind::Multirange(element) => render_multirange(element, raw, texts)?,
            // The binary format carries the WKB bytes; the text format spells the same bytes as
            // upper-case hex, so render them identically.
            _ if matches!(ty.name(), "geometry" | "geography") => hex(raw, true),
            _ => return None,
        },
    };
    Some(text)
}

fn read_micros(raw: &[u8]) -> Option<i64> {
    Some(i64::from_be_bytes(raw.try_into().ok()?))
}

fn read_be_i32(buf: &[u8], pos: &mut usize) -> Option<i32> {
    let v = i32::from_be_bytes(buf.get(*pos..*pos + 4)?.try_into().ok()?);
    *pos += 4;
    Some(v)
}

// A date as PG prints it: years before 1 AD as "YYYY-MM-DD BC".
fn format_date_part(days: i64) -> (String, bool) {
    let (year, month, day) = civil_from_days(days);
    let bc = year <= 0;
    let year = if bc { 1 - year } else { year };
    (format!("{year:04}-{month:02}-{day:02}"), bc)
}

fn format_date(days: i64) -> String {
    match format_date_part(days) {
        (date, true) => date + " BC",
        (date, false) => date,
    }
}

// A timestamp of `micros` after 2000-01-01 as PG prints it, followed by
// `zone` and, before 1 AD, " BC"; i64::MAX / i64::MIN are ±infinity.
fn format_timestamp(micros: i64, zone: &str) -> String {
    match micros {
        i64::MAX => "infinity".into(),
        i64::MIN => "-infinity".into(),
        _ => {
            let (date, bc) = format_date_part(micros.div_euclid(MICROS_PER_DAY));
            let time = format_time(micros.rem_euclid(MICROS_PER_DAY));
            format!("{date} {time}{zone}{}", if bc { " BC" } else { "" })
        }
    }
}

// TIME WITH TIME ZONE: 12-byte binary (i64 microseconds-of-day + i32 zone in
// seconds west of UTC), rendered as serened does, e.g. "11:30:00.123456+00".
fn render_timetz(raw: &[u8]) -> Option<String> {
    let (micros, zone) = raw.split_at_checked(8)?;
    let micros = i64::from_be_bytes(micros.try_into().ok()?);
    let zone = i32::from_be_bytes(zone.try_into().ok()?);
    if !(0..=MICROS_PER_DAY).contains(&micros) {
        return None;
    }
    Some(format!(
        "{}{}",
        format_time(micros),
        utc_offset(-i64::from(zone))
    ))
}

fn numeric_to_string(raw: &[u8]) -> Option<String> {
    let word = |i: usize| -> Option<u16> {
        Some(u16::from_be_bytes(
            raw.get(i * 2..i * 2 + 2)?.try_into().ok()?,
        ))
    };
    let ndigits = word(0)? as usize;
    let weight = word(1)? as i16 as i64;
    let sign = word(2)?;
    let dscale = word(3)? as usize;
    if raw.len() != (4 + ndigits) * 2 {
        return None;
    }
    let digit = |d: i64| -> u16 {
        if d < 0 || d as usize >= ndigits {
            0
        } else {
            word(4 + d as usize).unwrap_or(0)
        }
    };
    let mut s = match sign {
        0x0000 => String::new(),
        0x4000 => String::from("-"),
        0xC000 => return Some("NaN".to_string()),
        0xD000 => return Some("Infinity".to_string()),
        0xF000 => return Some("-Infinity".to_string()),
        _ => return None,
    };
    if weight < 0 {
        s.push('0');
    } else {
        let _ = write!(s, "{}", digit(0));
        for d in 1..=weight {
            let _ = write!(s, "{:04}", digit(d));
        }
    }
    if dscale > 0 {
        s.push('.');
        let start = s.len();
        let mut d = weight + 1;
        while s.len() - start < dscale {
            let _ = write!(s, "{:04}", digit(d));
            d += 1;
        }
        s.truncate(start + dscale);
    }
    Some(s)
}

// BIT / BIT VARYING: a 4-byte big-endian bit length followed by ceil(len/8)
// bytes, MSB-first, rendered as a '0'/'1' string (BIT(3) '101' -> "101").
fn render_bits(raw: &[u8]) -> Option<String> {
    let (length, bytes) = raw.split_at_checked(4)?;
    let length = usize::try_from(i32::from_be_bytes(length.try_into().ok()?)).ok()?;
    (bytes.len() >= length.div_ceil(8)).then(|| {
        (0..length)
            .map(|i| match (bytes[i / 8] >> (7 - i % 8)) & 1 {
                1 => '1',
                _ => '0',
            })
            .collect()
    })
}

// INET / CIDR (see PG `network_send`): u8 family, u8 netmask bits, u8 is_cidr,
// u8 address byte count (4 or 16), then the address in network byte order.
// Rendered via std::net for canonical text, with the `/bits` suffix omitted
// for a full host mask on `inet` (matching PG's text output), always kept for
// `cidr`.
fn render_inet(raw: &[u8]) -> Option<String> {
    let [_, bits, is_cidr, length, address @ ..] = raw else {
        return None;
    };
    let (ip, full_bits): (std::net::IpAddr, u8) = match length {
        4 => (<[u8; 4]>::try_from(address.get(..4)?).ok()?.into(), 32),
        16 => (<[u8; 16]>::try_from(address.get(..16)?).ok()?.into(), 128),
        _ => return None,
    };
    Some(if *is_cidr != 0 || *bits != full_bits {
        format!("{ip}/{bits}")
    } else {
        ip.to_string()
    })
}

fn render_money(value: i64) -> String {
    let cents = value.unsigned_abs();
    let units = (cents / 100).to_string();
    let mut grouped = String::with_capacity(units.len() + units.len() / 3);
    for (i, digit) in units.chars().enumerate() {
        if i > 0 && (units.len() - i).is_multiple_of(3) {
            grouped.push(',');
        }
        grouped.push(digit);
    }
    let sign = if value < 0 { "-" } else { "" };
    format!("{sign}${grouped}.{:02}", cents % 100)
}

// Range values (see PG `range_send`): a flags byte, then the lower and upper
// bounds that are present, each an int32 length followed by the element's
// binary value. Rendered like PG's `range_out`.
const RANGE_EMPTY: u8 = 0x01;
const RANGE_LB_INC: u8 = 0x02;
const RANGE_UB_INC: u8 = 0x04;
const RANGE_LB_INF: u8 = 0x08;
const RANGE_UB_INF: u8 = 0x10;

fn render_range(element: &Type, raw: &[u8], texts: &mut ResultTexts) -> Option<String> {
    let (&flags, mut rest) = raw.split_first()?;
    if flags & RANGE_EMPTY != 0 {
        return (rest.is_empty()).then(|| "empty".into());
    }
    let mut bound = |infinite: u8| -> Option<String> {
        if flags & infinite != 0 {
            return Some(String::new());
        }
        let mut pos = 0;
        let len = usize::try_from(read_be_i32(rest, &mut pos)?).ok()?;
        let bytes = rest.get(pos..pos + len)?;
        rest = &rest[pos + len..];
        Some(escape_range_bound(&render(element, bytes, texts)?))
    };
    let lower = bound(RANGE_LB_INF)?;
    let upper = bound(RANGE_UB_INF)?;
    let open = if flags & RANGE_LB_INC != 0 { '[' } else { '(' };
    let close = if flags & RANGE_UB_INC != 0 { ']' } else { ')' };
    rest.is_empty()
        .then(|| format!("{open}{lower},{upper}{close}"))
}

// Multirange values (see PG `multirange_send`): an int32 range count, then
// each range as an int32 length followed by its `range_send` bytes. Rendered
// like PG's `multirange_out`.
fn render_multirange(element: &Type, raw: &[u8], texts: &mut ResultTexts) -> Option<String> {
    let mut pos = 0;
    let count = read_be_i32(raw, &mut pos)?;
    let mut out = String::from('{');
    for i in 0..count {
        if i > 0 {
            out.push(',');
        }
        let len = usize::try_from(read_be_i32(raw, &mut pos)?).ok()?;
        out.push_str(&render_range(element, raw.get(pos..pos + len)?, texts)?);
        pos += len;
    }
    out.push('}');
    (pos == raw.len()).then_some(out)
}

// Quote a range bound like PG's `range_bound_escape`: when empty or holding
// `"`, `\`, `(`, `)`, `[`, `]`, `,` or whitespace, with `"` and `\` doubled.
fn escape_range_bound(value: &str) -> String {
    let needs_quote = value.is_empty()
        || value.chars().any(|c| {
            matches!(c, '"' | '\\' | '(' | ')' | '[' | ']' | ',') || c.is_ascii_whitespace()
        });
    if !needs_quote {
        return value.to_string();
    }
    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for c in value.chars() {
        if c == '"' || c == '\\' {
            out.push(c);
        }
        out.push(c);
    }
    out.push('"');
    out
}

// Geometric values (see PG `point_send` and its siblings): float8 coordinates,
// a closed-flag byte and an int32 point count in front of a path's points, an
// int32 point count in front of a polygon's. Rendered like PG's `point_out`,
// `line_out`, `lseg_out`, `box_out`, `path_out`, `poly_out` and `circle_out`.
fn render_geometric(ty: &Type, raw: &[u8]) -> Option<String> {
    let coordinates = |bytes: &[u8], count: usize| -> Option<Vec<f64>> {
        (bytes.len() == count * 8).then(|| {
            bytes
                .as_chunks::<8>()
                .0
                .iter()
                .map(|chunk| f64::from_be_bytes(*chunk))
                .collect()
        })
    };
    let points = |values: &[f64]| -> String {
        values
            .as_chunks::<2>()
            .0
            .iter()
            .map(|[x, y]| format!("({},{})", float8out_to_str(*x), float8out_to_str(*y)))
            .collect::<Vec<_>>()
            .join(",")
    };
    let counted = |bytes: &[u8]| -> Option<Vec<f64>> {
        let mut pos = 0;
        let count = usize::try_from(read_be_i32(bytes, &mut pos)?).ok()?;
        coordinates(&bytes[pos..], 2 * count)
    };
    match *ty {
        Type::POINT => Some(points(&coordinates(raw, 2)?)),
        Type::LINE => {
            let values = coordinates(raw, 3)?;
            Some(format!(
                "{{{},{},{}}}",
                float8out_to_str(values[0]),
                float8out_to_str(values[1]),
                float8out_to_str(values[2])
            ))
        }
        Type::LSEG => Some(format!("[{}]", points(&coordinates(raw, 4)?))),
        Type::BOX => Some(points(&coordinates(raw, 4)?)),
        Type::CIRCLE => {
            let values = coordinates(raw, 3)?;
            Some(format!(
                "<{},{}>",
                points(&values[..2]),
                float8out_to_str(values[2])
            ))
        }
        Type::PATH => {
            let (&closed, rest) = raw.split_first()?;
            let (open, close) = if closed != 0 { ('(', ')') } else { ('[', ']') };
            Some(format!("{open}{}{close}", points(&counted(rest)?)))
        }
        Type::POLYGON => Some(format!("({})", points(&counted(raw)?))),
        _ => None,
    }
}

// Composite/record values (see PG `record_send`): an int32 field count, then
// per field { int32 type_oid, int32 length (-1 = NULL), `length` bytes }.
// Rendered like PG's `record_out`: a field is quoted if empty, or holding `,`,
// `(`, `)`, `"`, `\` or whitespace; inside quotes `"` and `\` are doubled.
fn render_record(raw: &[u8], texts: &mut ResultTexts) -> Option<String> {
    let mut pos = 0;
    let count = usize::try_from(read_be_i32(raw, &mut pos)?).ok()?;
    let mut fields = vec![];
    for _ in 0..count {
        let oid = read_be_i32(raw, &mut pos)? as u32;
        let len = read_be_i32(raw, &mut pos)?;
        if len == -1 {
            fields.push(None);
            continue;
        }
        let bytes = raw.get(pos..pos + usize::try_from(len).ok()?)?;
        pos += bytes.len();
        fields.push(Some((oid, bytes)));
    }
    if pos != raw.len() {
        return None;
    }
    let mut out = String::from('(');
    for (i, field) in fields.into_iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let Some((oid, bytes)) = field else {
            continue;
        };
        if let Some(ty) = texts.type_of(oid) {
            push_record_field(&mut out, &render(&ty, bytes, texts)?);
        }
    }
    out.push(')');
    Some(out)
}

// The server may send a composite as text even when the client asked for the
// binary format, and an enum label inside a record reads as text, so the
// bytes that aren't a binary record are their text.
fn render_record_or_text(raw: &[u8], texts: &mut ResultTexts) -> Option<String> {
    match render_record(raw, texts) {
        Some(text) => Some(text),
        None => Some(std::str::from_utf8(raw).ok()?.into()),
    }
}

// PG binary array format (see PG `array_send`): int32 ndim, int32 flags,
// int32 elemtype, then per-dim {int32 size, int32 lbound}, then per-element
// {int32 len (-1=NULL), bytes}.
struct ArrayValue<'a> {
    dims: Vec<usize>,
    elements: Vec<Option<&'a [u8]>>,
}

fn parse_array(raw: &[u8]) -> Option<ArrayValue<'_>> {
    let mut pos = 0;
    let ndim = usize::try_from(read_be_i32(raw, &mut pos)?).ok()?;
    let _flags = read_be_i32(raw, &mut pos)?;
    let _elemtype = read_be_i32(raw, &mut pos)?;
    let mut dims = Vec::with_capacity(ndim);
    for _ in 0..ndim {
        dims.push(usize::try_from(read_be_i32(raw, &mut pos)?).ok()?);
        let _lbound = read_be_i32(raw, &mut pos)?;
    }
    let count = if dims.is_empty() {
        0
    } else {
        dims.iter().product()
    };
    let mut elements = Vec::with_capacity(count);
    for _ in 0..count {
        let len = read_be_i32(raw, &mut pos)?;
        if len == -1 {
            elements.push(None);
            continue;
        }
        let bytes = raw.get(pos..pos + usize::try_from(len).ok()?)?;
        pos += bytes.len();
        elements.push(Some(bytes));
    }
    (pos == raw.len()).then_some(ArrayValue { dims, elements })
}

fn render_array(element: &Type, raw: &[u8], texts: &mut ResultTexts) -> Option<String> {
    let array = parse_array(raw)?;
    let elements = array
        .elements
        .iter()
        .map(|bytes| match bytes {
            Some(bytes) => render(element, bytes, texts).map(Some),
            None => Some(None),
        })
        .collect::<Option<Vec<_>>>()?;
    // The type's delimiter: a semicolon for box, a colon for PostGIS's geometry and geography.
    let delim = if *element == Type::BOX {
        ';'
    } else if matches!(element.name(), "geometry" | "geography") {
        ':'
    } else {
        ','
    };
    let mut out = String::new();
    format_array(&mut out, &array.dims, &mut elements.iter(), delim);
    Some(out)
}

// Prints an array like PG's `array_out`, with ndim levels of nesting
// (`{{1,2},{3,4}}`). An element is quoted if empty, equal to "NULL" ignoring
// case, or holding the delimiter, `{`, `}`, `"`, `\` or whitespace; inside
// quotes `"` and `\` are escaped with a backslash.
fn format_array<'a>(
    out: &mut String,
    dims: &[usize],
    texts: &mut impl Iterator<Item = &'a Option<String>>,
    delim: char,
) {
    out.push('{');
    if let Some((&size, inner)) = dims.split_first() {
        for i in 0..size {
            if i > 0 {
                out.push(delim);
            }
            if !inner.is_empty() {
                format_array(out, inner, texts, delim);
                continue;
            }
            let Some(Some(text)) = texts.next() else {
                out.push_str("NULL");
                continue;
            };
            push_array_element(out, text, delim);
        }
    }
    out.push('}');
}

// A value the engine can't print fails its own record, not the run.
fn decode_error(ty: &Type) -> PgDriverError {
    PgDriverError::Decode(format!(
        "the extended engine can't decode type {}",
        ty.name()
    ))
}

fn placeholder_if_empty(value: String) -> String {
    if value.is_empty() {
        "(empty)".into()
    } else {
        value
    }
}

impl Postgres<Extended> {
    // Intervals and reg* values print as the server prints them: pg_interval's
    // to_postgres() is not PG's interval text, and only the server knows the
    // names behind reg* OIDs.
    async fn server_text(&mut self, ty: &Type, raw: &[u8]) -> Result<String> {
        let row = if *ty == Type::INTERVAL {
            let interval = Interval::from_sql(ty, raw).map_err(|_| decode_error(ty))?;
            self.client()?
                .query_one("select ($1::INTERVAL)::varchar", &[&interval])
                .await?
        } else {
            let oid = u32::from_sql(ty, raw).map_err(|_| decode_error(ty))?;
            let sql = format!("select ($1::oid)::{}::varchar", ty.name());
            self.client()?.query_one(&sql, &[&oid]).await?
        };
        Ok(row.get(0))
    }

    async fn server_type(&mut self, oid: u32) -> Result<Type> {
        let name: String = self
            .client()?
            .query_one("select ($1::oid)::regtype::varchar", &[&oid])
            .await?
            .get(0);
        let stmt = self
            .client()?
            .prepare(&format!("select NULL::{name}"))
            .await?;
        Ok(stmt.columns()[0].type_().clone())
    }

    async fn timestamptz_texts(&mut self, mut micros: Vec<i64>) -> Result<HashMap<i64, String>> {
        micros.sort_unstable();
        micros.dedup();
        let mut texts = HashMap::with_capacity(micros.len());
        for chunk in micros.chunks(1000) {
            let values = chunk
                .iter()
                .enumerate()
                .map(|(n, m)| format!("('{}'::TIMESTAMPTZ, {n})", format_timestamp(*m, "+00")))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!("SELECT v FROM (VALUES {values}) AS t(v, n) ORDER BY n");
            let mut values = chunk.iter();
            for message in self.client()?.simple_query(&sql).await? {
                if let SimpleQueryMessage::Row(row) = message {
                    let (Some(micros), Some(text)) = (values.next(), row.get(0)) else {
                        return Err(decode_error(&Type::TIMESTAMPTZ));
                    };
                    texts.insert(*micros, text.to_owned());
                }
            }
            if values.next().is_some() {
                return Err(decode_error(&Type::TIMESTAMPTZ));
            }
        }
        Ok(texts)
    }
}

#[async_trait]
impl sqllogictest::AsyncDB for Postgres<Extended> {
    type Error = PgDriverError;
    type ColumnType = DefaultColumnType;

    async fn run(&mut self, sql: &str) -> Result<DBOutput<Self::ColumnType>> {
        let mut output = vec![];

        let stmt = self.client()?.prepare(sql).await?;
        let rows = self
            .client()?
            .query_raw(&stmt, std::iter::empty::<&(dyn ToSql + Sync)>())
            .await?;

        pin_mut!(rows);

        let column_names_row: Vec<String> =
            stmt.columns().iter().map(|s| s.name().into()).collect();
        output.push(column_names_row);
        let types: Vec<_> = stmt
            .columns()
            .iter()
            .map(|c| column_type(c.type_()))
            .collect();

        let mut texts = ResultTexts::default();
        let mut pending = vec![];
        while let Some(row) = rows.next().await {
            let row = row?;
            let mut row_vec = vec![];
            let mut pending_columns = vec![];

            for (idx, column) in row.columns().iter().enumerate() {
                let ty = column.type_();
                let value: Option<Raw> = row.get(idx);
                let Some(Raw(raw)) = value else {
                    row_vec.push("NULL".to_string());
                    continue;
                };
                let text = render(ty, raw, &mut texts).ok_or_else(|| decode_error(ty))?;
                if std::mem::take(&mut texts.pending) {
                    pending_columns.push(idx);
                }
                row_vec.push(placeholder_if_empty(text));
            }
            if !pending_columns.is_empty() {
                pending.push((output.len(), pending_columns, row));
            }
            output.push(row_vec);
        }

        while !pending.is_empty() {
            for (ty, values) in &mut texts.values {
                for (bytes, text) in values.iter_mut().filter(|(_, text)| text.is_none()) {
                    *text = Some(self.server_text(ty, bytes).await?);
                }
            }
            for (oid, ty) in texts.types.iter_mut().filter(|(_, ty)| ty.is_none()) {
                *ty = Some(self.server_type(*oid).await?);
            }
            let timestamps = self
                .timestamptz_texts(std::mem::take(&mut texts.missing_timestamps))
                .await?;
            texts.timestamps.extend(timestamps);
            for (out_idx, columns, row) in std::mem::take(&mut pending) {
                let mut pending_columns = vec![];
                for idx in columns {
                    let ty = row.columns()[idx].type_();
                    let Some(Raw(raw)) = row.get::<_, Option<Raw>>(idx) else {
                        continue;
                    };
                    let text = render(ty, raw, &mut texts).ok_or_else(|| decode_error(ty))?;
                    if std::mem::take(&mut texts.pending) {
                        pending_columns.push(idx);
                    }
                    output[out_idx][idx] = placeholder_if_empty(text);
                }
                if !pending_columns.is_empty() {
                    pending.push((out_idx, pending_columns, row));
                }
            }
        }

        // TODO: add column names only with option and rewrite this check after that
        if output.len() == 1 && output[0].is_empty() {
            output = vec![];
        }

        if output.is_empty() {
            match rows.rows_affected() {
                Some(rows) => Ok(DBOutput::StatementComplete(rows)),
                None => Ok(DBOutput::Rows {
                    types,
                    rows: vec![],
                }),
            }
        } else {
            Ok(DBOutput::Rows {
                types,
                rows: output,
            })
        }
    }

    fn describe<'a>(
        &'a mut self,
        sql: &'a str,
    ) -> futures::future::BoxFuture<'a, Option<Vec<DefaultColumnType>>> {
        Box::pin(async move { describe(self.client().ok()?, sql).await })
    }

    async fn shutdown(&mut self) {
        self.shutdown().await;
    }

    fn engine_name(&self) -> &str {
        "pg-wire-extended"
    }

    async fn sleep(dur: Duration) {
        tokio::time::sleep(dur).await
    }

    async fn run_command(command: Command) -> std::io::Result<std::process::Output> {
        tokio::process::Command::from(command).output().await
    }

    fn error_sql_state(err: &Self::Error) -> Option<String> {
        err.code().map(|s| s.code().to_owned())
    }

    fn is_closed(&self) -> bool {
        self.is_closed()
    }
}

#[cfg(test)]
mod server_text_tests {
    use super::*;

    #[test]
    fn interval_text_is_shared_by_records_and_scalars() {
        let mut texts = ResultTexts::default();
        let mut interval = [0; 16];
        interval[15] = 1;
        let mut record = 1_i32.to_be_bytes().to_vec();
        record.extend(Type::INTERVAL.oid().to_be_bytes());
        record.extend(16_i32.to_be_bytes());
        record.extend(interval);

        render(&Type::RECORD, &record, &mut texts).unwrap();
        assert!(std::mem::take(&mut texts.pending));
        render(&Type::INTERVAL, &interval, &mut texts).unwrap();
        assert!(std::mem::take(&mut texts.pending));
        let values = texts.values.get_mut(&Type::INTERVAL).unwrap();
        assert_eq!(values.len(), 1);
        *values.get_mut(interval.as_slice()).unwrap() = Some("1 mon".into());
        assert_eq!(
            render(&Type::RECORD, &record, &mut texts).unwrap(),
            r#"("1 mon")"#
        );
        assert_eq!(
            render(&Type::INTERVAL, &interval, &mut texts).unwrap(),
            "1 mon"
        );
        assert!(!texts.pending);
    }

    #[test]
    fn a_record_waits_for_types_only_the_server_knows() {
        const GEOMETRY: u32 = 90_000;
        let mut texts = ResultTexts::default();
        let mut record = 2_i32.to_be_bytes().to_vec();
        for (oid, bytes) in [(Type::INT4.oid(), [0, 0, 0, 7]), (GEOMETRY, *b"wkb!")] {
            record.extend(oid.to_be_bytes());
            record.extend(4_i32.to_be_bytes());
            record.extend(bytes);
        }

        render(&Type::RECORD, &record, &mut texts).unwrap();
        assert!(std::mem::take(&mut texts.pending));
        assert_eq!(texts.types.len(), 1);
        *texts.types.get_mut(&GEOMETRY).unwrap() = Some(Type::new(
            "geometry".into(),
            GEOMETRY,
            Kind::Simple,
            "public".into(),
        ));
        assert_eq!(
            render(&Type::RECORD, &record, &mut texts).unwrap(),
            "(7,776B6221)"
        );
        assert!(!texts.pending);
    }

    #[test]
    fn invalid_lengths_are_rejected_before_server_lookups() {
        let mut texts = ResultTexts::default();
        assert!(render(&Type::INTERVAL, &[0; 15], &mut texts).is_none());
        assert!(render(&Type::REGCLASS, &[0; 5], &mut texts).is_none());
        assert!(texts.values.is_empty());
    }
}

#[cfg(test)]
mod inet_tests {
    use super::*;

    fn decode(raw: &[u8]) -> String {
        render(&Type::INET, raw, &mut ResultTexts::default()).unwrap()
    }

    #[test]
    fn ipv4_with_mask() {
        // family=2, bits=24, is_cidr=0, nb=4, 192.168.0.1
        assert_eq!(decode(&[2, 24, 0, 4, 192, 168, 0, 1]), "192.168.0.1/24");
    }

    #[test]
    fn ipv4_full_mask_omitted() {
        // bits=32 (host mask) on inet -> no /32 suffix
        assert_eq!(decode(&[2, 32, 0, 4, 10, 0, 0, 1]), "10.0.0.1");
    }

    #[test]
    fn ipv6_full_mask_omitted() {
        let mut raw = vec![3, 128, 0, 16];
        raw.extend_from_slice(&[0; 15]);
        raw.push(1); // ::1
        assert_eq!(decode(&raw), "::1");
    }

    #[test]
    fn ipv6_with_mask_canonical_compression() {
        // 2001:db8::1/64
        let mut raw = vec![3, 64, 0, 16];
        raw.extend_from_slice(&[0x20, 0x01, 0x0d, 0xb8]);
        raw.extend_from_slice(&[0; 11]);
        raw.push(1);
        assert_eq!(decode(&raw), "2001:db8::1/64");
    }

    #[test]
    fn cidr_keeps_full_mask() {
        // is_cidr=1 -> always show /bits, even a full host mask
        assert_eq!(decode(&[2, 32, 1, 4, 10, 0, 0, 1]), "10.0.0.1/32");
        assert_eq!(decode(&[2, 24, 1, 4, 192, 168, 0, 0]), "192.168.0.0/24");
    }

    #[test]
    fn rejects_truncated() {
        assert!(render(&Type::INET, &[2, 24, 0], &mut ResultTexts::default()).is_none());
        assert!(render(
            &Type::INET,
            &[2, 24, 0, 4, 192, 168],
            &mut ResultTexts::default()
        )
        .is_none());
    }
}

#[cfg(test)]
mod geometric_tests {
    use super::*;

    fn bytes(values: &[f64]) -> Vec<u8> {
        values.iter().flat_map(|v| v.to_be_bytes()).collect()
    }

    fn counted(prefix: &[u8], values: &[f64]) -> Vec<u8> {
        let mut raw = prefix.to_vec();
        raw.extend_from_slice(&((values.len() / 2) as i32).to_be_bytes());
        raw.extend(bytes(values));
        raw
    }

    fn decode(ty: &Type, raw: &[u8]) -> String {
        render(ty, raw, &mut ResultTexts::default()).unwrap()
    }

    #[test]
    fn fixed_shapes() {
        assert_eq!(decode(&Type::POINT, &bytes(&[1.5, -2.0])), "(1.5,-2)");
        assert_eq!(decode(&Type::LINE, &bytes(&[1.0, -1.0, 0.0])), "{1,-1,0}");
        assert_eq!(
            decode(&Type::LSEG, &bytes(&[0.0, 0.0, 1.0, 2.0])),
            "[(0,0),(1,2)]"
        );
        assert_eq!(
            decode(&Type::BOX, &bytes(&[2.0, 2.0, 0.0, 0.0])),
            "(2,2),(0,0)"
        );
        assert_eq!(
            decode(&Type::CIRCLE, &bytes(&[1.0, 1.0, f64::INFINITY])),
            "<(1,1),Infinity>"
        );
    }

    #[test]
    fn paths_and_polygons() {
        let points = [0.0, 0.0, 1.0, 1e20];
        assert_eq!(
            decode(&Type::PATH, &counted(&[1], &points)),
            "((0,0),(1,1e+20))"
        );
        assert_eq!(
            decode(&Type::PATH, &counted(&[0], &points)),
            "[(0,0),(1,1e+20)]"
        );
        assert_eq!(
            decode(&Type::POLYGON, &counted(&[], &points)),
            "((0,0),(1,1e+20))"
        );
    }

    #[test]
    fn rejects_malformed() {
        assert!(render(&Type::POINT, &bytes(&[1.0]), &mut ResultTexts::default()).is_none());
        assert!(render(
            &Type::POLYGON,
            &counted(&[], &[1.0, 2.0])[..10],
            &mut ResultTexts::default()
        )
        .is_none());
    }
}
