use std::collections::HashMap;
use std::ffi::{c_char, CStr, CString};
use std::path::Path;
use std::process::Command;
use std::ptr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use libduckdb_sys as ffi;
use sqllogictest::{DBOutput, DefaultColumnType};

use crate::pg_text::{
    civil_from_days, float4out_to_str, float8out_to_str, format_time, format_time_fraction, hex,
    push_array_element, push_record_field, utc_offset, MICROS_PER_DAY,
};

const SUCCESS: ffi::duckdb_state = ffi::duckdb_state_DuckDBSuccess;
const UNIX_EPOCH_DAYS: i64 = 10_957;
const MICROS_PER_SECOND: i64 = 1_000_000;
const NANOS_PER_DAY: i64 = 86_400_000_000_000;
const TIME_ZONE: &str = "Etc/UTC";

#[derive(Debug)]
pub struct DuckDbError(String);

impl std::fmt::Display for DuckDbError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for DuckDbError {}

type Result<T> = std::result::Result<T, DuckDbError>;

fn error(message: impl Into<String>) -> DuckDbError {
    DuckDbError(message.into())
}

/// # Safety
///
/// `text` is null or points to a NUL-terminated string that stays valid during the call.
unsafe fn text_of(text: *const c_char) -> String {
    if text.is_null() {
        return String::new();
    }
    // SAFETY: the caller passes a valid NUL-terminated string.
    unsafe { CStr::from_ptr(text) }
        .to_string_lossy()
        .into_owned()
}

/// # Safety
///
/// `text` is null or a NUL-terminated string DuckDB allocated and hands over to the caller.
unsafe fn take_text(text: *mut c_char) -> Option<String> {
    if text.is_null() {
        return None;
    }
    // SAFETY: the caller owns a valid NUL-terminated string; it is read once, then freed once.
    let owned = unsafe { text_of(text) };
    unsafe { ffi::duckdb_free(text.cast()) };
    Some(owned)
}

pub struct DuckDbDatabase(ffi::duckdb_database);

// SAFETY: a duckdb_database is not tied to the thread that opened it, and DuckDB lets several
// threads call duckdb_connect on one database at once, as the iterations of a concurrentloop do.
unsafe impl Send for DuckDbDatabase {}
unsafe impl Sync for DuckDbDatabase {}

impl std::fmt::Debug for DuckDbDatabase {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DuckDbDatabase")
    }
}

struct Config(ffi::duckdb_config);

impl Drop for Config {
    fn drop(&mut self) {
        unsafe { ffi::duckdb_destroy_config(&mut self.0) };
    }
}

impl Config {
    fn set(&self, name: &str, value: &str) -> Result<()> {
        let (name_text, value_text) = (cstring(name)?, cstring(value)?);
        if unsafe { ffi::duckdb_set_config(self.0, name_text.as_ptr(), value_text.as_ptr()) }
            != SUCCESS
        {
            return Err(error(format!("DuckDB refuses the option {name} = {value}")));
        }
        Ok(())
    }
}

fn cstring(text: &str) -> Result<CString> {
    CString::new(text).map_err(|_| error(format!("a NUL character in {text:?}")))
}

impl DuckDbDatabase {
    pub fn open(extensions: Option<&Path>) -> Result<Arc<Self>> {
        let mut config = Config(ptr::null_mut());
        if unsafe { ffi::duckdb_create_config(&mut config.0) } != SUCCESS {
            return Err(error("cannot create a DuckDB configuration"));
        }
        config.set("autoinstall_known_extensions", "false")?;
        config.set(
            "autoload_known_extensions",
            if extensions.is_some() {
                "true"
            } else {
                "false"
            },
        )?;
        let mut raw = ptr::null_mut();
        let mut message = ptr::null_mut();
        if unsafe { ffi::duckdb_open_ext(ptr::null(), &mut raw, config.0, &mut message) } != SUCCESS
        {
            let message = unsafe { take_text(message) }.unwrap_or_default();
            return Err(error(format!("cannot open a DuckDB database: {message}")));
        }
        let database = Arc::new(Self(raw));
        let connection = Connection::open(&database)?;
        connection.run(&format!("SET GLOBAL TimeZone = '{TIME_ZONE}'"))?;
        if let Some(directory) = extensions {
            let directory = directory
                .to_str()
                .ok_or_else(|| error("the extension directory is not UTF-8"))?;
            connection.run(&format!(
                "SET GLOBAL extension_directories = ['{}']",
                directory.replace('\'', "''")
            ))?;
        }
        Ok(database)
    }
}

impl Drop for DuckDbDatabase {
    fn drop(&mut self) {
        unsafe { ffi::duckdb_close(&mut self.0) };
    }
}

struct Connection(ffi::duckdb_connection);

// SAFETY: a duckdb_connection is not tied to the thread that opened it. DuckDB runs the statements
// of one connection one at a time under its context lock, so a statement a dropped run left
// behind only delays the next one, and duckdb_interrupt may come from any thread at any time.
unsafe impl Send for Connection {}
unsafe impl Sync for Connection {}

impl Drop for Connection {
    fn drop(&mut self) {
        unsafe { ffi::duckdb_disconnect(&mut self.0) };
    }
}

struct Extracted(ffi::duckdb_extracted_statements);

impl Drop for Extracted {
    fn drop(&mut self) {
        unsafe { ffi::duckdb_destroy_extracted(&mut self.0) };
    }
}

struct Prepared(ffi::duckdb_prepared_statement);

impl Drop for Prepared {
    fn drop(&mut self) {
        unsafe { ffi::duckdb_destroy_prepare(&mut self.0) };
    }
}

struct Pending(ffi::duckdb_pending_result);

impl Drop for Pending {
    fn drop(&mut self) {
        unsafe { ffi::duckdb_destroy_pending(&mut self.0) };
    }
}

struct QueryResult(ffi::duckdb_result);

impl Drop for QueryResult {
    fn drop(&mut self) {
        unsafe { ffi::duckdb_destroy_result(&mut self.0) };
    }
}

struct Chunk(ffi::duckdb_data_chunk);

impl Drop for Chunk {
    fn drop(&mut self) {
        unsafe { ffi::duckdb_destroy_data_chunk(&mut self.0) };
    }
}

struct LogicalType(ffi::duckdb_logical_type);

impl Drop for LogicalType {
    fn drop(&mut self) {
        unsafe { ffi::duckdb_destroy_logical_type(&mut self.0) };
    }
}

#[derive(Clone, Copy)]
enum Unit {
    Seconds,
    Millis,
    Micros,
    Nanos,
}

enum Type {
    Bool,
    Int8,
    Int16,
    Int32,
    Int64,
    UInt8,
    UInt16,
    UInt32,
    UInt64,
    Int128,
    UInt128,
    Float,
    Double,
    Decimal {
        width: ffi::DUCKDB_TYPE,
        scale: usize,
    },
    Text,
    Blob,
    Bit,
    Geometry,
    Date,
    Time,
    TimeNs,
    TimeTz,
    Timestamp(Unit),
    TimestampTz(Unit),
    Interval,
    Uuid,
    Enum {
        width: ffi::DUCKDB_TYPE,
        labels: Vec<String>,
    },
    List(Box<Type>),
    Array(Box<Type>, usize),
    Struct(Vec<Type>),
    Null,
    Unsupported(String),
}

impl Type {
    fn class(&self) -> DefaultColumnType {
        match self {
            Type::Bool => DefaultColumnType::Boolean,
            Type::Int8
            | Type::Int16
            | Type::Int32
            | Type::Int64
            | Type::UInt8
            | Type::UInt16
            | Type::UInt32
            | Type::UInt64
            | Type::Int128
            | Type::UInt128 => DefaultColumnType::Integer,
            Type::Float | Type::Double => DefaultColumnType::FloatingPoint,
            Type::Decimal { .. } => DefaultColumnType::Decimal,
            Type::Text => DefaultColumnType::Text,
            Type::List(_) | Type::Array(..) => DefaultColumnType::List,
            _ => DefaultColumnType::Any,
        }
    }

    /// # Safety
    ///
    /// `logical` is a valid logical type that outlives the call.
    unsafe fn of(logical: ffi::duckdb_logical_type) -> Type {
        let child = |raw| {
            let owned = LogicalType(raw);
            unsafe { Type::of(owned.0) }
        };
        let alias = unsafe { take_text(ffi::duckdb_logical_type_get_alias(logical)) };
        match unsafe { ffi::duckdb_get_type_id(logical) } {
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_BOOLEAN => Type::Bool,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_TINYINT => Type::Int8,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_SMALLINT => Type::Int16,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_INTEGER => Type::Int32,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_BIGINT => Type::Int64,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_UTINYINT => Type::UInt8,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_USMALLINT => Type::UInt16,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_UINTEGER => Type::UInt32,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_UBIGINT => Type::UInt64,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_HUGEINT => Type::Int128,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_UHUGEINT => Type::UInt128,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_FLOAT => Type::Float,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_DOUBLE => Type::Double,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_DECIMAL => Type::Decimal {
                width: unsafe { ffi::duckdb_decimal_internal_type(logical) },
                scale: unsafe { ffi::duckdb_decimal_scale(logical) }.into(),
            },
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_VARCHAR => Type::Text,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_BLOB => Type::Blob,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_BIT => Type::Bit,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_GEOMETRY => Type::Geometry,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_DATE => Type::Date,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_TIME => Type::Time,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_TIME_NS => Type::TimeNs,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_TIME_TZ => Type::TimeTz,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_S => Type::Timestamp(Unit::Seconds),
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_MS => Type::Timestamp(Unit::Millis),
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP => Type::Timestamp(Unit::Micros),
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_NS => Type::Timestamp(Unit::Nanos),
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_TZ => Type::TimestampTz(Unit::Micros),
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_TIMESTAMP_TZ_NS => Type::TimestampTz(Unit::Nanos),
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_INTERVAL => Type::Interval,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_UUID => Type::Uuid,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_ENUM => Type::Enum {
                width: unsafe { ffi::duckdb_enum_internal_type(logical) },
                labels: (0..unsafe { ffi::duckdb_enum_dictionary_size(logical) })
                    .map(|index| {
                        unsafe {
                            take_text(ffi::duckdb_enum_dictionary_value(logical, index.into()))
                        }
                        .unwrap_or_default()
                    })
                    .collect(),
            },
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_LIST => Type::List(Box::new(child(unsafe {
                ffi::duckdb_list_type_child_type(logical)
            }))),
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_ARRAY => Type::Array(
                Box::new(child(unsafe { ffi::duckdb_array_type_child_type(logical) })),
                unsafe { ffi::duckdb_array_type_array_size(logical) } as usize,
            ),
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_MAP => Type::List(Box::new(Type::Struct(vec![
                child(unsafe { ffi::duckdb_map_type_key_type(logical) }),
                child(unsafe { ffi::duckdb_map_type_value_type(logical) }),
            ]))),
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_STRUCT => match alias {
                Some(alias)
                    if alias.eq_ignore_ascii_case("inet") || alias.eq_ignore_ascii_case("cidr") =>
                {
                    Type::Unsupported(alias)
                }
                _ => Type::Struct(
                    (0..unsafe { ffi::duckdb_struct_type_child_count(logical) })
                        .map(|index| {
                            child(unsafe { ffi::duckdb_struct_type_child_type(logical, index) })
                        })
                        .collect(),
                ),
            },
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_SQLNULL => Type::Null,
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_UNION => Type::Unsupported("UNION".into()),
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_VARIANT => Type::Unsupported("VARIANT".into()),
            ffi::DUCKDB_TYPE_DUCKDB_TYPE_BIGNUM => Type::Unsupported("BIGNUM".into()),
            id => Type::Unsupported(format!("with id {id}")),
        }
    }

    fn is_dimension(&self) -> bool {
        matches!(self, Type::List(_) | Type::Array(..))
    }

    fn delimiter(&self) -> char {
        match self {
            Type::List(child) | Type::Array(child, _) => child.delimiter(),
            Type::Geometry => ':',
            _ => ',',
        }
    }
}

#[derive(Clone, Copy)]
struct Vector(ffi::duckdb_vector);

impl Vector {
    fn is_valid(self, row: usize) -> bool {
        let validity = unsafe { ffi::duckdb_vector_get_validity(self.0) };
        validity.is_null() || unsafe { ffi::duckdb_validity_row_is_valid(validity, row as u64) }
    }

    fn get<T: Copy>(self, row: usize) -> T {
        // SAFETY: this module reads only rows below its chunk's size, as the column's own type.
        unsafe { *ffi::duckdb_vector_get_data(self.0).cast::<T>().add(row) }
    }

    fn bytes<'a>(self, row: usize) -> &'a [u8] {
        let string = self.get::<ffi::duckdb_string_t>(row);
        // SAFETY: the row holds a VARCHAR or BLOB, inlined when at most 12 bytes long, otherwise
        // behind a pointer that lives as long as the chunk the caller reads.
        unsafe {
            let length = string.value.inlined.length as usize;
            let data = if length <= 12 {
                ffi::duckdb_vector_get_data(self.0)
                    .cast::<ffi::duckdb_string_t>()
                    .add(row)
                    .cast::<u8>()
                    .add(4)
            } else {
                string.value.pointer.ptr.cast::<u8>().cast_const()
            };
            std::slice::from_raw_parts(data, length)
        }
    }

    fn list_child(self) -> Vector {
        Vector(unsafe { ffi::duckdb_list_vector_get_child(self.0) })
    }

    fn array_child(self) -> Vector {
        Vector(unsafe { ffi::duckdb_array_vector_get_child(self.0) })
    }

    fn struct_child(self, index: usize) -> Vector {
        Vector(unsafe { ffi::duckdb_struct_vector_get_child(self.0, index as u64) })
    }
}

fn int128(value: ffi::duckdb_hugeint) -> i128 {
    (i128::from(value.upper) << 64) | i128::from(value.lower)
}

fn uint128(value: ffi::duckdb_uhugeint) -> u128 {
    (u128::from(value.upper) << 64) | u128::from(value.lower)
}

fn decimal_text(value: i128, scale: usize) -> String {
    let sign = if value < 0 { "-" } else { "" };
    let digits = value.unsigned_abs().to_string();
    if scale == 0 {
        return format!("{sign}{digits}");
    }
    let digits = format!("{digits:0>width$}", width = scale + 1);
    let (integer, fraction) = digits.split_at(digits.len() - scale);
    format!("{sign}{integer}.{fraction}")
}

fn date_text(days: i32) -> String {
    match days {
        i32::MAX => "infinity".into(),
        days if days == -i32::MAX => "-infinity".into(),
        days => {
            let (year, month, day) = civil_from_days(i64::from(days) - UNIX_EPOCH_DAYS);
            let sign = if year < 0 { "-" } else { "" };
            format!("{sign}{:04}-{month:02}-{day:02}", year.abs())
        }
    }
}

fn timestamp_text(value: i64, unit: Unit) -> String {
    if value == i64::MAX {
        return "infinity".into();
    }
    if value == -i64::MAX {
        return "-infinity".into();
    }
    let (days, time) = match unit {
        Unit::Nanos => (
            value.div_euclid(NANOS_PER_DAY),
            value.rem_euclid(NANOS_PER_DAY),
        ),
        _ => {
            let micros = match unit {
                Unit::Seconds => value * MICROS_PER_SECOND,
                Unit::Millis => value * 1_000,
                _ => value,
            };
            (
                micros.div_euclid(MICROS_PER_DAY),
                micros.rem_euclid(MICROS_PER_DAY),
            )
        }
    };
    let (year, month, day) = civil_from_days(days - UNIX_EPOCH_DAYS);
    let (year, era) = if year <= 0 {
        (1 - year, " (BC)")
    } else {
        (year, "")
    };
    let time = match unit {
        Unit::Nanos => format_time_fraction(time / 1_000_000_000, time % 1_000_000_000, 9),
        _ => format_time(time),
    };
    format!("{year:04}-{month:02}-{day:02}{era} {time}")
}

fn interval_text(interval: ffi::duckdb_interval) -> String {
    let mut out = String::new();
    let mut negative = false;
    let mut field = |out: &mut String, value: i64, name: &str| {
        if value == 0 {
            return;
        }
        if !out.is_empty() {
            out.push(' ');
        }
        if value > 0 && negative {
            out.push('+');
        }
        negative = value < 0;
        out.push_str(&format!(
            "{value} {name}{}",
            if value == 1 { "" } else { "s" }
        ));
    };
    if interval.months != 0 {
        let years = interval.months / 12;
        field(&mut out, years.into(), "year");
        field(&mut out, (interval.months - years * 12).into(), "mon");
    }
    field(&mut out, interval.days.into(), "day");
    if interval.micros == 0 {
        if out.is_empty() {
            out.push_str("00:00:00");
        }
        return out;
    }
    if !out.is_empty() {
        out.push(' ');
    }
    if interval.micros < 0 {
        out.push('-');
    } else if negative {
        out.push('+');
    }
    let micros = interval.micros.unsigned_abs();
    out.push_str(&format_time_fraction(
        (micros / 1_000_000) as i64,
        (micros % 1_000_000) as i64,
        6,
    ));
    out
}

fn uuid_text(value: ffi::duckdb_hugeint) -> String {
    let upper = (value.upper as u64) ^ (1 << 63);
    let digits = hex(
        &[upper.to_be_bytes(), value.lower.to_be_bytes()].concat(),
        false,
    );
    format!(
        "{}-{}-{}-{}-{}",
        &digits[..8],
        &digits[8..12],
        &digits[12..16],
        &digits[16..20],
        &digits[20..]
    )
}

fn bit_text(bytes: &[u8]) -> String {
    let Some((&padding, bits)) = bytes.split_first() else {
        return String::new();
    };
    (usize::from(padding)..bits.len() * 8)
        .map(|index| match (bits[index / 8] >> (7 - index % 8)) & 1 {
            1 => '1',
            _ => '0',
        })
        .collect()
}

struct Zone<'a> {
    connection: &'a Connection,
    utc: Option<bool>,
    offsets: HashMap<i64, i64>,
}

impl Zone<'_> {
    fn offset_seconds(&mut self, micros: i64) -> Result<i64> {
        if self.utc.is_none() {
            let zone = self
                .connection
                .scalar("SELECT current_setting('TimeZone')")?;
            self.utc = Some(matches!(zone.as_str(), "UTC" | "Etc/UTC"));
        }
        if self.utc == Some(true) {
            return Ok(0);
        }
        if let Some(&offset) = self.offsets.get(&micros) {
            return Ok(offset);
        }
        let local = self.connection.scalar(&format!(
            "SELECT epoch_us(timezone(current_setting('TimeZone'), make_timestamp({micros}::BIGINT) AT TIME ZONE 'UTC'))"
        ))?;
        let local: i64 = local
            .parse()
            .map_err(|_| error(format!("DuckDB gives {local} as a local time")))?;
        let offset = (local - micros).div_euclid(MICROS_PER_SECOND);
        self.offsets.insert(micros, offset);
        Ok(offset)
    }

    fn timestamp_text(&mut self, value: i64, unit: Unit) -> Result<String> {
        if value == i64::MAX || value == -i64::MAX {
            return Ok(timestamp_text(value, unit));
        }
        let (micros, per_second) = match unit {
            Unit::Nanos => (value.div_euclid(1_000), 1_000_000_000),
            _ => (value, MICROS_PER_SECOND),
        };
        let offset = self.offset_seconds(micros)?;
        Ok(format!(
            "{}{}",
            timestamp_text(value + offset * per_second, unit),
            utc_offset(offset)
        ))
    }
}

impl Connection {
    fn open(database: &DuckDbDatabase) -> Result<Self> {
        let mut raw = ptr::null_mut();
        if unsafe { ffi::duckdb_connect(database.0, &mut raw) } != SUCCESS {
            return Err(error("cannot connect to the DuckDB database"));
        }
        Ok(Self(raw))
    }

    fn interrupt(&self) {
        unsafe { ffi::duckdb_interrupt(self.0) };
    }

    fn scalar(&self, sql: &str) -> Result<String> {
        match self.run(sql)? {
            DBOutput::Rows { rows, .. } if rows.len() == 2 && rows[1].len() == 1 => {
                Ok(rows[1][0].clone())
            }
            _ => Err(error(format!("{sql} gives no single value"))),
        }
    }

    fn run(&self, sql: &str) -> Result<DBOutput<DefaultColumnType>> {
        self.run_unless(sql, &AtomicBool::new(false))
    }

    fn run_unless(&self, sql: &str, dropped: &AtomicBool) -> Result<DBOutput<DefaultColumnType>> {
        let check = || match dropped.load(Ordering::SeqCst) {
            true => Err(error("the run was dropped")),
            false => Ok(()),
        };
        let text = cstring(sql)?;
        let mut extracted = Extracted(ptr::null_mut());
        let count =
            unsafe { ffi::duckdb_extract_statements(self.0, text.as_ptr(), &mut extracted.0) };
        if count == 0 {
            let message = unsafe { ffi::duckdb_extract_statements_error(extracted.0) };
            if !message.is_null() {
                return Err(error(unsafe { text_of(message) }));
            }
            return Ok(DBOutput::StatementComplete(0));
        }
        let mut rows = Vec::new();
        let mut types = Vec::new();
        let mut returned_rows = false;
        let mut changed = 0;
        for index in 0..count {
            check()?;
            let mut prepared = Prepared(ptr::null_mut());
            if unsafe {
                ffi::duckdb_prepare_extracted_statement(self.0, extracted.0, index, &mut prepared.0)
            } != SUCCESS
            {
                return Err(error(unsafe {
                    text_of(ffi::duckdb_prepare_error(prepared.0))
                }));
            }
            let mut pending = Pending(ptr::null_mut());
            if unsafe { ffi::duckdb_pending_prepared(prepared.0, &mut pending.0) } != SUCCESS {
                return Err(error(unsafe {
                    text_of(ffi::duckdb_pending_error(pending.0))
                }));
            }
            check()?;
            let mut result = QueryResult(unsafe { std::mem::zeroed() });
            if unsafe { ffi::duckdb_execute_pending(pending.0, &mut result.0) } != SUCCESS {
                return Err(error(unsafe {
                    text_of(ffi::duckdb_result_error(&mut result.0))
                }));
            }
            match unsafe { ffi::duckdb_result_return_type(result.0) } {
                ffi::duckdb_result_type_DUCKDB_RESULT_TYPE_QUERY_RESULT => {
                    returned_rows = true;
                    types = self.read(&mut result, &mut rows)?;
                }
                ffi::duckdb_result_type_DUCKDB_RESULT_TYPE_CHANGED_ROWS => {
                    changed = unsafe { ffi::duckdb_rows_changed(&mut result.0) };
                }
                _ => changed = 0,
            }
        }
        if !returned_rows {
            return Ok(DBOutput::StatementComplete(changed));
        }
        Ok(DBOutput::Rows { types, rows })
    }

    fn read(
        &self,
        result: &mut QueryResult,
        rows: &mut Vec<Vec<String>>,
    ) -> Result<Vec<DefaultColumnType>> {
        let columns = unsafe { ffi::duckdb_column_count(&mut result.0) };
        let mut names = Vec::new();
        let mut types = Vec::new();
        for column in 0..columns {
            names.push(unsafe { text_of(ffi::duckdb_column_name(&mut result.0, column)) });
            let logical =
                LogicalType(unsafe { ffi::duckdb_column_logical_type(&mut result.0, column) });
            types.push(unsafe { Type::of(logical.0) });
        }
        rows.push(names);
        let mut zone = Zone {
            connection: self,
            utc: None,
            offsets: HashMap::new(),
        };
        loop {
            let chunk = Chunk(unsafe { ffi::duckdb_fetch_chunk(result.0) });
            if chunk.0.is_null() {
                return Ok(types.iter().map(Type::class).collect());
            }
            let vectors: Vec<Vector> = (0..columns)
                .map(|column| Vector(unsafe { ffi::duckdb_data_chunk_get_vector(chunk.0, column) }))
                .collect();
            for row in 0..unsafe { ffi::duckdb_data_chunk_get_size(chunk.0) } as usize {
                let mut line = Vec::with_capacity(types.len());
                for (ty, &vector) in types.iter().zip(&vectors) {
                    line.push(match render(ty, vector, row, &mut zone)? {
                        None => "NULL".to_string(),
                        Some(text) if text.is_empty() => "(empty)".to_string(),
                        Some(text) => text,
                    });
                }
                rows.push(line);
            }
        }
    }
}

fn render(ty: &Type, vector: Vector, row: usize, zone: &mut Zone<'_>) -> Result<Option<String>> {
    if !vector.is_valid(row) {
        return Ok(None);
    }
    let text = match ty {
        Type::Bool => if vector.get::<u8>(row) != 0 { "t" } else { "f" }.to_string(),
        Type::Int8 => vector.get::<i8>(row).to_string(),
        Type::Int16 => vector.get::<i16>(row).to_string(),
        Type::Int32 => vector.get::<i32>(row).to_string(),
        Type::Int64 => vector.get::<i64>(row).to_string(),
        Type::UInt8 => vector.get::<u8>(row).to_string(),
        Type::UInt16 => vector.get::<u16>(row).to_string(),
        Type::UInt32 => vector.get::<u32>(row).to_string(),
        Type::UInt64 => vector.get::<u64>(row).to_string(),
        Type::Int128 => int128(vector.get(row)).to_string(),
        Type::UInt128 => uint128(vector.get(row)).to_string(),
        Type::Float => float4out_to_str(vector.get(row)),
        Type::Double => float8out_to_str(vector.get(row)),
        Type::Decimal { width, scale } => decimal_text(
            match *width {
                ffi::DUCKDB_TYPE_DUCKDB_TYPE_SMALLINT => vector.get::<i16>(row).into(),
                ffi::DUCKDB_TYPE_DUCKDB_TYPE_INTEGER => vector.get::<i32>(row).into(),
                ffi::DUCKDB_TYPE_DUCKDB_TYPE_BIGINT => vector.get::<i64>(row).into(),
                _ => int128(vector.get(row)),
            },
            *scale,
        ),
        Type::Text => String::from_utf8(vector.bytes(row).to_vec())
            .map_err(|_| error("DuckDB returns a VARCHAR that is no UTF-8"))?,
        Type::Blob => format!("\\x{}", hex(vector.bytes(row), false)),
        Type::Bit => bit_text(vector.bytes(row)),
        Type::Geometry => hex(vector.bytes(row), true),
        Type::Date => date_text(vector.get(row)),
        Type::Time => format_time(vector.get(row)),
        Type::TimeNs => {
            let nanos: i64 = vector.get(row);
            format_time_fraction(nanos / 1_000_000_000, nanos % 1_000_000_000, 9)
        }
        Type::TimeTz => {
            let value = unsafe { ffi::duckdb_from_time_tz(vector.get(row)) };
            let time = value.time;
            let seconds =
                (i64::from(time.hour) * 60 + i64::from(time.min)) * 60 + i64::from(time.sec);
            format!(
                "{}{}",
                format_time(seconds * MICROS_PER_SECOND + i64::from(time.micros)),
                utc_offset(value.offset.into())
            )
        }
        Type::Timestamp(unit) => timestamp_text(vector.get(row), *unit),
        Type::TimestampTz(unit) => zone.timestamp_text(vector.get(row), *unit)?,
        Type::Interval => interval_text(vector.get(row)),
        Type::Uuid => uuid_text(vector.get(row)),
        Type::Enum { width, labels } => {
            let index = match *width {
                ffi::DUCKDB_TYPE_DUCKDB_TYPE_UTINYINT => usize::from(vector.get::<u8>(row)),
                ffi::DUCKDB_TYPE_DUCKDB_TYPE_USMALLINT => usize::from(vector.get::<u16>(row)),
                _ => vector.get::<u32>(row) as usize,
            };
            labels.get(index).cloned().unwrap_or_default()
        }
        Type::List(child) => {
            let entry: ffi::duckdb_list_entry = vector.get(row);
            elements(
                child,
                vector.list_child(),
                entry.offset as usize,
                entry.length as usize,
                ty.delimiter(),
                zone,
            )?
        }
        Type::Array(child, size) => elements(
            child,
            vector.array_child(),
            row * size,
            *size,
            ty.delimiter(),
            zone,
        )?,
        Type::Struct(fields) => {
            let mut out = String::from('(');
            for (index, field) in fields.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                if let Some(text) = render(field, vector.struct_child(index), row, zone)? {
                    push_record_field(&mut out, &text);
                }
            }
            out.push(')');
            out
        }
        Type::Null => return Ok(None),
        Type::Unsupported(name) => {
            return Err(error(format!(
                "the duckdb engine prints no {name} values: SereneDB sends none it could match"
            )))
        }
    };
    Ok(Some(text))
}

fn elements(
    child: &Type,
    vector: Vector,
    offset: usize,
    length: usize,
    delimiter: char,
    zone: &mut Zone<'_>,
) -> Result<String> {
    let mut out = String::from('{');
    for index in offset..offset + length {
        if index > offset {
            out.push(delimiter);
        }
        match render(child, vector, index, zone)? {
            None => out.push_str("NULL"),
            Some(text) if child.is_dimension() => out.push_str(&text),
            Some(text) => push_array_element(&mut out, &text, delimiter),
        }
    }
    out.push('}');
    Ok(out)
}

pub struct DuckDb {
    connection: Option<Arc<Connection>>,
    _database: Arc<DuckDbDatabase>,
}

impl DuckDb {
    pub fn connect(database: Arc<DuckDbDatabase>) -> Result<Self> {
        Ok(Self {
            connection: Some(Arc::new(Connection::open(&database)?)),
            _database: database,
        })
    }
}

struct InterruptOnDrop(Option<Arc<Connection>>, Arc<AtomicBool>);

impl Drop for InterruptOnDrop {
    fn drop(&mut self) {
        if let Some(connection) = self.0.take() {
            self.1.store(true, Ordering::SeqCst);
            connection.interrupt();
        }
    }
}

#[async_trait]
impl sqllogictest::AsyncDB for DuckDb {
    type Error = DuckDbError;
    type ColumnType = DefaultColumnType;

    async fn run(&mut self, sql: &str) -> Result<DBOutput<Self::ColumnType>> {
        let connection = self
            .connection
            .clone()
            .ok_or_else(|| error("the connection is closed"))?;
        let dropped = Arc::new(AtomicBool::new(false));
        let mut interrupt = InterruptOnDrop(Some(connection.clone()), dropped.clone());
        let sql = sql.to_owned();
        let output =
            tokio::task::spawn_blocking(move || connection.run_unless(&sql, &dropped)).await;
        interrupt.0 = None;
        output.unwrap_or_else(|e| {
            self.connection = None;
            Err(error(format!("the DuckDB call failed: {e}")))
        })
    }

    async fn shutdown(&mut self) {
        if let Some(connection) = self.connection.take() {
            connection.interrupt();
        }
    }

    fn is_closed(&self) -> bool {
        self.connection.is_none()
    }

    fn engine_name(&self) -> &str {
        "duckdb"
    }

    async fn sleep(dur: Duration) {
        tokio::time::sleep(dur).await
    }

    async fn run_command(command: Command) -> std::io::Result<std::process::Output> {
        tokio::process::Command::from(command).output().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqllogictest::AsyncDB;

    fn interval(months: i32, days: i32, micros: i64) -> String {
        interval_text(ffi::duckdb_interval {
            months,
            days,
            micros,
        })
    }

    #[test]
    fn classes() {
        let class = |ty: Type| ty.class();
        assert_eq!(class(Type::Bool), DefaultColumnType::Boolean);
        assert_eq!(class(Type::Int8), DefaultColumnType::Integer);
        assert_eq!(class(Type::UInt128), DefaultColumnType::Integer);
        assert_eq!(class(Type::Float), DefaultColumnType::FloatingPoint);
        assert_eq!(class(Type::Double), DefaultColumnType::FloatingPoint);
        assert_eq!(
            class(Type::Decimal {
                width: ffi::DUCKDB_TYPE_DUCKDB_TYPE_BIGINT,
                scale: 2
            }),
            DefaultColumnType::Decimal
        );
        assert_eq!(class(Type::Text), DefaultColumnType::Text);
        assert_eq!(
            class(Type::List(Box::new(Type::Double))),
            DefaultColumnType::List
        );
        assert_eq!(
            class(Type::Array(Box::new(Type::Int32), 3)),
            DefaultColumnType::List
        );
        assert_eq!(class(Type::Date), DefaultColumnType::Any);
        assert_eq!(class(Type::Null), DefaultColumnType::Any);
    }

    #[test]
    fn decimals() {
        assert_eq!(decimal_text(150, 2), "1.50");
        assert_eq!(decimal_text(-5, 2), "-0.05");
        assert_eq!(decimal_text(0, 3), "0.000");
        assert_eq!(decimal_text(1, 3), "0.001");
        assert_eq!(decimal_text(123, 0), "123");
        assert_eq!(decimal_text(-15, 1), "-1.5");
        assert_eq!(
            decimal_text(i128::MIN + 1, 38),
            "-1.70141183460469231731687303715884105727"
        );
    }

    #[test]
    fn dates_and_timestamps() {
        assert_eq!(date_text(0), "1970-01-01");
        assert_eq!(date_text(19_724), "2024-01-02");
        assert_eq!(date_text(-719_162), "0001-01-01");
        assert_eq!(date_text(-719_163), "0000-12-31");
        assert_eq!(date_text(-719_529), "-0001-12-31");
        assert_eq!(date_text(i32::MAX), "infinity");
        assert_eq!(date_text(-i32::MAX), "-infinity");
        assert_eq!(timestamp_text(0, Unit::Micros), "1970-01-01 00:00:00");
        assert_eq!(
            timestamp_text(-1, Unit::Micros),
            "1969-12-31 23:59:59.999999"
        );
        assert_eq!(timestamp_text(86_400, Unit::Seconds), "1970-01-02 00:00:00");
        assert_eq!(timestamp_text(1_500, Unit::Millis), "1970-01-01 00:00:01.5");
        assert_eq!(
            timestamp_text(-1, Unit::Nanos),
            "1969-12-31 23:59:59.999999999"
        );
        assert_eq!(
            timestamp_text(-719_163 * MICROS_PER_DAY, Unit::Micros),
            "0001-12-31 (BC) 00:00:00"
        );
        assert_eq!(timestamp_text(i64::MAX, Unit::Nanos), "infinity");
        assert_eq!(timestamp_text(-i64::MAX, Unit::Seconds), "-infinity");
    }

    #[test]
    fn intervals() {
        assert_eq!(interval(0, 0, 0), "00:00:00");
        assert_eq!(interval(0, 1, 0), "1 day");
        assert_eq!(interval(14, 3, 4_000_000), "1 year 2 mons 3 days 00:00:04");
        assert_eq!(
            interval(-10, -3, 14_706_789_000),
            "-10 mons -3 days +04:05:06.789"
        );
        assert_eq!(interval(1, -1, 0), "1 mon -1 days");
        assert_eq!(interval(0, -1, -1_000_000), "-1 days -00:00:01");
        assert_eq!(interval(0, 0, 360_000_000_000), "100:00:00");
        assert_eq!(interval(-14, 0, 0), "-1 years -2 mons");
        assert_eq!(interval(0, 0, 1), "00:00:00.000001");
    }

    #[test]
    fn uuids_and_bits() {
        let uuid = |upper, lower| uuid_text(ffi::duckdb_hugeint { lower, upper });
        assert_eq!(uuid(i64::MIN, 0), "00000000-0000-0000-0000-000000000000");
        assert_eq!(
            uuid(i64::MAX, u64::MAX),
            "ffffffff-ffff-ffff-ffff-ffffffffffff"
        );
        assert_eq!(
            uuid(0x6ba7_b810_9dad_11d1 ^ i64::MIN, 0x80b4_00c0_4fd4_30c8),
            "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
        );
        assert_eq!(bit_text(&[5, 0b1111_1101]), "101");
        assert_eq!(bit_text(&[0, 0b1010_1010, 0x0f]), "1010101000001111");
        assert_eq!(bit_text(&[]), "");
    }

    fn rows(connection: &Connection, sql: &str) -> Vec<Vec<String>> {
        match connection.run(sql) {
            Ok(DBOutput::Rows { rows, .. }) => rows,
            Ok(_) => panic!("{sql} gives no rows"),
            Err(e) => panic!("{sql} fails: {e}"),
        }
    }

    fn values(connection: &Connection, sql: &str) -> Vec<String> {
        rows(connection, sql).swap_remove(1)
    }

    #[test]
    fn values_print_as_serenedb_sends_them() {
        let database = DuckDbDatabase::open(None).unwrap();
        let connection = Connection::open(&database).unwrap();
        assert_eq!(
            rows(
                &connection,
                "SELECT 1 AS a, NULL::INT AS b, '' AS c, true AS d"
            ),
            [["a", "b", "c", "d"], ["1", "NULL", "(empty)", "t"]]
        );
        assert_eq!(
            values(
                &connection,
                "SELECT 255::UTINYINT, 340282366920938463463374607431768211455::UHUGEINT, \
                 -170141183460469231731687303715884105727::HUGEINT, 1e15::DOUBLE, \
                 123456789::FLOAT, 'nan'::DOUBLE, -0.05::DECIMAL(4,2), \
                 99999999999999999999999999999999999.999::DECIMAL(38,3)"
            ),
            [
                "255",
                "340282366920938463463374607431768211455",
                "-170141183460469231731687303715884105727",
                "1e+15",
                "1.2345679e+08",
                "NaN",
                "-0.05",
                "99999999999999999999999999999999999.999"
            ]
        );
        assert_eq!(
            values(
                &connection,
                "SELECT 'x\\y', 'abc'::BLOB, '101'::BIT, 'POINT(1 2)'::GEOMETRY, \
                 uuid '6ba7b810-9dad-11d1-80b4-00c04fd430c8', 'b'::ENUM('a', 'b')"
            ),
            [
                "x\\y",
                "\\x616263",
                "101",
                "0101000000000000000000F03F0000000000000040",
                "6ba7b810-9dad-11d1-80b4-00c04fd430c8",
                "b"
            ]
        );
        assert_eq!(
            values(
                &connection,
                "SELECT '0044-03-15 (BC)'::DATE, '24:00:00'::TIME, \
                 '12:34:56.000000001'::TIME_NS, '23:59:59.999999-15:59'::TIMETZ, \
                 '0044-03-15 (BC) 12:00:00'::TIMESTAMP, \
                 '1960-01-02 03:04:05.000000001'::TIMESTAMP_NS, \
                 '2024-01-02 03:04:05.123'::TIMESTAMP_MS, \
                 '2024-01-02 03:04:05.5+02'::TIMESTAMPTZ, \
                 interval '-1 year 2 months -3 days 04:05:06.789'"
            ),
            [
                "-0043-03-15",
                "24:00:00",
                "12:34:56.000000001",
                "23:59:59.999999-15:59",
                "0044-03-15 (BC) 12:00:00",
                "1960-01-02 03:04:05.000000001",
                "2024-01-02 03:04:05.123",
                "2024-01-02 01:04:05.5+00",
                "-10 mons -3 days +04:05:06.789"
            ]
        );
        assert_eq!(
            values(
                &connection,
                "SELECT ['a', '', 'b c', NULL, 'null', 'x\"y'], [[1, 2], [3]], \
                 {'a': 1, 'b': 'x y', 'c': NULL, 'd': ''}, {'a': [1, 2], 'b': {'x': 1}}, \
                 map {'k': [1, 2]}, [NULL, 1]::INT[2], ['POINT(1 2)'::GEOMETRY, NULL], \
                 ['2024-01-01 12:00:00'::TIMESTAMP]"
            ),
            [
                "{a,\"\",\"b c\",NULL,\"null\",\"x\\\"y\"}",
                "{{1,2},{3}}",
                "(1,\"x y\",,\"\")",
                "(\"{1,2}\",\"(1)\")",
                "{\"(k,\\\"{1,2}\\\")\"}",
                "{NULL,1}",
                "{0101000000000000000000F03F0000000000000040:NULL}",
                "{\"2024-01-01 12:00:00\"}"
            ]
        );
    }

    #[test]
    fn timestamptz_follows_the_session_time_zone() {
        let database = DuckDbDatabase::open(None).unwrap();
        let connection = Connection::open(&database).unwrap();
        let other = Connection::open(&database).unwrap();
        let sql = "SELECT '2024-07-01 12:00:00+00'::TIMESTAMPTZ, \
                   '1800-01-01 00:00:00+00'::TIMESTAMPTZ, 'infinity'::TIMESTAMPTZ, \
                   ['2024-01-01 12:00:00.5+00'::TIMESTAMPTZ]";
        connection.run("SET TimeZone = 'America/New_York'").unwrap();
        assert_eq!(
            values(&connection, sql),
            [
                "2024-07-01 08:00:00-04",
                "1799-12-31 19:03:58-04:56:02",
                "infinity",
                "{\"2024-01-01 07:00:00.5-05\"}"
            ]
        );
        assert_eq!(
            values(&other, sql),
            [
                "2024-07-01 12:00:00+00",
                "1800-01-01 00:00:00+00",
                "infinity",
                "{\"2024-01-01 12:00:00.5+00\"}"
            ]
        );
    }

    #[test]
    fn extensions_load_only_from_the_given_directory() {
        let database = DuckDbDatabase::open(Some(Path::new("/no/such/it's"))).unwrap();
        let connection = Connection::open(&database).unwrap();
        assert_eq!(
            values(
                &connection,
                "SELECT current_setting('extension_directories')::VARCHAR, \
                 current_setting('autoinstall_known_extensions'), \
                 current_setting('autoload_known_extensions')"
            ),
            [r"['/no/such/it\'s']", "f", "t"]
        );
        let failure = connection
            .run("CALL dbgen(sf = 0)")
            .err()
            .unwrap()
            .to_string();
        assert!(failure.contains("tpch"), "{failure}");
    }

    #[test]
    fn without_an_extension_directory_nothing_autoloads() {
        let database = DuckDbDatabase::open(None).unwrap();
        let connection = Connection::open(&database).unwrap();
        assert_eq!(
            values(
                &connection,
                "SELECT current_setting('autoload_known_extensions')"
            ),
            ["f"]
        );
    }

    #[tokio::test]
    async fn a_dropped_run_interrupts_its_statement() {
        let mut db = DuckDb::connect(DuckDbDatabase::open(None).unwrap()).unwrap();
        let endless = "SELECT sum(i) FROM range(1000000000000) t(i)";
        assert!(
            tokio::time::timeout(Duration::from_millis(100), db.run(endless))
                .await
                .is_err()
        );
        let connection = db.connection.clone().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        while Arc::strong_count(&connection) > 2 {
            if std::time::Instant::now() > deadline {
                connection.interrupt();
                panic!("the statement still runs");
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(matches!(
            db.run("SELECT 1").await,
            Ok(DBOutput::Rows { .. })
        ));
    }

    #[test]
    fn a_run_dropped_before_its_task_starts_runs_nothing() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            let mut db = DuckDb::connect(DuckDbDatabase::open(None).unwrap()).unwrap();
            let (release, released) = std::sync::mpsc::channel::<()>();
            let blocker = tokio::task::spawn_blocking(move || released.recv());
            let endless = "SELECT sum(i) FROM range(1000000000000) t(i)";
            assert!(
                tokio::time::timeout(Duration::from_millis(100), db.run(endless))
                    .await
                    .is_err()
            );
            release.send(()).unwrap();
            blocker.await.unwrap().unwrap();
            assert!(matches!(
                tokio::time::timeout(Duration::from_secs(10), db.run("SELECT 1")).await,
                Ok(Ok(DBOutput::Rows { .. }))
            ));
        });
    }

    #[test]
    fn statements_run_as_the_simple_protocol_runs_them() {
        let database = DuckDbDatabase::open(None).unwrap();
        let connection = Connection::open(&database).unwrap();
        assert!(matches!(
            connection.run("CREATE TABLE t(i INT)"),
            Ok(DBOutput::StatementComplete(0))
        ));
        assert!(matches!(
            connection.run("INSERT INTO t VALUES (1), (2), (3)"),
            Ok(DBOutput::StatementComplete(3))
        ));
        assert!(matches!(
            connection.run("UPDATE t SET i = i + 1 WHERE i > 1; DELETE FROM t WHERE i = 1"),
            Ok(DBOutput::StatementComplete(1))
        ));
        assert_eq!(
            rows(&connection, "SELECT 1 AS a; SELECT count(*) AS n FROM t"),
            [["a"], ["1"], ["n"], ["2"]]
        );
        assert_eq!(
            rows(
                &connection,
                "INSERT INTO t VALUES (7) RETURNING i * 2 AS twice"
            ),
            [["twice"], ["14"]]
        );
        let missing = connection.run("SELECT * FROM missing").err().unwrap();
        assert!(
            missing
                .to_string()
                .starts_with("Catalog Error: Table with name missing does not exist!"),
            "{missing}"
        );
        let syntax = connection.run("SELEC 1").err().unwrap();
        assert!(
            syntax.to_string().starts_with("Parser Error: syntax error"),
            "{syntax}"
        );
        assert!(matches!(
            connection.run("-- nothing"),
            Ok(DBOutput::StatementComplete(0))
        ));
    }

    #[test]
    fn types_serenedb_cannot_send_fail_unless_null() {
        let database = DuckDbDatabase::open(None).unwrap();
        let connection = Connection::open(&database).unwrap();
        assert_eq!(
            values(&connection, "SELECT NULL::UNION(a INT, b TEXT)"),
            ["NULL"]
        );
        for (sql, name) in [
            ("SELECT union_value(a := 1)", "UNION"),
            ("SELECT 1::VARIANT", "VARIANT"),
            ("SELECT 1::BIGNUM", "BIGNUM"),
        ] {
            let failure = connection.run(sql).err().unwrap().to_string();
            assert!(
                failure.contains(&format!("prints no {name} values")),
                "{failure}"
            );
        }
    }
}
