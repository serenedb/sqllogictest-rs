use std::fmt::Debug;

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum ValueClass {
    Integer,
    Decimal,
    Float,
    Boolean,
    List,
    Other,
}

/// This trait represents an Sqllogictest column type.
/// An Sqllogictest column is represented with a single character.
/// The type has to be serializable to a character.
pub trait ColumnType: Debug + PartialEq + Eq + Clone + Send + Sync {
    fn from_char(value: char) -> Option<Self>;
    fn to_char(&self) -> char;
    fn value_class(&self) -> ValueClass {
        ValueClass::Other
    }
}

/// The default Sqllogictest type.
/// The valid types are:
/// - 'T' - text, varchar results
/// - 'I' - integers
/// - 'R' - floating point numbers
/// - 'D' - exact decimal numbers
/// - 'B' - booleans
/// - 'L' - lists
///
/// Any other types are represented with `?`([`DefaultColumnType::Any`]).
#[derive(Debug, PartialEq, Eq, Clone)]
pub enum DefaultColumnType {
    Text,
    Integer,
    FloatingPoint,
    Decimal,
    Boolean,
    List,
    Any,
}

impl ColumnType for DefaultColumnType {
    fn from_char(value: char) -> Option<Self> {
        match value {
            'T' => Some(Self::Text),
            'I' => Some(Self::Integer),
            'R' => Some(Self::FloatingPoint),
            'D' => Some(Self::Decimal),
            'B' => Some(Self::Boolean),
            'L' => Some(Self::List),
            _ => Some(Self::Any),
        }
    }

    fn to_char(&self) -> char {
        match self {
            Self::Text => 'T',
            Self::Integer => 'I',
            Self::FloatingPoint => 'R',
            Self::Decimal => 'D',
            Self::Boolean => 'B',
            Self::List => 'L',
            Self::Any => '?',
        }
    }

    fn value_class(&self) -> ValueClass {
        match self {
            Self::Integer => ValueClass::Integer,
            Self::FloatingPoint => ValueClass::Float,
            Self::Decimal => ValueClass::Decimal,
            Self::Boolean => ValueClass::Boolean,
            Self::List => ValueClass::List,
            Self::Text | Self::Any => ValueClass::Other,
        }
    }
}
