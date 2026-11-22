use std::fmt::{self, Display, Formatter};
use std::{error, str};

pub enum ValueType {
    SimpleString,
    SimpleError,
    Integer,
    BulkString,
    Array,
    Push,
    Null,
}

impl ValueType {
    pub fn to_byte(&self) -> u8 {
        match self {
            ValueType::SimpleString => b'+',
            ValueType::SimpleError => b'-',
            ValueType::Integer => b':',
            ValueType::BulkString => b'$',
            ValueType::Array => b'*',
            ValueType::Push => b'>',
            ValueType::Null => b'_',
        }
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum ValOrRef<'a> {
    Val(Value),
    Ref(Reference<'a>),
}

impl<'a> ValOrRef<'a> {
    pub fn to_bytes(self) -> Vec<u8> {
        match self {
            ValOrRef::Val(value) => value.to_bytes(),
            ValOrRef::Ref(reference) => reference.to_bytes(),
        }
    }

    pub fn as_ref(&self) -> Reference<'_> {
        match self {
            ValOrRef::Val(value) => value.as_reference(),
            ValOrRef::Ref(reference) => reference.clone(),
        }
    }

    pub fn to_value(self) -> Value {
        match self {
            ValOrRef::Val(value) => value,
            ValOrRef::Ref(reference) => reference.to_value(),
        }
    }
}

impl<'a> Display for ValOrRef<'a> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            ValOrRef::Val(value) => value.fmt(f),
            ValOrRef::Ref(reference) => reference.fmt(f),
        }
    }
}

impl<'a> From<Value> for ValOrRef<'a> {
    fn from(value: Value) -> Self {
        ValOrRef::Val(value)
    }
}

impl<'a> From<Reference<'a>> for ValOrRef<'a> {
    fn from(value: Reference<'a>) -> Self {
        ValOrRef::Ref(value)
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum Value {
    SimpleString(String),
    SimpleError(String),
    Integer(i64),
    BulkString(String),
    Array(Vec<Value>),
    Push(Vec<Value>),
    Null,
}

impl Value {
    pub fn ok() -> Value {
        Value::SimpleString("OK".to_string())
    }

    pub fn bulk_string(value: &str) -> Value {
        Value::BulkString(value.to_string())
    }

    pub fn simple_error(value: &str) -> Value {
        Value::SimpleError(value.to_string())
    }

    pub fn to_bytes(self) -> Vec<u8> {
        let mut bytes = Vec::new();
        const CRLF: &[u8; 2] = b"\r\n";
        match self {
            Value::SimpleString(s) => {
                bytes.push(b'+');
                bytes.extend_from_slice(s.as_bytes());
                bytes.extend_from_slice(CRLF);
            }
            Value::SimpleError(s) => {
                bytes.push(b'-');
                bytes.extend_from_slice(s.as_bytes());
                bytes.extend_from_slice(CRLF);
            }
            Value::Integer(i) => {
                bytes.push(b':');
                bytes.extend_from_slice(i.to_string().as_bytes());
                bytes.extend_from_slice(CRLF);
            }
            Value::BulkString(b) => {
                bytes.push(b'$');
                bytes.extend_from_slice(b.len().to_string().as_bytes());
                bytes.extend_from_slice(CRLF);
                bytes.extend_from_slice(b.as_bytes());
                bytes.extend_from_slice(CRLF);
            }
            Value::Array(resps) => {
                bytes.push(b'*');
                bytes.extend_from_slice(resps.len().to_string().as_bytes());
                bytes.extend_from_slice(CRLF);
                for resp in resps {
                    let serialized = resp.to_bytes();
                    bytes.extend_from_slice(&serialized);
                }
            }
            Value::Push(resps) => {
                bytes.push(b'>');
                bytes.extend_from_slice(resps.len().to_string().as_bytes());
                bytes.extend_from_slice(CRLF);
                for resp in resps {
                    let serialized = resp.to_bytes();
                    bytes.extend_from_slice(&serialized);
                }
            }
            Value::Null => bytes.extend_from_slice(b"*-1\r\n"),
        }
        bytes
    }

    pub fn as_reference(&self) -> Reference<'_> {
        match self {
            Value::SimpleString(value) => Reference::SimpleString(value),
            Value::SimpleError(value) => Reference::SimpleError(value),
            Value::Integer(value) => Reference::Integer(*value),
            Value::BulkString(value) => Reference::BulkString(value),
            Value::Array(value) => {
                Reference::Array(value.iter().map(Value::as_reference).collect())
            }
            Value::Push(value) => Reference::Push(value.iter().map(Value::as_reference).collect()),
            Value::Null => Reference::Null,
        }
    }
}

impl Display for Value {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Value::SimpleString(value) => write!(f, "+{}\\r\\n", value),
            Value::SimpleError(value) => write!(f, "-{}\\r\\n", value),
            Value::Integer(value) => write!(f, ":{}\\r\\n", value),
            Value::BulkString(value) => {
                if value.len() < 32 {
                    write!(f, "${}\\r\\n{}\\r\\n", value.len(), value)
                } else {
                    write!(
                        f,
                        "${}\\r\\n{}...(shortened)\\r\\n",
                        value.len(),
                        &value[..32]
                    )
                }
            }
            Value::Array(values) => {
                write!(f, "*{}\\r\\n", values.len())?;
                for value in values {
                    write!(f, "{}", value)?;
                }
                write!(f, "\\r\\n",)
            }
            Value::Push(values) => {
                write!(f, ">{}\\r\\n", values.len())?;
                for value in values {
                    write!(f, "{}", value)?;
                }
                write!(f, "\\r\\n",)
            }
            Value::Null => write!(f, "_\\r\\n"),
        }
    }
}

impl<T> From<T> for Value
where
    T: error::Error,
{
    fn from(value: T) -> Self {
        Value::SimpleError(value.to_string())
    }
}

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum Reference<'a> {
    SimpleString(&'a str),
    SimpleError(&'a str),
    Integer(i64),
    BulkString(&'a str),
    Array(Vec<Reference<'a>>),
    Push(Vec<Reference<'a>>),
    Null,
}

impl<'a> Reference<'a> {
    pub fn ok() -> Reference<'a> {
        Reference::SimpleString("OK")
    }

    pub fn to_bytes(self) -> Vec<u8> {
        let mut bytes = Vec::new();
        const CRLF: &[u8; 2] = b"\r\n";
        match self {
            Reference::SimpleString(s) => {
                bytes.push(b'+');
                bytes.extend_from_slice(s.as_bytes());
                bytes.extend_from_slice(CRLF);
            }
            Reference::SimpleError(s) => {
                bytes.push(b'-');
                bytes.extend_from_slice(s.as_bytes());
                bytes.extend_from_slice(CRLF);
            }
            Reference::Integer(i) => {
                bytes.push(b':');
                bytes.extend_from_slice(i.to_string().as_bytes());
                bytes.extend_from_slice(CRLF);
            }
            Reference::BulkString(b) => {
                bytes.push(b'$');
                bytes.extend_from_slice(b.len().to_string().as_bytes());
                bytes.extend_from_slice(CRLF);
                bytes.extend_from_slice(b.as_bytes());
                bytes.extend_from_slice(CRLF);
            }
            Reference::Array(resps) => {
                bytes.push(b'*');
                bytes.extend_from_slice(resps.len().to_string().as_bytes());
                bytes.extend_from_slice(CRLF);
                for resp in resps {
                    let serialized = resp.to_bytes();
                    bytes.extend_from_slice(&serialized);
                }
            }
            Reference::Push(resps) => {
                bytes.push(b'>');
                bytes.extend_from_slice(resps.len().to_string().as_bytes());
                bytes.extend_from_slice(CRLF);
                for resp in resps {
                    let serialized = resp.to_bytes();
                    bytes.extend_from_slice(&serialized);
                }
            }
            Reference::Null => bytes.extend_from_slice(b"*-1\r\n"),
        }
        bytes
    }

    pub fn to_value(self) -> Value {
        match self {
            Reference::SimpleString(value) => Value::SimpleString(value.to_owned()),
            Reference::SimpleError(value) => Value::SimpleError(value.to_owned()),
            Reference::Integer(value) => Value::Integer(value),
            Reference::BulkString(value) => Value::BulkString(value.to_owned()),
            Reference::Array(values) => {
                let values = values.into_iter().map(|value| value.to_value()).collect();
                Value::Array(values)
            }
            Reference::Push(values) => {
                let values = values.into_iter().map(|value| value.to_value()).collect();
                Value::Push(values)
            }
            Reference::Null => Value::Null,
        }
    }
}
impl<'a> Display for Reference<'a> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Reference::SimpleString(value) => write!(f, "+{}\\r\\n", value),
            Reference::SimpleError(value) => write!(f, "-{}\\r\\n", value),
            Reference::Integer(value) => write!(f, ":{}\\r\\n", value),
            Reference::BulkString(value) => {
                if value.len() < 32 {
                    write!(f, "${}\\r\\n{}\\r\\n", value.len(), value)
                } else {
                    write!(
                        f,
                        "${}\\r\\n{}...(shortened)\\r\\n",
                        value.len(),
                        &value[..32]
                    )
                }
            }
            Reference::Array(values) => {
                write!(f, "*{}\\r\\n", values.len())?;
                for value in values {
                    write!(f, "{}", value)?;
                }
                write!(f, "\\r\\n",)
            }
            Reference::Push(values) => {
                write!(f, ">{}\\r\\n", values.len())?;
                for value in values {
                    write!(f, "{}", value)?;
                }
                write!(f, "\\r\\n",)
            }
            Reference::Null => write!(f, "_\\r\\n"),
        }
    }
}

pub enum ParsedValue<'a, C, I> {
    Complete(C, &'a [u8]),
    Incomplete(I),
}
