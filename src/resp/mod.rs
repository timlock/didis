use std::fmt::{Display, Formatter};
use std::num::ParseIntError;
use std::str::Utf8Error;
use std::string::FromUtf8Error;
use std::{fmt, io};

mod parser;
mod value;
mod serializer;
mod streaming_parser;

pub use streaming_parser::*;
pub use parser::*;
pub use value::*;
pub use serializer::*;

#[derive(Debug)]
pub enum Error {
    FromUtf8(FromUtf8Error),
    Utf8(Utf8Error),
    ParseInt(ParseIntError),
    LengthMismatch,
    Io(io::Error),
    UnknownResp(u8),
    InvalidToken(u8),
    Truncated,
}

impl std::error::Error for Error {}

impl Display for Error {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Error::FromUtf8(e) => e.fmt(f),
            Error::Utf8(e) => e.fmt(f),
            Error::ParseInt(e) => e.fmt(f),
            Error::LengthMismatch => write!(f, "Length does not match"),
            Error::Io(error) => write!(f, "IO error: {error}"),
            Error::UnknownResp(byte) => write!(f, "Unknown resp type: {}", byte),
            Error::InvalidToken(token) => write!(f, "Invalid token: {}", token),
            Error::Truncated => {write!(f, "Truncated")}
        }
    }
}

impl From<io::Error> for Error {
    fn from(value: io::Error) -> Self {
        Error::Io(value)
    }
}

impl From<Utf8Error> for Error {
    fn from(value: Utf8Error) -> Self {
        Error::Utf8(value)
    }
}
impl From<FromUtf8Error> for Error {
    fn from(value: FromUtf8Error) -> Self {
        Error::FromUtf8(value)
    }
}

impl From<ParseIntError> for Error {
    fn from(value: ParseIntError) -> Self {
        Error::ParseInt(value)
    }
}
