use crate::dictionary::Timestamp;
use crate::resp;
use crate::resp::{ArrayParser, Linter, Reference, ValOrRef, Value, ValueType};
use std::fmt::{self, Debug, Display, Formatter};
use std::num::ParseIntError;
use std::str::Utf8Error;
use std::string::FromUtf8Error;
use std::time::{Duration, SystemTime};
use std::{error, io};

#[derive(Debug)]
pub enum Error {
    UnknownCommand(String),
    UnknownArguments(Vec<Value>),
    Resp(resp::Error),
    Io(io::Error),
    ExpectedArray(Value),
    UnexpectedEnd,
    UnexpectedResp(Value),
    ParseInt(ParseIntError),
    FromUtf8(FromUtf8Error),
    Utf8Error(Utf8Error),
}

impl error::Error for Error {}
impl Display for Error {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Error::UnknownCommand(name) => write!(f, "Command {name} is unknown"),
            Error::Resp(err) => write!(f, "{}", err),
            Error::Io(err) => write!(f, "{}", err),
            Error::FromUtf8(err) => write!(f, "{}", err),
            Error::Utf8Error(err) => write!(f, "{}", err),
            Error::UnknownArguments(arguments) => {
                write!(f, "Command contains unknown arguments {:?}", arguments)
            }
            Error::ExpectedArray(other) => {
                write!(
                    f,
                    "Command should be of the RESP type array but is {}",
                    other
                )
            }
            Error::UnexpectedEnd => {
                write!(f, "Command ended abruptly")
            }
            Error::UnexpectedResp(other) => {
                write!(f, "Command contains unexpected RESP value {}", other)
            }
            Error::ParseInt(err) => write!(f, "{}", err),
        }
    }
}
impl From<resp::Error> for Error {
    fn from(value: resp::Error) -> Self {
        match value {
            resp::Error::Io(err) => Error::Io(err),
            _ => Error::Resp(value),
        }
    }
}

impl From<ParseIntError> for Error {
    fn from(value: ParseIntError) -> Self {
        Error::ParseInt(value)
    }
}
impl From<FromUtf8Error> for Error {
    fn from(value: FromUtf8Error) -> Self {
        Error::FromUtf8(value)
    }
}
impl From<Utf8Error> for Error {
    fn from(value: Utf8Error) -> Self {
        Error::Utf8Error(value)
    }
}

#[derive(Debug, PartialEq, PartialOrd)]
pub enum Command<'a> {
    Ping(Option<&'a str>),
    Echo(&'a str),
    Get(&'a str),
    Set {
        key: &'a str,
        value: &'a str,
        overwrite_rule: Option<OverwriteRule>,
        get: bool,
        expire_rule: Option<SetValueExpireRule>,
    },
    ConfigGet(Vec<&'a str>),
    Client,
    Exists(Vec<&'a str>),
    Delete(Vec<&'a str>),
    Increment(&'a str),
    IncrementBy(&'a str, i64),
    Decrement(&'a str),
    DecrementBy(&'a str, i64),
    LeftPush(&'a str, Vec<&'a str>),
    RightPush(&'a str, Vec<&'a str>),
    ListRange(&'a str, i64, i64),
    Subscribe(Vec<&'a str>),
    Unsubscribe(Vec<&'a str>),
    Publish {
        channel: &'a str,
        message: &'a str,
    },
    Save,
    BackgroundSave(bool),
    LastSave,
    Expire {
        key: &'a str,
        seconds: u64,
        expire_rule: Option<ExpireRule>,
    },
}

impl<'a> Command<'a> {
    pub fn to_resp(self) -> Value {
        match self {
            Command::Ping(message) => {
                let mut command_parts = vec![Value::bulk_string("PING")];
                if let Some(message) = message {
                    command_parts.push(Value::BulkString(message.to_owned()));
                }
                Value::Array(command_parts)
            }
            Command::Echo(message) => Value::Array(vec![
                Value::bulk_string("ECHO"),
                Value::BulkString(message.to_owned()),
            ]),
            Command::Get(key) => Value::Array(vec![
                Value::bulk_string("GET"),
                Value::BulkString(key.to_owned()),
            ]),
            Command::Set {
                key,
                value,
                overwrite_rule,
                get,
                expire_rule,
            } => {
                let mut command_parts = vec![
                    Value::bulk_string("SET"),
                    Value::BulkString(key.to_owned()),
                    Value::BulkString(value.to_owned()),
                ];
                if let Some(overwrite_rule) = overwrite_rule {
                    command_parts.push(Value::from(overwrite_rule));
                }
                if get {
                    command_parts.push(Value::bulk_string("GET"))
                }
                if let Some(expire_rule) = expire_rule {
                    command_parts.push(Value::from(expire_rule));
                }

                Value::Array(command_parts)
            }
            Command::ConfigGet(config_params) => {
                let mut command_parts =
                    vec![Value::bulk_string("CONFIG"), Value::bulk_string("GET")];
                for config_param in config_params {
                    command_parts.push(Value::BulkString(config_param.to_owned()));
                }
                Value::Array(command_parts)
            }
            Command::Client => Value::Array(vec![Value::bulk_string("CLIENT")]),
            Command::Exists(keys) => {
                let mut command_parts = vec![Value::bulk_string("EXISTS")];
                for key in keys {
                    command_parts.push(Value::BulkString(key.to_owned()));
                }

                Value::Array(command_parts)
            }
            Command::Delete(keys) => {
                let mut command_parts = vec![Value::bulk_string("DELETE")];
                for key in keys {
                    command_parts.push(Value::BulkString(key.to_owned()));
                }

                Value::Array(command_parts)
            }
            Command::Increment(key) => Value::Array(vec![
                Value::bulk_string("INCR"),
                Value::BulkString(key.to_owned()),
            ]),
            Command::IncrementBy(key, by) => Value::Array(vec![
                Value::bulk_string("INCRBY"),
                Value::BulkString(key.to_owned()),
                Value::BulkString(by.to_string()),
            ]),
            Command::Decrement(key) => Value::Array(vec![
                Value::bulk_string("DECR"),
                Value::BulkString(key.to_owned()),
            ]),
            Command::DecrementBy(key, by) => Value::Array(vec![
                Value::bulk_string("DECRBY"),
                Value::BulkString(key.to_owned()),
                Value::BulkString(by.to_string()),
            ]),
            Command::ListRange(key, start, end) => Value::Array(vec![
                Value::bulk_string("LRANGE"),
                Value::BulkString(key.to_owned()),
                Value::BulkString(start.to_string()),
                Value::BulkString(end.to_string()),
            ]),
            Command::LeftPush(key, items) => {
                let mut command_parts = vec![
                    Value::bulk_string("LPUSH"),
                    Value::BulkString(key.to_owned()),
                ];
                for item in items {
                    command_parts.push(Value::BulkString(item.to_owned()));
                }

                Value::Array(command_parts)
            }
            Command::RightPush(key, items) => {
                let mut command_parts = vec![
                    Value::bulk_string("RPUSH"),
                    Value::BulkString(key.to_owned()),
                ];
                for item in items {
                    command_parts.push(Value::BulkString(item.to_owned()));
                }

                Value::Array(command_parts)
            }
            Command::Subscribe(channels) => {
                let mut command_parts = vec![Value::bulk_string("SUBSCRIBE")];
                for channel in channels {
                    command_parts.push(Value::BulkString(channel.to_owned()));
                }

                Value::Array(command_parts)
            }
            Command::Unsubscribe(channels) => {
                let mut command_parts = vec![Value::bulk_string("UNSUBSCRIBE")];
                for channel in channels {
                    command_parts.push(Value::BulkString(channel.to_owned()));
                }

                Value::Array(command_parts)
            }
            Command::Publish { channel, message } => Value::Array(vec![
                Value::bulk_string("PUBLISH"),
                Value::BulkString(channel.to_owned()),
                Value::BulkString(message.to_owned()),
            ]),
            Command::Save => Value::Array(vec![Value::bulk_string("SAVE")]),
            Command::BackgroundSave(scheduled) => {
                let mut command_parts = vec![Value::bulk_string("SAVE")];
                if scheduled {
                    command_parts.push(Value::bulk_string("SCHEDULED"))
                }
                Value::Array(command_parts)
            }
            Command::LastSave => Value::Array(vec![Value::bulk_string("LASTSAVE")]),
            Command::Expire {
                key,
                seconds,
                expire_rule,
            } => {
                let mut command_parts = vec![
                    Value::bulk_string("EXPIRE"),
                    Value::BulkString(key.to_owned()),
                    Value::BulkString(seconds.to_string()),
                ];

                if let Some(expire_rule) = expire_rule {
                    command_parts.push(Value::BulkString(expire_rule.to_string()));
                }

                Value::Array(command_parts)
            }
        }
    }
    pub fn to_bytes(self) -> Vec<u8> {
        self.to_resp().to_bytes()
    }
}

impl<'a> Display for Command<'a> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Command::Ping(value) => match value {
                None => write!(f, "PING"),
                Some(value) => write!(f, "PING {}", value),
            },
            Command::Echo(value) => write!(f, "ECHO {}", value),
            Command::Get(key) => write!(f, "GET {}", key),
            Command::Set {
                key,
                value,
                overwrite_rule,
                get,
                expire_rule,
            } => {
                write!(f, "SET {}", key)?;
                if let Some(overwrite_rule) = overwrite_rule {
                    write!(f, " {:?}", overwrite_rule)?;
                }
                if value.len() < 32 {
                    write!(f, "{}", value)?;
                } else {
                    write!(f, "{}...(shortened)", &value[..32])?;
                }
                if *get {
                    write!(f, " GET")?;
                }
                if let Some(expire_rule) = expire_rule {
                    write!(f, " {:?}", expire_rule)?;
                }
                Ok(())
            }

            Command::ConfigGet(values) => {
                write!(f, "CONFIG GET {:?}", values)
            }
            Command::Client => {
                write!(f, "CLIENT")
            }
            Command::Exists(keys) => {
                write!(f, "EXISTS {:?}", keys)
            }
            Command::Delete(keys) => {
                write!(f, "DELETE {:?}", keys)
            }
            Command::Increment(key) => {
                write!(f, "INCR {:?}", key)
            }
            Command::IncrementBy(key, by) => {
                write!(f, "INCRBY {:?} {}", key, *by)
            }
            Command::Decrement(key) => {
                write!(f, "DECR {:?}", key)
            }
            Command::DecrementBy(key, by) => {
                write!(f, "DECRBY {:?} {}", key, *by)
            }
            Command::ListRange(key, start, end) => {
                write!(f, "LRANGE {:?} {:?} {:?}", key, *start, *end)
            }
            Command::LeftPush(key, items) => {
                write!(f, "LPUSH {:?} {:?}", key, items)
            }
            Command::RightPush(key, items) => {
                write!(f, "RPUSH {:?} {:?}", key, items)
            }
            Command::Subscribe(channels) => {
                write!(f, "SUBSCRIBE {:?}", channels)
            }
            Command::Unsubscribe(channels) => {
                write!(f, "UNSUBSCRIBE {:?}", channels)
            }
            Command::Publish { channel, message } => {
                write!(f, "PUBLISH {} {}", channel, message)
            }
            Command::Save => write!(f, "SAVE"),
            Command::BackgroundSave(scheduled) => {
                write!(f, "BGSAVE")?;
                if *scheduled {
                    write!(f, "SCHEDULED")?;
                }

                Ok(())
            }
            Command::LastSave => write!(f, "LASTSAVE"),
            Command::Expire {
                key,
                seconds,
                expire_rule,
            } => {
                write!(f, "EXPIRE {} {}", key, seconds)?;
                if let Some(expire_rule) = expire_rule {
                    write!(f, "{}", expire_rule)?;
                }
                Ok(())
            }
        }
    }
}

impl<'a> From<Command<'a>> for Value {
    fn from(value: Command) -> Self {
        value.to_resp()
    }
}

impl<'a> From<Command<'a>> for Vec<u8> {
    fn from(value: Command) -> Self {
        value.to_bytes()
    }
}

#[derive(Debug, PartialEq, PartialOrd)]
pub enum ExpireRule {
    NoExpiry,
    HasExpiry,
    GreaterThan,
    LessThan,
}
impl TryFrom<&str> for ExpireRule {
    type Error = Error;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        ExpireRule::try_from(value.as_bytes())
    }
}
impl TryFrom<&[u8]> for ExpireRule {
    type Error = Error;

    fn try_from(value: &[u8]) -> Result<Self, Self::Error> {
        match value {
            b"NX" => Ok(ExpireRule::NoExpiry),
            b"XX" => Ok(ExpireRule::HasExpiry),
            b"GT" => Ok(ExpireRule::GreaterThan),
            b"LT" => Ok(ExpireRule::LessThan),
            _ => Err(Error::UnknownArguments(vec![Value::BulkString(
                String::from_utf8_lossy(value).into_owned(),
            )])),
        }
    }
}

impl Display for ExpireRule {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            ExpireRule::NoExpiry => write!(f, "NX"),
            ExpireRule::HasExpiry => {
                write!(f, "XX")
            }
            ExpireRule::GreaterThan => {
                write!(f, "GT")
            }
            ExpireRule::LessThan => {
                write!(f, "LT")
            }
        }
    }
}

#[derive(Debug, PartialEq, PartialOrd)]
pub enum SetValueExpireRule {
    ExpiresInSecs(u64),
    ExpiresInMillis(u64),
    ExpiresAtSecs(u64),
    ExpiresAtMillis(u64),
    KeepTTL,
}
impl SetValueExpireRule {
    pub fn calculate_expire_time(&self, old_expires_at: Option<Timestamp>) -> Option<Timestamp> {
        match self {
            SetValueExpireRule::ExpiresInSecs(s) => {
                let expires_at = SystemTime::now() + Duration::from_secs(*s);
                let expires_at_secs = expires_at
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .unwrap()
                    .as_secs();
                Some(Timestamp::Seconds(expires_at_secs as u32))
            }
            SetValueExpireRule::ExpiresInMillis(ms) => {
                let expires_at = SystemTime::now() + Duration::from_secs(*ms);
                let expires_at_in_millis = expires_at
                    .duration_since(SystemTime::UNIX_EPOCH)
                    .unwrap()
                    .as_millis();
                Some(Timestamp::Milliseconds(expires_at_in_millis as u64))
            }
            SetValueExpireRule::ExpiresAtSecs(s) => Some(Timestamp::Seconds(*s as u32)),
            SetValueExpireRule::ExpiresAtMillis(ms) => Some(Timestamp::Milliseconds(*ms)),
            SetValueExpireRule::KeepTTL => old_expires_at,
        }
    }
}

impl From<Timestamp> for SetValueExpireRule {
    fn from(value: Timestamp) -> Self {
        match value {
            Timestamp::Seconds(s) => SetValueExpireRule::ExpiresAtSecs(s as u64),
            Timestamp::Milliseconds(ms) => SetValueExpireRule::ExpiresAtMillis(ms),
        }
    }
}

impl TryFrom<&[u8]> for SetValueExpireRule {
    type Error = Error;
    fn try_from(value: &[u8]) -> Result<Self, Self::Error> {
        if start_with_ignore_ascii_case(value, b"EX") {
            let trimmed = &value[2..].trim_ascii_start();
            let ascii_number = std::str::from_utf8(trimmed)?;
            let secs = ascii_number.parse()?;
            return Ok(SetValueExpireRule::ExpiresInSecs(secs));
        }
        if start_with_ignore_ascii_case(value, b"PX") {
            let trimmed = &value[2..].trim_ascii_start();
            let ascii_number = std::str::from_utf8(trimmed)?;
            let millis = ascii_number.parse()?;
            return Ok(SetValueExpireRule::ExpiresInMillis(millis));
        }
        if start_with_ignore_ascii_case(value, b"EXAT") {
            let trimmed = &value[4..].trim_ascii_start();
            let ascii_number = std::str::from_utf8(trimmed)?;
            let secs = ascii_number.parse()?;
            return Ok(SetValueExpireRule::ExpiresAtSecs(secs));
        }
        if start_with_ignore_ascii_case(value, b"PXAT") {
            let trimmed = &value[4..].trim_ascii_start();
            let ascii_number = std::str::from_utf8(trimmed)?;
            let millis = ascii_number.parse()?;
            return Ok(SetValueExpireRule::ExpiresAtMillis(millis));
        }
        if value.eq_ignore_ascii_case(b"KEEPTTL") {
            return Ok(SetValueExpireRule::KeepTTL);
        }

        Err(Error::UnknownArguments(vec![Value::BulkString(
            String::from_utf8_lossy(value).into_owned(),
        )]))
    }
}

fn start_with_ignore_ascii_case(value: &[u8], needle: &[u8]) -> bool {
    if value.len() < needle.len() {
        return false;
    }

    value[..needle.len()].eq_ignore_ascii_case(needle)
}

impl TryFrom<&str> for SetValueExpireRule {
    type Error = Error;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        SetValueExpireRule::try_from(value.as_bytes())
    }
}

impl From<SetValueExpireRule> for Value {
    fn from(value: SetValueExpireRule) -> Self {
        match value {
            SetValueExpireRule::ExpiresInSecs(duration) => {
                Value::BulkString(format!("EX {}", duration))
            }
            SetValueExpireRule::ExpiresInMillis(duration) => {
                Value::BulkString(format!("PX {}", duration))
            }
            SetValueExpireRule::ExpiresAtSecs(duration) => {
                Value::BulkString(format!("EXAT {}", duration))
            }
            SetValueExpireRule::ExpiresAtMillis(duration) => {
                Value::BulkString(format!("PXAT {}", duration))
            }
            SetValueExpireRule::KeepTTL => Value::bulk_string("KEEPTTL"),
        }
    }
}

#[derive(Debug, PartialEq, PartialOrd)]
pub enum OverwriteRule {
    NotExists,
    Exists,
}

impl TryFrom<&str> for OverwriteRule {
    type Error = Error;

    fn try_from(value: &str) -> Result<Self, Self::Error> {
        match value {
            "NX" => Ok(OverwriteRule::NotExists),
            "XX" => Ok(OverwriteRule::Exists),
            other => Err(Error::UnknownArguments(vec![Value::BulkString(
                other.to_owned(),
            )])),
        }
    }
}

impl From<OverwriteRule> for Value {
    fn from(value: OverwriteRule) -> Self {
        match value {
            OverwriteRule::NotExists => Value::bulk_string("NX"),
            OverwriteRule::Exists => Value::bulk_string("XX"),
        }
    }
}

pub fn parse_command(buf: &[u8]) -> (Result<Command<'_>, Error>, usize) {
    let mut linter = Linter::new(buf);
    let remaining = match parse_array_header(&mut linter) {
        Ok(remaining) => remaining,
        Err(err) => return (Err(err), linter.position()),
    };

    let mut parser = ArrayParser::new(linter, remaining);
    match parse_command_inner(&mut parser) {
        Ok(command) => (Ok(command), parser.position()),
        Err(Error::Resp(resp::Error::Truncated)) => (Err(Error::Resp(resp::Error::Truncated)), parser.position()),
        Err(err) => {
            match parser.discard() {
                Ok(()) => {}
                Err(err) => return (Err(err.into()), parser.position()),
            };
            (Err(err), parser.position())
        }
    }
}

fn parse_array_header(linter: &mut Linter) -> Result<usize, Error> {
    linter.read_byte(ValueType::Array.to_byte())?;
    let remaining = linter.read_length()?;
    linter.read_delimiter()?;
    Ok(remaining)
}

fn parse_command_inner<'a>(parser: &mut ArrayParser<'a>) -> Result<Command<'a>, Error> {
    let name = parser.read_bulk_string()?;

    let command = match name {
        name if name.eq_ignore_ascii_case("PING") => Command::Ping(parser.try_bulk_string()?),
        name if name.eq_ignore_ascii_case("ECHO") => Command::Echo(parser.read_bulk_string()?),
        name if name.eq_ignore_ascii_case("GET") => Command::Get(parser.read_bulk_string()?),
        name if name.eq_ignore_ascii_case("SET") => {
            let key = parser.read_bulk_string()?;
            let value = parser.read_bulk_string()?;

            let mut overwrite_rule = None;
            let mut get = false;
            let mut expire_rule = None;

            while let Some(next) = parser.try_bulk_string()? {
                if let Ok(r) = OverwriteRule::try_from(next) {
                    overwrite_rule = Some(r);
                } else if next.eq_ignore_ascii_case("GET") {
                    get = true;
                } else if let Ok(p) = SetValueExpireRule::try_from(next) {
                    expire_rule = Some(p);
                } else {
                    return Err(Error::UnknownArguments(vec![Value::BulkString(
                        next.to_owned(),
                    )]));
                }
            }

            Command::Set {
                key,
                value,
                overwrite_rule,
                get,
                expire_rule,
            }
        }
        name if name.eq_ignore_ascii_case("EXPIRE") => {
            let key = parser.read_bulk_string()?;
            let seconds = parser.read_bulk_string()?.parse()?;

            let mut expire_rule = match parser.try_bulk_string()? {
                Some(expire_rule) => Some(ExpireRule::try_from(expire_rule)?),
                None => None,
            };

            Command::Expire {
                key,
                seconds,
                expire_rule,
            }
        }
        name if name.eq_ignore_ascii_case("CONFIG") => {
            let mut params = Vec::with_capacity(parser.remaining());

            params.push(parser.read_bulk_string()?);

            while let Some(next) = parser.try_bulk_string()? {
                params.push(next);
            }

            Command::ConfigGet(params)
        }
        name if name.eq_ignore_ascii_case("CLIENT") => Command::Client,
        name if name.eq_ignore_ascii_case("EXISTS") => {
            let mut keys = Vec::with_capacity(parser.remaining());

            keys.push(parser.read_bulk_string()?);

            while let Some(next) = parser.try_bulk_string()? {
                keys.push(next);
            }

            Command::Exists(keys)
        }
        name if name.eq_ignore_ascii_case("DELETE") => {
            let mut keys = Vec::with_capacity(parser.remaining());

            keys.push(parser.read_bulk_string()?);

            while let Some(next) = parser.try_bulk_string()? {
                keys.push(next);
            }

            Command::Delete(keys)
        }
        name if name.eq_ignore_ascii_case("INCR") => Command::Increment(parser.read_bulk_string()?),
        name if name.eq_ignore_ascii_case("INCRBY") => {
            let key = parser.read_bulk_string()?;
            let by = parser.read_bulk_string()?.parse()?;
            Command::IncrementBy(key, by)
        }
        name if name.eq_ignore_ascii_case("DECR") => Command::Decrement(parser.read_bulk_string()?),
        name if name.eq_ignore_ascii_case("DECRBY") => {
            let key = parser.read_bulk_string()?;
            let by = parser.read_bulk_string()?.parse()?;
            Command::DecrementBy(key, by)
        }
        name if name.eq_ignore_ascii_case("LRANGE") => {
            let key = parser.read_bulk_string()?;
            let start = parser.read_bulk_string()?.parse()?;
            let end = parser.read_bulk_string()?.parse()?;
            Command::ListRange(key, start, end)
        }
        name if name.eq_ignore_ascii_case("LPUSH") => {
            let key = parser.read_bulk_string()?;
            let mut values = Vec::with_capacity(parser.remaining());

            values.push(parser.read_bulk_string()?);

            while let Some(next) = parser.try_bulk_string()? {
                values.push(next);
            }
            Command::LeftPush(key, values)
        }
        name if name.eq_ignore_ascii_case("RPUSH") => {
            let key = parser.read_bulk_string()?;
            let mut values = Vec::with_capacity(parser.remaining());

            values.push(parser.read_bulk_string()?);

            while let Some(next) = parser.try_bulk_string()? {
                values.push(next);
            }
            Command::RightPush(key, values)
        }
        name if name.eq_ignore_ascii_case("SUBSCRIBE") => {
            let mut values = Vec::with_capacity(parser.remaining());

            values.push(parser.read_bulk_string()?);

            while let Some(next) = parser.try_bulk_string()? {
                values.push(next);
            }
            Command::Subscribe(values)
        }
        name if name.eq_ignore_ascii_case("UNSUBSCRIBE") => {
            let mut values = Vec::with_capacity(parser.remaining());

            values.push(parser.read_bulk_string()?);

            while let Some(next) = parser.try_bulk_string()? {
                values.push(next);
            }
            Command::Subscribe(values)
        }
        name if name.eq_ignore_ascii_case("PUBLISH") => {
            let channel = parser.read_bulk_string()?;
            let message = parser.read_bulk_string()?;
            Command::Publish { channel, message }
        }
        name if name.eq_ignore_ascii_case("SAVE") => Command::Save,
        name if name.eq_ignore_ascii_case("BGSAVE") => {
            let is_scheduled = match parser.try_bulk_string()? {
                Some("SCHEDULE") => true,
                Some(other) => {
                    return Err(Error::UnknownArguments(vec![Value::BulkString(
                        other.to_owned(),
                    )]));
                }
                None => false,
            };

            Command::BackgroundSave(is_scheduled)
        }
        name if name.eq_ignore_ascii_case("LASTSAVE") => Command::LastSave,
        _ => return Err(Error::UnknownCommand(name.to_owned())),
    };

    if parser.remaining() > 0 {
        return Err(Error::UnexpectedEnd);
    }

    Ok(command)
}

mod tests {
    use super::*;

    #[test]
    fn parse_ping() -> Result<(), Box<dyn error::Error>> {
        let name = "PING".to_owned();
        let resp = ValOrRef::Val(Value::Array(vec![Value::BulkString(name)])).to_bytes();
        let command = parse_command(&resp).0?;
        assert_eq!(Command::Ping(None), command);
        Ok(())
    }

    #[test]
    fn parse_echo() -> Result<(), Box<dyn error::Error>> {
        let name = "ECHO".to_owned();
        let arg = "test".to_owned();
        let resp = Value::Array(vec![
            Value::BulkString(name),
            Value::BulkString(arg.clone()),
        ])
        .to_bytes();
        let command = parse_command(&resp).0?;
        assert_eq!(Command::Echo(&arg), command);
        Ok(())
    }

    #[test]
    fn parse_set() -> Result<(), Box<dyn error::Error>> {
        let resp = Value::Array(vec![
            Value::BulkString("SET".to_owned()),
            Value::BulkString("key".to_owned()),
            Value::BulkString("value".to_owned()),
            Value::BulkString("XX".to_owned()),
            Value::BulkString("GET".to_owned()),
            Value::BulkString("EX 10".to_owned()),
        ])
        .to_bytes();
        let command = parse_command(&resp).0?;
        assert_eq!(
            Command::Set {
                key: "key",
                value: "value",
                overwrite_rule: Some(OverwriteRule::Exists),
                get: true,
                expire_rule: Some(SetValueExpireRule::ExpiresInSecs(10)),
            },
            command
        );
        Ok(())
    }

    #[test]
    fn parse_set_references() -> Result<(), Box<dyn error::Error>> {
        let resp = Reference::Array(vec![
            Reference::BulkString("SET"),
            Reference::BulkString("key"),
            Reference::BulkString("value"),
            Reference::BulkString("XX"),
            Reference::BulkString("GET"),
            Reference::BulkString("EX 10"),
        ])
        .to_bytes();
        let command = parse_command(&resp).0?;
        assert_eq!(
            Command::Set {
                key: "key",
                value: "value",
                overwrite_rule: Some(OverwriteRule::Exists),
                get: true,
                expire_rule: Some(SetValueExpireRule::ExpiresInSecs(10)),
            },
            command
        );
        Ok(())
    }

    #[test]
    fn parse_set_no_options() -> Result<(), Box<dyn error::Error>> {
        let resp = Value::Array(vec![
            Value::BulkString("SET".to_owned()),
            Value::BulkString("key".to_owned()),
            Value::BulkString("value".to_owned()),
        ])
        .to_bytes();
        let command = parse_command(&resp).0?;
        assert_eq!(
            Command::Set {
                key: "key",
                value: "value",
                overwrite_rule: None,
                get: false,
                expire_rule: None,
            },
            command
        );
        Ok(())
    }
}
