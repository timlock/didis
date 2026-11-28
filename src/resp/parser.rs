use crate::resp::{Error, ValueType};
use std::io::{BufRead, Cursor, Read, Seek, SeekFrom};


pub struct ArrayParser<'a> {
    linter: Linter<'a>,
    remaining: usize,
}

impl<'a> ArrayParser<'a> {
    pub fn new(linter: Linter<'a>, items: usize) -> ArrayParser<'a> {
        ArrayParser {
            linter,
            remaining: items,
        }
    }

    pub fn position(&self) -> usize {
        self.linter.position()
    }

    pub fn remaining(&self) -> usize {
        self.remaining
    }

    fn decrease(&mut self) -> Result<(), Error> {
        self.remaining = self.remaining.checked_sub(1).ok_or(Error::Truncated)?;
        Ok(())
    }

    pub fn read_simple_string(&mut self) -> Result<&'a str, Error> {
        self.linter.read_byte(ValueType::SimpleString.to_byte())?;
        let line = self.linter.read_line()?;
        self.linter.read_delimiter()?;

        self.decrease()?;

        Ok(line)
    }

    pub fn try_simple_string(&mut self) -> Result<Option<&'a str>, Error> {
        if self.remaining == 0 {
            return Ok(None);
        }

        let value = self.read_simple_string()?;
        Ok(Some(value))
    }
    
    pub fn read_bulk_string(&mut self) -> Result<&'a str, Error> {
        self.linter.read_byte(ValueType::BulkString.to_byte())?;
        let len = self.linter.read_length()?;
        self.linter.read_delimiter()?;

        let line = self.linter.read_string(len)?;
        self.linter.read_delimiter()?;

        self.decrease()?;

        Ok(line)
    }

    pub fn try_bulk_string(&mut self) -> Result<Option<&'a str>, Error> {
        if self.remaining == 0 {
            return Ok(None);
        }

        let value = self.read_bulk_string()?;
        Ok(Some(value))
    }
}

pub struct Linter<'a> {
    slice: Cursor<&'a [u8]>,
}

impl<'a> Linter<'a> {
    pub fn new(slice: &'a [u8]) -> Linter<'a> {
        Linter {
            slice: Cursor::new(slice),
        }
    }

    fn take(&mut self) -> Result<u8, Error> {
        let mut buf = [0];
        if self.slice.read(&mut buf[..])? == 0 {
            Err(Error::Truncated)
        } else {
            Ok(buf[0])
        }
    }

    pub fn read_byte(&mut self, want: u8) -> Result<(), Error> {
        let got = self.take()?;
        if got != want {
            return Err(Error::InvalidToken(got));
        }

        Ok(())
    }

    pub fn read_length(&mut self) -> Result<usize, Error> {
        let len = self.read_line()?.parse()?;
        Ok(len)
    }

    pub fn read_line(&mut self) -> Result<&'a str, Error> {
        let start = self.position();
        let n = self.slice.skip_until(b'\r')?;
        self.slice.seek_relative(-1)?;

        let line = &self.slice.get_ref()[start..start + n - 1];

        Ok(str::from_utf8(line)?)
    }

    pub fn read_string(&mut self, n: usize) -> Result<&'a str, Error> {
        let start = self.position();
        if start + n > self.slice.get_ref().len(){
            return Err(Error::Truncated);
        }
        
        self.slice.seek_relative(n as i64)?;
        let line = &self.slice.get_ref()[start..start + n];

        Ok(str::from_utf8(line)?)
    }

    pub fn read_delimiter(&mut self) -> Result<(), Error> {
        self.read_byte(b'\r')?;
        self.read_byte(b'\n')?;
        Ok(())
    }

    pub fn position(&self) -> usize {
        self.slice.position() as usize
    }

    pub fn remaining(&self) -> &'a [u8] {
        &self.slice.get_ref()[self.position()..]
    }
}

