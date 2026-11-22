use crate::resp::Reference;
use std::io;
use std::io::{Cursor, Write};

pub struct Serializer<'a> {
    buf: Cursor<&'a mut [u8]>,
}

impl<'a> Serializer<'a> {
    
    pub fn new(buf: &'a mut [u8]) -> Serializer<'a> {
        Serializer{
            buf: Cursor::new(buf),
        }
    }
    
    pub fn write(&mut self, value: Reference) -> io::Result<u64> {
        let start = self.buf.position();
        match self.inner_write(value) {
            Ok(()) => {}
            Err(err) => {
                self.buf.set_position(start);
                return Err(err);
            }
        }

        Ok((self.buf.position() - start))
    }

    fn inner_write(&mut self, value: Reference) -> io::Result<()> {
        const CRLF: &[u8; 2] = b"\r\n";
        match value {
            Reference::SimpleString(s) => {
                self.buf.write_all(b"+")?;
                self.buf.write_all(s.as_bytes())?;
                self.buf.write_all(CRLF)?;
            }
            Reference::SimpleError(s) => {
                self.buf.write_all(b"-")?;
                self.buf.write_all(s.as_bytes())?;
                self.buf.write_all(CRLF)?;
            }
            Reference::Integer(i) => {
                self.buf.write_all(b":")?;
                self.buf.write_all(i.to_string().as_bytes())?;
                self.buf.write_all(CRLF)?;
            }
            Reference::BulkString(b) => {
                self.buf.write_all(b"$")?;
                self.buf.write_all(b.len().to_string().as_bytes())?;
                self.buf.write_all(CRLF)?;
                self.buf.write_all(b.as_bytes())?;
                self.buf.write_all(CRLF)?;
            }
            Reference::Array(resps) => {
                self.buf.write_all(b"*")?;
                self.buf.write_all(resps.len().to_string().as_bytes())?;
                self.buf.write_all(CRLF)?;
                for resp in resps {
                    self.inner_write(resp)?;
                }
            }
            Reference::Push(resps) => {
                self.buf.write_all(b">")?;
                self.buf.write_all(resps.len().to_string().as_bytes())?;
                self.buf.write_all(CRLF)?;
                for resp in resps {
                    self.inner_write(resp)?;
                }
            }
            Reference::Null => self.buf.write_all(b"*-1\r\n")?,
        }
        Ok(())
    }
}
