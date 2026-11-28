use crate::resp::Reference;
use std::io;
use std::io::{Cursor, Seek, SeekFrom, Write};

pub struct Serializer<T: Write + Seek> {
    buf: T,
}

impl<T: Write + Seek> Serializer<T> {
    pub fn new(buf: T) -> Serializer<T> {
        Serializer { buf }
    }

    pub fn write(&mut self, value: Reference) -> io::Result<u64> {
        let start = self.buf.stream_position()?;
        match self.inner_write(value) {
            Ok(()) => {}
            Err(err) => {
                self.buf.seek(SeekFrom::Start(start))?;
                return Err(err);
            }
        }

        Ok(self.buf.stream_position()? - start)
    }

    pub fn position(&mut self) -> io::Result<usize> {
        self.buf.stream_position().map(|pos| pos as usize)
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
