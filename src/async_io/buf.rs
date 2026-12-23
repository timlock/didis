use crate::async_io::slice::{AsSlice, AsSliceMut};
use crate::async_io::{ReadAsync, WriteAsync};
use std::io;
use std::io::{Seek, SeekFrom, Write};

const BUFFER_SIZE: usize = 8 * 1024;

#[derive(Debug)]
pub struct BufReader<T> {
    buf: Option<Vec<u8>>,
    reader: T,
    pos: usize,
    buffer_capacity: usize,
}

impl<T> BufReader<T> {
    pub fn new(reader: T) -> BufReader<T> {
        BufReader::with_capacity(reader, BUFFER_SIZE)
    }

    pub fn with_capacity(reader: T, capacity: usize) -> BufReader<T> {
        BufReader {
            buf: Some(Vec::with_capacity(BUFFER_SIZE)),
            reader,
            pos: 0,
            buffer_capacity: capacity,
        }
    }

    pub fn get_ref(&self) -> &T {
        &self.reader
    }

    pub fn get_mut(&mut self) -> &mut T {
        &mut self.reader
    }

    fn with_buf<F>(&mut self, mut f: F)
    where
        F: FnMut(Vec<u8>) -> Vec<u8>,
    {
        let buf = f(self.buf.take().unwrap());
        self.buf = Some(buf);
    }

    fn remaining_space(&self) -> usize {
        let buf = self
            .buf
            .as_ref()
            .expect("buf should be present when calling remaining_space()");
        buf.len() - self.pos
    }

    fn len(&self) -> usize {
        let buf = self
            .buf
            .as_ref()
            .expect("buf should be present when calling remaining_space()");
        buf.len()
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn clear(&mut self) {
        self.pos = 0;
        self.with_buf(|mut buf| {
            buf.clear();
            buf
        })
    }
}

impl<T: ReadAsync> BufReader<T> {
    async fn refill_buf(&mut self) -> io::Result<usize> {
        self.pos = 0;

        let mut buf = self.buf.take().unwrap();
        buf.resize(self.buffer_capacity, 0);

        let (result, slice_mut) = self.reader.read_async(buf.slice_mut(..)).await;
        let n = result?;
        buf = slice_mut.into_inner();
        buf.truncate(n);

        self.buf = Some(buf);

        Ok(n)
    }

    pub async fn read_buffered_async(&mut self, mut buf: &mut [u8]) -> io::Result<usize> {
        if self.remaining_space() == 0
            && let Err(err) = self.refill_buf().await
        {
            return Err(err);
        }

        let inner_buf = self.buf.take().unwrap();
        let n = buf.write(&inner_buf[self.pos..])?;
        self.pos += n;
        self.buf = Some(inner_buf);

        Ok(n)
    }

    pub async fn read_exact_buffered_async(&mut self, mut buf: &mut [u8]) -> io::Result<()> {
        while !buf.is_empty() {
            let n = self.read_buffered_async(buf).await?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "Reached unexpected EOF",
                ));
            }

            buf = &mut buf[n..];
        }

        Ok(())
    }

    pub async fn read_until(&mut self, want: u8, buf: &mut Vec<u8>) -> io::Result<usize> {
        let mut n = 0;
        loop {
            let inner_buf = self.buf.take().unwrap();

            if let Some(pos) = inner_buf[self.pos..].iter().position(|got| *got == want) {
                buf.extend_from_slice(&inner_buf[self.pos..=self.pos + pos]);
                self.pos += pos + 1;
                n += pos + 1;
                self.buf = Some(inner_buf);
                break;
            }

            buf.extend_from_slice(&inner_buf[self.pos..]);
            n += inner_buf.len() - self.pos;
            self.pos = inner_buf.len();
            self.buf = Some(inner_buf);

            if self.refill_buf().await? == 0 {
                break;
            }
        }

        Ok(n)
    }
    pub async fn read_line(&mut self, buf: &mut String) -> io::Result<usize> {
        let n = unsafe { self.read_until(b'\n', buf.as_mut_vec()).await? };

        if let Err(e) = str::from_utf8(buf.as_bytes()) {
            return Err(io::Error::new(io::ErrorKind::InvalidData, e));
        }

        Ok(n)
    }
}

impl<T: Seek> Seek for BufReader<T> {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        let n = match pos {
            SeekFrom::Current(n) => {
                let to_seek = n - self.remaining_space() as i64;
                self.reader.seek(SeekFrom::Current(to_seek))?
            }
            other => self.reader.seek(other)?,
        };

        self.clear();
        Ok(n)
    }
    fn stream_position(&mut self) -> io::Result<u64> {
        self.reader.stream_position().map(|pos| {
            pos.checked_sub(self.remaining_space() as u64).expect(
                "overflow when subtracting remaining buffer size from inner stream position",
            )
        })
    }
    fn seek_relative(&mut self, offset: i64) -> io::Result<()> {
        if offset < 0 && (-offset as u64) <= self.pos as u64 {
            self.pos -= (-offset) as usize;
            return Ok(());
        } else if (offset as usize) <= self.remaining_space() {
            self.pos += offset as usize;
            return Ok(());
        }

        self.seek(SeekFrom::Current(offset))?;
        Ok(())
    }
}

#[derive(Debug)]
pub struct BufWriter<T: WriteAsync> {
    buf: Option<Vec<u8>>,
    writer: T,
}

impl<T: WriteAsync> BufWriter<T> {
    pub fn new(writer: T) -> BufWriter<T> {
        BufWriter {
            buf: Some(Vec::with_capacity(BUFFER_SIZE)),
            writer,
        }
    }

    pub async fn write_all_buffered_async(&mut self, mut buf: &[u8]) -> io::Result<()> {
        while !buf.is_empty() {
            let n = self.write_buffered_async(buf).await?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "failed to write whole buffer",
                ));
            }
            buf = &buf[n..]
        }
        Ok(())
    }

    pub async fn write_buffered_async(&mut self, buf: &[u8]) -> io::Result<usize> {
        if self.remaining_space() > buf.len() {
            self.write_to_buf(buf.as_ref());
            return Ok(buf.len());
        }

        self.flush().await?;

        if self.remaining_space() < buf.len() {
            let (result, _) = self.writer.write_all_async(buf.to_vec().slice(..)).await;
            return result.map(|()| buf.len());
        }

        self.write_to_buf(buf.as_ref());
        Ok(buf.len())
    }

    pub async fn flush(&mut self) -> io::Result<()> {
        if self.is_empty() {
            return Ok(());
        }

        let slice = self.buf.take().unwrap().slice(..);
        let (result, slice) = self.writer.write_all_async(slice).await;
        result?;
        let mut buf = slice.into_inner();
        buf.clear();
        self.buf = Some(buf);

        Ok(())
    }

    pub fn get_ref(&self) -> &T {
        &self.writer
    }

    pub fn get_mut(&mut self) -> &mut T {
        &mut self.writer
    }

    fn with_buf<F>(&mut self, mut f: F)
    where
        F: FnMut(Vec<u8>) -> Vec<u8>,
    {
        let buf = f(self.buf.take().unwrap());
        self.buf = Some(buf);
    }

    fn remaining_space(&self) -> usize {
        let buf = self
            .buf
            .as_ref()
            .expect("buf should be present when calling remaining_space()");
        buf.capacity() - buf.len()
    }

    fn len(&self) -> usize {
        let buf = self
            .buf
            .as_ref()
            .expect("buf should be present when calling remaining_space()");
        buf.len()
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn write_to_buf(&mut self, bytes: &[u8]) {
        self.with_buf(|mut inner_buf| {
            inner_buf.extend_from_slice(bytes);
            inner_buf
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::async_io::runtime::Runtime;
    use crate::temp_dir::TempDir;
    use std::env;
    use std::error;
    use std::fs::File;
    use std::io::Read;

    #[test]
    fn read_write() -> Result<(), Box<dyn error::Error>> {
        let runtime = Runtime::new(256, 0)?;
        runtime.block_on(async {
            let temp_dir = TempDir::create(env::current_dir()?.join("temp"))?;

            let mut buf_writer = BufWriter::new(File::create_new(temp_dir.path().join("file"))?);

            let content = b"hello file";

            buf_writer.write_all_buffered_async(content).await?;
            buf_writer.flush().await?;

            let mut file = buf_writer.writer;
            file.rewind()?;

            let mut buf_reader = BufReader::new(file);
            assert_eq!(0, buf_reader.stream_position()?);

            let mut buf = vec![0u8; content.len()];
            buf_reader.read_exact_buffered_async(&mut buf).await?;
            assert_eq!(content, buf.as_slice());

            Ok(())
        })
    }

    #[test]
    fn read_until() -> Result<(), Box<dyn error::Error>> {
        let runtime = Runtime::new(256, 0)?;
        runtime.block_on(async {
            let temp_dir = TempDir::create(env::current_dir()?.join("temp"))?;

            let mut buf_writer = BufWriter::new(File::create_new(temp_dir.path().join("file"))?);

            let want = b"hello-file-1-23-456--";

            buf_writer.write_all_buffered_async(want).await?;
            buf_writer.flush().await?;

            let mut file = buf_writer.writer;
            file.rewind()?;

            let mut buf_reader = BufReader::with_capacity(file, BUFFER_SIZE);
            assert_eq!(0, buf_reader.stream_position()?);

            let mut got = Vec::new();
            let n = buf_reader.read_until(b'-', &mut got).await?;
            assert_eq!(b"hello-", got.as_slice());
            assert_eq!(6, buf_reader.pos);
            assert_eq!(6, n);

            let n = buf_reader.read_until(b'-', &mut got).await?;
            assert_eq!(b"hello-file-", got.as_slice());
            assert_eq!(11, buf_reader.pos);
            assert_eq!(5, n);

            let n = buf_reader.read_until(b'-', &mut got).await?;
            assert_eq!(b"hello-file-1-", got.as_slice());
            assert_eq!(13, buf_reader.pos);
            assert_eq!(2, n);

            let n = buf_reader.read_until(b'-', &mut got).await?;
            assert_eq!(b"hello-file-1-23-", got.as_slice());
            assert_eq!(16, buf_reader.pos);
            assert_eq!(3, n);

            let n = buf_reader.read_until(b'-', &mut got).await?;
            assert_eq!(b"hello-file-1-23-456-", got.as_slice());
            assert_eq!(20, buf_reader.pos);
            assert_eq!(4, n);

            let n = buf_reader.read_until(b'-', &mut got).await?;
            assert_eq!(b"hello-file-1-23-456--", got.as_slice());
            assert_eq!(21, buf_reader.pos);
            assert_eq!(1, n);

            let n = buf_reader.read_until(b'-', &mut got).await?;
            assert_eq!(b"hello-file-1-23-456--", got.as_slice());
            assert_eq!(0, buf_reader.pos); // BufReader has reached EOF and tries to refill buffer which resets the BufReaderPosition
            assert_eq!(0, n);

            Ok(())
        })
    }

    #[test]
    fn read_line() -> Result<(), Box<dyn error::Error>> {
        let runtime = Runtime::new(256, 0)?;
        runtime.block_on(async {
            let temp_dir = TempDir::create(env::current_dir()?.join("temp"))?;

            let mut buf_writer = BufWriter::new(File::create_new(temp_dir.path().join("file"))?);

            let want = b"hello-file-1-23-456--";

            buf_writer.write_all_buffered_async(b"line 1\n").await?;
            buf_writer.write_all_buffered_async(b"line 2\n").await?;
            buf_writer.write_all_buffered_async(b"line 3\n").await?;
            buf_writer.write_all_buffered_async(b"line 4\n").await?;
            buf_writer.flush().await?;

            let mut file = buf_writer.writer;
            file.rewind()?;

            let mut buf_reader = BufReader::with_capacity(file, BUFFER_SIZE);
            assert_eq!(0, buf_reader.stream_position()?);

            let mut got = String::new();
            let n = buf_reader.read_line(&mut got).await?;
            assert_eq!("line 1\n", got);
            assert_eq!(7, buf_reader.pos);
            assert_eq!(7, n);

            let mut got = String::new();
            let n = buf_reader.read_line(&mut got).await?;
            assert_eq!("line 2\n", got);
            assert_eq!(14, buf_reader.pos);
            assert_eq!(7, n);

            let mut got = String::new();
            let n = buf_reader.read_line(&mut got).await?;
            assert_eq!("line 3\n", got);
            assert_eq!(21, buf_reader.pos);
            assert_eq!(7, n);

            let mut got = String::new();
            let n = buf_reader.read_line(&mut got).await?;
            assert_eq!("line 4\n", got);
            assert_eq!(28, buf_reader.pos);
            assert_eq!(7, n);

            let mut got = String::new();
            let n = buf_reader.read_line(&mut got).await?;
            assert_eq!("", got);
            assert_eq!(0, buf_reader.pos); // BufReader has reached EOF and tries to refill buffer which resets the BufReaderPosition

            Ok(())
        })
    }

    #[test]
    fn seek_relative() -> Result<(), Box<dyn error::Error>> {
        let runtime = Runtime::new(256, 0)?;
        runtime.block_on(async {
            let temp_dir = TempDir::create(env::current_dir()?.join("temp"))?;

            let mut buf_writer = BufWriter::new(File::create_new(temp_dir.path().join("file"))?);

            let want = b"hello-file-1-23-456--";

            buf_writer.write_all_buffered_async(want).await?;
            buf_writer.flush().await?;

            let mut file = buf_writer.writer;
            file.rewind()?;

            let mut buf_reader = BufReader::with_capacity(file, BUFFER_SIZE);

            let mut buf = vec![0u8; want.len()];
            buf_reader.read_exact_buffered_async(&mut buf).await?;
            assert_eq!(want, buf.as_slice());
            assert_eq!(21, buf_reader.stream_position()?);

            buf_reader.seek_relative(-21)?;
            assert_eq!(0, buf_reader.stream_position()?);

            buf_reader.seek_relative(4)?;
            assert_eq!(4, buf_reader.stream_position()?);

            buf_reader.seek_relative(100)?;
            assert_eq!(104, buf_reader.stream_position()?);

            Ok(())
        })
    }

    #[test]
    fn seek_relative_std() -> Result<(), Box<dyn error::Error>> {
        let runtime = Runtime::new(256, 0)?;
        runtime.block_on(async {
            let temp_dir = TempDir::create(env::current_dir()?.join("temp"))?;

            let mut buf_writer = BufWriter::new(File::create_new(temp_dir.path().join("file"))?);

            let want = b"hello-file-1-23-456--";

            buf_writer.write_all_buffered_async(want).await?;
            buf_writer.flush().await?;

            let mut file = buf_writer.writer;
            file.rewind()?;

            let mut buf_reader = io::BufReader::new(file);

            let mut buf = vec![0u8; want.len()];
            buf_reader.read_exact(&mut buf)?;
            assert_eq!(want, buf.as_slice());
            assert_eq!(21, buf_reader.stream_position()?);

            buf_reader.seek_relative(-21)?;
            assert_eq!(0, buf_reader.stream_position()?);

            buf_reader.seek_relative(4)?;
            assert_eq!(4, buf_reader.stream_position()?);

            buf_reader.seek_relative(100)?;
            assert_eq!(104, buf_reader.stream_position()?);

            Ok(())
        })
    }
}
