use crate::async_io::buf::BufReader;
use crate::async_io::slice::{AsSlice, AsSliceMut};
use crate::async_io::{ReadAsync, SyncFileAsync, WriteAsync};
use crate::storage::lsm::{
    Error, Operation, read_integer_async, read_length_prefixed_string_async, read_operation_async,
    write_integer, write_length_prefixed_string, write_operation,
};
use std::io::{Seek, SeekFrom};
use std::{io, iter, mem};

const BLOCK_SIZE: usize = 4096;

pub struct SSTableReader<R> {
    index_reader: IndexReader<R>,
    data_reader: DataReader<R>,
}

impl<R> SSTableReader<R>
where
    R: ReadAsync + Seek,
{
    pub fn open(index_source: R, data_source: R) -> io::Result<SSTableReader<R>> {
        let index_reader = IndexReader::open(index_source)?;
        let data_reader = DataReader::open(data_source)?;

        Ok(SSTableReader {
            index_reader,
            data_reader,
        })
    }

    pub async fn find_value(&mut self, key: &str) -> Result<Option<Operation>, Error> {
        let block_offset = match self.index_reader.find_block(key).await? {
            Some(block_offset) => block_offset,
            None => return Ok(None),
        };
        self.data_reader.find_value(key, block_offset).await
    }

    pub async fn iter(&mut self) -> Result<DataIter<'_, R>, Error> {
        self.data_reader.iter().await
    }
}

#[derive(Debug)]
pub struct SSTableWriter<W> {
    index_writer: IndexWriter<W>,
    data_writer: DataWriter<W>,
    expect_first_key: bool,
}
impl<W> SSTableWriter<W>
where
    W: WriteAsync + Seek + SyncFileAsync,
{
    pub fn create(data_file: W, index_file: W) -> io::Result<SSTableWriter<W>> {
        Ok(SSTableWriter {
            index_writer: IndexWriter::create(index_file)?,
            data_writer: DataWriter::create(data_file)?,
            expect_first_key: true,
        })
    }

    pub async fn write<'a>(
        &mut self,
        operations: impl IntoIterator<Item = &'a Operation>,
    ) -> io::Result<()> {
        let mut operations = operations.into_iter().peekable();

        if self.expect_first_key {
            match operations.peek() {
                Some(first_operation) => {
                    self.index_writer
                        .write_keys(iter::once((first_operation.key(), 0)))
                        .await?
                }
                None => return Ok(()),
            };
            self.expect_first_key = false;
        }

        let keys = self.data_writer.write(operations).await?;
        self.index_writer.write_keys(keys).await?;

        Ok(())
    }

    pub async fn sync(&mut self) -> io::Result<()> {
        self.index_writer.sync().await?;
        self.data_writer.sync().await?;
        Ok(())
    }
}

#[derive(Debug)]
struct DataWriter<W> {
    destination: W,
    block: Vec<u8>,
    buf: Vec<u8>,
}
impl<W> DataWriter<W>
where
    W: WriteAsync + Seek + SyncFileAsync,
{
    fn create(destination: W) -> io::Result<DataWriter<W>> {
        let mut block = Vec::with_capacity(BLOCK_SIZE);
        block.resize(16, 0);

        Ok(DataWriter {
            destination,
            block,
            buf: Vec::new(),
        })
    }

    async fn write<'a>(
        &mut self,
        operations: impl IntoIterator<Item = &'a Operation>,
    ) -> io::Result<impl Iterator<Item = (&'a str, u64)>> {
        let mut keys = Vec::new();

        for operation in operations {
            write_operation(&mut self.buf, operation)?;

            if self.buf.len() + self.block.len() > BLOCK_SIZE && !self.block.is_empty() {
                self.flush().await?;
                self.block.resize(16, 0);

                let data_block_offset = self.destination.stream_position()?;
                assert_eq!(data_block_offset % BLOCK_SIZE as u64, 0);
                keys.push((operation.key(), data_block_offset));
            }

            self.block.append(&mut self.buf);
            self.buf.clear();
        }

        Ok(keys.into_iter())
    }

    async fn flush(&mut self) -> io::Result<()> {
        if self.block.is_empty() {
            return Ok(());
        }

        assert_eq!([0u8; 16], &self.block[..16]);
        let content_size = self.block.len() - 16;
        self.block[0..8].clone_from_slice(content_size.to_le_bytes().as_slice());

        let checksum = crc64::crc64(0, &self.block[16..]);
        self.block[8..16].clone_from_slice(checksum.to_le_bytes().as_slice());

        self.add_padding();

        let block = mem::take(&mut self.block);
        let (result, slice) = self.destination.write_all_async(block.slice(..)).await;
        result?;
        self.block = slice.into_inner();

        self.block.clear();

        Ok(())
    }

    fn add_padding(&mut self) {
        let padding = calculate_padding(self.block.len() as u64);
        self.block.resize(self.block.len() + padding as usize, 0);

        assert_eq!(self.block.len() % BLOCK_SIZE, 0);
    }

    pub async fn sync(&mut self) -> io::Result<()> {
        self.flush().await?;
        self.destination.sync_all_async().await?;
        Ok(())
    }
}

#[derive(Debug)]
struct IndexWriter<W> {
    destination: W,
    block: Vec<u8>,
    buf: Vec<u8>,
}
impl<W> IndexWriter<W>
where
    W: WriteAsync + Seek + SyncFileAsync,
{
    fn create(destination: W) -> io::Result<IndexWriter<W>> {
        let mut block = Vec::with_capacity(BLOCK_SIZE);
        block.resize(8, 0);

        Ok(IndexWriter {
            destination,
            block,
            buf: Vec::new(),
        })
    }

    async fn write_keys<'a>(
        &mut self,
        keys: impl IntoIterator<Item = (&'a str, u64)>,
    ) -> io::Result<()> {
        for (key, offset) in keys.into_iter() {
            write_length_prefixed_string(&mut self.buf, key)?;
            write_integer(&mut self.buf, offset)?;

            if self.buf.len() + self.block.len() > BLOCK_SIZE {
                self.flush().await?;

                self.block.resize(8, 0);

                let index_block_offset = self.destination.stream_position()? as usize;
                assert_eq!(index_block_offset % BLOCK_SIZE, 0);
            }

            self.block.append(&mut self.buf);
            self.buf.clear();
        }

        Ok(())
    }
    async fn flush(&mut self) -> io::Result<()> {
        if self.block.is_empty() {
            return Ok(());
        }

        assert_eq!([0u8; 8], &self.block[..8]);
        let content_size = self.block.len() - 8;
        self.block[0..8].clone_from_slice(content_size.to_le_bytes().as_slice());

        self.add_padding();

        let block = mem::take(&mut self.block);
        let (result, slice) = self.destination.write_all_async(block.slice(..)).await;
        result?;
        self.block = slice.into_inner();

        self.block.clear();

        Ok(())
    }

    fn add_padding(&mut self) {
        let padding = calculate_padding(self.block.len() as u64);
        self.block.resize(self.block.len() + padding as usize, 0);

        assert_eq!(self.block.len() % BLOCK_SIZE, 0);
    }

    pub async fn sync(&mut self) -> io::Result<()> {
        self.flush().await?;
        self.destination.sync_all_async().await?;
        Ok(())
    }
}

struct DataReader<R> {
    file: BufReader<R>,
}

impl<R> DataReader<R>
where
    R: ReadAsync + Seek,
{
    fn open(source: R) -> io::Result<DataReader<R>> {
        Ok(DataReader {
            file: BufReader::with_capacity(source, BLOCK_SIZE),
        })
    }

    async fn find_value(
        &mut self,
        key: &str,
        block_offset: u64,
    ) -> Result<Option<Operation>, Error> {
        let mut data_block_iter = match DataBlockIter::new(&mut self.file, block_offset).await? {
            Some(data_block_iter) => data_block_iter,
            None => return Ok(None),
        };

        while let Some(next) = data_block_iter.next().await {
            let operation = next?;

            if operation.key() > key {
                return Ok(None);
            }

            if operation.key() == key {
                return Ok(Some(operation));
            }
        }

        Ok(None)
    }

    pub async fn iter(&mut self) -> Result<DataIter<'_, R>, Error> {
        self.file.rewind()?;

        let data_block_iter = DataBlockIter::new(&mut self.file, 0).await?;

        Ok(DataIter { data_block_iter })
    }
}

struct IndexReader<R> {
    file: BufReader<R>,
}

impl<R> IndexReader<R>
where
    R: ReadAsync + Seek,
{
    fn open(source: R) -> io::Result<IndexReader<R>> {
        Ok(IndexReader {
            file: BufReader::with_capacity(source, BLOCK_SIZE),
        })
    }

    async fn find_block(&mut self, key: &str) -> Result<Option<u64>, Error> {
        let mut index_iter = self.iter().await?;

        let mut candidate = None;

        while let Some(next) = index_iter.next().await {
            let (got_key, offset) = next?;
            if got_key.as_str() > key {
                return Ok(candidate);
            }

            if got_key.as_str() == key {
                return Ok(Some(offset));
            }

            candidate = Some(offset);
        }

        Ok(candidate)
    }

    async fn iter(&mut self) -> io::Result<IndexIter<'_, R>> {
        let index_block_iter = IndexBlockIter::new(&mut self.file, 0).await?;
        Ok(IndexIter { index_block_iter })
    }
}

pub struct IndexIter<'a, R> {
    index_block_iter: Option<IndexBlockIter<'a, R>>,
}

impl<'a, R> IndexIter<'a, R>
where
    R: ReadAsync + Seek,
{
    async fn next(&mut self) -> Option<Result<(String, u64), Error>> {
        let index_block_iter = self.index_block_iter.as_mut()?;

        match index_block_iter.next().await {
            Some(next) => Some(next),
            None => {
                let file = self.index_block_iter.take()?.source;
                let stream_pos = match file.stream_position() {
                    Ok(stream_pos) => stream_pos,
                    Err(err) => return Some(Err(err.into())),
                };

                let padding = calculate_padding(stream_pos);
                let next_index_block = stream_pos + padding;

                match file.seek_relative(padding as i64) {
                    Ok(()) => {}
                    Err(err) => return Some(Err(err.into())),
                };

                let mut index_block_iter = match IndexBlockIter::new(file, next_index_block).await {
                    Ok(index_block_iter) => index_block_iter?,
                    Err(err) => return Some(Err(err.into())),
                };

                let next = index_block_iter.next().await;
                self.index_block_iter = Some(index_block_iter);

                next
            }
        }
    }
}

struct IndexBlockIter<'a, R> {
    source: &'a mut BufReader<R>,
    offset: u64,
    content_len: u64,
}

// TODO should block iters work with in memory buffer instead of BufReader? How to handle large pages?
impl<'a, R> IndexBlockIter<'a, R>
where
    R: ReadAsync + Seek,
{
    async fn new(
        source: &'a mut BufReader<R>,
        offset: u64,
    ) -> io::Result<Option<IndexBlockIter<'a, R>>> {
        assert_eq!(0, offset % BLOCK_SIZE as u64);
        source.seek(SeekFrom::Start(offset))?;

        let mut buf = [0u8; 8];
        match source.read_exact_buffered_async(&mut buf).await {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(err) => return Err(err),
        }
        let content_len = u64::from_le_bytes(buf);

        Ok(Some(IndexBlockIter {
            source,
            offset,
            content_len,
        }))
    }

    async fn next(&mut self) -> Option<Result<(String, u64), Error>> {
        let stream_pos = match self.source.stream_position() {
            Ok(stream_pos) => stream_pos,
            Err(err) => return Some(Err(err.into())),
        };

        if stream_pos >= self.offset + self.content_len + 8 {
            return None;
        }

        let key = match read_length_prefixed_string_async(self.source).await {
            Ok(key) => key,
            Err(err) => return Some(Err(err)),
        };

        let offset = match read_integer_async(self.source).await {
            Ok(offset) => offset,
            Err(err) => return Some(Err(err)),
        };

        Some(Ok((key, offset)))
    }
}

pub struct DataIter<'a, R> {
    data_block_iter: Option<DataBlockIter<'a, R>>,
}

impl<'a, R> DataIter<'a, R>
where
    R: ReadAsync + Seek,
{
    pub async fn next(&mut self) -> Option<Result<Operation, Error>> {
        let data_block_iter = self.data_block_iter.as_mut()?;

        match data_block_iter.next().await {
            Some(next) => Some(next),
            None => {
                let file = self.data_block_iter.take()?.source;
                let stream_pos = match file.stream_position() {
                    Ok(stream_pos) => stream_pos,
                    Err(err) => return Some(Err(err.into())),
                };

                let padding = calculate_padding(stream_pos);
                let next_data_block = stream_pos + padding;

                let mut data_block_iter = match DataBlockIter::new(file, next_data_block).await {
                    Ok(data_block_iter) => data_block_iter?,
                    Err(err) => return Some(Err(err)),
                };

                let next = data_block_iter.next();

                let next = next.await;
                self.data_block_iter = Some(data_block_iter);
                next
            }
        }
    }
}

struct DataBlockIter<'a, R> {
    source: &'a mut BufReader<R>,
    offset: u64,
    content_len: u64,
}

impl<'a, R> DataBlockIter<'a, R>
where
    R: ReadAsync + Seek,
{
    async fn new(
        source: &'a mut BufReader<R>,
        offset: u64,
    ) -> Result<Option<DataBlockIter<'a, R>>, Error> {
        assert_eq!(0, offset % BLOCK_SIZE as u64);
        source.seek(SeekFrom::Start(offset))?;

        let mut buf = [0u8; 8];
        match source.read_exact_buffered_async(&mut buf).await {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(err) => return Err(err.into()),
        }
        let content_len = u64::from_le_bytes(buf);

        source.read_exact_buffered_async(&mut buf).await?;
        let want_checksum = u64::from_le_bytes(buf);

        let mut buf = vec![0u8; content_len as usize];
        source.read_exact_buffered_async(&mut buf).await?;

        let got_checksum = crc64::crc64(0, &buf);
        if want_checksum != got_checksum {
            return Err(Error::ChecksumMismatch {
                want: want_checksum,
                got: got_checksum,
            });
        }

        source.seek(SeekFrom::Start(offset + 16))?;

        Ok(Some(DataBlockIter {
            source,
            offset,
            content_len,
        }))
    }

    async fn next(&mut self) -> Option<Result<Operation, Error>> {
        let stream_pos = match self.source.stream_position() {
            Ok(stream_pos) => stream_pos,
            Err(err) => return Some(Err(err.into())),
        };

        if stream_pos >= self.offset + self.content_len + 16 {
            return None;
        }

        Some(read_operation_async(self.source).await)
    }
}

fn calculate_padding(stream_pos: u64) -> u64 {
    if stream_pos.is_multiple_of(BLOCK_SIZE as u64) {
        0
    } else {
        BLOCK_SIZE as u64 - (stream_pos % BLOCK_SIZE as u64)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::async_io::runtime::Runtime;
    use crate::temp_dir::TempDir;
    use std::fs::File;
    use std::{env, error};

    #[test]
    fn write_data_blocks() -> Result<(), Box<dyn error::Error>> {
        let runtime = Runtime::new(256, 0)?;
        runtime.block_on(async {
            let temp_dir = TempDir::create(env::current_dir()?.join("temp"))?;
            let mut index_file = File::create_new(temp_dir.path().join("index.db"))?;
            let mut data_file = File::create_new(temp_dir.path().join("data.db"))?;
            let mut writer = SSTableWriter::create(
                data_file.try_clone().unwrap(),
                index_file.try_clone().unwrap(),
            )?;

            let mut operations = Vec::new();
            for i in 0..1000 {
                operations.push(Operation::Insert(i.to_string(), (i * 10).to_string()))
            }
            operations.sort_by(|a, b| a.key().cmp(b.key()));

            writer.write(&operations).await?;

            writer.sync().await?;

            index_file.rewind()?;
            data_file.rewind()?;
            assert_eq!(0, index_file.stream_position()?);
            assert_eq!(0, data_file.stream_position()?);

            let mut table = SSTableReader::open(index_file, data_file)?;
            for operation in operations {
                let key = operation.key().to_string();
                let value = table.find_value(&key).await?;
                assert_eq!(Some(operation), value);
            }

            Ok(())
        })
    }
}
