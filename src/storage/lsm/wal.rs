use crate::async_io::buf::{BufReader, BufWriter};
use crate::async_io::{ReadAsync, SyncFileAsync};
use crate::storage::lsm::{
    Error, Operation, read_operation_async, write_operation_async,
};
use log::info;
use std::fs::{File, OpenOptions};
use std::io;
use std::io::Seek;
use std::path::Path;

#[derive(Debug)]
pub struct WriteAheadLogReader {
    file: BufReader<File>,
}

impl WriteAheadLogReader {
    pub fn open(wal_path: &Path) -> io::Result<WriteAheadLogReader> {
        info!("Opening write ahead log");
        let wal_file = File::open(wal_path)?;
        Ok(WriteAheadLogReader {
            file: BufReader::new(wal_file),
        })
    }

    pub async fn next(&mut self) -> Option<Result<Operation, Error>> {
        match peek_byte(&mut self.file).await {
            Ok(Some(_)) => {}
            Ok(None) => return None,
            Err(err) => return Some(Err(err.into())),
        }

        Some(read_operation_async(&mut self.file).await)
    }
}

#[derive(Debug)]
pub struct WriteAheadLogWriter {
    file: BufWriter<File>,
}

impl WriteAheadLogWriter {
    pub fn open(wal_path: &Path) -> io::Result<WriteAheadLogWriter> {
        info!("Opening / Creating write ahead log");
        let wal_file = OpenOptions::new()
            .append(true)
            .create(true)
            .open(wal_path)?;

        Ok(WriteAheadLogWriter {
            file: BufWriter::new(wal_file),
        })
    }

    pub async fn append(&mut self, operation: &Operation) -> io::Result<()> {
        write_operation_async(&mut self.file, operation).await
    }

    pub async fn sync_data(&mut self) -> io::Result<()> {
        self.file.flush().await?;
        self.file.get_mut().sync_data_async().await
    }

    pub async fn truncate(&mut self) -> io::Result<()> {
        self.file.get_mut().set_len(0)?;
        self.sync_data().await?;

        Ok(())
    }
}

async fn peek_byte<R: ReadAsync + Seek>(source: &mut BufReader<R>) -> io::Result<Option<u8>> {
    let mut buf = [0u8];
    let result = source.read_buffered_async(&mut buf).await;
    if result? == 0 {
        return Ok(None);
    };

    source.seek_relative(-1)?;

    Ok(Some(buf[0]))
}
