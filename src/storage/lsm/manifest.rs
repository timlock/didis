use crate::async_io::SyncFileAsync;
use crate::async_io::buf::{BufReader, BufWriter};
use crate::storage::lsm::Error;
use log::info;
use std::fs::File;
use std::io;
use std::io::{Seek, SeekFrom};
use std::ops::RangeInclusive;
use std::path::Path;

#[derive(Debug, PartialEq)]
pub struct Entry {
    pub id: u64,
    pub name: String,
    pub key_range: RangeInclusive<String>,
}

impl Entry {
    pub fn new(id: u64, name: String, key_range: RangeInclusive<String>) -> Entry {
        Entry {
            id,
            name,
            key_range,
        }
    }
}

#[derive(Debug)]
pub struct ManifestReader {
    file: BufReader<File>,
}

impl ManifestReader {
    pub fn open(file: File) -> io::Result<ManifestReader> {
        Ok(ManifestReader {
            file: BufReader::new(file),
        })
    }

    pub async fn read_all(&mut self) -> Result<Vec<(u32, Vec<Entry>)>, Error> {
        self.file.seek(SeekFrom::Start(0))?;

        let mut result = Vec::new();
        while let Some(level) = self.read_next_level().await {
            result.push(level?);
        }

        Ok(result)
    }

    async fn read_next_level(&mut self) -> Option<Result<(u32, Vec<Entry>), Error>> {
        let level = match self.read_level_header().await? {
            Ok(level) => level,
            Err(err) => return Some(Err(err)),
        };

        let lines = match self.read_lines_until_next_level().await {
            Ok(lines) => lines,
            Err(err) => return Some(Err(err)),
        };

        let mut result = Vec::new();
        for line in lines {
            let table = match Self::parse_entry(&line) {
                Ok(table) => table,
                Err(err) => return Some(Err(err)),
            };
            result.push(table);
        }

        Some(Ok((level, result)))
    }

    async fn read_lines_until_next_level(&mut self) -> Result<Vec<String>, Error> {
        let mut buf = Vec::new();
        if self.file.read_until(b'[', &mut buf).await? == 0 {
            return Ok(Vec::new());
        }

        match buf
            .last()
            .expect("last() should return Some() when read_until returns value greater than zero")
        {
            b'[' => {
                buf.pop();
                self.file.seek_relative(-1)?;
            }
            _ => {}
        };

        let lines = str::from_utf8(&buf)?
            .lines()
            .filter(|line| !line.trim().is_empty())
            .map(|line| line.to_owned())
            .collect();

        Ok(lines)
    }

    async fn read_level_header(&mut self) -> Option<Result<u32, Error>> {
        let mut line = String::new();
        while line.trim().is_empty() {
            match self.file.read_line(&mut line).await {
                Ok(0) => return None,
                Ok(_) => {}
                Err(err) => return Some(Err(err.into())),
            }
        }

        if !line.starts_with('[') && !line.ends_with(']') {
            return Some(Err(Error::InvalidManifestEntry(line.to_owned())));
        }

        let level_str = &line[2..line.len() - 2];
        Some(level_str.parse::<u32>().map_err(Error::from))
    }

    fn parse_entry(line: &str) -> Result<Entry, Error> {
        let (keys, table_name) = line
            .split_once(":")
            .ok_or_else(|| Error::InvalidManifestEntry(line.to_owned()))?;

        let (start_inclusive, end_exclusive) = keys
            .split_once("-")
            .ok_or_else(|| Error::InvalidManifestEntry(line.to_owned()))?;

        let table_id = parse_table_id(table_name)?;

        Ok(Entry {
            id: table_id,
            name: table_name.to_owned(),
            key_range: start_inclusive.to_owned()..=end_exclusive.to_owned(),
        })
    }
}

#[derive(Debug)]
pub struct ManifestWriter {
    file: BufWriter<File>,
}
impl ManifestWriter {
    pub fn create(path: impl AsRef<Path>) -> io::Result<ManifestWriter> {
        info!("Creating manifest {:?}", path.as_ref());
        let file = File::create(path)?;
        Ok(ManifestWriter {
            file: BufWriter::new(file),
        })
    }

    pub async fn write_level_header(&mut self, level: u32) -> io::Result<()> {
        let level_header = format!("[L{level}]\n");
        self.file
            .write_all_buffered_async(level_header.as_bytes())
            .await
    }

    pub async fn write_table(
        &mut self,
        key_range: &RangeInclusive<String>,
        name: &str,
    ) -> io::Result<()> {
        let table_entry = format!("{}-{}:{}\n", key_range.start(), key_range.end(), name);
        self.file
            .write_all_buffered_async(table_entry.as_bytes())
            .await
    }

    pub async fn sync(&mut self) -> io::Result<()> {
        self.file.flush().await?;
        self.file.get_mut().sync_all_async().await?;
        Ok(())
    }
}
fn parse_table_id(value: &str) -> Result<u64, Error> {
    value
        .strip_prefix("TABLE_")
        .ok_or_else(|| Error::InvalidTableName(value.to_owned()))?
        .parse::<u64>()
        .map_err(|err| err.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::async_io::runtime::Runtime;
    use crate::temp_dir::TempDir;
    use std::{env, error};

    #[test]
    fn read_write() -> Result<(), Box<dyn error::Error>> {
        let runtime = Runtime::new(256, 0)?;
        runtime.block_on(async {
            let temp_dir = TempDir::create(env::current_dir()?.join("temp"))?;

            let mut writer = ManifestWriter::create(temp_dir.path().join("manifest"))?;
            writer.write_level_header(0).await?;
            writer
                .write_table(&(String::from("a")..=String::from("b")), "TABLE_1")
                .await?;
            writer
                .write_table(&(String::from("c")..=String::from("d")), "TABLE_2")
                .await?;

            writer.write_level_header(1).await?;

            writer.write_level_header(2).await?;
            writer
                .write_table(&(String::from("e")..=String::from("f")), "TABLE_3")
                .await?;
            writer
                .write_table(&(String::from("g")..=String::from("h")), "TABLE_4")
                .await?;
            writer.sync().await?;

            let mut file = File::open(temp_dir.path().join("manifest"))?;
            file.rewind()?;

            let mut reader = ManifestReader::open(file)?;
            let content = reader.read_all().await?;
            assert_eq!(3, content.len());

            assert_eq!(0, content[0].0);
            assert_eq!(
                vec![
                    Entry::new(
                        1,
                        String::from("TABLE_1"),
                        String::from("a")..=String::from("b")
                    ),
                    Entry::new(
                        2,
                        String::from("TABLE_2"),
                        String::from("c")..=String::from("d")
                    )
                ],
                content[0].1
            );

            assert_eq!(1, content[1].0);
            assert_eq!(Vec::<Entry>::new(), content[1].1);

            assert_eq!(2, content[2].0);
            assert_eq!(
                vec![
                    Entry::new(
                        3,
                        String::from("TABLE_3"),
                        String::from("e")..=String::from("f")
                    ),
                    Entry::new(
                        4,
                        String::from("TABLE_4"),
                        String::from("g")..=String::from("h")
                    )
                ],
                content[2].1
            );

            Ok(())
        })
    }
}
