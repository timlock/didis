use crate::async_io::runtime::CURRENT;
use crate::async_io::slice::{Slice, SliceMut};
use crate::async_io::{ReadAsync, WriteAsync};
use std::fs::File;
use std::io;

impl ReadAsync for File {
    fn read_async(&self, buf: SliceMut) -> impl Future<Output = (io::Result<usize>, SliceMut)> {
        CURRENT.with_borrow(|ctx| {
            ctx.as_ref()
                .unwrap()
                .driver
                .borrow_mut()
                .read(self.try_clone().unwrap(), buf)
        })
    }
}

impl WriteAsync for File {
    fn write_async(&mut self, buf: Slice) -> impl Future<Output = (io::Result<(usize)>, Slice)> {
        CURRENT.with_borrow(|ctx| {
            ctx.as_ref()
                .unwrap()
                .driver
                .borrow_mut()
                .write(self.try_clone().unwrap(), buf)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::async_io::runtime::Runtime;
    use crate::async_io::slice::{AsSlice, AsSliceMut};
    use crate::temp_dir::TempDir;
    use std::error;
    use std::io::Seek;

    #[test]
    fn read_write() -> Result<(), Box<dyn error::Error>> {
        let runtime = Runtime::new(256, 0)?;
        runtime.block_on(async {

            let temp_dir = TempDir::new()?;

            let mut file = File::create_new(temp_dir.path().join("file"))?;

            let content = b"hello file";

            let (result, slice) = file.write_async(content.to_vec().slice(..)).await;
            assert_eq!(content.len(), result?);

            file.rewind()?;

            let (result, slice_mut) = file
                .read_async(vec![0u8; content.len()].slice_mut(..))
                .await;
            assert_eq!(content.len(), result?);
            assert_eq!(content, &slice_mut[..]);

            Ok(())
        })
    }
}
