use crate::async_io::slice::{AsSlice, AsSliceMut, Slice, SliceMut};
use std::fs::File;
use std::io;
use std::io::Read;
use std::net::{SocketAddr, TcpStream};

pub mod buf;
pub mod driver;
pub mod fs;
pub mod mpsc;
pub mod mutex;
pub mod net;
pub mod runtime;
pub mod select;
pub mod slice;

pub trait AcceptAsync {
    fn accept_async(&self)
    -> impl Future<Output = io::Result<(TcpStream, SocketAddr)>> + use<Self>;
}

pub trait ReadAsync {
    fn read_async(
        &mut self,
        slice_mut: SliceMut,
    ) -> impl Future<Output = (io::Result<usize>, SliceMut)> + use<Self>;

    fn read_exact_async(
        &mut self,
        mut slice_mut: SliceMut,
    ) -> impl Future<Output = (io::Result<()>, SliceMut)> {
        async move {
            let initial_range = slice_mut.range();

            while !slice_mut.is_empty() {
                let (result, b) = self.read_async(slice_mut).await;
                slice_mut = b;
                match result {
                    Ok(0) => {
                        return (
                            Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "Reached unexpected EOF",
                            )),
                            slice_mut.into_inner().slice_mut(initial_range),
                        );
                    }
                    Ok(n) => slice_mut = slice_mut.slice_mut(n..),
                    Err(e) => return (Err(e), slice_mut.into_inner().slice_mut(initial_range)),
                }
            }

            (Ok(()), slice_mut.into_inner().slice_mut(initial_range))
        }
    }
}

pub trait WriteAsync {
    fn write_async(
        &mut self,
        slice: Slice,
    ) -> impl Future<Output = (io::Result<usize>, Slice)> + use<Self>;

    fn write_all_async(
        &mut self,
        mut slice: Slice,
    ) -> impl Future<Output = (io::Result<()>, Slice)> + use<'_, Self> {
        async move {
            let initial_range = slice.range();
            while !slice.is_empty() {
                let (result, b) = self.write_async(slice).await;
                slice = b;
                match result {
                    Ok(0) => {
                        return (
                            Err(io::Error::new(
                                io::ErrorKind::WriteZero,
                                "failed to write whole buffer",
                            )),
                            slice,
                        );
                    }
                    Ok(n) => slice = slice.slice(n..),
                    Err(e) => return (Err(e), slice.into_inner().slice(initial_range)),
                }
            }

            (Ok(()), slice.into_inner().slice(initial_range))
        }
    }
}

pub trait SyncFileAsync {
    fn sync_all_async(&mut self) -> impl Future<Output = io::Result<()>> + use<Self>;
    fn sync_data_async(&mut self) -> impl Future<Output = io::Result<()>> + use<Self>;
}
