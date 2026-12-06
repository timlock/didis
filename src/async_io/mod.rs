use crate::async_io::slice::{AsSlice, Slice, SliceMut};
use std::io;
use std::net::{SocketAddr, TcpStream};

pub mod buf;
pub mod driver;
pub mod mpsc;
pub mod net;
pub mod runtime;
pub mod slice;
pub mod select;
pub mod mutex;
pub mod fs;

pub trait AcceptAsync {
    fn accept_async(&self) -> impl Future<Output = io::Result<(TcpStream, SocketAddr)>>;
}

pub trait ReadAsync {
    fn read_async(&self, buf: SliceMut) -> impl Future<Output = (io::Result<usize>, SliceMut)>;
}

pub trait WriteAsync {
    fn write_async(&mut self, buf: Slice) -> impl Future<Output = (io::Result<usize>, Slice)>;

    fn write_all_async(&mut self, mut buf: Slice) -> impl Future<Output = (io::Result<()>, Slice)> {
        async move {
            while !buf.is_empty() {
                let (result, b) = self.write_async(buf).await;
                buf = b;
                match result {
                    Ok(0) => {
                        return (
                            Err(io::Error::new(
                                io::ErrorKind::WriteZero,
                                "failed to write whole buffer",
                            )),
                            buf,
                        );
                    }
                    Ok(n) => buf = buf.slice(n..),
                    Err(e) => return (Err(e), buf),
                }
            }

            (Ok(()), buf)
        }
    }
}
