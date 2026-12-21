#[cfg(target_os = "linux")]
mod linux;

#[cfg(target_os = "linux")]
pub use crate::async_io::driver::linux::*;
use std::fs::File;

#[cfg(target_os = "macos")]
mod macos;

#[cfg(target_os = "macos")]
pub use crate::async_io::driver::macos::*;

use crate::async_io::slice::{Slice, SliceMut};
use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

pub struct Driver {
    inner: IO,
}
impl Driver {
    pub fn new(queue_depth: usize) -> io::Result<Driver> {
        let io = IO::new(queue_depth)?;
        Ok(Driver { inner: io })
    }

    pub fn accept(
        &mut self,
        listener: TcpListener,
    ) -> OperationHandle<io::Result<(TcpStream, SocketAddr)>> {
        self.inner.accept(listener)
    }
    pub fn send(
        &mut self,
        socket: TcpStream,
        slice: Slice,
    ) -> OperationHandle<(io::Result<usize>, Slice)> {
        self.inner.send(socket, slice)
    }

    pub fn receive(
        &mut self,
        socket: TcpStream,
        buffer: SliceMut,
    ) -> OperationHandle<(io::Result<usize>, SliceMut)> {
        self.inner.receive(socket, buffer)
    }

    pub fn write(
        &mut self,
        file: File,
        slice: Slice,
    ) -> OperationHandle<(io::Result<usize>, Slice)> {
        self.inner.write(file, slice)
    }

    pub fn read(
        &mut self,
        file: File,
        buffer: SliceMut,
    ) -> OperationHandle<(io::Result<usize>, SliceMut)> {
        self.inner.read(file, buffer)
    }

    pub fn sync_all(&mut self, file: File) -> OperationHandle<io::Result<()>> {
        self.inner.sync_all(file)
    }

    pub fn sync_data(&mut self, file: File) -> OperationHandle<io::Result<()>> {
        self.inner.sync_data(file)
    }

    pub fn poll(&mut self) -> io::Result<()> {
        let completions = self.inner.poll()?;
        for completion in completions {
            completion.wake();
        }

        Ok(())
    }

    pub fn poll_timeout(&mut self, duration: Duration) -> io::Result<()> {
        let completions = self.inner.poll_timeout(duration)?;
        for completion in completions {
            completion.wake();
        }

        Ok(())
    }
}

pub trait DriverOS {
    fn accept(
        &mut self,
        listener: TcpListener,
    ) -> OperationHandle<io::Result<(TcpStream, SocketAddr)>>;
    fn send(
        &mut self,
        socket: TcpStream,
        slice: Slice,
    ) -> OperationHandle<(io::Result<usize>, Slice)>;
    fn receive(
        &mut self,
        socket: TcpStream,
        slice_mut: SliceMut,
    ) -> OperationHandle<(io::Result<usize>, SliceMut)>;

    fn write(&mut self, file: File, slice: Slice) -> OperationHandle<(io::Result<usize>, Slice)>;

    fn read(
        &mut self,
        file: File,
        slice_mut: SliceMut,
    ) -> OperationHandle<(io::Result<usize>, SliceMut)>;

    fn sync_all(&mut self, file: File) -> OperationHandle<io::Result<()>>;

    fn sync_data(&mut self, file: File) -> OperationHandle<io::Result<()>>;

    fn poll(&mut self) -> io::Result<impl Iterator<Item = Completion>>;
    fn poll_timeout(&mut self, duration: Duration) -> io::Result<impl Iterator<Item = Completion>>;
}

#[derive(Debug)]
pub enum Completion {
    Accept(
        io::Result<(TcpStream, SocketAddr)>,
        OperationHandle<io::Result<(TcpStream, SocketAddr)>>,
    ),
    Send(
        Slice,
        io::Result<usize>,
        OperationHandle<(io::Result<usize>, Slice)>,
    ),
    Receive(
        SliceMut,
        io::Result<usize>,
        OperationHandle<(io::Result<usize>, SliceMut)>,
    ),
    Write(
        Slice,
        io::Result<usize>,
        OperationHandle<(io::Result<usize>, Slice)>,
    ),
    Read(
        SliceMut,
        io::Result<usize>,
        OperationHandle<(io::Result<usize>, SliceMut)>,
    ),
    SyncAll(
        io::Result<()>,
        OperationHandle<io::Result<()>>,
    ),

    SyncData(
        io::Result<()>,
        OperationHandle<io::Result<()>>,
    ),
}

impl Completion {
    pub fn wake(self) {
        match self {
            Completion::Accept(result, handle) => {
                handle.result.lock().unwrap().replace(result);
                handle.waker.lock().unwrap().as_ref().unwrap().wake_by_ref();
            }
            Completion::Send(buf, len, handle) => {
                handle.result.lock().unwrap().replace((len, buf));
                handle.waker.lock().unwrap().as_ref().unwrap().wake_by_ref();
            }
            Completion::Receive(buf, len, handle) => {
                handle.result.lock().unwrap().replace((len, buf));
                handle.waker.lock().unwrap().as_ref().unwrap().wake_by_ref();
            }
            Completion::Write(slice, len, handle) => {
                handle.result.lock().unwrap().replace((len, slice));
                handle.waker.lock().unwrap().as_ref().unwrap().wake_by_ref();
            }
            Completion::Read(slice_mut, len, handle) => {
                handle.result.lock().unwrap().replace((len, slice_mut));
                handle.waker.lock().unwrap().as_ref().unwrap().wake_by_ref();
            }
            Completion::SyncAll(result, handle) => {
                handle.result.lock().unwrap().replace(result);
                handle.waker.lock().unwrap().as_ref().unwrap().wake_by_ref();
            }
            Completion::SyncData(result, handle) => {
                handle.result.lock().unwrap().replace(result);
                handle.waker.lock().unwrap().as_ref().unwrap().wake_by_ref();
            }
        }
    }
}

enum Operation {
    Accept(
        TcpListener,
        OperationHandle<io::Result<(TcpStream, SocketAddr)>>,
    ),
    Send(
        TcpStream,
        Slice,
        OperationHandle<(io::Result<usize>, Slice)>,
    ),
    Receive(
        TcpStream,
        SliceMut,
        OperationHandle<(io::Result<usize>, SliceMut)>,
    ),
    Write(File, Slice, OperationHandle<(io::Result<usize>, Slice)>),
    Read(
        File,
        SliceMut,
        OperationHandle<(io::Result<usize>, SliceMut)>,
    ),
    SyncAll(File, OperationHandle<io::Result<()>>),
    SyncData(File, OperationHandle<io::Result<()>>),
}

#[derive(Debug)]
pub struct OperationHandle<T> {
    result: Arc<Mutex<Option<T>>>,
    waker: Arc<Mutex<Option<Waker>>>,
}

impl<T> Default for OperationHandle<T> {
    fn default() -> Self {
        OperationHandle {
            result: Arc::new(Mutex::new(None)),
            waker: Arc::new(Mutex::new(None)),
        }
    }
}

impl<T> Clone for OperationHandle<T> {
    fn clone(&self) -> Self {
        OperationHandle {
            result: self.result.clone(),
            waker: self.waker.clone(),
        }
    }
}

impl<T> Future for OperationHandle<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let new_waker = cx.waker();
        let mut current_waker = self.waker.lock().unwrap();

        if current_waker
            .as_ref()
            .is_some_and(|current_waker| current_waker.will_wake(new_waker))
            || current_waker.is_none()
        {
            *current_waker = Some(new_waker.clone());
        }

        match self.result.lock().unwrap().take() {
            Some(result) => Poll::Ready(result),
            None => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::async_io::slice::AsSlice;
    use crate::async_io::slice::AsSliceMut;
    use crate::temp_dir::TempDir;
    use std::assert_matches;
    use std::io::{Read, Write};
    use std::net::{SocketAddr, TcpListener, TcpStream};
    use std::str::FromStr;
    use std::time::Duration;
    use std::{env, error, thread};

    #[test]
    fn accept() -> Result<(), Box<dyn error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:8000")?;
        listener.set_nonblocking(true)?;

        let mut io = IO::new(1)?;
        io.accept(listener.try_clone()?);

        let address = SocketAddr::from_str("127.0.0.1:8000")?;
        let handler = thread::spawn(move || {
            println!("Connect to server");
            let result = TcpStream::connect_timeout(&address, Duration::from_secs(5));
            match result {
                Ok(_) => println!("CONNECTED"),
                Err(err) => println!("Could not connect {err}"),
            };
        });

        handler.join().unwrap();

        let results = io.poll()?.collect::<Vec<_>>();
        assert_eq!(1, results.len());

        Ok(())
    }

    #[test]
    fn echo() -> Result<(), Box<dyn error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:8001")?;
        listener.set_nonblocking(true)?;

        let mut io = IO::new(8)?;
        io.accept(listener.try_clone()?);

        let address = SocketAddr::from_str("127.0.0.1:8001")?;
        let handler = thread::spawn(move || {
            eprintln!("Connect to server");
            let mut socket = TcpStream::connect_timeout(&address, Duration::from_secs(5)).unwrap();

            eprintln!("Sending hello to server");
            let sent = b"hello";
            socket.write_all(sent.as_slice()).unwrap();

            eprintln!("Waiting for response from server");
            let mut received = vec![0u8; 5];
            socket.read_exact(received.as_mut_slice()).unwrap();

            eprintln!("Received {:?} from server", received);
            assert_eq!(sent, received.as_slice());
        });

        let mut results = io.poll_timeout(Duration::from_secs(1))?.collect::<Vec<_>>();
        assert_eq!(1, results.len());
        let (socket, _) = match results.remove(0) {
            Completion::Accept(stream, _) => stream?,
            _ => return Err("Should be accept".into()),
        };
        eprintln!("Client connected");

        let buf = Box::new([0u8; 1024]);
        io.receive(socket.try_clone()?, buf.slice_mut(..));
        results = io.poll_timeout(Duration::from_secs(1))?.collect::<Vec<_>>();
        let (buf, len) = match results.remove(0) {
            Completion::Receive(buf, len, _) => (buf, len?),
            _ => return Err("Should be accept".into()),
        };
        eprintln!("Received {len} bytes from client");
        assert_eq!(5, len);
        assert_eq!(b"hello", buf[..5].iter().as_slice());

        let mut buf = Box::new([0u8; 1024]);
        buf[..5].copy_from_slice(b"hello");
        io.send(socket.try_clone()?, buf.slice(..5));
        results = io.poll_timeout(Duration::from_secs(1))?.collect::<Vec<_>>();
        let (_, len) = match results.remove(0) {
            Completion::Send(buf, len, _) => (buf, len?),
            _ => return Err("Should be accept".into()),
        };
        eprintln!("Sent {} bytes to client", len);

        handler.join().unwrap();

        Ok(())
    }

    #[test]
    fn read_write() -> Result<(), Box<dyn error::Error>> {
        let temp_dir = TempDir::create(env::current_dir()?.join("temp"))?;
        let file = File::create_new(temp_dir.path().join("file"))?;

        let content = b"hello file";

        let mut io = IO::new(8)?;
        io.write(file.try_clone()?, content.to_vec().slice(..));

        let mut results = io.poll_timeout(Duration::from_secs(1))?.collect::<Vec<_>>();
        assert_eq!(1, results.len());
        match results.remove(0) {
            Completion::Write(slice, result, _) => {
                assert_eq!(content.len(), result?);
            }
            other => return Err(format!("Exepcted Write got {:?}", other).into()),
        }

        let file = File::open(temp_dir.path().join("file"))?;

        io.read(file.try_clone()?, vec![0u8; content.len()].slice_mut(..));
        let mut results = io
            .poll_timeout(Duration::from_secs(10))?
            .collect::<Vec<_>>();
        assert_eq!(1, results.len());
        match results.remove(0) {
            Completion::Read(slice_mut, result, _) => {
                assert_eq!(content.len(), result?);
                assert_eq!(content, slice_mut.into_inner().as_slice());
            }
            other => return Err(format!("Exepcted Write got {:?}", other).into()),
        }
        Ok(())
    }

    #[test]
    fn batch_multiple_operations() -> Result<(), Box<dyn error::Error>> {
        let temp_dir = TempDir::create(env::current_dir()?.join("temp"))?;
        let file = File::create_new(temp_dir.path().join("file"))?;

        let content = b"hello file";

        let mut io = IO::new(8)?;
        io.write(file.try_clone()?, content.to_vec().slice(..2));
        io.write(file.try_clone()?, content.to_vec().slice(2..4));
        io.write(file.try_clone()?, content.to_vec().slice(4..6));
        io.write(file.try_clone()?, content.to_vec().slice(6..));

        let results = io.poll_timeout(Duration::from_secs(1))?.collect::<Vec<_>>();
        assert_eq!(4, results.len());
        assert_matches!(results[0], Completion::Write(..));
        assert_matches!(results[1], Completion::Write(..));
        assert_matches!(results[2], Completion::Write(..));
        assert_matches!(results[3], Completion::Write(..));

        let file = File::open(temp_dir.path().join("file"))?;

        io.read(file.try_clone()?, vec![0u8; content.len()].slice_mut(..));
        let mut results = io.poll_timeout(Duration::from_secs(1))?.collect::<Vec<_>>();
        assert_eq!(1, results.len());
        match results.remove(0) {
            Completion::Read(slice_mut, result, _) => {
                assert_eq!(content.len(), result?);
                assert_eq!(content, slice_mut.into_inner().as_slice());
            }
            other => return Err(format!("Exepcted Write got {:?}", other).into()),
        }
        Ok(())
    }
}
