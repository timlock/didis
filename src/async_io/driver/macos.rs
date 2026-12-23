use crate::async_io::driver::{Completion, DriverOS, Operation, OperationHandle};
use crate::async_io::slice::{Slice, SliceMut};
use libc::{
    EVFILT_READ, EVFILT_WRITE,
    EV_ADD, EV_CLEAR, EV_ONESHOT, close, kevent,
    kqueue, time_t, timespec,
};
use std::collections::VecDeque;
use std::ffi::c_void;
use std::fs::File;
use std::io;
use std::io::{Read, Write};
use std::mem::zeroed;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::fd::AsRawFd;
use std::os::raw::c_int;
use std::time::Duration;

impl From<Operation> for Completion {
    fn from(value: Operation) -> Self {
        match value {
            Operation::Accept(socket, handle) => {
                let result = socket.accept();
                Completion::Accept(result, handle)
            }
            Operation::Receive(mut socket, mut buf, handle) => {
                let n = socket.read(buf.as_mut());
                Completion::Receive(buf, n, handle)
            }
            Operation::Send(mut socket, buf, handle) => {
                let n = socket.write(&buf[..]);
                Completion::Send(buf, n, handle)
            }
            Operation::Write(mut file, slice, handle) => {
                let n = file.write(slice.as_ref());
                Completion::Write(slice, n, handle)
            }
            Operation::Read(mut file, mut slice_mut, handle) => {
                let n = file.read(slice_mut.as_mut());
                Completion::Read(slice_mut, n, handle)
            }
            Operation::SyncAll(file, handle) => Completion::SyncAll(file.sync_all(), handle),
            Operation::SyncData(file, handle) => Completion::SyncData(file.sync_data(), handle),
        }
    }
}

pub struct IO {
    kqueue: c_int,
    pending: VecDeque<kevent>,
    events: Vec<kevent>,
    sync_operations: Vec<Operation>,
}

impl IO {
    pub fn new(queue_depth: usize) -> io::Result<Self> {
        let kqueue = unsafe { kqueue() };
        if kqueue == -1 {
            return Err(io::Error::last_os_error());
        }

        Ok(Self {
            kqueue,
            pending: VecDeque::with_capacity(queue_depth),
            events: unsafe { vec![zeroed(); queue_depth] },
            sync_operations: Vec::new(),
        })
    }

    fn flush(&mut self, changes: usize, duration: Duration) -> io::Result<usize> {
        let events_ptr = self.events.as_mut_ptr();

        let timeout = timespec {
            tv_sec: duration.as_secs() as time_t,
            tv_nsec: duration.subsec_nanos() as time_t,
        };

        let completed_events = unsafe {
            kevent(
                self.kqueue,
                events_ptr,
                changes as c_int,
                events_ptr,
                self.events.len() as c_int,
                &timeout,
            )
        };

        if completed_events < 0 {
            return Err(io::Error::last_os_error());
        }

        Ok(completed_events as usize)
    }

    fn fill_change_list(&mut self) -> usize {
        for i in 0..self.events.len() {
            match self.pending.pop_back() {
                Some(next) => self.events[i] = next,
                None => return i,
            }
        }

        self.events.len()
    }
}

impl DriverOS for IO {
    fn accept(
        &mut self,
        socket: TcpListener,
    ) -> OperationHandle<io::Result<(TcpStream, SocketAddr)>> {
        let handle = OperationHandle::default();
        let fd = socket.as_raw_fd();
        let operation_ptr = Box::into_raw(Box::new(Operation::Accept(socket, handle.clone())));

        let event = kevent {
            ident: fd as usize,
            filter: EVFILT_READ,
            flags: EV_ADD | EV_CLEAR | EV_ONESHOT,
            fflags: 0,
            data: 0,
            udata: operation_ptr as *mut c_void,
        };

        self.pending.push_back(event);
        handle
    }

    fn send(
        &mut self,
        socket: TcpStream,
        buffer: Slice,
    ) -> OperationHandle<(io::Result<usize>, Slice)> {
        let handle = OperationHandle::default();
        let fd = socket.as_raw_fd();
        let operation_ptr =
            Box::into_raw(Box::new(Operation::Send(socket, buffer, handle.clone())));

        let event = kevent {
            ident: fd as usize,
            filter: EVFILT_WRITE,
            flags: EV_ADD | EV_CLEAR | EV_ONESHOT,
            fflags: 0,
            data: 0,
            udata: operation_ptr as *mut c_void,
        };

        self.pending.push_back(event);
        handle
    }

    fn receive(
        &mut self,
        socket: TcpStream,
        buffer: SliceMut,
    ) -> OperationHandle<(io::Result<usize>, SliceMut)> {
        let handle = OperationHandle::default();
        let fd = socket.as_raw_fd();
        let operation_ptr =
            Box::into_raw(Box::new(Operation::Receive(socket, buffer, handle.clone())));

        let event = kevent {
            ident: fd as usize,
            filter: EVFILT_READ,
            flags: EV_ADD | EV_CLEAR | EV_ONESHOT,
            fflags: 0,
            data: 0,
            udata: operation_ptr as *mut c_void,
        };

        self.pending.push_back(event);
        handle
    }

    fn write(&mut self, file: File, buffer: Slice) -> OperationHandle<(io::Result<usize>, Slice)> {
        let handle = OperationHandle::default();
        let operation = Operation::Write(file, buffer, handle.clone());

        // File writes are not supported by kqueue
        // source: https://man.freebsd.org/cgi/man.cgi?query=kqueue
        self.sync_operations.push(operation);

        handle
    }

    fn read(
        &mut self,
        file: File,
        buffer: SliceMut,
    ) -> OperationHandle<(io::Result<usize>, SliceMut)> {
        let handle = OperationHandle::default();
        let operation = Operation::Read(file, buffer, handle.clone());

        // In kqueue a file is considered ready to be read from when the cursor is not at the end of the file
        // which is not useful for this runtime.
        // source: https://man.freebsd.org/cgi/man.cgi?query=kqueue
        self.sync_operations.push(operation);
        handle
    }

    fn sync_all(&mut self, file: File) -> OperationHandle<io::Result<()>> {
        let handle = OperationHandle::default();
        let operation = Operation::SyncAll(file, handle.clone());

        // fsync is not supported by kqueue
        self.sync_operations.push(operation);
        handle
    }

    fn sync_data(&mut self, file: File) -> OperationHandle<io::Result<()>> {
        let handle = OperationHandle::default();
        let operation = Operation::SyncAll(file, handle.clone());

        // fsync is not supported by kqueue
        self.sync_operations.push(operation);
        handle
    }

    fn poll(&mut self) -> io::Result<impl Iterator<Item = Completion>> {
        self.poll_timeout(Duration::from_secs(0))
    }

    fn poll_timeout(&mut self, duration: Duration) -> io::Result<impl Iterator<Item = Completion>> {
        let added_events = self.fill_change_list();
        let timeout = if self.sync_operations.is_empty() {
            duration
        } else {
            Duration::from_millis(0)
        };
        let completed_events = self.flush(added_events, timeout)?;

        let async_results = self.events[..completed_events].iter().map(|event| {
            let operation_ptr = event.udata as *mut Operation;
            let operation = unsafe { Box::from_raw(operation_ptr) };
            Completion::from(*operation)
        });

        let sync_results = self
            .sync_operations
            .drain(..)
            .map(|operation| Completion::from(operation));

        Ok(async_results.chain(sync_results))
    }
}

impl Drop for IO {
    fn drop(&mut self) {
        unsafe { close(self.kqueue) };
    }
}
