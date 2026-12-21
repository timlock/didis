#![allow(non_upper_case_globals)]
#![allow(non_camel_case_types)]
#![allow(non_snake_case)]

#[cfg(not(rust_analyzer))]
include!(concat!(env!("OUT_DIR"), "/bindings.rs"));

use crate::async_io::driver::{Completion, DriverOS, Operation, OperationHandle};
use crate::async_io::slice::{Slice, SliceMut};
use libc::c_uint;
use std::collections::VecDeque;
use std::ffi::c_void;
use std::fs::File;
use std::io;
use std::mem::zeroed;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd};
use std::ptr::null_mut;
use std::time::Duration;
//TODO use provided buffers https://manpages.ubuntu.com/manpages/resolute/man7/io_uring_provided_buffers.7.html

impl From<&io_uring_cqe> for Completion {
    fn from(cqe: &io_uring_cqe) -> Self {
        let operation_ptr: *mut Operation = cqe.user_data as _;
        let operation = unsafe { Box::from_raw(operation_ptr) };

        let result = if cqe.res < 0 {
            Err(io::Error::from_raw_os_error(-cqe.res))
        } else {
            Ok(cqe.res)
        };

        match *operation {
            Operation::Accept(_, operation_handle) => match result {
                Ok(res) => {
                    let socket = unsafe { TcpStream::from_raw_fd(res) };
                    match socket.peer_addr() {
                        Ok(address) => Completion::Accept(Ok((socket, address)), operation_handle),
                        Err(err) => Completion::Accept(Err(err), operation_handle),
                    }
                }
                Err(err) => Completion::Accept(Err(err), operation_handle),
            },
            Operation::Receive(_, slice_mut, operation_handle) => {
                Completion::Receive(slice_mut, result.map(|r| r as usize), operation_handle)
            }
            Operation::Send(_, slice, operation_handle) => {
                Completion::Send(slice, result.map(|r| r as usize), operation_handle)
            }
            Operation::Write(_, slice, operation_handle) => {
                Completion::Write(slice, result.map(|r| r as usize), operation_handle)
            }
            Operation::Read(_, slice_mut, operation_handle) => {
                Completion::Read(slice_mut, result.map(|r| r as usize), operation_handle)
            }
            Operation::SyncAll(_, operation_handle) => {
                Completion::SyncAll(result.map(drop), operation_handle)
            }
            Operation::SyncData(_, operation_handle) => {
                Completion::SyncData(result.map(drop), operation_handle)
            }
        }
    }
}

pub struct IO {
    ring: io_uring,
    pending: VecDeque<Operation>,
    cqe_queue: Vec<*mut io_uring_cqe>,
}

impl IO {
    pub fn new(queue_depth: usize) -> io::Result<Self> {
        let mut ring: io_uring = unsafe { zeroed() };
        let ret = unsafe { io_uring_queue_init(queue_depth as _, &mut ring, 0) };
        if ret < 0 {
            return Err(io::Error::from_raw_os_error(-ret));
        }

        Ok(Self {
            ring,
            pending: Default::default(),
            cqe_queue: vec![null_mut(); queue_depth],
        })
    }

    fn flush(&mut self, duration: Duration) -> io::Result<impl Iterator<Item = Completion>> {
        let mut timeout = __kernel_timespec {
            tv_sec: duration.as_secs() as _,
            tv_nsec: duration.subsec_nanos() as _,
        };

        // TODO check https://unixism.net/loti/tutorial/sq_poll.html
        // TODO check if usage of flags IORING_SETUP_SINGLE_ISSUER|IORING_SETUP_DEFER_TASKRUN is possible https://man7.org/linux/man-pages/man3/io_uring_submit_and_wait_timeout.3.html
        let ret = unsafe {
            io_uring_submit_and_wait_timeout(
                &mut self.ring,
                self.cqe_queue.as_mut_ptr(),
                1,
                &mut timeout as *mut _,
                null_mut(),
            )
        };

        if ret < 0 {
            let error_code = -ret as u32;
            match error_code {
                ETIME => {}
                _ => return Err(io::Error::from_raw_os_error(error_code as _)),
            };
        }

        unsafe {
            io_uring_peek_batch_cqe(
                &mut self.ring,
                self.cqe_queue.as_mut_ptr(),
                self.cqe_queue.len() as c_uint,
            )
        };

        let completions = self
            .cqe_queue
            .iter_mut()
            .filter(|cqe| **cqe as usize != 0)
            .map(|cqe| {
                let result = unsafe { &**cqe };
                let completion = Completion::from(result);

                unsafe { io_uring_cqe_seen(&mut self.ring, *cqe) };
                *cqe = null_mut();

                completion
            });

        Ok(completions)
    }
}

impl DriverOS for IO {
    fn accept(
        &mut self,
        listener: TcpListener,
    ) -> OperationHandle<io::Result<(TcpStream, SocketAddr)>> {
        let fd = listener.as_raw_fd();
        let handle = OperationHandle::default();
        let operation = Operation::Accept(listener, handle.clone());

        let sqe = unsafe { io_uring_get_sqe(&mut self.ring) };
        if sqe.is_null() {
            self.pending.push_back(operation);
            return handle;
        }

        let operation_ptr = Box::into_raw(Box::new(operation));

        unsafe {
            io_uring_prep_accept(sqe, fd, null_mut(), null_mut(), 0);
            (*sqe).user_data = operation_ptr as __u64;
        }

        handle
    }

    fn send(
        &mut self,
        socket: TcpStream,
        slice: Slice,
    ) -> OperationHandle<(io::Result<usize>, Slice)> {
        let fd = socket.as_raw_fd();
        let slice_len = slice.len();
        let slice_ptr = slice.as_ptr();
        let handle = OperationHandle::default();
        let operation = Operation::Send(socket, slice, handle.clone());

        let sqe = unsafe { io_uring_get_sqe(&mut self.ring) };
        if sqe.is_null() {
            self.pending.push_back(operation);
            return handle;
        }

        let operation_ptr = Box::into_raw(Box::new(operation));

        unsafe {
            io_uring_prep_send(sqe, fd, slice_ptr as *const c_void, slice_len, 0);
            (*sqe).user_data = operation_ptr as __u64;
        }

        handle
    }

    fn receive(
        &mut self,
        socket: TcpStream,
        mut slice_mut: SliceMut,
    ) -> OperationHandle<(io::Result<usize>, SliceMut)> {
        let fd = socket.as_raw_fd();
        let slice_ptr = slice_mut.as_mut_ptr();
        let slice_len = slice_mut.len();
        let handle = OperationHandle::default();
        let operation = Operation::Receive(socket, slice_mut, handle.clone());

        let sqe = unsafe { io_uring_get_sqe(&mut self.ring) };
        if sqe.is_null() {
            self.pending.push_back(operation);
            return handle;
        }

        let operation_ptr = Box::into_raw(Box::new(operation));

        unsafe {
            io_uring_prep_recv(sqe, fd, slice_ptr as *mut c_void, slice_len, 0);
            (*sqe).user_data = operation_ptr as __u64;
        }

        handle
    }

    fn write(&mut self, file: File, slice: Slice) -> OperationHandle<(io::Result<usize>, Slice)> {
        let fd = file.as_raw_fd();
        let slice_len = slice.len();
        let slice_ptr = slice.as_ptr();
        let handle = OperationHandle::default();
        let operation = Operation::Write(file, slice, handle.clone());

        let sqe = unsafe { io_uring_get_sqe(&mut self.ring) };
        if sqe.is_null() {
            self.pending.push_back(operation);
            return handle;
        }

        let operation_ptr = Box::into_raw(Box::new(operation));

        unsafe {
            io_uring_prep_write(
                sqe,
                fd,
                slice_ptr as *const c_void,
                slice_len as c_uint,
                __u64::MAX, //TODO check if a configurable offset parameter would be helpful
            );
            (*sqe).user_data = operation_ptr as __u64;
        }

        handle
    }

    fn read(
        &mut self,
        file: File,
        mut slice_mut: SliceMut,
    ) -> OperationHandle<(io::Result<usize>, SliceMut)> {
        let handle = OperationHandle::default();
        let fd = file.as_raw_fd();
        let slice_ptr = slice_mut.as_mut_ptr();
        let slice_len = slice_mut.len();
        let operation = Operation::Read(file, slice_mut, handle.clone());

        let sqe = unsafe { io_uring_get_sqe(&mut self.ring) };
        if sqe.is_null() {
            self.pending.push_back(operation);
            return handle;
        }

        let operation_ptr = Box::into_raw(Box::new(operation));

        unsafe {
            io_uring_prep_read(
                sqe,
                fd,
                slice_ptr as *mut c_void,
                slice_len as c_uint,
                __u64::MAX, //TODO check if a configurable offset parameter would be helpful
            );
            (*sqe).user_data = operation_ptr as __u64;
        }

        handle
    }

    fn sync_all(&mut self, file: File) -> OperationHandle<io::Result<()>> {
        let handle = OperationHandle::default();
        let fd = file.as_raw_fd();
        let operation = Operation::SyncAll(file, handle.clone());

        let sqe = unsafe { io_uring_get_sqe(&mut self.ring) };
        if sqe.is_null() {
            self.pending.push_back(operation);
            return handle;
        }

        let operation_ptr = Box::into_raw(Box::new(operation));

        unsafe {
            io_uring_prep_fsync(sqe, fd, 0);
            (*sqe).user_data = operation_ptr as __u64;
        }

        handle
    }



    fn sync_data(&mut self, file: File) -> OperationHandle<io::Result<()>> {
        let handle = OperationHandle::default();
        let fd = file.as_raw_fd();
        let operation = Operation::SyncAll(file, handle.clone());

        let sqe = unsafe { io_uring_get_sqe(&mut self.ring) };
        if sqe.is_null() {
            self.pending.push_back(operation);
            return handle;
        }

        let operation_ptr = Box::into_raw(Box::new(operation));

        unsafe {
            io_uring_prep_fsync(sqe, fd, IORING_FSYNC_DATASYNC);
            (*sqe).user_data = operation_ptr as __u64;
        }

        handle
    }

    fn poll(&mut self) -> io::Result<impl Iterator<Item = Completion>> {
        self.poll_timeout(Duration::from_secs(0))
    }

    fn poll_timeout(&mut self, duration: Duration) -> io::Result<impl Iterator<Item = Completion>> {
        self.flush(duration)
    }
}

impl Drop for IO {
    fn drop(&mut self) {
        unsafe { io_uring_queue_exit(&mut self.ring) };
    }
}
