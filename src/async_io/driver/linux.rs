#![allow(non_upper_case_globals)]
#![allow(non_camel_case_types)]
#![allow(non_snake_case)]

#[cfg(not(rust_analyzer))]
include!(concat!(env!("OUT_DIR"), "/bindings.rs"));

use crate::async_io::driver::{Completion, DriverOS, Task, TaskHandle};
use crate::async_io::slice::{Slice, SliceMut};
use std::collections::VecDeque;
use std::fs::File;
use std::io;
use std::mem::zeroed;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::fd::{AsRawFd, FromRawFd};
use std::ptr::null_mut;
use std::sync::{Arc, Mutex};
use std::time::Duration;
//TODO use provided buffers https://manpages.ubuntu.com/manpages/resolute/man7/io_uring_provided_buffers.7.html

impl From<&io_uring_cqe> for Completion {
    fn from(cqe: &io_uring_cqe) -> Self {
        let task_ptr: *mut Task = cqe.user_data as _;
        let task = unsafe { Box::from_raw(task_ptr) };

        match *task {
            Task::Accept(_, task_handle) => {
                if cqe.res < 0 {
                    return Completion::Accept(
                        Err(io::Error::from_raw_os_error(-cqe.res)),
                        task_handle,
                    );
                }
                let socket = unsafe { TcpStream::from_raw_fd(cqe.res) };
                match socket.peer_addr() {
                    Ok(address) => Completion::Accept(Ok((socket, address)), task_handle),
                    Err(err) => Completion::Accept(Err(err), task_handle),
                }
            }
            Task::Receive(_, slice_mut, task_handle) => {
                if cqe.res < 0 {
                    return Completion::Receive(
                        slice_mut,
                        Err(io::Error::from_raw_os_error(-cqe.res)),
                        task_handle,
                    );
                }
                Completion::Receive(slice_mut, Ok(cqe.res as _), task_handle)
            }
            Task::Send(_, slice, task_handle) => {
                if cqe.res < 0 {
                    return Completion::Send(
                        slice,
                        Err(io::Error::from_raw_os_error(-cqe.res)),
                        task_handle,
                    );
                }

                Completion::Send(slice, Ok(cqe.res as _), task_handle)
            }
            Task::Write(_, slice, task_handle) => {
                if cqe.res < 0 {
                    return Completion::Write(
                        slice,
                        Err(io::Error::from_raw_os_error(-cqe.res)),
                        task_handle,
                    );
                }

                Completion::Write(slice, Ok(cqe.res as _), task_handle)
            }
            Task::Read(_, slice_mut, task_handle) => {
                if cqe.res < 0 {
                    return Completion::Read(
                        slice_mut,
                        Err(io::Error::from_raw_os_error(-cqe.res)),
                        task_handle,
                    );
                }
                Completion::Read(slice_mut, Ok(cqe.res as _), task_handle)
            }
        }
    }
}

pub struct IO {
    ring: io_uring,
    pending: VecDeque<Task>,
    queue_depth: usize,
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
            queue_depth,
        })
    }

    fn flush(&mut self, duration: Duration) -> io::Result<Vec<Completion>> {
        let mut timeout = __kernel_timespec {
            tv_sec: duration.as_secs() as _,
            tv_nsec: duration.subsec_nanos() as _,
        };

        let mut cqes = vec![null_mut(); self.queue_depth];

        let ret = unsafe {
            io_uring_submit_and_wait_timeout(
                &mut self.ring,
                cqes.as_mut_ptr(),
                1,
                &mut timeout as *mut _,
                null_mut(),
            )
        };

        if ret < 0 {
            let error_code = -ret as u32;
            return match error_code {
                ETIME => Ok(Vec::new()),
                _ => Err(io::Error::from_raw_os_error(error_code as _)),
            };
        }

        let cqes_iter = cqes.iter().filter(|&&cqe| cqe as usize != 0);

        let completed = ret as usize;
        let mut completions = Vec::with_capacity(completed);

        for cqe in cqes_iter {
            let result = unsafe { &**cqe };
            let completion = Completion::from(result);
            unsafe { io_uring_cqe_seen(&mut self.ring, *cqe) };
            completions.push(completion);
        }

        Ok(completions)
    }
}

impl DriverOS for IO {
    fn accept(&mut self, listener: TcpListener) -> TaskHandle<io::Result<(TcpStream, SocketAddr)>> {
        let handle = TaskHandle::default();
        let sqe = unsafe { io_uring_get_sqe(&mut self.ring) };
        if sqe.is_null() {
            self.pending
                .push_back(Task::Accept(listener, handle.clone()));
            return handle;
        }

        let fd = listener.as_raw_fd();
        let task_ptr = Box::into_raw(Box::new(Task::Accept(listener, handle.clone())));

        unsafe {
            io_uring_prep_accept(sqe, fd, null_mut(), null_mut(), 0);
            (*sqe).user_data = task_ptr as _;
        }

        handle
    }

    fn send(&mut self, socket: TcpStream, slice: Slice) -> TaskHandle<(io::Result<usize>, Slice)> {
        let handle = TaskHandle::default();
        let sqe = unsafe { io_uring_get_sqe(&mut self.ring) };
        if sqe.is_null() {
            self.pending
                .push_back(Task::Send(socket, slice, handle.clone()));
            return handle;
        }

        let fd = socket.as_raw_fd();
        let slice_len = slice.len();
        let slice_ptr = slice.as_ptr();
        let task_ptr = Box::into_raw(Box::new(Task::Send(socket, slice, handle.clone())));

        unsafe {
            io_uring_prep_send(sqe, fd, slice_ptr as _, slice_len, 0);
            (*sqe).user_data = task_ptr as _;
        }

        handle
    }

    fn receive(
        &mut self,
        socket: TcpStream,
        mut slice_mut: SliceMut,
    ) -> TaskHandle<(io::Result<usize>, SliceMut)> {
        let handle = TaskHandle::default();
        let sqe = unsafe { io_uring_get_sqe(&mut self.ring) };
        if sqe.is_null() {
            self.pending
                .push_back(Task::Receive(socket, slice_mut, handle.clone()));
            return handle;
        }

        let fd = socket.as_raw_fd();
        let slice_ptr = slice_mut.as_mut_ptr();
        let slice_len = slice_mut.len();
        let task_ptr = Box::into_raw(Box::new(Task::Receive(socket, slice_mut, handle.clone())));

        unsafe {
            io_uring_prep_recv(sqe, fd, slice_ptr as _, slice_len, 0);
            (*sqe).user_data = task_ptr as _;
        }

        handle
    }

    fn write(&mut self, file: File, slice: Slice) -> TaskHandle<(io::Result<usize>, Slice)> {
        todo!()
    }

    fn read(&mut self, file: File, slice_mut: SliceMut) -> TaskHandle<(io::Result<usize>, SliceMut)> {
        todo!()
    }

    fn poll(&mut self) -> io::Result<Vec<Completion>> {
        self.poll_timeout(Duration::from_secs(0))
    }

    fn poll_timeout(&mut self, duration: Duration) -> io::Result<Vec<Completion>> {
        self.flush(duration)
    }
}

impl Drop for IO {
    fn drop(&mut self) {
        unsafe { io_uring_queue_exit(&mut self.ring) };
    }
}
