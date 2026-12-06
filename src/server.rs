use crate::async_io::buf::BufWriter;
use crate::async_io::mpsc::{Receiver, Sender, channel};
use crate::async_io::runtime::{acquire_buffer, return_buffer, spawn};
use crate::async_io::select::{
    SelectResult, SelectTripleResult, select_triple, select_without_drop,
};
use crate::async_io::slice::{AsSlice, AsSliceMut, SliceMut};
use crate::async_io::{AcceptAsync, ReadAsync, WriteAsync};
use crate::command::Error;
use crate::controller::Controller;
use crate::pubsub::Message;
use crate::resp::{Serializer, ValOrRef, Value};
use crate::{command, dictionary, resp};
use log::{debug, error, info, trace, warn};
use std::io::Cursor;
use std::net::{TcpListener, TcpStream};
use std::sync::mpsc::{RecvError, SendError};
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime};
use std::{
    collections::HashMap,
    fs,
    io::{self},
    mem,
    net::SocketAddr,
};

pub const BUFFER_SIZE: usize = 4096;

pub struct Server {
    address: SocketAddr,
    connections: Arc<Mutex<HashMap<u64, Sender<SliceMut>>>>,
    stop_sender: Sender<()>,
    stop_receiver: Receiver<()>,
    is_listening_sender: Option<Sender<()>>,
    id_counter: u64,
}

impl Server {
    pub fn new(address: SocketAddr) -> Self {
        let (stop_sender, stop_receiver) = channel();

        Self {
            address,
            connections: Default::default(),
            is_listening_sender: None,
            stop_sender,
            stop_receiver,
            id_counter: 0,
        }
    }

    pub async fn run(&mut self) -> Result<(), dictionary::Error> {
        let (mut controller, pub_sub_receiver) = Controller::new(SystemTime::now());

        if fs::exists("save.rdb")? {
            info!("Loading save.rdb file");
            if let Err(err) = controller.restore_from_snapshot("save.rdb") {
                error!("Failed to restore database from save.rdb {err}");
                return Err(err);
            }

            info!("Restored database from save.rdb");
        }

        info!("Server starts listening on {}", self.address);

        let listener = TcpListener::bind(self.address)?;
        listener.set_nonblocking(true)?;

        if let Some(sender) = self.is_listening_sender.as_ref()
            && let Err(err) = sender.send(())
        {
            warn!("Could not signal observers that server is listening: {err}");
        }

        let (command_sender, command_receiver) = channel::<(u64, SliceMut)>();

        let mut command_handler = CommandHandler {
            receiver: command_receiver,
            controller,
            incomplete: HashMap::new(),
            connections: self.connections.clone(),
        };
        spawn(async move {
            command_handler.run().await;
            info!("Stopped command handler");
        });

        loop {
            match select_triple(
                listener.accept_async(),
                self.stop_receiver.recv(),
                pub_sub_receiver.recv(),
            )
            .await
            {
                SelectTripleResult::A(accept_result) => {
                    let (stream, address) = accept_result?;
                    let client_id = self.id_counter;
                    self.id_counter += 1;
                    info!("New client connected with id {}", client_id);

                    let (sender, receiver) = channel();
                    self.connections.lock().unwrap().insert(client_id, sender);
                    let buf_writer = BufWriter::new(stream.try_clone()?);
                    let mut connection = ConnectionHandler {
                        client_id,
                        receiver,
                        buf_writer,
                        stream,
                        command_sender: command_sender.clone(),
                        address,
                    };

                    spawn(async move {
                        match connection.serve().await {
                            Ok(()) => {
                                info!("Closed connection {:?}", address);
                            }
                            Err(err) => {
                                info!("Connection closed due to error {err}");
                            }
                        }
                    });
                }
                SelectTripleResult::B(Err(RecvError)) => {
                    warn!("server handle got dropped");
                }
                SelectTripleResult::B(Ok(())) => {
                    break;
                }
                SelectTripleResult::C(Err(RecvError)) => {
                    warn!("pub sub sender got dropped");
                }
                SelectTripleResult::C(Ok(message)) => {
                    // TODO check if this can be moved to the command handler thread
                    self.publish_messages(message).await;
                }
            };

            // TODO should this be part of the controller?
            // let result = self.controller.lock().unwrap().do_jobs();
            // if let Err(err) = result {
            //     warn!("Job failed {err}");
            // }
        }

        info!("Server stopped");

        Ok(())
    }

    pub fn handle(&mut self) -> ServerHandle {
        let (tx, rx) = channel();
        self.is_listening_sender = Some(tx);

        ServerHandle {
            is_listening: false,
            is_listening_receiver: rx,
            stop_sender: self.stop_sender.clone(),
        }
    }

    async fn publish_messages(&mut self, message: Message) {
        for receiver_id in &message.receivers {
            if let Some(connection) = self.connections.lock().unwrap().get_mut(receiver_id) {
                let _ = connection.send(message.value.clone().to_bytes().slice_mut(..)); // receiver might have disconnected already
            }
        }
    }
}

pub struct ServerHandle {
    stop_sender: Sender<()>,
    is_listening: bool,
    is_listening_receiver: Receiver<()>,
}

impl ServerHandle {
    pub async fn wait_until_listening(&mut self) -> Result<(), RecvError> {
        if self.is_listening {
            return Ok(());
        }

        self.is_listening_receiver.recv().await?;
        self.is_listening = true;

        Ok(())
    }

    pub fn stop(&self) {
        self.stop_sender.send(()).unwrap(); // TODO requires receiver to be Send check if the pattern makes sense
    }
}

struct CommandHandler {
    receiver: Receiver<(u64, SliceMut)>,
    controller: Controller,
    incomplete: HashMap<u64, Vec<u8>>,
    connections: Arc<Mutex<HashMap<u64, Sender<SliceMut>>>>,
}

impl CommandHandler {
    async fn run(&mut self) {
        let mut buffer_out = acquire_buffer();

        'outer: while let Ok((sender_id, slice_mut)) = self.receiver.recv().await {
            let mut slice_mut = match self.incomplete.remove(&sender_id) {
                Some(mut buf) => {
                    buf.extend_from_slice(slice_mut.as_ref());
                    return_buffer(slice_mut.into_inner());
                    buf.slice_mut(..)
                }
                None => slice_mut,
            };
            let mut remaining_input = slice_mut.as_ref();
            let mut serializer = Serializer::new(Cursor::new(&mut buffer_out));
            let mut bytes_to_send = 0;

            while !remaining_input.is_empty() {
                let start = Instant::now();

                let result = match command::parse_command(remaining_input) {
                    (Err(Error::Resp(resp::Error::Truncated)), _) => {
                        let remaining_input_len = remaining_input.len();
                        self.store_incomplete(sender_id, slice_mut, remaining_input_len);

                        slice_mut = acquire_buffer().slice_mut(..);
                        break;
                    }
                    other => other,
                };

                let response_value = match result {
                    (Ok(command), position) => {
                        debug!("Received command: {}", command);
                        remaining_input = &remaining_input[position..];

                        match self.controller.handle_command(sender_id, command) {
                            Ok(Some(response_value)) => {
                                debug!("Generated response {response_value}",);
                                Some(response_value)
                            }
                            Ok(None) => None,
                            Err(err) => Some(ValOrRef::Val(Value::SimpleError(err.to_string()))),
                        }
                    }
                    (Err(Error::Resp(err)), _) => {
                        warn!("Received invalid resp: {:?}", err);
                        //TODO close connection after the error has been delivered to the client
                        Some(ValOrRef::Val(Value::SimpleError(err.to_string())))
                    }
                    (Err(err), position) => {
                        warn!("Received faulty command: {:?}", err);
                        remaining_input = &remaining_input[position..];

                        Some(ValOrRef::Val(Value::SimpleError(err.to_string())))
                    }
                };

                debug!("Handling command took {:?}", start.elapsed());

                if let Some(response) = response_value {
                    bytes_to_send += match serializer.write(response.as_ref()) {
                        Ok(n) => n,
                        Err(err) => {
                            self.remove_client(sender_id);
                            warn!("Could not serialize response: {}", err);
                            continue 'outer;
                        }
                    };
                }
            }

            if bytes_to_send == 0 {
                return_buffer(slice_mut.into_inner());
            } else {
                (buffer_out, slice_mut) = (
                    slice_mut.into_inner(),
                    buffer_out.slice_mut(..bytes_to_send as usize),
                );
                if let Err(SendError(slice_mut)) = self.send_response(sender_id, slice_mut) {
                    warn!("Tried to send response to closed connection");
                    return_buffer(slice_mut.into_inner());
                    self.remove_client(sender_id);

                    continue 'outer;
                }
            }
        }

        info!("Closing command handler task");
    }

    fn store_incomplete(&mut self, sender_id: u64, slice_mut: SliceMut, remaining_len: usize) {
        match self.incomplete.get_mut(&sender_id) {
            Some(buf) => {
                let slice_mut_len = slice_mut.len();
                let remaining = slice_mut.slice(slice_mut_len - remaining_len..);
                buf.extend_from_slice(&remaining);
                return_buffer(remaining.into_inner());
            }
            None => {
                let mut buf = slice_mut.into_inner();
                drop(buf.drain(..buf.len() - remaining_len));
                self.incomplete.insert(sender_id, buf);
            }
        }
    }

    fn send_response(
        &self,
        client_id: u64,
        slice_mut: SliceMut,
    ) -> Result<(), SendError<SliceMut>> {
        if let Some(s) = self.connections.lock().unwrap().get(&client_id) {
            s.send(slice_mut)
        } else {
            Err(SendError(slice_mut))
        }
    }

    fn remove_client(&mut self, client_id: u64) {
        self.connections.lock().unwrap().remove(&client_id);
        self.controller.remove_client(&client_id);
        self.incomplete.remove(&client_id);
    }
}

struct ConnectionHandler {
    client_id: u64,
    receiver: Receiver<SliceMut>,
    stream: TcpStream,
    address: SocketAddr,
    buf_writer: BufWriter<TcpStream>,
    command_sender: Sender<(u64, SliceMut)>,
}

impl ConnectionHandler {
    async fn serve(&mut self) -> io::Result<()> {
        let buffer_in = acquire_buffer();

        let mut receive_fut = self.stream.read_async(buffer_in.slice_mut(..));
        let mut pub_sub_fut = self.receiver.recv();

        loop {
            match select_without_drop(receive_fut, pub_sub_fut).await {
                SelectResult::A(((received, mut slice_mut), pending_fut)) => {
                    let received = received?;
                    if received == 0 {
                        return io::Result::Ok(());
                    }

                    debug!(
                        "Received {:?} bytes from client {}",
                        str::from_utf8(&slice_mut.as_ref()[..received]).unwrap(),
                        self.client_id
                    );

                    self.command_sender
                        .send((self.client_id, slice_mut.slice_mut(..received)))
                        .unwrap();

                    let buffer_in = acquire_buffer();
                    receive_fut = self.stream.read_async(buffer_in.slice_mut(..));
                    pub_sub_fut = pending_fut;
                }
                SelectResult::B((slice_mut, pending_fut)) => {
                    pub_sub_fut = self.receiver.recv();
                    receive_fut = pending_fut;

                    let slice_mut = match slice_mut {
                        Ok(value) => value,
                        Err(RecvError) => {
                            warn!("pub sub sender got closed");
                            continue;
                        }
                    };
                    debug!(
                        "Writing {} bytes to client {}",
                        slice_mut.len(),
                        self.client_id
                    );

                    let (result, slice) =
                        self.buf_writer.write_all_async(slice_mut.slice(..)).await;
                    result?;
                    self.buf_writer.flush().await?;

                    return_buffer(slice.into_inner());
                }
            };
        }
    }
}
