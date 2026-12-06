use crate::async_io::slice::{AsSlice, AsSliceMut};
use crate::async_io::{ReadAsync, WriteAsync};
use crate::command::Command;
use crate::resp;
use crate::resp::Value;
use std::io;
use std::net::{SocketAddr, TcpStream};
use std::time::Instant;

pub struct Client {
    tcp_stream: TcpStream,
    resp_parser: resp::StreamingParser,
    published: Vec<Value>,
}

impl Client {
    pub fn connect(address: &SocketAddr) -> io::Result<Client> {
        let tcp_stream = TcpStream::connect(&address)?;
        tcp_stream.set_nonblocking(true)?;

        Ok(Client {
            tcp_stream,
            resp_parser: resp::StreamingParser::default(),
            published: Vec::new(),
        })
    }

    pub async fn send(&mut self, command: Command<'_>) -> Result<Value, resp::Error> {
        println!("Sending command to server {}", command);
        let bytes = Vec::from(command);

        let start = Instant::now();

        let (result, _) = self.tcp_stream.write_all_async(bytes.slice(..)).await;
        result?;

        let mut values = self.receive().await?;

        let response = values.pop().unwrap_or(Value::Null); // subscribe and unsubscribe get no response

        println!(
            "Received response from server  bytes duration={:?} {}",
            start.elapsed(),
            response
        );
        Ok(response)
    }

    // TODO add timeout or return an async Receiver
    pub async fn receive(&mut self) -> Result<Vec<Value>, resp::Error> {
        let mut buf = Box::new([0u8; 4096]).slice_mut(..);
        let mut values = Vec::new();
        loop {
            let (n, b) = self.tcp_stream.read_async(buf).await;
            let n = n?;
            buf = b;
            let parsed = self.resp_parser.parse_all(&buf[..n])?;
            values.extend_from_slice(parsed.as_slice());

            if self.resp_parser.is_done() {
                break;
            }
        }

        let values = self.remove_pub_sub_messages(values);

        Ok(values)
    }

    pub async fn send_batch(
        &mut self,
        commands: Vec<Command<'_>>,
    ) -> Result<Vec<Value>, resp::Error> {
        println!("Sending command batch to server {:?}", commands);
        let bytes: Vec<u8> = commands.into_iter().flat_map(Vec::from).collect();
        self.send_raw(bytes).await
    }

    pub async fn send_raw(&mut self, bytes: Vec<u8>) -> Result<Vec<Value>, resp::Error> {
        let bytes = bytes.slice(..);

        let start = Instant::now();

        let (result, _) = self.tcp_stream.write_all_async(bytes.slice(..)).await;
        result?;

        let values = self.receive().await?;

        println!(
            "Received response batch of size {} from server duration={:?} {:?}",
            values.len(),
            start.elapsed(),
            values
        );

        Ok(values)
    }

    fn remove_pub_sub_messages(&mut self, values: Vec<Value>) -> Vec<Value> {
        values
            .into_iter()
            .filter_map(|value| match &value {
                Value::Push(_) => {
                    self.published.push(value);
                    None
                }
                _ => Some(value),
            })
            .collect()
    }

    pub fn published(&mut self) -> Vec<Value> {
        std::mem::take(&mut self.published)
    }
}
