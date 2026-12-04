use didis::async_io::runtime::{Runtime, TaskHandle, spawn};
use didis::client::Client;
use didis::command::{Command, OverwriteRule};
use didis::resp::Value;
use didis::server::{BUFFER_SIZE, Server, ServerHandle};
use didis::{dictionary, logger, resp};
use log::Level;
use std::net::SocketAddr;
use std::ops::AddAssign;
use std::str::FromStr;
use std::sync::{LazyLock, Mutex, Once};

static INIT: Once = Once::new();

fn initialize() {
    INIT.call_once(|| {
        let _ = logger::init(Level::Info); // returns err when logger is already initialized, can be ignored
    });
}

static PORT: LazyLock<Mutex<u64>> = LazyLock::new(|| Mutex::new(10000));

fn next_port() -> u64 {
    let mut guard = PORT.lock().unwrap();
    guard.add_assign(1);
    *guard
}

async fn launch_server() -> (
    SocketAddr,
    ServerHandle,
    TaskHandle<Result<(), dictionary::Error>>,
) {
    let address = SocketAddr::from_str(format!("127.0.0.1:{}", next_port()).as_str()).unwrap();
    let mut server = Server::new(address);
    let mut server_handle = server.handle();

    let task_handle = spawn(async move {
        println!("Server launched");
        server.run().await?;

        println!("Server closed");
        Ok(())
    });

    server_handle.wait_until_listening().await.unwrap();

    (address, server_handle, task_handle)
}

#[test]
fn set_value() -> Result<(), Box<dyn std::error::Error>> {
    initialize();

    let runtime = Runtime::new(256, 0)?;
    runtime.block_on(async {
        let (address, server_handle, task_handle) = launch_server().await;

        println!("Connecting to server on {}", address);
        let mut client = Client::connect(&address)?;

        let get_cmd = Command::Get("Key");
        let response = client.send(get_cmd).await?;

        assert_eq!(Value::Null, response);

        let set_cmd = Command::Set {
            key: "Key",
            value: "Value",
            overwrite_rule: None,
            get: false,
            expire_rule: None,
        };
        let response = client.send(set_cmd).await?;
        assert_eq!(Value::ok(), response);

        let get_cmd = Command::Get("Key");
        let response = client.send(get_cmd).await?;
        assert_eq!(Value::BulkString(String::from("Value")), response);

        let get_cmd = Command::Exists(vec!["Key"]);
        let response = client.send(get_cmd).await?;
        assert_eq!(Value::Integer(1), response);

        let get_cmd = Command::Delete(vec!["Key"]);
        let response = client.send(get_cmd).await?;
        assert_eq!(Value::Integer(1), response);

        server_handle.stop();
        task_handle.await?;

        Ok(())
    })
}
#[test]
fn set_value_batch() -> Result<(), Box<dyn std::error::Error>> {
    initialize();

    let runtime = Runtime::new(256, 0)?;
    runtime.block_on(async {
        let (address, server_handle, task_handle) = launch_server().await;

        println!("Connecting to server on {}", address);
        let mut client = Client::connect(&address)?;

        let cmd_batch = vec![
            Command::Set {
                key: "Key1",
                value: "Value1",
                overwrite_rule: None,
                get: false,
                expire_rule: None,
            },
            Command::Set {
                key: "Key2",
                value: "Value2",
                overwrite_rule: None,
                get: false,
                expire_rule: None,
            },
            Command::Get("Key1"),
            Command::Get("Key2"),
            Command::Set {
                key: "Key1",
                value: "should not be applied",
                overwrite_rule: Some(OverwriteRule::NotExists),
                get: true,
                expire_rule: None,
            },
            Command::Set {
                key: "Key2",
                value: "Value2 updated",
                overwrite_rule: None,
                get: true,
                expire_rule: None,
            },
            Command::Get("Key2"),
        ];
        let response = client.send_batch(cmd_batch).await?;
        assert_eq!(7, response.len());
        assert_eq!(Value::ok(), response[0]);
        assert_eq!(Value::ok(), response[1]);
        assert_eq!(Value::BulkString(String::from("Value1")), response[2]);
        assert_eq!(Value::BulkString(String::from("Value2")), response[3]);
        assert_eq!(Value::Null, response[4]);
        assert_eq!(Value::BulkString(String::from("Value2")), response[5]);
        assert_eq!(
            Value::BulkString(String::from("Value2 updated")),
            response[6]
        );

        server_handle.stop();
        task_handle.await?;

        Ok(())
    })
}

#[test]
fn invalid_command_does_not_ruin_batch() -> Result<(), Box<dyn std::error::Error>> {
    initialize();

    let runtime = Runtime::new(256, 0)?;
    runtime.block_on(async {
        let (address, server_handle, task_handle) = launch_server().await;

        println!("Connecting to server on {}", address);
        let mut client = Client::connect(&address)?;

        let mut bytes = Vec::new();
        bytes.extend_from_slice(
            &Command::Set {
                key: "Key1",
                value: "Value1",
                overwrite_rule: None,
                get: false,
                expire_rule: None,
            }
            .to_bytes(),
        );

        bytes.extend_from_slice(
            &Command::Set {
                key: "Key2",
                value: "Value2",
                overwrite_rule: None,
                get: false,
                expire_rule: None,
            }
            .to_bytes(),
        );

        bytes.extend_from_slice(&Command::Get("Key1").to_bytes());
        bytes.extend_from_slice(
            &resp::Reference::Array(vec![resp::Reference::BulkString("invalid")]).to_bytes(),
        );

        bytes.extend_from_slice(&Command::Get("Key2").to_bytes());

        bytes.extend_from_slice(
            &Command::Set {
                key: "Key1",
                value: "should not be applied",
                overwrite_rule: Some(OverwriteRule::NotExists),
                get: true,
                expire_rule: None,
            }
            .to_bytes(),
        );

        bytes.extend_from_slice(
            &Command::Set {
                key: "Key2",
                value: "Value2 updated",
                overwrite_rule: None,
                get: true,
                expire_rule: None,
            }
            .to_bytes(),
        );

        bytes.extend_from_slice(&Command::Get("Key2").to_bytes());

        let response = client.send_raw(bytes).await?;
        assert_eq!(8, response.len());
        assert_eq!(Value::ok(), response[0]);
        assert_eq!(Value::ok(), response[1]);
        assert_eq!(Value::BulkString(String::from("Value1")), response[2]);
        assert_eq!(Value::SimpleError(String::from("Command invalid is unknown")), response[3]);
        assert_eq!(Value::BulkString(String::from("Value2")), response[4]);
        assert_eq!(Value::Null, response[5]);
        assert_eq!(Value::BulkString(String::from("Value2")), response[6]);
        assert_eq!(
            Value::BulkString(String::from("Value2 updated")),
            response[7]
        );

        server_handle.stop();
        task_handle.await?;

        Ok(())
    })
}

#[test]
fn set_large_value() -> Result<(), Box<dyn std::error::Error>> {
    initialize();

    let runtime = Runtime::new(256, 0)?;
    runtime.block_on(async {
        let (address, server_handle, task_handle) = launch_server().await;

        println!("Connecting to server on {}", address);
        let mut client = Client::connect(&address)?;

        let get_cmd = Command::Get("Key");
        let response = client.send(get_cmd).await?;

        assert_eq!(Value::Null, response);

        let mut large_value = String::new();
        for i in 0..BUFFER_SIZE * 1000 {
            large_value.push(char::from_digit((i % 10) as u32, 10).unwrap())
        }

        let set_cmd = Command::Set {
            key: "Key",
            value: large_value.as_str(),
            overwrite_rule: None,
            get: false,
            expire_rule: None,
        };
        let response = client.send(set_cmd).await?;
        assert_eq!(Value::ok(), response);

        let get_cmd = Command::Get("Key");
        let response = client.send(get_cmd).await?;
        assert_eq!(Value::BulkString(large_value), response);

        server_handle.stop();
        task_handle.await?;

        Ok(())
    })
}

//TODO test sometimes blocks between send unsubscribe and receive message
#[test]
fn publish_message() -> Result<(), Box<dyn std::error::Error>> {
    initialize();

    let runtime = Runtime::new(256, 0)?;
    runtime.block_on(async {
        let (address, server_handle, task_handle) = launch_server().await;

        println!("Connecting to server on {}", address);
        let mut client = Client::connect(&address)?;

        let subscribe_cmd = Command::Subscribe(vec!["first", "second"]);
        let response = client.send(subscribe_cmd).await?;
        assert_eq!(Value::Null, response);

        let response = client.receive().await?;
        assert!(response.is_empty());

        let published = client.published();
        assert_eq!(2, published.len());
        assert_eq!(
            Value::Push(vec![
                Value::BulkString(String::from("subscribe")),
                Value::BulkString(String::from("first")),
                Value::Integer(1),
            ]),
            published[0]
        );
        assert_eq!(
            Value::Push(vec![
                Value::BulkString(String::from("subscribe")),
                Value::BulkString(String::from("second")),
                Value::Integer(2),
            ]),
            published[1]
        );

        let publish_cmd = Command::Publish {
            channel: "first",
            message: "hello first",
        };
        let response = client.send(publish_cmd).await?;
        assert_eq!(Value::Integer(1), response);

        client.receive().await?;

        let published = client.published();
        assert_eq!(1, published.len());
        assert_eq!(
            Value::Push(vec![
                Value::BulkString(String::from("message")),
                Value::BulkString(String::from("first")),
                Value::BulkString(String::from("hello first")),
            ]),
            published[0]
        );

        let unsubscribe_cmd = Command::Unsubscribe(vec!["first", "second"]);
        let response = client.send(unsubscribe_cmd).await?;
        assert_eq!(Value::Null, response);

        client.receive().await?;

        let published = client.published();
        assert_eq!(2, published.len());
        assert_eq!(
            Value::Push(vec![
                Value::BulkString(String::from("unsubscribe")),
                Value::BulkString(String::from("first")),
                Value::Integer(1),
            ]),
            published[0]
        );
        assert_eq!(
            Value::Push(vec![
                Value::BulkString(String::from("unsubscribe")),
                Value::BulkString(String::from("second")),
                Value::Integer(0),
            ]),
            published[1]
        );

        server_handle.stop();
        task_handle.await?;

        Ok(())
    })
}

#[test]
fn increment_value() -> Result<(), Box<dyn std::error::Error>> {
    initialize();

    let runtime = Runtime::new(256, 0)?;
    runtime.block_on(async {
        let (address, server_handle, task_handle) = launch_server().await;

        println!("Connecting to server on {}", address);
        let mut client = Client::connect(&address)?;

        let get_cmd = Command::Get("Key");
        let response = client.send(get_cmd).await?;

        assert_eq!(Value::Null, response);

        let incr_cmd = Command::Increment("Key");
        let response = client.send(incr_cmd).await?;
        assert_eq!(Value::Integer(1), response);

        let decr_cmd = Command::Decrement("Key");
        let response = client.send(decr_cmd).await?;
        assert_eq!(Value::Integer(0), response);

        let incr_cmd = Command::IncrementBy("Key", 5);
        let response = client.send(incr_cmd).await?;
        assert_eq!(Value::Integer(5), response);

        let decr_cmd = Command::DecrementBy("Key", 5);
        let response = client.send(decr_cmd).await?;
        assert_eq!(Value::Integer(0), response);

        let set_cmd = Command::Set {
            key: "faulty",
            value: "Value",
            overwrite_rule: None,
            get: false,
            expire_rule: None,
        };
        let response = client.send(set_cmd).await?;
        assert_eq!(Value::ok(), response);

        let incr_faulty_key_cmd = Command::Increment("faulty");
        let response = client.send(incr_faulty_key_cmd).await?;
        assert_eq!(
            Value::SimpleError(String::from("value is not an integer or out of range")),
            response
        );

        server_handle.stop();
        task_handle.await?;

        Ok(())
    })
}

#[test]
fn list() -> Result<(), Box<dyn std::error::Error>> {
    initialize();

    let runtime = Runtime::new(256, 0)?;
    runtime.block_on(async {
        let (address, server_handle, task_handle) = launch_server().await;

        println!("Connecting to server on {}", address);
        let mut client = Client::connect(&address)?;

        let get_cmd = Command::Get("Key");
        let response = client.send(get_cmd).await?;

        assert_eq!(Value::Null, response);

        let lpush_cmd = Command::LeftPush("Key", vec!["first", "second"]);
        let response = client.send(lpush_cmd).await?;
        assert_eq!(Value::Integer(2), response);

        let lrange_cmd = Command::ListRange("Key", 0, -1);
        let response = client.send(lrange_cmd).await?;
        assert_eq!(
            Value::Array(vec![
                Value::BulkString(String::from("second")),
                Value::BulkString(String::from("first")),
            ]),
            response
        );

        let rpush_cmd = Command::RightPush("Key", vec!["third", "fourth"]);
        let response = client.send(rpush_cmd).await?;
        assert_eq!(Value::Integer(4), response);

        let lrange_cmd = Command::ListRange("Key", 0, -1);
        let response = client.send(lrange_cmd).await?;
        assert_eq!(
            Value::Array(vec![
                Value::BulkString(String::from("second")),
                Value::BulkString(String::from("first")),
                Value::BulkString(String::from("third")),
                Value::BulkString(String::from("fourth")),
            ]),
            response
        );

        let lrange_cmd = Command::ListRange("Key", 1, 0);
        let response = client.send(lrange_cmd).await?;
        assert_eq!(Value::Array(vec![]), response);

        let lrange_cmd = Command::ListRange("Key", -2, -1);
        let response = client.send(lrange_cmd).await?;
        assert_eq!(
            Value::Array(vec![
                Value::BulkString(String::from("third")),
                Value::BulkString(String::from("fourth")),
            ]),
            response
        );

        let lrange_cmd = Command::ListRange("Key", 0, 0);
        let response = client.send(lrange_cmd).await?;
        assert_eq!(
            Value::Array(vec![Value::BulkString(String::from("second")),]),
            response
        );

        let lrange_cmd = Command::ListRange("Key", -4, 3);
        let response = client.send(lrange_cmd).await?;
        assert_eq!(
            Value::Array(vec![
                Value::BulkString(String::from("second")),
                Value::BulkString(String::from("first")),
                Value::BulkString(String::from("third")),
                Value::BulkString(String::from("fourth")),
            ]),
            response
        );

        let lrange_cmd = Command::ListRange("Key", -100, 100);
        let response = client.send(lrange_cmd).await?;
        assert_eq!(
            Value::Array(vec![
                Value::BulkString(String::from("second")),
                Value::BulkString(String::from("first")),
                Value::BulkString(String::from("third")),
                Value::BulkString(String::from("fourth")),
            ]),
            response
        );

        server_handle.stop();
        task_handle.await?;

        Ok(())
    })
}
