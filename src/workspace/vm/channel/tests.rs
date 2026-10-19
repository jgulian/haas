use std::{
    io::{BufRead, BufReader, Write},
    time::Duration,
};

use anyhow::Result;
use serde_json::{Value, json};
use socket2::{Domain, Socket, Type};
use tokio::sync::mpsc;

use super::Connection;

/// A Unix stream pair: the host's end, non-blocking, and the test's guest end, which waits at
/// most a few seconds for each line.
fn pair() -> Result<(Socket, BufReader<Socket>)> {
    let (host, guest) = Socket::pair(Domain::UNIX, Type::STREAM, None)?;
    host.set_nonblocking(true)?;
    guest.set_read_timeout(Some(Duration::from_secs(5)))?;

    Ok((host, BufReader::new(guest)))
}

fn read(guest: &mut BufReader<Socket>) -> Result<Value> {
    let mut line = String::new();
    guest.read_line(&mut line)?;

    Ok(serde_json::from_str(&line)?)
}

fn write(guest: &mut BufReader<Socket>, line: Value) -> Result<()> {
    guest.get_mut().write_all(format!("{line}\n").as_bytes())?;

    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn unacked_messages_are_resent_whole_after_a_reconnect_and_each_side_gets_them_once()
-> Result<()> {
    let (sockets, accepted) = mpsc::channel(1);
    let connection = Connection::start(accepted);
    let mut end = connection.declare("test");

    let (host, mut guest) = pair()?;
    sockets.send(host).await?;
    write(&mut guest, json!({ "channel": "test" }))?;
    write(&mut guest, json!({ "seq": 0, "ack": 0 }))?;
    assert_eq!(read(&mut guest)?, json!({ "seq": 0, "ack": 0 }));
    end.send(&"one").await?;
    end.send(&"two").await?;
    assert_eq!(
        read(&mut guest)?,
        json!({ "seq": 1, "ack": 0, "body": "one" })
    );
    write(&mut guest, json!({ "seq": 0, "ack": 1 }))?;
    // A line cut off by the connection's end never counts.
    guest.get_mut().write_all(b"{\"seq\": 1, \"ack\"")?;
    drop(guest);

    let (host, mut guest) = pair()?;
    sockets.send(host).await?;
    write(&mut guest, json!({ "channel": "test" }))?;
    write(&mut guest, json!({ "seq": 0, "ack": 1 }))?;
    assert_eq!(read(&mut guest)?, json!({ "seq": 2, "ack": 0 }));
    assert_eq!(
        read(&mut guest)?,
        json!({ "seq": 2, "ack": 0, "body": "two" })
    );

    write(
        &mut guest,
        json!({ "seq": 1, "ack": 2, "body": { "n": 1 } }),
    )?;
    assert_eq!(end.receive::<Value>().await?, json!({ "n": 1 }));
    assert_eq!(read(&mut guest)?, json!({ "seq": 2, "ack": 1 }));

    Ok(())
}
