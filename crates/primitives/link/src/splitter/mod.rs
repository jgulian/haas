//! Messages of any size over a link, which carries only packets of at most
//! `MAX_PACKET` bytes. `split` cuts each message into packets, and `join`, at
//! the other end of the link, puts them back together.
//!
//! Note: A message crosses as its length in four big-endian bytes, then that
//! many bytes of msgpack, cut into packets. A message's first packet starts
//! with its length, and no packet has bytes of two messages. `splitter.py` is a
//! guest's side.

#[cfg(test)]
mod tests;

use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::mpsc;

use super::link::{MAX_PACKET, ProtocolViolation};

/// The most bytes of msgpack in one message, which is the most this end holds
/// of a message the other end hasn't sent all of yet.
const MAX_MESSAGE: usize = 16 * 1024 * 1024;

/// Puts each of `messages` on `packets`, a message's packets together and in
/// order, until either is over.
pub async fn split<M: Serialize>(mut messages: mpsc::Receiver<M>, packets: mpsc::Sender<Vec<u8>>) {
    loop {
        let message = tokio::select! {
            message = messages.recv() => message,
            () = packets.closed() => None,
        };
        let Some(message) = message else {
            return;
        };

        for packet in cut(&message) {
            if packets.send(packet).await.is_err() {
                return;
            }
        }
    }
}

pub fn cut<M: Serialize>(message: &M) -> Vec<Vec<u8>> {
    let mut bytes = vec![0; 4];
    rmp_serde::encode::write_named(&mut bytes, message).expect("A message is msgpack");
    let length = bytes.len() - 4;
    assert!(
        length <= MAX_MESSAGE,
        "A message this end sends is at most {MAX_MESSAGE} bytes"
    );
    bytes[..4].copy_from_slice(&(length as u32).to_be_bytes());

    bytes.chunks(MAX_PACKET).map(<[u8]>::to_vec).collect()
}

/// Puts each message the other end's `packets` make on `messages`, until either
/// is over or the other end sends what `split` wouldn't.
pub async fn join<M: DeserializeOwned>(
    mut packets: mpsc::Receiver<Vec<u8>>,
    messages: mpsc::Sender<M>,
) -> Result<(), ProtocolViolation> {
    let mut unjoined = Vec::new();

    while let Some(packet) = packets.recv().await {
        unjoined.extend_from_slice(&packet);
        let Some(message) = take_message(&mut unjoined)? else {
            continue;
        };
        if messages.send(message).await.is_err() {
            return Ok(());
        }
    }

    Ok(())
}

pub fn take_message<M: DeserializeOwned>(
    unjoined: &mut Vec<u8>,
) -> Result<Option<M>, ProtocolViolation> {
    let Some((length, bytes)) = unjoined.split_first_chunk::<4>() else {
        return Err(ProtocolViolation(
            "a message: A first packet without its length",
        ));
    };
    let length = u32::from_be_bytes(*length) as usize;
    if length > MAX_MESSAGE {
        return Err(ProtocolViolation("a message: A length over the limit"));
    }
    if bytes.len() < length {
        return Ok(None);
    }
    if bytes.len() > length {
        return Err(ProtocolViolation(
            "a message: More bytes than its length said",
        ));
    }

    let message = rmp_serde::from_slice(bytes)
        .map_err(|_| ProtocolViolation("a message: Not the expected msgpack"))?;
    unjoined.clear();

    Ok(Some(message))
}
