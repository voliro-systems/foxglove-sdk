//! Compressed JSON control messages, an opt-in extension to the websocket
//! protocol.
//!
//! The advertisement catalogue is JSON carrying base64 schemas: megabytes on
//! the wire that zlib shrinks about fivefold. The websocket library has no
//! permessage-deflate, and that extension would spend CPU on every data frame
//! as well, so a client asks for exactly this instead with the
//! `json_compression=zlib` query parameter. It is then sent large JSON
//! messages as binary frames: [`COMPRESSED_JSON_OPCODE`] followed by the zlib
//! stream (RFC 1950) of the JSON text. Everything else is sent as usual, and
//! clients that do not ask are unaffected.

use std::io::Write;

use flate2::write::ZlibEncoder;
use flate2::Compression;
use tokio_tungstenite::tungstenite::Message;

/// Query parameter by which a client opts in, and the one value understood.
pub(crate) const JSON_COMPRESSION_PARAM: &str = "json_compression";
pub(crate) const JSON_COMPRESSION_ZLIB: &str = "zlib";

/// Binary opcode of a compressed JSON message. The protocol assigns its
/// opcodes counting up from 1 and is at 5; this one is far from that range.
pub(crate) const COMPRESSED_JSON_OPCODE: u8 = 0xF0;

/// Below this size the frame saved is not worth the client's extra decode
/// step: only catalogue-sized messages are compressed.
const MIN_COMPRESSED_LEN: usize = 4096;

/// Whether [`compress_large_json`] would compress this message.
pub(crate) fn is_large_json(message: &Message) -> bool {
    matches!(message, Message::Text(text) if text.len() >= MIN_COMPRESSED_LEN)
}

/// Returns the compressed form of a large JSON text message, and any other
/// message unchanged.
pub(crate) fn compress_large_json(message: Message) -> Message {
    if !is_large_json(&message) {
        return message;
    }
    let Message::Text(text) = &message else {
        return message;
    };

    let mut frame = Vec::with_capacity(text.len() / 4);
    frame.push(COMPRESSED_JSON_OPCODE);
    let mut encoder = ZlibEncoder::new(frame, Compression::default());
    // Writing into a Vec cannot fail; falling back to the plain message keeps
    // the client served should that ever change.
    if encoder.write_all(text.as_bytes()).is_err() {
        return message;
    }
    match encoder.finish() {
        Ok(frame) => Message::binary(frame),
        Err(_) => message,
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use flate2::read::ZlibDecoder;

    use super::*;

    #[test]
    fn large_json_round_trips_and_shrinks() {
        let json = format!(r#"{{"op":"advertise","schema":"{}"}}"#, "QUJD".repeat(4096));
        let Message::Binary(frame) = compress_large_json(Message::text(json.clone())) else {
            panic!("large JSON must be sent as a binary frame");
        };
        assert_eq!(frame[0], COMPRESSED_JSON_OPCODE);
        assert!(frame.len() < json.len() / 4);

        let mut inflated = String::new();
        ZlibDecoder::new(&frame[1..])
            .read_to_string(&mut inflated)
            .expect("payload is a zlib stream");
        assert_eq!(inflated, json);
    }

    #[test]
    fn small_json_and_binary_pass_through() {
        let small = Message::text(r#"{"op":"status"}"#);
        assert_eq!(compress_large_json(small.clone()), small);

        let binary = Message::binary(vec![1u8; 2 * MIN_COMPRESSED_LEN]);
        assert_eq!(compress_large_json(binary.clone()), binary);
    }
}
