#![no_main]
//! Bytes received on a connection: the framing (`read_frame`), then the request (server side) and response (client
//! side) bodies must be refused with an error, never with a panic. Bodies are also decoded directly, without the
//! checksum gate that blind mutation rarely passes.

use libfuzzer_sys::fuzz_target;
use solid_engine_protocol::{read_frame, Request, Response};

const MAX_BODY: usize = 1 << 20;

fuzz_target!(|data: &[u8]| {
    let mut input = data;
    while let Ok(frame) = read_frame(&mut input, MAX_BODY) {
        let _ = Request::decode(frame.msg_type, &frame.body);
        let _ = Response::decode(frame.msg_type, &frame.body);
    }
    if let Some((&msg_type, body)) = data.split_first() {
        let _ = Request::decode(msg_type, body);
        let _ = Response::decode(msg_type, body);
    }
});
