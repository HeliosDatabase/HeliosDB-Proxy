#![no_main]

use bytes::BytesMut;
use heliosdb_proxy::protocol::{parse_shard_error_frame, ProtocolCodec};
use heliosdb_proxy::sharding::extractor::{parse_pg_bind_payload, parse_pg_parse_payload};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let codec = ProtocolCodec::with_max_size(64 * 1024);

    let mut startup_v32 = BytesMut::from(data);
    let _ = codec.decode_startup_packet(&mut startup_v32);

    let mut startup_legacy = BytesMut::from(data);
    let _ = codec.decode_startup(&mut startup_legacy);

    let mut msg_buf = BytesMut::from(data);
    while let Ok(Some(_)) = codec.decode_message(&mut msg_buf) {}

    let _ = parse_shard_error_frame(data);
    let _ = parse_pg_parse_payload(data);
    let _ = parse_pg_bind_payload(data, &[]);
});
