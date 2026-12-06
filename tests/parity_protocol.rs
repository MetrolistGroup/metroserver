use bytes::Bytes;
use flate2::{Compression, write::GzEncoder};
use metroserver::{
    config::*,
    wire::{self, CodecError, DecodedRequest, pb},
};
use prost::Message;
use std::io::Write;

fn hex(value: &str) -> Bytes {
    value
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect::<Vec<_>>()
        .into()
}

fn gzip(value: &[u8]) -> Vec<u8> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(value).unwrap();
    encoder.finish().unwrap()
}

fn envelope(payload: Vec<u8>, compressed: bool) -> Bytes {
    pb::Envelope {
        r#type: "ping".into(),
        payload: payload.into(),
        compressed,
        request_id: 73,
    }
    .encode_to_vec()
    .into()
}

// Generated with Go MessageCodec.EncodeReply at 4b80b06, then decoded by that codec.
const GO_PING: &str = "0a0470696e67120d0885ffffffffffffffff01100720ffffffffffffffffff01";
const GO_PLAYBACK: &str = "0a0f706c61796261636b5f616374696f6e12530a0c6368616e67655f747261636b1202696418ffffffffffffffffff01220e0a0269641203e99baa2880b89929320b0a02696412056669727374320c0a02696412067365636f6e6445cdcccc3d502a6001700920ac02";
const GO_GZIP: &str = "0a0d6a6f696e5f72656a656374656412201f8b08000000000000ffe26a6029cf2c4a1dc523170306006ee3fa1e030200001801204d";
const GO_THRESHOLD_101: &str = "0a0d6a6f696e5f72656a6563746564122f1f8b08000000000000ff04c03101000000c2a0df9a9620fed8010000000000000000000000d000f8a6b2b56500000018012002";
// Rust encode_envelope output, verified by Go MessageCodec.DecodeRequest and proto.Unmarshal.
const RUST_GZIP: &str = "0a0d6a6f696e5f72656a656374656412201f8b0800000000000003e36a6029cf2c4a1dc54523360c006ee3fa1e030200001801204d";

#[test]
fn go_ping_signed_int64_and_uint64_max_round_trip() {
    let request = wire::decode_request(hex(GO_PING)).unwrap();
    assert_eq!(request.msg_type, "ping");
    assert_eq!(request.request_id, u64::MAX);
    let ping: pb::PingPayload = request.decode_payload().unwrap();
    assert_eq!((ping.client_time, ping.sequence), (-123, 7));
    assert_eq!(
        wire::encode_envelope("ping", ping.encode_to_vec(), u64::MAX, false),
        hex(GO_PING)
    );
}

#[test]
fn go_playback_preserves_float32_unicode_duplicates_and_additive_fields() {
    let request = wire::decode_request(hex(GO_PLAYBACK)).unwrap();
    assert_eq!(request.request_id, 300);
    let payload = request.decode_playback_action().unwrap();
    assert_eq!(payload.action, "change_track");
    assert_eq!(payload.position, -1);
    assert_eq!(payload.volume.to_bits(), 0.1_f32.to_bits());
    assert_eq!(payload.track_info.as_ref().unwrap().title, "雪");
    assert_eq!(
        payload.track_info.as_ref().unwrap().duration,
        MAX_TRACK_DURATION
    );
    assert_eq!(
        payload
            .queue
            .iter()
            .map(|t| t.id.as_str())
            .collect::<Vec<_>>(),
        ["id", "id"]
    );
    assert_eq!(
        (
            payload.revision,
            payload.host_sequence,
            payload.replace_queue
        ),
        (42, 9, true)
    );
    assert_eq!(
        wire::encode_envelope("playback_action", payload.encode_to_vec(), 300, false),
        hex(GO_PLAYBACK)
    );
}

#[test]
fn go_ping_state_hash_is_uint32_varint_and_position_is_signed_int64() {
    let bytes = hex("0a0470696e671218180128ffffffffffffffffff0130d2093801408184b1bf0b200a");
    let request = wire::decode_request(bytes.clone()).unwrap();
    let p: pb::PingPayload = request.decode_payload().unwrap();
    assert!(p.has_position);
    assert!(p.has_state_hash);
    assert_eq!(p.position, -1);
    assert_eq!(p.position_captured_at_server_time, 1234);
    assert_eq!(p.state_hash, 0xb7ec4201);
    assert_eq!(request.request_id, 10);
    assert_eq!(
        wire::encode_envelope("ping", p.encode_to_vec(), 10, false),
        bytes
    );
}

#[test]
fn go_gzip_decodes_without_negotiation_and_rust_reencodes_same_message() {
    let request = wire::decode_request(hex(GO_GZIP)).unwrap();
    assert_eq!(request.request_id, 77);
    let payload: pb::JoinRejectedPayload = request.decode_payload().unwrap();
    assert_eq!(payload.reason, "wire".repeat(128));
    let encoded = wire::encode_envelope(&request.msg_type, payload.encode_to_vec(), 77, true);
    let verified = wire::decode_request(hex(RUST_GZIP)).unwrap();
    assert_eq!(verified.payload, request.payload);
    assert_eq!(verified.request_id, 77);
    assert!(pb::Envelope::decode(encoded.clone()).unwrap().compressed);
    assert_eq!(
        wire::decode_request(encoded).unwrap().payload,
        request.payload
    );
}

#[test]
fn compression_is_strictly_above_100_serialized_bytes() {
    for (length, compressed) in [(0, false), (98, false), (99, true)] {
        let payload = pb::JoinRejectedPayload {
            reason: "x".repeat(length),
        }
        .encode_to_vec();
        assert_eq!(payload.len(), if length == 0 { 0 } else { length + 2 });
        let encoded = wire::encode_envelope("join_rejected", &payload, 2, true);
        let decoded = pb::Envelope::decode(encoded.clone()).unwrap();
        assert_eq!(
            decoded.compressed,
            compressed,
            "serialized length {}",
            payload.len()
        );
        assert_eq!(
            wire::decode_request(encoded).unwrap().payload.as_ref(),
            payload
        );
        assert!(
            !pb::Envelope::decode(wire::encode_envelope("join_rejected", &payload, 2, false))
                .unwrap()
                .compressed
        );
    }
    let go = wire::decode_request(hex(GO_THRESHOLD_101)).unwrap();
    assert_eq!(go.payload.len(), 101);
    assert_eq!(
        go.decode_payload::<pb::JoinRejectedPayload>()
            .unwrap()
            .reason,
        "x".repeat(99)
    );
    assert_eq!(
        wire::encode_envelope("ack", [], 8, true),
        hex("0a0361636b2008")
    );
}

#[test]
fn incompressible_payload_stays_uncompressed() {
    let mut seed = 0x1234_5678_u32;
    let bytes: Vec<_> = (0..256)
        .map(|_| {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            seed as u8
        })
        .collect();
    assert!(
        !pb::Envelope::decode(wire::encode_envelope("opaque", bytes, 0, true))
            .unwrap()
            .compressed
    );
}

#[test]
fn envelope_size_type_defaults_and_request_id_error_boundaries() {
    assert!(matches!(
        wire::decode_request(Bytes::new()),
        Err(CodecError::InvalidMessage { request_id: 0 })
    ));
    for malformed in [vec![0xff], vec![0x0a, 0xff], vec![0], vec![0x0a, 1, 0xff]] {
        assert!(matches!(
            wire::decode_request(malformed.into()),
            Err(CodecError::InvalidMessage { request_id: 0 })
        ));
    }
    for (length, valid) in [(64, true), (65, false)] {
        let result =
            wire::decode_request(wire::encode_envelope(&"x".repeat(length), [], 93, false));
        assert_eq!(result.is_ok(), valid);
        if let Err(error) = result {
            assert_eq!(error.request_id(), 93);
        }
    }
    for (length, valid) in [
        (MAX_READ_MESSAGE_SIZE, true),
        (MAX_READ_MESSAGE_SIZE + 1, false),
    ] {
        let result = wire::decode_request(envelope(vec![0; length], false));
        assert_eq!(result.is_ok(), valid);
        if let Err(error) = result {
            assert_eq!(error, CodecError::MessageTooLarge { request_id: 73 });
        }
    }
    let empty_type = wire::decode_request(hex("2001")).unwrap();
    assert!(empty_type.msg_type.is_empty());
    let defaults = wire::decode_request(wire::encode_envelope("ping", [], 0, false))
        .unwrap()
        .decode_payload::<pb::PingPayload>()
        .unwrap();
    assert_eq!(defaults, pb::PingPayload::default());
}

#[test]
fn unknown_fields_and_duplicate_scalar_last_value_match_protobuf() {
    let mut encoded = hex(GO_PING).to_vec();
    encoded.extend_from_slice(&[0x0a, 4, b'p', b'o', b'n', b'g', 0x98, 6, 1]);
    let request = wire::decode_request(encoded.into()).unwrap();
    assert_eq!(request.msg_type, "pong");
    assert_eq!(request.request_id, u64::MAX);
}

#[test]
fn gzip_members_share_one_inclusive_decompression_budget() {
    for length in [
        MAX_DECODED_PAYLOAD_SIZE - 1,
        MAX_DECODED_PAYLOAD_SIZE,
        MAX_DECODED_PAYLOAD_SIZE + 1,
    ] {
        let first = length / 2;
        let mut bytes = gzip(&vec![b'a'; first]);
        bytes.extend(gzip(&vec![b'b'; length - first]));
        let result = wire::decode_request(envelope(bytes, true));
        if length <= MAX_DECODED_PAYLOAD_SIZE {
            let payload = result.unwrap().payload;
            assert_eq!(payload.len(), length);
            assert_eq!(payload[first - 1], b'a');
            assert_eq!(payload[first], b'b');
        } else {
            assert_eq!(
                result.unwrap_err(),
                CodecError::MessageTooLarge { request_id: 73 }
            );
        }
    }
}

#[test]
fn gzip_rejects_bad_headers_checksum_truncation_and_trailing_data_like_go() {
    let valid = gzip(&[8, 123]);
    let mut bad_crc = valid.clone();
    let trailer = bad_crc.len() - 8;
    bad_crc[trailer] ^= 1;
    let mut invalid = vec![
        vec![],
        vec![0x1f, 0x8b],
        vec![0; 20],
        bad_crc,
        valid[..valid.len() - 1].to_vec(),
    ];
    // These suffixes were also rejected by Go's MessageCodec.Decode.
    for tail in [&[0][..], &[0, 0], &[1], &[0x1f, 0x8b]] {
        let mut bytes = valid.clone();
        bytes.extend_from_slice(tail);
        invalid.push(bytes);
    }
    let mut bad_second_member = valid;
    bad_second_member.extend(gzip(&[16, 7]));
    let last = bad_second_member.len() - 8;
    bad_second_member[last] ^= 1;
    invalid.push(bad_second_member);
    for bytes in invalid {
        assert_eq!(
            wire::decode_request(envelope(bytes, true)).unwrap_err(),
            CodecError::InvalidMessage { request_id: 73 }
        );
    }
}

#[test]
fn compression_bomb_is_rejected_before_full_output_is_allocated() {
    let bomb = gzip(&vec![0; MAX_DECODED_PAYLOAD_SIZE * 4]);
    assert!(bomb.len() < MAX_READ_MESSAGE_SIZE);
    assert_eq!(
        wire::decode_request(envelope(bomb, true)).unwrap_err(),
        CodecError::MessageTooLarge { request_id: 73 }
    );
}

#[test]
fn cardinality_counts_even_empty_and_invalid_entries_before_prost_decode() {
    for count in [MAX_QUEUE_INPUT_SIZE, MAX_QUEUE_INPUT_SIZE + 1] {
        let bytes = [0x32, 0].repeat(count);
        let request = DecodedRequest {
            msg_type: "playback_action".into(),
            payload: bytes.into(),
            request_id: 29,
        };
        if count == MAX_QUEUE_INPUT_SIZE {
            assert_eq!(request.decode_playback_action().unwrap().queue.len(), count);
        } else {
            assert_eq!(
                request.decode_playback_action().unwrap_err(),
                CodecError::InvalidPayload { request_id: 29 }
            );
        }
    }
    for count in [MAX_CLIENT_FEATURES, MAX_CLIENT_FEATURES + 1] {
        let request = DecodedRequest {
            msg_type: "client_capabilities".into(),
            payload: [0x22, 0].repeat(count).into(),
            request_id: 31,
        };
        assert_eq!(
            request.decode_client_capabilities().is_ok(),
            count == MAX_CLIENT_FEATURES
        );
    }
    for length in [64, 65] {
        let request = DecodedRequest {
            msg_type: "client_capabilities".into(),
            payload: pb::ClientCapabilities {
                features: vec!["x".repeat(length)],
                ..Default::default()
            }
            .encode_to_vec()
            .into(),
            request_id: 31,
        };
        assert_eq!(request.decode_client_capabilities().is_ok(), length == 64);
    }
}

#[test]
fn malformed_wire_tags_lengths_varints_and_groups_are_rejected() {
    for bytes in [
        vec![0],
        vec![0x32],
        vec![0x32, 3, 0],
        vec![0x32, 0x80],
        vec![0x36],
        vec![0x37],
        vec![0x80; 11],
        vec![0x09, 0],
        vec![0x0d, 0],
        vec![0x0b, 0x14],
    ] {
        assert!(
            wire::count_playback_queue_entries(&bytes).is_err(),
            "{bytes:x?}"
        );
        assert!(
            wire::count_capabilities_features(&bytes).is_err(),
            "{bytes:x?}"
        );
    }
}

#[test]
fn both_go_fuzz_seed_corpora_and_bounded_mutations_never_panic() {
    let payload = pb::PlaybackActionPayload {
        action: "change_track".into(),
        track_info: Some(pb::TrackInfo {
            id: "track".into(),
            title: "Track".into(),
            duration: 1000,
            ..Default::default()
        }),
        ..Default::default()
    }
    .encode_to_vec();
    let ping = wire::encode_envelope(
        "ping",
        pb::PingPayload {
            client_time: 123,
            sequence: 7,
            ..Default::default()
        }
        .encode_to_vec(),
        0,
        true,
    );
    for seed in [
        vec![],
        vec![0xff],
        ping.to_vec(),
        hex(GO_PING).to_vec(),
        payload,
    ] {
        for offset in 0..=seed.len() {
            for byte in [0, 0x0a, 0x32, 0x80, 0xff] {
                let mut data = seed.clone();
                data.insert(offset, byte);
                let _ = wire::decode_request(data.clone().into());
                let request = DecodedRequest {
                    msg_type: "playback_action".into(),
                    payload: data.into(),
                    request_id: 0,
                };
                let _ = request.decode_playback_action();
                let _ = request.decode_client_capabilities();
            }
        }
        let _ = wire::decode_request(seed.clone().into());
        let _ = DecodedRequest {
            msg_type: "playback_action".into(),
            payload: seed.into(),
            request_id: 0,
        }
        .decode_playback_action();
    }
}

#[test]
fn nested_unknown_groups_do_not_count_toward_top_level_repeated_cardinality() {
    let mut group = vec![0x7b];
    group.extend([0x32, 0].repeat(MAX_QUEUE_INPUT_SIZE + 1));
    group.extend([0x22, 0].repeat(MAX_CLIENT_FEATURES + 1));
    group.push(0x7c);
    assert_eq!(wire::count_playback_queue_entries(&group).unwrap(), 0);
    assert_eq!(wire::count_capabilities_features(&group).unwrap(), 0);
    let request = DecodedRequest {
        msg_type: "playback_action".into(),
        payload: group.into(),
        request_id: 0,
    };
    assert!(request.decode_playback_action().unwrap().queue.is_empty());
}

fn nested_groups(depth: usize) -> Vec<u8> {
    std::iter::repeat_n(0x7b, depth)
        .chain(std::iter::repeat_n(0x7c, depth))
        .collect()
}

#[test]
#[ignore = "Confirmed parity bug: Go accepts 101 unknown groups; Prost's default recursion limit rejects them"]
fn go_accepts_101_nested_unknown_groups_in_envelope() {
    let mut envelope = wire::encode_envelope("ping", [8, 123, 16, 7], 23, false).to_vec();
    envelope.extend(nested_groups(101));
    let request = wire::decode_request(envelope.into())
        .expect("Go MessageCodec.DecodeRequest accepts this envelope and preserves request ID 23");
    assert_eq!(request.request_id, 23);
    assert_eq!(
        request
            .decode_payload::<pb::PingPayload>()
            .unwrap()
            .client_time,
        123
    );
}

#[test]
#[ignore = "Confirmed parity bug: Go accepts 101 unknown groups; Prost's default recursion limit rejects them"]
fn go_accepts_101_nested_unknown_groups_in_playback_payload() {
    let request = DecodedRequest {
        msg_type: "playback_action".into(),
        payload: nested_groups(101).into(),
        request_id: 23,
    };
    assert_eq!(
        wire::count_playback_queue_entries(&request.payload).unwrap(),
        0
    );
    assert_eq!(
        request
            .decode_playback_action()
            .expect("Go fromProtoMessage accepts this empty playback payload"),
        pb::PlaybackActionPayload::default()
    );
}
