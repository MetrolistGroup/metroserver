use crate::{
    config::*,
    state::{RoomState, TrackRecord},
};
use bytes::{Buf, Bytes};
use flate2::{Compression, read::MultiGzDecoder, write::GzEncoder};
use prost::{
    DecodeError, Message,
    encoding::{DecodeContext, WireType, decode_key, encode_key, encode_varint, skip_field},
};
use std::{
    io::{Read, Write},
    sync::Arc,
};

pub mod pb {
    include!(concat!(env!("OUT_DIR"), "/listentogether.rs"));
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CodecError {
    TooLarge,
    Invalid,
}

#[derive(Debug)]
pub struct DecodedRequest {
    pub msg_type: String,
    pub payload: Bytes,
    pub request_id: u64,
}
impl DecodedRequest {
    pub fn decode_payload<M: Message + Default>(&self) -> Option<M> {
        M::decode(self.payload.clone()).ok()
    }
    /// Refuses more than `max` entries of a repeated field before prost allocates them.
    pub fn decode_bounded<M: Message + Default>(&self, field: u32, max: usize) -> Option<M> {
        (count_entries(&self.payload, field).ok()? <= max)
            .then(|| self.decode_payload())
            .flatten()
    }
}

fn count_entries(mut payload: &[u8], field: u32) -> Result<usize, DecodeError> {
    let mut count = 0;
    while payload.has_remaining() {
        let (tag, wire_type) = decode_key(&mut payload)?;
        count += usize::from(tag == field);
        skip_field(wire_type, tag, &mut payload, DecodeContext::default())?;
    }
    Ok(count)
}

/// Errors carry the request ID when the envelope itself could be read.
pub fn decode_request(data: Bytes) -> Result<DecodedRequest, (CodecError, u64)> {
    let envelope = pb::Envelope::decode(data).map_err(|_| (CodecError::Invalid, 0))?;
    let fail = |error| Err((error, envelope.request_id));
    if envelope.r#type.len() > MAX_ENVELOPE_TYPE_LENGTH {
        return fail(CodecError::Invalid);
    }
    if envelope.payload.len() > MAX_READ_MESSAGE_SIZE {
        return fail(CodecError::TooLarge);
    }
    let payload = if envelope.compressed {
        let mut decoded = Vec::new();
        let read = MultiGzDecoder::new(envelope.payload.as_ref())
            .take(MAX_DECODED_PAYLOAD_SIZE as u64 + 1)
            .read_to_end(&mut decoded);
        if envelope.payload.is_empty() || read.is_err() {
            return fail(CodecError::Invalid);
        }
        if decoded.len() > MAX_DECODED_PAYLOAD_SIZE {
            return fail(CodecError::TooLarge);
        }
        decoded.into()
    } else {
        envelope.payload
    };
    Ok(DecodedRequest {
        msg_type: envelope.r#type,
        payload,
        request_id: envelope.request_id,
    })
}

fn gzip(payload: &[u8]) -> Option<Vec<u8>> {
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(payload).ok()?;
    let compressed = encoder.finish().ok()?;
    (compressed.len() < payload.len()).then_some(compressed)
}

pub fn encode_envelope(
    msg_type: &str,
    payload: impl Into<Bytes>,
    request_id: u64,
    compress: bool,
) -> Bytes {
    let payload = payload.into();
    let compressed = (compress && payload.len() > COMPRESSION_THRESHOLD)
        .then(|| gzip(&payload))
        .flatten();
    pb::Envelope {
        r#type: msg_type.into(),
        compressed: compressed.is_some(),
        payload: compressed.map_or(payload, Bytes::from),
        request_id,
    }
    .encode_to_vec()
    .into()
}

fn put_message(out: &mut Vec<u8>, field: u32, message: &[u8]) {
    encode_key(field, WireType::LengthDelimited, out);
    encode_varint(message.len() as u64, out);
    out.extend_from_slice(message);
}
fn put_tracks<'a>(
    out: &mut Vec<u8>,
    field: u32,
    tracks: impl IntoIterator<Item = &'a Arc<TrackRecord>>,
) {
    for track in tracks {
        put_message(out, field, track.encoded());
    }
}

// Tracks are stored encoded, so these append them to the message that holds the other fields.

/// `message` leaves its track and queue empty.
pub fn encode_playback(
    message: &pb::PlaybackActionPayload,
    track: Option<&Arc<TrackRecord>>,
    queue: &[Arc<TrackRecord>],
) -> Vec<u8> {
    let mut out = message.encode_to_vec();
    put_tracks(&mut out, 4, track);
    put_tracks(&mut out, 6, queue);
    out
}
pub fn encode_sync_state(state: &RoomState) -> Vec<u8> {
    let mut out = pb::SyncStatePayload {
        is_playing: state.is_playing,
        position: state.position,
        last_update: state.last_update,
        volume: state.volume,
        revision: state.revision,
        queue_title: state.queue_title.clone(),
        ..Default::default()
    }
    .encode_to_vec();
    put_tracks(&mut out, 1, &state.current_track);
    put_tracks(&mut out, 5, state.queue.iter());
    out
}
pub fn encode_room_state(
    room_code: &str,
    host_id: &str,
    users: Vec<pb::UserInfo>,
    state: &RoomState,
) -> Vec<u8> {
    let mut out = pb::RoomState {
        room_code: room_code.into(),
        host_id: host_id.into(),
        users,
        is_playing: state.is_playing,
        position: state.position,
        last_update: state.last_update,
        volume: state.volume,
        revision: state.revision,
        queue_title: state.queue_title.clone(),
        ..Default::default()
    }
    .encode_to_vec();
    put_tracks(&mut out, 4, &state.current_track);
    put_tracks(&mut out, 9, state.queue.iter());
    out
}
pub fn encode_join_approved(message: &pb::JoinApprovedPayload, room_state: &[u8]) -> Vec<u8> {
    let mut out = message.encode_to_vec();
    put_message(&mut out, 4, room_state);
    out
}
pub fn encode_reconnected(message: &pb::ReconnectedPayload, room_state: &[u8]) -> Vec<u8> {
    let mut out = message.encode_to_vec();
    put_message(&mut out, 3, room_state);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn track(id: &str) -> pb::TrackInfo {
        pb::TrackInfo {
            id: id.into(),
            title: format!("Title {id}"),
            artist: "Artist".into(),
            album: "Album".into(),
            duration: 123456,
            thumbnail: "https://example.test/a.jpg".into(),
            suggested_by: "guest".into(),
        }
    }

    #[test]
    fn appended_tracks_match_the_generated_encoding() {
        let queue = [track("a"), track("a"), track("b")];
        let state = RoomState {
            current_track: Some(TrackRecord::new(track("current"))),
            is_playing: true,
            position: 321,
            last_update: 1000,
            volume: 0.12345679,
            queue: queue.iter().cloned().map(TrackRecord::new).collect(),
            revision: u64::MAX,
            queue_title: "Queue".into(),
        };
        let users = vec![pb::UserInfo {
            user_id: "host".into(),
            username: "Alice".into(),
            is_host: true,
            is_connected: true,
        }];
        let expected = pb::RoomState {
            room_code: "ROOM".into(),
            host_id: "host".into(),
            users: users.clone(),
            current_track: Some(track("current")),
            is_playing: true,
            position: 321,
            last_update: 1000,
            volume: 0.12345679,
            queue: queue.to_vec(),
            revision: u64::MAX,
            queue_title: "Queue".into(),
        };
        let room_state = encode_room_state("ROOM", "host", users, &state);
        assert_eq!(
            pb::RoomState::decode(room_state.as_slice()).unwrap(),
            expected
        );
        assert_eq!(
            pb::SyncStatePayload::decode(encode_sync_state(&state).as_slice()).unwrap(),
            pb::SyncStatePayload {
                current_track: expected.current_track.clone(),
                is_playing: true,
                position: 321,
                last_update: 1000,
                queue: queue.to_vec(),
                volume: 0.12345679,
                revision: u64::MAX,
                queue_title: "Queue".into(),
            }
        );
        let mut approved = pb::JoinApprovedPayload {
            room_code: "ROOM".into(),
            user_id: "guest".into(),
            session_token: "token".into(),
            state: None,
        };
        let encoded = encode_join_approved(&approved, &room_state);
        approved.state = Some(expected.clone());
        assert_eq!(
            pb::JoinApprovedPayload::decode(encoded.as_slice()).unwrap(),
            approved
        );
        let mut reconnected = pb::ReconnectedPayload {
            room_code: "ROOM".into(),
            user_id: "host".into(),
            state: None,
            is_host: true,
        };
        let encoded = encode_reconnected(&reconnected, &room_state);
        reconnected.state = Some(expected);
        assert_eq!(
            pb::ReconnectedPayload::decode(encoded.as_slice()).unwrap(),
            reconnected
        );
        let mut playback = pb::PlaybackActionPayload {
            action: "change_track".into(),
            position: -1,
            volume: 0.5,
            revision: u64::MAX,
            origin_user_id: "host".into(),
            ..Default::default()
        };
        let encoded = encode_playback(&playback, state.current_track.as_ref(), &state.queue);
        playback.track_info = Some(track("current"));
        playback.queue = queue.to_vec();
        assert_eq!(
            pb::PlaybackActionPayload::decode(encoded.as_slice()).unwrap(),
            playback
        );
        assert!(encode_sync_state(&RoomState::default()).is_empty());
    }
}
