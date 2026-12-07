use crate::{
    config::*,
    model::{QueueRecord, RoomState, Suggestion, TrackRecord},
};
use bytes::{BufMut, Bytes, BytesMut};
use flate2::{Compress, Compression, FlushCompress, Status, read::MultiGzDecoder};
use prost::Message;
use std::{cell::RefCell, fmt, io::Read, sync::Arc};

pub mod pb {
    include!(concat!(env!("OUT_DIR"), "/listentogether.rs"));
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CodecError {
    MessageTooLarge { request_id: u64 },
    InvalidMessage { request_id: u64 },
    InvalidPayload { request_id: u64 },
}
impl CodecError {
    pub fn request_id(&self) -> u64 {
        match *self {
            Self::MessageTooLarge { request_id }
            | Self::InvalidMessage { request_id }
            | Self::InvalidPayload { request_id } => request_id,
        }
    }
    fn invalid_payload() -> Self {
        Self::InvalidPayload { request_id: 0 }
    }
    fn with_request_id(self, request_id: u64) -> Self {
        match self {
            Self::MessageTooLarge { .. } => Self::MessageTooLarge { request_id },
            Self::InvalidMessage { .. } => Self::InvalidMessage { request_id },
            Self::InvalidPayload { .. } => Self::InvalidPayload { request_id },
        }
    }
}
impl fmt::Display for CodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::MessageTooLarge { .. } => "message too large",
            Self::InvalidMessage { .. } => "invalid message",
            Self::InvalidPayload { .. } => "invalid payload",
        })
    }
}
impl std::error::Error for CodecError {}

#[derive(Debug)]
pub struct DecodedRequest {
    pub msg_type: String,
    pub payload: Bytes,
    pub request_id: u64,
}
impl DecodedRequest {
    pub fn decode_payload<M: Message + Default>(&self) -> Result<M, CodecError> {
        M::decode(self.payload.clone()).map_err(|_| CodecError::InvalidPayload {
            request_id: self.request_id,
        })
    }
    // Playback authorization must happen before this allocates track objects.
    pub fn decode_playback_action(&self) -> Result<pb::PlaybackActionPayload, CodecError> {
        count_playback_queue_entries(&self.payload)
            .map_err(|e| e.with_request_id(self.request_id))?;
        self.decode_payload()
    }
    pub fn decode_client_capabilities(&self) -> Result<pb::ClientCapabilities, CodecError> {
        count_capabilities_features(&self.payload)
            .map_err(|e| e.with_request_id(self.request_id))?;
        let payload: pb::ClientCapabilities = self.decode_payload()?;
        if payload
            .features
            .iter()
            .any(|f| f.len() > MAX_FEATURE_NAME_LENGTH)
        {
            return Err(CodecError::InvalidPayload {
                request_id: self.request_id,
            });
        }
        Ok(payload)
    }
}

pub fn decode_request(data: Bytes) -> Result<DecodedRequest, CodecError> {
    let invalid = || CodecError::InvalidMessage { request_id: 0 };
    if data.is_empty() {
        return Err(invalid());
    }
    let envelope = pb::Envelope::decode(data).map_err(|_| invalid())?;
    let request_id = envelope.request_id;
    if envelope.r#type.len() > MAX_ENVELOPE_TYPE_LENGTH {
        return Err(CodecError::InvalidMessage { request_id });
    }
    if envelope.payload.len() > MAX_READ_MESSAGE_SIZE {
        return Err(CodecError::MessageTooLarge { request_id });
    }
    let payload = if envelope.compressed {
        if envelope.payload.is_empty() {
            return Err(CodecError::InvalidMessage { request_id });
        }
        let mut reader = MultiGzDecoder::new(envelope.payload.as_ref())
            .take((MAX_DECODED_PAYLOAD_SIZE + 1) as u64);
        let mut out = Vec::new();
        reader
            .read_to_end(&mut out)
            .map_err(|_| CodecError::InvalidMessage { request_id })?;
        if out.len() > MAX_DECODED_PAYLOAD_SIZE {
            return Err(CodecError::MessageTooLarge { request_id });
        }
        Bytes::from(out)
    } else {
        envelope.payload
    };
    Ok(DecodedRequest {
        msg_type: envelope.r#type,
        payload,
        request_id,
    })
}

#[derive(Default, Debug)]
pub(crate) struct PingReport<'a> {
    pub client_time: i64,
    pub sequence: u64,
    pub has_position: bool,
    pub track_id: &'a str,
    pub position: i64,
    pub captured_at: i64,
    pub has_state_hash: bool,
    pub state_hash: u32,
}

// Uncommon protobuf layouts use the general decoder, including unknown fields and groups.
pub(crate) fn borrow_ping(data: &[u8]) -> Option<(PingReport<'_>, u64)> {
    fn fields<'a>(
        data: &'a [u8],
        mut visit: impl FnMut(u64, u64, &'a [u8]) -> Option<()>,
    ) -> Option<()> {
        let mut cursor = 0;
        let mut seen = 0u16;
        while cursor < data.len() {
            let tag = read_varint(data, &mut cursor).ok()?;
            let field = tag >> 3;
            if !(1..=8).contains(&field) || seen & (1 << field) != 0 {
                return None;
            }
            seen |= 1 << field;
            match tag & 7 {
                0 => visit(tag, read_varint(data, &mut cursor).ok()?, &[])?,
                2 => {
                    let len = usize::try_from(read_varint(data, &mut cursor).ok()?).ok()?;
                    let end = cursor.checked_add(len)?;
                    visit(tag, 0, data.get(cursor..end)?)?;
                    cursor = end;
                }
                _ => return None,
            }
        }
        Some(())
    }
    let mut kind = &[][..];
    let mut payload = &[][..];
    let mut request_id = 0;
    fields(data, |tag, value, bytes| {
        match tag {
            10 => kind = bytes,
            18 => payload = bytes,
            24 if value == 0 => {}
            32 => request_id = value,
            _ => return None,
        }
        Some(())
    })?;
    if kind != b"ping" {
        return None;
    }
    let mut ping = PingReport::default();
    fields(payload, |tag, value, bytes| {
        match tag {
            8 => ping.client_time = value as i64,
            16 => ping.sequence = value,
            24 => ping.has_position = value != 0,
            34 => ping.track_id = std::str::from_utf8(bytes).ok()?,
            40 => ping.position = value as i64,
            48 => ping.captured_at = value as i64,
            56 => ping.has_state_hash = value != 0,
            64 => ping.state_hash = value as u32,
            _ => return None,
        }
        Some(())
    })?;
    Some((ping, request_id))
}

pub(crate) fn pong_frame(pong: &pb::PongPayload, request_id: u64, out: &mut [u8; 128]) -> usize {
    let payload_len = pong.encoded_len();
    let mut cursor = 2;
    out[cursor..cursor + 8].copy_from_slice(&[
        10,
        4,
        b'p',
        b'o',
        b'n',
        b'g',
        18,
        payload_len as u8,
    ]);
    cursor += 8;
    pong.encode(&mut &mut out[cursor..cursor + payload_len])
        .expect("pong fits stack buffer");
    cursor += payload_len;
    if request_id != 0 {
        out[cursor] = 32;
        cursor += 1;
        let mut value = request_id;
        while value >= 128 {
            out[cursor] = value as u8 | 128;
            cursor += 1;
            value >>= 7;
        }
        out[cursor] = value as u8;
        cursor += 1;
    }
    out[0] = 0x82;
    out[1] = (cursor - 2) as u8;
    cursor
}

#[derive(Default)]
struct Scratch {
    payload: BytesMut,
    envelope: BytesMut,
    gzip: Vec<u8>,
    compressor: Option<Compress>,
}
thread_local! { static SCRATCH: RefCell<Scratch> = RefCell::new(Scratch::default()); }

fn encode_payload(build: impl FnOnce(&mut BytesMut)) -> Bytes {
    SCRATCH.with(|cell| {
        let mut scratch = cell.borrow_mut();
        scratch.payload.clear();
        build(&mut scratch.payload);
        Bytes::copy_from_slice(&scratch.payload)
    })
}
fn encode_generated<M: Message>(payload: &M) -> Bytes {
    encode_payload(|out| payload.encode(out).expect("BytesMut has growable capacity"))
}

pub fn encode_envelope(
    msg_type: &str,
    payload_bytes: impl AsRef<[u8]>,
    request_id: u64,
    compress_enabled: bool,
) -> Bytes {
    let payload = payload_bytes.as_ref();
    SCRATCH.with(|cell| {
        let Scratch {
            envelope,
            gzip,
            compressor,
            ..
        } = &mut *cell.borrow_mut();
        let mut compressed = false;
        if compress_enabled && payload.len() > COMPRESSION_THRESHOLD {
            let compressor =
                compressor.get_or_insert_with(|| Compress::new_gzip(Compression::default(), 15));
            compressor.reset();
            gzip.clear();
            gzip.reserve(payload.len().saturating_add(128));
            loop {
                let before_in = compressor.total_in();
                let before_out = compressor.total_out();
                match compressor.compress_vec(
                    &payload[before_in as usize..],
                    gzip,
                    FlushCompress::Finish,
                ) {
                    Ok(Status::StreamEnd) => {
                        compressed = gzip.len() < payload.len();
                        break;
                    }
                    Ok(_) => {
                        if gzip.len() >= payload.len() {
                            break;
                        }
                        if compressor.total_in() == before_in
                            && compressor.total_out() == before_out
                        {
                            gzip.reserve(8192);
                        }
                    }
                    Err(_) => break,
                }
            }
        }
        envelope.clear();
        put_string(envelope, 1, msg_type);
        let bytes = if compressed { gzip.as_slice() } else { payload };
        if !bytes.is_empty() {
            put_message(envelope, 2, bytes);
        }
        if compressed {
            put_varint(envelope, 3, 1);
        }
        if request_id != 0 {
            put_varint(envelope, 4, request_id);
        }
        Bytes::copy_from_slice(envelope)
    })
}

fn varint(out: &mut BytesMut, mut value: u64) {
    while value >= 0x80 {
        out.put_u8(value as u8 | 0x80);
        value >>= 7;
    }
    out.put_u8(value as u8);
}
fn put_varint(out: &mut BytesMut, field: u32, value: u64) {
    varint(out, u64::from(field) << 3);
    varint(out, value);
}
fn put_string(out: &mut BytesMut, field: u32, value: &str) {
    if !value.is_empty() {
        put_message(out, field, value.as_bytes());
    }
}
pub(crate) fn put_message(out: &mut BytesMut, field: u32, value: &[u8]) {
    varint(out, (u64::from(field) << 3) | 2);
    varint(out, value.len() as u64);
    out.extend_from_slice(value);
}

#[derive(Clone, Debug, Default)]
pub struct PlaybackAction {
    pub action: String,
    pub track_id: String,
    pub position: i64,
    pub track_info: Option<Arc<TrackRecord>>,
    pub insert_next: bool,
    // None retains Go's nil queue distinction for policy rewriting.
    pub queue: Option<Arc<QueueRecord>>,
    pub queue_title: String,
    pub volume: f64,
    pub server_time: i64,
    pub revision: u64,
    pub captured_at_server_time: i64,
    pub replace_queue: bool,
    pub origin_user_id: String,
    pub host_sequence: u64,
}
pub fn encode_playback_action(p: &PlaybackAction) -> Bytes {
    let scalar = pb::PlaybackActionPayload {
        action: p.action.clone(),
        track_id: p.track_id.clone(),
        position: p.position,
        track_info: None,
        insert_next: p.insert_next,
        queue: Vec::new(),
        queue_title: p.queue_title.clone(),
        volume: p.volume as f32,
        server_time: p.server_time,
        revision: p.revision,
        captured_at_server_time: p.captured_at_server_time,
        replace_queue: p.replace_queue,
        origin_user_id: p.origin_user_id.clone(),
        host_sequence: p.host_sequence,
    };
    encode_payload(|out| {
        scalar.encode(&mut *out).unwrap();
        if let Some(track) = &p.track_info {
            put_message(out, 4, track.encoded());
        }
        if let Some(queue) = &p.queue {
            out.extend_from_slice(queue.repeated_wire_bytes(6));
        }
    })
}
fn append_room_state(out: &mut BytesMut, state: &RoomState) {
    let scalar = pb::RoomState {
        room_code: state.room_code.clone(),
        host_id: state.host_id.clone(),
        users: state.users.iter().map(pb::UserInfo::from).collect(),
        current_track: None,
        is_playing: state.is_playing,
        position: state.position,
        last_update: state.last_update,
        volume: state.volume as f32,
        queue: Vec::new(),
        revision: state.revision,
        queue_title: state.queue_title.clone(),
    };
    scalar.encode(&mut *out).unwrap();
    if let Some(track) = state.current_track() {
        put_message(out, 4, track.encoded());
    }
    out.extend_from_slice(state.queue().repeated_wire_bytes(9));
}
pub fn encode_room_state(state: &RoomState) -> Bytes {
    encode_payload(|out| append_room_state(out, state))
}
pub fn encode_sync_state(state: &RoomState) -> Bytes {
    let scalar = pb::SyncStatePayload {
        current_track: None,
        is_playing: state.is_playing,
        position: state.position,
        last_update: state.last_update,
        queue: Vec::new(),
        volume: state.volume as f32,
        revision: state.revision,
        queue_title: state.queue_title.clone(),
    };
    encode_payload(|out| {
        scalar.encode(&mut *out).unwrap();
        if let Some(track) = state.current_track() {
            put_message(out, 1, track.encoded());
        }
        out.extend_from_slice(state.queue().repeated_wire_bytes(5));
    })
}
pub fn encode_join_approved(
    room_code: &str,
    user_id: &str,
    session_token: &str,
    state: Option<&RoomState>,
) -> Bytes {
    let nested = state.map(encode_room_state);
    let scalar = pb::JoinApprovedPayload {
        room_code: room_code.into(),
        user_id: user_id.into(),
        session_token: session_token.into(),
        state: None,
    };
    encode_payload(|out| {
        scalar.encode(&mut *out).unwrap();
        if let Some(state) = nested {
            put_message(out, 4, &state);
        }
    })
}
pub fn encode_reconnected(
    room_code: &str,
    user_id: &str,
    state: Option<&RoomState>,
    is_host: bool,
) -> Bytes {
    let nested = state.map(encode_room_state);
    let scalar = pb::ReconnectedPayload {
        room_code: room_code.into(),
        user_id: user_id.into(),
        state: None,
        is_host,
    };
    encode_payload(|out| {
        scalar.encode(&mut *out).unwrap();
        if let Some(state) = nested {
            put_message(out, 3, &state);
        }
    })
}
pub fn encode_suggestion_received(suggestion: &Suggestion) -> Bytes {
    let scalar = pb::SuggestionReceivedPayload {
        suggestion_id: suggestion.id.clone(),
        from_user_id: suggestion.from_user_id.clone(),
        from_username: suggestion.from_username.clone(),
        track_info: None,
    };
    encode_payload(|out| {
        scalar.encode(&mut *out).unwrap();
        if let Some(t) = &suggestion.track {
            put_message(out, 4, t.encoded());
        }
    })
}
pub fn encode_suggestion_approved(suggestion_id: &str, track: Option<&TrackRecord>) -> Bytes {
    encode_payload(|out| {
        put_string(out, 1, suggestion_id);
        if let Some(t) = track {
            put_message(out, 2, t.encoded());
        }
    })
}
pub fn encode_suggestion_submitted(suggestion_id: &str, track: Option<&TrackRecord>) -> Bytes {
    encode_suggestion_approved(suggestion_id, track)
}
pub fn encode_ack() -> Bytes {
    Bytes::new()
}

macro_rules! generated_encoders {
    ($($name:ident => $ty:ident),* $(,)?) => { $(pub fn $name(payload: &pb::$ty) -> Bytes { encode_generated(payload) })* };
}
generated_encoders! {
    encode_pong=>PongPayload,
    encode_error=>ErrorPayload,
    encode_server_capabilities=>ServerCapabilities,
    encode_room_created=>RoomCreatedPayload,
    encode_join_request=>JoinRequestPayload,
    encode_join_rejected=>JoinRejectedPayload,
    encode_user_joined=>UserJoinedPayload,
    encode_user_left=>UserLeftPayload,
    encode_buffer_wait=>BufferWaitPayload,
    encode_buffer_complete=>BufferCompletePayload,
    encode_host_changed=>HostChangedPayload,
    encode_kicked=>KickedPayload,
    encode_user_reconnected=>UserReconnectedPayload,
    encode_user_disconnected=>UserDisconnectedPayload,
    encode_suggestion_rejected=>SuggestionRejectedPayload,
    encode_server_restarting=>ServerRestartingPayload,
}

fn read_varint(data: &[u8], cursor: &mut usize) -> Result<u64, CodecError> {
    let mut value = 0u64;
    for i in 0..10 {
        let b = *data.get(*cursor).ok_or_else(CodecError::invalid_payload)?;
        *cursor += 1;
        if i == 9 && b > 1 {
            return Err(CodecError::invalid_payload());
        }
        value |= u64::from(b & 0x7f) << (7 * i);
        if b & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(CodecError::invalid_payload())
}
fn count_repeated(data: &[u8], target: u32, maximum: usize) -> Result<usize, CodecError> {
    let mut cursor = 0usize;
    let mut count = 0;
    let mut groups = Vec::new();
    while cursor < data.len() {
        let tag = read_varint(data, &mut cursor)?;
        let field = tag >> 3;
        let kind = tag & 7;
        if field == 0 || field > 0x1fff_ffff {
            return Err(CodecError::invalid_payload());
        }
        let skip = match kind {
            0 => {
                read_varint(data, &mut cursor)?;
                0
            }
            1 => 8,
            2 => usize::try_from(read_varint(data, &mut cursor)?)
                .map_err(|_| CodecError::invalid_payload())?,
            3 => {
                if groups.len() >= 10000 {
                    return Err(CodecError::invalid_payload());
                }
                groups.push(field);
                0
            }
            4 => {
                if groups.pop() != Some(field) {
                    return Err(CodecError::invalid_payload());
                }
                0
            }
            5 => 4,
            _ => return Err(CodecError::invalid_payload()),
        };
        cursor = cursor
            .checked_add(skip)
            .filter(|end| *end <= data.len())
            .ok_or_else(CodecError::invalid_payload)?;
        if groups.is_empty() && field == u64::from(target) && kind == 2 {
            count += 1;
            if count > maximum {
                return Err(CodecError::invalid_payload());
            }
        }
    }
    if !groups.is_empty() {
        return Err(CodecError::invalid_payload());
    }
    Ok(count)
}
pub fn count_playback_queue_entries(data: &[u8]) -> Result<usize, CodecError> {
    count_repeated(data, 6, MAX_QUEUE_INPUT_SIZE)
}
pub fn count_capabilities_features(data: &[u8]) -> Result<usize, CodecError> {
    count_repeated(data, 4, MAX_CLIENT_FEATURES)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{TrackInfo, UserInfo};
    use std::io::Write;

    fn track(id: &str) -> Arc<TrackRecord> {
        TrackRecord::new(TrackInfo {
            id: id.into(),
            title: format!("Title {id}"),
            artist: "Artist".into(),
            album: "Album".into(),
            duration: 123456,
            thumbnail: "https://example.test/a.jpg".into(),
            suggested_by: "guest".into(),
        })
        .unwrap()
    }
    fn gzip(bytes: &[u8]) -> Vec<u8> {
        let mut writer = flate2::write::GzEncoder::new(Vec::new(), Compression::default());
        writer.write_all(bytes).unwrap();
        writer.finish().unwrap()
    }
    fn envelope(payload: Vec<u8>, compressed: bool, request_id: u64) -> Bytes {
        pb::Envelope {
            r#type: "ping".into(),
            payload: payload.into(),
            compressed,
            request_id,
        }
        .encode_to_vec()
        .into()
    }
    fn state() -> RoomState {
        let mut s = RoomState::default();
        s.room_code = "ROOM".into();
        s.host_id = "host".into();
        s.users = vec![UserInfo {
            user_id: "host".into(),
            username: "Alice".into(),
            is_host: true,
            is_connected: true,
        }];
        s.is_playing = true;
        s.position = 321;
        s.last_update = 1000;
        s.volume = 0.123456789;
        s.revision = u64::MAX;
        s.queue_title = "Queue".into();
        s.set_current_track(Some(track("current")));
        s.set_queue(QueueRecord::new(vec![track("a"), track("a"), track("b")]));
        s
    }
    fn proto_state(s: &RoomState) -> pb::RoomState {
        pb::RoomState {
            room_code: s.room_code.clone(),
            host_id: s.host_id.clone(),
            users: s.users.iter().map(pb::UserInfo::from).collect(),
            current_track: s.current_track().map(|t| pb::TrackInfo::from(t.info())),
            is_playing: s.is_playing,
            position: s.position,
            last_update: s.last_update,
            volume: s.volume as f32,
            queue: s
                .queue()
                .iter()
                .map(|t| pb::TrackInfo::from(t.info()))
                .collect(),
            revision: s.revision,
            queue_title: s.queue_title.clone(),
        }
    }

    #[test]
    fn borrowed_ping_and_stack_pong_match_prost() {
        let ping = pb::PingPayload {
            client_time: -1,
            sequence: u64::MAX,
            has_position: true,
            track_id: "track 雨".into(),
            position: -42,
            position_captured_at_server_time: i64::MAX,
            has_state_hash: true,
            state_hash: u32::MAX,
        };
        let bytes = pb::Envelope {
            r#type: "ping".into(),
            payload: ping.encode_to_vec().into(),
            compressed: false,
            request_id: u64::MAX,
        }
        .encode_to_vec();
        let (borrowed, id) = borrow_ping(&bytes).unwrap();
        assert_eq!(borrowed.track_id, ping.track_id);
        assert_eq!(borrowed.position, ping.position);
        assert_eq!(borrowed.client_time, ping.client_time);
        assert_eq!(borrowed.state_hash, ping.state_hash);
        let pong = pb::PongPayload {
            client_time: -1,
            server_receive_time: i64::MAX,
            server_send_time: i64::MAX,
            sequence: u64::MAX,
            drift_valid: true,
            drift_ms: i64::MIN,
            state_mismatch: true,
        };
        let mut out = [0; 128];
        let len = pong_frame(&pong, id, &mut out);
        let envelope = pb::Envelope::decode(&out[2..len]).unwrap();
        assert_eq!(envelope.r#type, "pong");
        assert_eq!(envelope.request_id, id);
        assert_eq!(pb::PongPayload::decode(envelope.payload).unwrap(), pong);
        let mut duplicate = bytes.clone();
        duplicate.extend_from_slice(&[32, 1]);
        assert!(borrow_ping(&duplicate).is_none());
        for cut in 1..bytes.len() {
            if let Some((p, _)) = borrow_ping(&bytes[..cut]) {
                let decoded = decode_request(Bytes::copy_from_slice(&bytes[..cut])).unwrap();
                let expected: pb::PingPayload = decoded.decode_payload().unwrap();
                assert_eq!(p.track_id, expected.track_id);
            }
        }
    }

    #[test]
    fn envelope_compression_threshold_benefit_and_reuse() {
        for (len, compressed) in [(0, false), (100, false), (101, true), (1000, true)] {
            let data = vec![b'a'; len];
            let frame = encode_envelope("sync_state", &data, 123, true);
            let parsed = pb::Envelope::decode(frame.clone()).unwrap();
            assert_eq!(parsed.compressed, compressed, "length {len}");
            let decoded = decode_request(frame).unwrap();
            assert_eq!(decoded.payload.as_ref(), data);
            assert_eq!(decoded.request_id, 123);
            let frame = encode_envelope("sync_state", &data, 0, false);
            assert!(!pb::Envelope::decode(frame).unwrap().compressed);
        }
        let mut noise = Vec::new();
        let mut seed = 12345678u32;
        for _ in 0..1024 {
            seed ^= seed << 13;
            seed ^= seed >> 17;
            seed ^= seed << 5;
            noise.push(seed as u8);
        }
        let encoded = encode_envelope("ping", &noise, 0, true);
        assert!(!pb::Envelope::decode(encoded).unwrap().compressed);
        let retained = encode_envelope("old", b"old payload", 42, false);
        for _ in 0..8 {
            let frame = encode_envelope("new", vec![b'z'; 10000], 99, true);
            assert_eq!(decode_request(frame).unwrap().payload.len(), 10000);
        }
        let old = decode_request(retained).unwrap();
        assert_eq!(old.msg_type, "old");
        assert_eq!(&old.payload[..], b"old payload");
        assert_eq!(old.request_id, 42);
    }

    #[test]
    fn decoded_uncompressed_payload_shares_input_bytes() {
        let frame = encode_envelope("ping", b"payload", 77, false);
        let ptr = frame.as_ptr() as usize;
        let request = decode_request(frame.clone()).unwrap();
        let payload_ptr = request.payload.as_ptr() as usize;
        assert!(payload_ptr >= ptr && payload_ptr + request.payload.len() <= ptr + frame.len());
    }

    #[test]
    fn envelope_errors_retain_decoded_request_ids() {
        assert_eq!(
            decode_request(Bytes::new()).unwrap_err(),
            CodecError::InvalidMessage { request_id: 0 }
        );
        assert_eq!(
            decode_request(Bytes::from_static(&[0x0a, 0xff]))
                .unwrap_err()
                .request_id(),
            0
        );
        let too_long = pb::Envelope {
            r#type: "t".repeat(65),
            payload: Bytes::new(),
            compressed: false,
            request_id: 7,
        }
        .encode_to_vec();
        assert_eq!(
            decode_request(too_long.into()).unwrap_err(),
            CodecError::InvalidMessage { request_id: 7 }
        );
        let max_type = pb::Envelope {
            r#type: "t".repeat(64),
            payload: Bytes::new(),
            compressed: false,
            request_id: 7,
        }
        .encode_to_vec();
        assert_eq!(decode_request(max_type.into()).unwrap().msg_type.len(), 64);
        assert!(decode_request(envelope(vec![0; MAX_READ_MESSAGE_SIZE], false, 88)).is_ok());
        for compressed in [true, false] {
            assert_eq!(
                decode_request(envelope(vec![0; MAX_READ_MESSAGE_SIZE + 1], compressed, 88))
                    .unwrap_err(),
                CodecError::MessageTooLarge { request_id: 88 }
            );
        }
        for bytes in [vec![], vec![1, 2, 3], gzip(b"hi")[..10].to_vec()] {
            assert_eq!(
                decode_request(envelope(bytes, true, 999)).unwrap_err(),
                CodecError::InvalidMessage { request_id: 999 }
            );
        }
        let mut bad_crc = gzip(b"hello");
        let n = bad_crc.len();
        bad_crc[n - 8] ^= 0x40;
        assert_eq!(
            decode_request(envelope(bad_crc, true, 123)).unwrap_err(),
            CodecError::InvalidMessage { request_id: 123 }
        );
        let empty_type = decode_request(Bytes::from_static(&[0x20, 0x01])).unwrap();
        assert!(empty_type.msg_type.is_empty());
        assert_eq!(empty_type.request_id, 1);
    }

    #[test]
    fn gzip_limit_is_aggregate_across_members_and_inclusive() {
        let max = vec![b'a'; MAX_DECODED_PAYLOAD_SIZE];
        assert_eq!(
            decode_request(envelope(gzip(&max), true, 1))
                .unwrap()
                .payload
                .len(),
            MAX_DECODED_PAYLOAD_SIZE
        );
        let bomb = vec![b'a'; MAX_DECODED_PAYLOAD_SIZE + 1];
        assert_eq!(
            decode_request(envelope(gzip(&bomb), true, 2)).unwrap_err(),
            CodecError::MessageTooLarge { request_id: 2 }
        );
        let mut members = gzip(&max[..MAX_DECODED_PAYLOAD_SIZE / 2]);
        members.extend(gzip(&max[..MAX_DECODED_PAYLOAD_SIZE / 2]));
        assert_eq!(
            decode_request(envelope(members.clone(), true, 3))
                .unwrap()
                .payload
                .len(),
            MAX_DECODED_PAYLOAD_SIZE
        );
        members.extend(gzip(b"x"));
        assert_eq!(
            decode_request(envelope(members, true, 4)).unwrap_err(),
            CodecError::MessageTooLarge { request_id: 4 }
        );
        let mut members = gzip(b"a");
        members.extend(gzip(b"b"));
        assert_eq!(
            decode_request(envelope(members.clone(), true, 5))
                .unwrap()
                .payload
                .as_ref(),
            b"ab"
        );
        members.push(0x20);
        assert_eq!(
            decode_request(envelope(members, true, 6)).unwrap_err(),
            CodecError::InvalidMessage { request_id: 6 }
        );
    }

    #[test]
    fn cardinality_scanner_bounds_before_decode_and_rejects_malformed_wire() {
        let mut queue = [0x32, 0].repeat(MAX_QUEUE_INPUT_SIZE);
        assert_eq!(count_playback_queue_entries(&queue).unwrap(), 2000);
        queue.extend([0x32, 0]);
        assert!(matches!(
            count_playback_queue_entries(&queue),
            Err(CodecError::InvalidPayload { .. })
        ));
        let request = DecodedRequest {
            msg_type: "playback_action".into(),
            payload: queue.into(),
            request_id: 77,
        };
        assert_eq!(
            request.decode_playback_action().unwrap_err(),
            CodecError::InvalidPayload { request_id: 77 }
        );
        let mut features = [0x22, 0].repeat(32);
        assert_eq!(count_capabilities_features(&features).unwrap(), 32);
        features.extend([0x22, 0]);
        assert!(count_capabilities_features(&features).is_err());
        for malformed in [
            vec![0],
            vec![0x80],
            vec![0x32, 10, 1],
            vec![0x09],
            vec![0x0d],
            vec![0x0e],
            vec![0x0f],
            vec![0x0c],
            vec![0x0b],
            vec![0x0b, 0x14],
            vec![
                0x08, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 2,
            ],
            vec![0x80, 0x80, 0x80, 0x80, 0x10, 0],
        ] {
            assert!(
                count_playback_queue_entries(&malformed).is_err(),
                "{malformed:?}"
            );
        }
        // Unknown groups are skipped and their nested queues are not counted.
        assert_eq!(
            count_playback_queue_entries(&[0x0b, 0x32, 0, 0x0c, 0x32, 0]).unwrap(),
            1
        );
        assert_eq!(
            count_playback_queue_entries(&[8, 1, 17, 0, 0, 0, 0, 0, 0, 0, 0, 29, 0, 0, 0, 0])
                .unwrap(),
            0
        );
        for (feature, ok) in [
            ("x".repeat(64), true),
            ("x".repeat(65), false),
            ("é".repeat(33), false),
        ] {
            let p = pb::ClientCapabilities {
                features: vec![feature],
                ..pb::ClientCapabilities::default()
            };
            let request = DecodedRequest {
                msg_type: "client_capabilities".into(),
                payload: p.encode_to_vec().into(),
                request_id: 12,
            };
            assert_eq!(request.decode_client_capabilities().is_ok(), ok);
        }
    }

    #[test]
    fn cached_track_and_queue_encoders_match_generated_prost() {
        let s = state();
        let expected = proto_state(&s);
        assert_eq!(
            pb::RoomState::decode(encode_room_state(&s)).unwrap(),
            expected
        );
        let sync = pb::SyncStatePayload::decode(encode_sync_state(&s)).unwrap();
        assert_eq!(
            sync,
            pb::SyncStatePayload {
                current_track: expected.current_track.clone(),
                is_playing: expected.is_playing,
                position: expected.position,
                last_update: expected.last_update,
                queue: expected.queue.clone(),
                volume: expected.volume,
                revision: expected.revision,
                queue_title: expected.queue_title.clone()
            }
        );
        let join = pb::JoinApprovedPayload::decode(encode_join_approved(
            "ROOM",
            "guest",
            "token",
            Some(&s),
        ))
        .unwrap();
        assert_eq!(
            join,
            pb::JoinApprovedPayload {
                room_code: "ROOM".into(),
                user_id: "guest".into(),
                session_token: "token".into(),
                state: Some(expected.clone())
            }
        );
        let reconnect =
            pb::ReconnectedPayload::decode(encode_reconnected("ROOM", "host", Some(&s), true))
                .unwrap();
        assert_eq!(
            reconnect,
            pb::ReconnectedPayload {
                room_code: "ROOM".into(),
                user_id: "host".into(),
                state: Some(expected),
                is_host: true
            }
        );
        assert!(
            pb::JoinApprovedPayload::decode(encode_join_approved("", "", "", None))
                .unwrap()
                .state
                .is_none()
        );
        assert!(
            pb::ReconnectedPayload::decode(encode_reconnected("", "", None, false))
                .unwrap()
                .state
                .is_none()
        );
        for volume in [0.0, 1.0, 0.123456789] {
            let p = PlaybackAction {
                action: "change_track".into(),
                track_id: "current".into(),
                position: -1,
                track_info: s.current_track().cloned(),
                insert_next: true,
                queue: Some(s.queue().clone()),
                queue_title: "Q".into(),
                volume,
                server_time: -123,
                revision: u64::MAX,
                captured_at_server_time: 123,
                replace_queue: true,
                origin_user_id: "host".into(),
                host_sequence: u64::MAX,
            };
            let decoded = pb::PlaybackActionPayload::decode(encode_playback_action(&p)).unwrap();
            let expected = pb::PlaybackActionPayload {
                action: p.action.clone(),
                track_id: p.track_id.clone(),
                position: -1,
                track_info: p.track_info.as_ref().map(|t| pb::TrackInfo::from(t.info())),
                insert_next: true,
                queue: s
                    .queue()
                    .iter()
                    .map(|t| pb::TrackInfo::from(t.info()))
                    .collect(),
                queue_title: "Q".into(),
                volume: volume as f32,
                server_time: -123,
                revision: u64::MAX,
                captured_at_server_time: 123,
                replace_queue: true,
                origin_user_id: "host".into(),
                host_sequence: u64::MAX,
            };
            assert_eq!(decoded, expected);
        }
        assert_eq!(
            pb::PlaybackActionPayload::decode(encode_playback_action(&PlaybackAction::default()))
                .unwrap(),
            pb::PlaybackActionPayload::default()
        );
        assert_eq!(
            pb::SyncStatePayload::decode(encode_sync_state(&RoomState::default())).unwrap(),
            pb::SyncStatePayload::default()
        );
    }

    #[test]
    fn cached_suggestion_encoders_match_generated_prost() {
        let t = track("a");
        let suggestion = Suggestion {
            id: "s".into(),
            from_user_id: "u".into(),
            from_username: "Guest".into(),
            track: Some(t.clone()),
        };
        assert_eq!(
            pb::SuggestionReceivedPayload::decode(encode_suggestion_received(&suggestion)).unwrap(),
            pb::SuggestionReceivedPayload {
                suggestion_id: "s".into(),
                from_user_id: "u".into(),
                from_username: "Guest".into(),
                track_info: Some(pb::TrackInfo::from(t.info()))
            }
        );
        for t in [Some(t.as_ref()), None] {
            assert_eq!(
                pb::SuggestionApprovedPayload::decode(encode_suggestion_approved("s", t)).unwrap(),
                pb::SuggestionApprovedPayload {
                    suggestion_id: "s".into(),
                    track_info: t.map(|t| pb::TrackInfo::from(t.info()))
                }
            );
            assert_eq!(
                pb::SuggestionSubmittedPayload::decode(encode_suggestion_submitted("s", t))
                    .unwrap(),
                pb::SuggestionSubmittedPayload {
                    suggestion_id: "s".into(),
                    track_info: t.map(|t| pb::TrackInfo::from(t.info()))
                }
            );
        }
    }

    #[test]
    fn every_simple_outbound_encoder_decodes_identically() {
        macro_rules! check {
            ($func:ident,$value:expr) => {{
                let expected = $value;
                let bytes = $func(&expected);
                let mut decoded = expected.clone();
                decoded.clear();
                decoded.merge(bytes).unwrap();
                assert_eq!(decoded, expected);
            }};
        }
        check!(
            encode_pong,
            pb::PongPayload {
                client_time: -1,
                server_receive_time: 123,
                server_send_time: 456,
                sequence: u64::MAX,
                drift_valid: true,
                drift_ms: -123,
                state_mismatch: true
            }
        );
        check!(
            encode_error,
            pb::ErrorPayload {
                code: "invalid_payload".into(),
                message: "error message".into()
            }
        );
        check!(
            encode_server_capabilities,
            pb::ServerCapabilities {
                supports_protobuf: true,
                supports_compression: true,
                server_version: SERVER_VERSION.into(),
                features: vec!["request_id".into(), "update_track".into()],
                can_host: true
            }
        );
        check!(
            encode_room_created,
            pb::RoomCreatedPayload {
                room_code: "R".into(),
                user_id: "u".into(),
                session_token: "t".into()
            }
        );
        check!(
            encode_join_request,
            pb::JoinRequestPayload {
                user_id: "u".into(),
                username: "User".into()
            }
        );
        check!(
            encode_join_rejected,
            pb::JoinRejectedPayload {
                reason: "why".into()
            }
        );
        check!(
            encode_user_joined,
            pb::UserJoinedPayload {
                user_id: "u".into(),
                username: "User".into()
            }
        );
        check!(
            encode_user_left,
            pb::UserLeftPayload {
                user_id: "u".into(),
                username: "User".into()
            }
        );
        check!(
            encode_buffer_wait,
            pb::BufferWaitPayload {
                track_id: "a".into(),
                waiting_for: vec!["u".into()]
            }
        );
        check!(
            encode_buffer_complete,
            pb::BufferCompletePayload {
                track_id: "a".into()
            }
        );
        check!(
            encode_host_changed,
            pb::HostChangedPayload {
                new_host_id: "u".into(),
                new_host_name: "Host".into()
            }
        );
        check!(
            encode_kicked,
            pb::KickedPayload {
                reason: "why".into()
            }
        );
        check!(
            encode_user_reconnected,
            pb::UserReconnectedPayload {
                user_id: "u".into(),
                username: "User".into()
            }
        );
        check!(
            encode_user_disconnected,
            pb::UserDisconnectedPayload {
                user_id: "u".into(),
                username: "User".into()
            }
        );
        check!(
            encode_suggestion_rejected,
            pb::SuggestionRejectedPayload {
                suggestion_id: "s".into(),
                reason: "why".into()
            }
        );
        check!(
            encode_server_restarting,
            pb::ServerRestartingPayload {
                eta_ms: 5000,
                reason: "Server restarting".into()
            }
        );
        assert!(encode_ack().is_empty());
        let ack = pb::Envelope::decode(encode_envelope("ack", encode_ack(), 123, true)).unwrap();
        assert_eq!(ack.request_id, 123);
        assert!(!ack.compressed);
        assert!(ack.payload.is_empty());
    }
}
