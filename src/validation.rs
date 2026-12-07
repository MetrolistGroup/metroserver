use crate::{
    config::*,
    model::{RoomState, TrackInfo, TrackRecord},
};
use std::{
    sync::{Arc, OnceLock},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

pub fn is_go_whitespace(c: char) -> bool {
    matches!(c, '\u{9}'..='\u{d}' | '\u{20}' | '\u{85}' | '\u{a0}' | '\u{1680}' | '\u{2000}'..='\u{200a}' | '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{3000}')
}

pub fn sanitize_string(input: impl AsRef<[u8]>, max_bytes: usize) -> String {
    let input = input.as_ref();
    let mut cleaned = String::with_capacity(input.len());
    for chunk in input.utf8_chunks() {
        cleaned.extend(
            chunk
                .valid()
                .chars()
                .filter(|c| *c >= ' ' || matches!(c, '\t' | '\n' | '\r')),
        );
        // Go's range replaces each invalid byte, including truncated sequences.
        cleaned.extend(std::iter::repeat_n('\u{fffd}', chunk.invalid().len()));
    }
    let cleaned = cleaned.trim_matches(is_go_whitespace);
    let mut end = max_bytes.min(cleaned.len());
    while !cleaned.is_char_boundary(end) {
        end -= 1;
    }
    cleaned[..end].to_owned()
}

/// A stored User-Agent key as `sanitize_string` writes it. Truncation can leave trailing
/// whitespace that a second sanitize pass would trim, so the check must not rely on idempotence.
pub fn valid_user_agent_key(ua: &str) -> bool {
    let sanitized = sanitize_string(ua, MAX_USER_AGENT_LENGTH);
    // Truncation stops at most 3 bytes short of the limit to keep a UTF-8 boundary.
    let truncated = ua.len() + 3 >= MAX_USER_AGENT_LENGTH;
    ua.len() <= MAX_USER_AGENT_LENGTH
        && !sanitized.is_empty()
        && (sanitized == ua || truncated && sanitized == ua.trim_end_matches(is_go_whitespace))
}

pub fn valid_track_id(id: impl AsRef<[u8]>) -> bool {
    let bytes = id.as_ref();
    !bytes.is_empty()
        && bytes.len() <= MAX_TRACK_ID_LENGTH
        && std::str::from_utf8(bytes).is_ok_and(|s| !s.chars().any(|c| c < ' ' || c == '\u{7f}'))
}

pub fn sanitize_track_info(track: &mut TrackInfo) -> bool {
    if !valid_track_id(&track.id) {
        return false;
    }
    track.title = sanitize_string(&track.title, MAX_TRACK_TITLE_LENGTH);
    track.artist = sanitize_string(&track.artist, MAX_TRACK_ARTIST_LENGTH);
    track.album = sanitize_string(&track.album, MAX_TRACK_ARTIST_LENGTH);
    track.thumbnail = sanitize_string(&track.thumbnail, MAX_TRACK_URL_LENGTH);
    track.suggested_by = sanitize_string(&track.suggested_by, MAX_USERNAME_LENGTH);
    if track.title.is_empty() {
        track.title = sanitize_string(&track.id, MAX_TRACK_TITLE_LENGTH);
    }
    track.duration = track.duration.clamp(0, MAX_TRACK_DURATION);
    true
}

pub fn sanitize_queue(queue: impl IntoIterator<Item = TrackInfo>) -> Vec<Arc<TrackRecord>> {
    queue
        .into_iter()
        .filter_map(TrackRecord::new)
        .take(MAX_QUEUE_SIZE)
        .collect()
}
pub fn track_wire_size(track: &TrackInfo) -> usize {
    track.id.len()
        + track.title.len()
        + track.artist.len()
        + track.album.len()
        + track.thumbnail.len()
        + track.suggested_by.len()
        + 32
}
pub fn queue_wire_size(queue: &[Arc<TrackRecord>]) -> usize {
    queue.iter().map(|t| t.wire_cost()).sum()
}

pub fn to_lower_simple(value: &str) -> String {
    value
        .chars()
        .map(|c| {
            if let Ok(i) = LOWER_EXCEPTIONS.binary_search_by_key(&c, |pair| pair.0) {
                return LOWER_EXCEPTIONS[i].1;
            }
            let mut mapped = c.to_lowercase();
            let first = mapped.next().unwrap();
            if mapped.next().is_some() { c } else { first }
        })
        .collect()
}
pub fn to_upper_simple(value: &str) -> String {
    value
        .chars()
        .map(|c| {
            if let Ok(i) = UPPER_EXCEPTIONS.binary_search_by_key(&c, |pair| pair.0) {
                return UPPER_EXCEPTIONS[i].1;
            }
            let mut mapped = c.to_uppercase();
            let first = mapped.next().unwrap();
            if mapped.next().is_some() { c } else { first }
        })
        .collect()
}

#[derive(Debug)]
pub struct ProtocolClock {
    wall_ms: i64,
    monotonic: Instant,
}
impl Default for ProtocolClock {
    fn default() -> Self {
        Self::new()
    }
}
impl ProtocolClock {
    pub fn new() -> Self {
        Self {
            wall_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_millis() as i64)
                .unwrap_or_else(|e| -(e.duration().as_millis() as i64)),
            monotonic: Instant::now(),
        }
    }
    pub fn anchored(wall_ms: i64, monotonic: Instant) -> Self {
        Self { wall_ms, monotonic }
    }
    pub fn server_now_ms(&self) -> i64 {
        self.wall_ms
            .saturating_add(self.monotonic.elapsed().as_millis().min(i64::MAX as u128) as i64)
    }
}
static CLOCK: OnceLock<ProtocolClock> = OnceLock::new();
pub fn server_now_ms() -> i64 {
    CLOCK.get_or_init(ProtocolClock::new).server_now_ms()
}
pub fn clamp_playback_position(position: i64) -> i64 {
    position.clamp(0, MAX_TRACK_DURATION)
}
pub fn live_playback_position(state: &RoomState, now_ms: i64) -> i64 {
    let mut position = state.position.max(0);
    if state.is_playing && state.last_update > 0 {
        position = position.saturating_add(now_ms.saturating_sub(state.last_update).max(0));
    }
    position.min(MAX_TRACK_DURATION)
}
pub fn compensate_action_transit(
    position: i64,
    captured_at_server_time: i64,
    now_ms: i64,
    rtt_ms: i64,
) -> i64 {
    let elapsed = if captured_at_server_time > 0 {
        now_ms.saturating_sub(captured_at_server_time)
    } else {
        rtt_ms / 2
    };
    if elapsed > 0 && elapsed <= MAX_ACTION_TRANSIT_COMPENSATION.as_millis() as i64 {
        position.saturating_add(elapsed)
    } else {
        position
    }
}
pub fn compute_state_hash(current_track_id: Option<&str>, queue: &[Arc<TrackRecord>]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    if let Some(id) = current_track_id {
        hasher.update(id.as_bytes());
    }
    hasher.update(b"\n");
    for track in queue {
        hasher.update(track.id().as_bytes());
        hasher.update(b"\n");
    }
    hasher.finalize()
}

// Exceptions to Rust's expanding Unicode mappings, generated from Go Unicode 17.0.0.
const LOWER_EXCEPTIONS: &[(char, char)] = &[
    ('\u{130}', '\u{69}'),
    ('\u{a7dd}', '\u{a7dd}'),
    ('\u{a7e2}', '\u{a7e2}'),
    ('\u{ab6c}', '\u{ab6c}'),
    ('\u{ab6d}', '\u{ab6d}'),
    ('\u{1df40}', '\u{1df40}'),
    ('\u{1df48}', '\u{1df48}'),
    ('\u{1df4a}', '\u{1df4a}'),
    ('\u{1df4d}', '\u{1df4d}'),
    ('\u{1df51}', '\u{1df51}'),
    ('\u{1df68}', '\u{1df68}'),
    ('\u{1df6a}', '\u{1df6a}'),
    ('\u{1df6c}', '\u{1df6c}'),
    ('\u{1df6e}', '\u{1df6e}'),
    ('\u{1df72}', '\u{1df72}'),
    ('\u{1df74}', '\u{1df74}'),
    ('\u{1df76}', '\u{1df76}'),
    ('\u{1df78}', '\u{1df78}'),
    ('\u{1df7a}', '\u{1df7a}'),
    ('\u{1df7c}', '\u{1df7c}'),
    ('\u{1df7e}', '\u{1df7e}'),
];
const UPPER_EXCEPTIONS: &[(char, char)] = &[
    ('\u{277}', '\u{277}'),
    ('\u{27c}', '\u{27c}'),
    ('\u{1f80}', '\u{1f88}'),
    ('\u{1f81}', '\u{1f89}'),
    ('\u{1f82}', '\u{1f8a}'),
    ('\u{1f83}', '\u{1f8b}'),
    ('\u{1f84}', '\u{1f8c}'),
    ('\u{1f85}', '\u{1f8d}'),
    ('\u{1f86}', '\u{1f8e}'),
    ('\u{1f87}', '\u{1f8f}'),
    ('\u{1f90}', '\u{1f98}'),
    ('\u{1f91}', '\u{1f99}'),
    ('\u{1f92}', '\u{1f9a}'),
    ('\u{1f93}', '\u{1f9b}'),
    ('\u{1f94}', '\u{1f9c}'),
    ('\u{1f95}', '\u{1f9d}'),
    ('\u{1f96}', '\u{1f9e}'),
    ('\u{1f97}', '\u{1f9f}'),
    ('\u{1fa0}', '\u{1fa8}'),
    ('\u{1fa1}', '\u{1fa9}'),
    ('\u{1fa2}', '\u{1faa}'),
    ('\u{1fa3}', '\u{1fab}'),
    ('\u{1fa4}', '\u{1fac}'),
    ('\u{1fa5}', '\u{1fad}'),
    ('\u{1fa6}', '\u{1fae}'),
    ('\u{1fa7}', '\u{1faf}'),
    ('\u{1fb3}', '\u{1fbc}'),
    ('\u{1fc3}', '\u{1fcc}'),
    ('\u{1ff3}', '\u{1ffc}'),
    ('\u{ab4b}', '\u{ab4b}'),
    ('\u{ab4c}', '\u{ab4c}'),
    ('\u{1df41}', '\u{1df41}'),
    ('\u{1df49}', '\u{1df49}'),
    ('\u{1df4b}', '\u{1df4b}'),
    ('\u{1df4e}', '\u{1df4e}'),
    ('\u{1df52}', '\u{1df52}'),
    ('\u{1df69}', '\u{1df69}'),
    ('\u{1df6b}', '\u{1df6b}'),
    ('\u{1df6d}', '\u{1df6d}'),
    ('\u{1df6f}', '\u{1df6f}'),
    ('\u{1df73}', '\u{1df73}'),
    ('\u{1df75}', '\u{1df75}'),
    ('\u{1df77}', '\u{1df77}'),
    ('\u{1df79}', '\u{1df79}'),
    ('\u{1df7b}', '\u{1df7b}'),
    ('\u{1df7d}', '\u{1df7d}'),
    ('\u{1df7f}', '\u{1df7f}'),
];

#[cfg(test)]
mod tests {
    use super::*;
    fn track(id: &str) -> Arc<TrackRecord> {
        TrackRecord::new(TrackInfo {
            id: id.into(),
            ..TrackInfo::default()
        })
        .unwrap()
    }

    #[test]
    fn sanitizer_matches_go_control_whitespace_utf8_and_byte_limits() {
        for (input, budget, expected) in [
            ("  hello\0\u{1} world  ", 50, "hello world"),
            ("hello\tworld\nnext\r", 50, "hello\tworld\nnext"),
            ("ééé", 5, "éé"),
            ("😀x", 3, ""),
            ("\u{85}\u{a0}hello\u{3000}", 50, "hello"),
            ("\u{1c}hi\u{7f}\u{200b}", 50, "hi\u{7f}\u{200b}"),
            ("hello  world", 7, "hello  "),
            ("x", 0, ""),
        ] {
            assert_eq!(sanitize_string(input, budget), expected);
        }
        assert_eq!(sanitize_string(b"a\xffb", 50), "a�b");
        assert_eq!(sanitize_string(b"\xe2\x82", 50), "��");
        for budget in 0..15 {
            assert!(sanitize_string("😀éx😀éx", budget).len() <= budget);
        }
    }

    #[test]
    fn user_agent_keys_written_by_sanitizer_stay_valid() {
        let truncated = sanitize_string(
            format!("{} tail", "a".repeat(MAX_USER_AGENT_LENGTH - 1)),
            MAX_USER_AGENT_LENGTH,
        );
        assert!(truncated.ends_with(' '));
        for key in [truncated.as_str(), "Metrolist/1.0", "a\u{7f}b"] {
            assert!(valid_user_agent_key(key), "{key:?}");
        }
        for key in [
            "",
            " ",
            " lead",
            "abc ",
            "ctl\u{1}",
            &"a".repeat(MAX_USER_AGENT_LENGTH + 1),
        ] {
            assert!(!valid_user_agent_key(key), "{key:?}");
        }
    }

    #[test]
    fn opaque_ids_and_track_fields_match_go() {
        for id in ["", "a\0b", "a\nb", "a\u{7f}b"] {
            assert!(!valid_track_id(id));
        }
        assert!(!valid_track_id([0xff]));
        assert!(!valid_track_id("x".repeat(201)));
        assert!(valid_track_id(" x "));
        assert!(valid_track_id("é".repeat(100)));
        let mut t = TrackInfo {
            id: " x ".into(),
            title: " \0 ".into(),
            artist: "é".repeat(150),
            album: "a".repeat(250),
            thumbnail: "x".repeat(3000),
            suggested_by: "s".repeat(60),
            duration: -1,
        };
        assert!(sanitize_track_info(&mut t));
        assert_eq!(t.id, " x ");
        assert_eq!(t.title, "x");
        assert_eq!(t.duration, 0);
        assert_eq!(
            (
                t.artist.len(),
                t.album.len(),
                t.thumbnail.len(),
                t.suggested_by.len()
            ),
            (200, 200, 2048, 50)
        );
        t.duration = i64::MAX;
        sanitize_track_info(&mut t);
        assert_eq!(t.duration, MAX_TRACK_DURATION);
    }

    #[test]
    fn queues_keep_duplicates_and_cap_accepted_count_separately_from_bytes() {
        let input = (0..2100).map(|i| TrackInfo {
            id: if i % 2 == 0 { "a" } else { "" }.into(),
            ..TrackInfo::default()
        });
        let queue = sanitize_queue(input);
        assert_eq!(queue.len(), 1000);
        assert!(queue.iter().all(|t| t.id == "a"));
        assert_eq!(queue_wire_size(&queue), 34000);
        let huge = TrackRecord::new(TrackInfo {
            id: "a".into(),
            thumbnail: "x".repeat(2048),
            ..TrackInfo::default()
        })
        .unwrap();
        assert!(queue_wire_size(&vec![huge; 100]) > MAX_QUEUE_BYTES);
        let exact = TrackRecord::new(TrackInfo {
            id: "a".into(),
            thumbnail: "x".repeat(2014),
            ..TrackInfo::default()
        })
        .unwrap();
        let boundary = vec![exact; 100];
        assert_eq!(queue_wire_size(&boundary), MAX_QUEUE_BYTES);
        assert_eq!(
            crate::model::QueueRecord::new(boundary).wire_size(),
            MAX_QUEUE_BYTES
        );
    }

    #[test]
    fn exact_crc_fixtures() {
        assert_eq!(compute_state_hash(None, &[]), 0x32d70693);
        assert_eq!(
            compute_state_hash(Some("current"), &[track("q")]),
            0xb7ec4201
        );
        assert_eq!(
            compute_state_hash(Some("a"), &[track("a"), track("b")]),
            0x01c99076
        );
    }

    #[test]
    fn go_simple_case_does_not_expand() {
        assert_eq!(to_lower_simple("İẞΣK"), "ißσk");
        assert_eq!(to_upper_simple("straße ﬃ ᾀ ı ſ"), "STRAßE ﬃ ᾈ I S");
        assert_eq!(to_lower_simple("ABC"), "abc");
    }

    #[test]
    fn live_position_and_transit_boundaries() {
        let mut s = RoomState::default();
        s.position = -1;
        s.last_update = 100;
        s.is_playing = true;
        assert_eq!(live_playback_position(&s, 200), 100);
        assert_eq!(live_playback_position(&s, 50), 0);
        s.position = i64::MAX;
        assert_eq!(live_playback_position(&s, i64::MAX), MAX_TRACK_DURATION);
        s.position = 300000;
        s.set_current_track(Some(
            TrackRecord::new(TrackInfo {
                id: "x".into(),
                duration: 1,
                ..TrackInfo::default()
            })
            .unwrap(),
        ));
        assert_eq!(live_playback_position(&s, 200), 300100);
        for (capture, now, rtt, expected) in [
            (0, 100, 101, 1050),
            (100, 30100, 2, 31000),
            (100, 30101, 100, 1000),
            (200, 100, 100, 1000),
            (0, 100, -1, 1000),
            (0, 100, 60000, 31000),
        ] {
            assert_eq!(compensate_action_transit(1000, capture, now, rtt), expected);
        }
        assert_eq!(
            compensate_action_transit(i64::MAX - 1, 0, 100, 100),
            i64::MAX
        );
    }

    #[test]
    fn protocol_clock_uses_monotonic_anchor() {
        let c = ProtocolClock::anchored(100, Instant::now() - std::time::Duration::from_secs(2));
        let a = c.server_now_ms();
        assert!(a >= 2100);
        assert!(c.server_now_ms() >= a);
    }
}
