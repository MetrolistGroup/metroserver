use crate::{config::*, wire::pb};

/// Drops control characters, trims whitespace and cuts at a character boundary.
pub fn sanitize_string(input: &str, max_bytes: usize) -> String {
    let cleaned: String = input
        .chars()
        .filter(|c| *c >= ' ' || matches!(c, '\t' | '\n' | '\r'))
        .collect();
    let cleaned = cleaned.trim();
    // The cut can expose whitespace, and a stored value must survive being sanitized again.
    cleaned[..cleaned.floor_char_boundary(max_bytes)]
        .trim_end()
        .to_owned()
}

pub fn valid_track_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= MAX_TRACK_ID_LENGTH && !id.bytes().any(|b| b < b' ' || b == 0x7f)
}

/// Bounds every field, or returns `None` when the track has no usable ID.
pub fn sanitize_track(track: pb::TrackInfo) -> Option<pb::TrackInfo> {
    if !valid_track_id(&track.id) {
        return None;
    }
    let mut title = sanitize_string(&track.title, MAX_TRACK_TITLE_LENGTH);
    if title.is_empty() {
        title = sanitize_string(&track.id, MAX_TRACK_TITLE_LENGTH);
    }
    Some(pb::TrackInfo {
        title,
        artist: sanitize_string(&track.artist, MAX_TRACK_ARTIST_LENGTH),
        album: sanitize_string(&track.album, MAX_TRACK_ARTIST_LENGTH),
        duration: track.duration.clamp(0, MAX_TRACK_DURATION),
        thumbnail: sanitize_string(&track.thumbnail, MAX_TRACK_URL_LENGTH),
        suggested_by: sanitize_string(&track.suggested_by, MAX_USERNAME_LENGTH),
        id: track.id,
    })
}

/// Advances a reported position by the time it spent in transit.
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
    if (1..=MAX_ACTION_TRANSIT_COMPENSATION.as_millis() as i64).contains(&elapsed) {
        position.saturating_add(elapsed)
    } else {
        position
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitizer_drops_controls_and_respects_byte_limits() {
        for (input, budget, expected) in [
            ("  hello\0\u{1} world  ", 50, "hello world"),
            ("hello\tworld\nnext\r", 50, "hello\tworld\nnext"),
            ("ééé", 5, "éé"),
            ("😀x", 3, ""),
            ("\u{85}\u{a0}hello\u{3000}", 50, "hello"),
            ("hello  world", 7, "hello"),
            ("x", 0, ""),
        ] {
            let cleaned = sanitize_string(input, budget);
            assert_eq!(cleaned, expected);
            assert_eq!(sanitize_string(&cleaned, budget), cleaned);
        }
    }

    #[test]
    fn track_fields_are_bounded_and_ids_stay_opaque() {
        for id in ["", "a\0b", "a\nb", "a\u{7f}b", &"x".repeat(201)] {
            assert!(!valid_track_id(id));
        }
        assert!(valid_track_id(" x "));
        assert!(valid_track_id(&"é".repeat(100)));
        let track = |duration| pb::TrackInfo {
            id: " x ".into(),
            title: " \0 ".into(),
            artist: "é".repeat(150),
            album: "a".repeat(250),
            thumbnail: "x".repeat(3000),
            suggested_by: "s".repeat(60),
            duration,
        };
        let clean = sanitize_track(track(-1)).unwrap();
        assert_eq!((clean.id.as_str(), clean.title.as_str()), (" x ", "x"));
        assert_eq!(clean.duration, 0);
        assert_eq!(
            [
                &clean.artist,
                &clean.album,
                &clean.thumbnail,
                &clean.suggested_by
            ]
            .map(String::len),
            [200, 200, 2048, 50]
        );
        let clean = sanitize_track(track(i64::MAX)).unwrap();
        assert_eq!(clean.duration, MAX_TRACK_DURATION);
    }

    #[test]
    fn transit_compensation_ignores_implausible_delays() {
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
}
