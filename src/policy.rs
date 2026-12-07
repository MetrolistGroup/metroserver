use crate::{
    config::*,
    model::{QueueRecord, TrackInfo, TrackRecord},
    validation::{is_go_whitespace, sanitize_string, to_lower_simple},
};
use serde::de::{self, MapAccess, Visitor};
use std::{
    fmt,
    path::Path,
    sync::{Arc, OnceLock},
};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum UaTier {
    #[default]
    Allow,
    Advert,
    Rickroll,
    Block,
}
impl UaTier {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Allow => "allow",
            Self::Advert => "advert",
            Self::Rickroll => "rickroll",
            Self::Block => "block",
        }
    }
}
#[derive(Clone, Debug)]
pub struct UaPolicy {
    pub block: Vec<String>,
    pub rickroll: Vec<String>,
    pub advert: Vec<String>,
    pub advert_title: String,
}
impl Default for UaPolicy {
    fn default() -> Self {
        Self {
            block: Vec::new(),
            rickroll: Vec::new(),
            advert: Vec::new(),
            advert_title: DEFAULT_ADVERT_TITLE.into(),
        }
    }
}
#[derive(Debug)]
pub enum PolicyError {
    Io(std::io::Error),
    Json(serde_json::Error),
}
impl fmt::Display for PolicyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => e.fmt(f),
            Self::Json(e) => e.fmt(f),
        }
    }
}
impl std::error::Error for PolicyError {}

fn fold_policy_key(key: &str) -> String {
    // These are the non-ASCII members of Go's ASCII simple-fold orbits.
    key.chars()
        .map(|c| match c {
            'K' => 'k',
            'ſ' => 's',
            c => c.to_ascii_lowercase(),
        })
        .collect()
}

impl<'de> serde::Deserialize<'de> for UaPolicy {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct PolicyVisitor;
        impl<'de> Visitor<'de> for PolicyVisitor {
            type Value = UaPolicy;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a non-null UA policy object")
            }
            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut policy = UaPolicy::default();
                let mut title = String::new();
                while let Some(key) = map.next_key::<String>()? {
                    let folded = fold_policy_key(&key);
                    match folded.as_str() {
                        "allow" => {
                            let _ = map.next_value::<Option<Vec<Option<String>>>>()?;
                        }
                        "block" | "rickroll" | "advert" => {
                            let patterns = map
                                .next_value::<Option<Vec<Option<String>>>>()?
                                .unwrap_or_default()
                                .into_iter()
                                .map(|p| {
                                    to_lower_simple(
                                        p.unwrap_or_default().trim_matches(is_go_whitespace),
                                    )
                                })
                                .filter(|p| !p.is_empty())
                                .collect();
                            match folded.as_str() {
                                "block" => policy.block = patterns,
                                "rickroll" => policy.rickroll = patterns,
                                _ => policy.advert = patterns,
                            }
                        }
                        "advert_title" => {
                            if let Some(value) = map.next_value::<Option<String>>()? {
                                title = value;
                            }
                        }
                        _ => {
                            return Err(de::Error::unknown_field(
                                &key,
                                &["allow", "block", "rickroll", "advert", "advert_title"],
                            ));
                        }
                    }
                }
                let title = sanitize_string(title, MAX_TRACK_TITLE_LENGTH);
                if !title.is_empty() {
                    policy.advert_title = title;
                }
                Ok(policy)
            }
        }
        deserializer.deserialize_map(PolicyVisitor)
    }
}
impl UaPolicy {
    pub fn from_json(data: &[u8]) -> Result<Self, PolicyError> {
        serde_json::from_slice(data).map_err(PolicyError::Json)
    }
    pub fn resolve(&self, user_agent: &str) -> UaTier {
        let ua = to_lower_simple(user_agent);
        for (patterns, tier) in [
            (&self.block, UaTier::Block),
            (&self.rickroll, UaTier::Rickroll),
            (&self.advert, UaTier::Advert),
        ] {
            if patterns.iter().any(|pattern| ua.contains(pattern)) {
                return tier;
            }
        }
        UaTier::Allow
    }
}
pub fn load_ua_policy(path: impl AsRef<Path>) -> Result<UaPolicy, PolicyError> {
    if path.as_ref().as_os_str().is_empty() {
        return Ok(UaPolicy::default());
    }
    UaPolicy::from_json(&std::fs::read(path).map_err(PolicyError::Io)?)
}
static RICK: OnceLock<Arc<TrackRecord>> = OnceLock::new();
pub fn rick_track() -> Arc<TrackRecord> {
    RICK.get_or_init(|| {
        TrackRecord::new(TrackInfo {
            id: "dQw4w9WgXcQ".into(),
            title: "Never Gonna Give You Up".into(),
            artist: "Rick Astley".into(),
            album: "Whenever You Need Somebody".into(),
            duration: 213000,
            thumbnail: "https://i.ytimg.com/vi/dQw4w9WgXcQ/hqdefault.jpg".into(),
            suggested_by: String::new(),
        })
        .unwrap()
    })
    .clone()
}
pub fn queue_fnv1a(queue: &[Arc<TrackRecord>]) -> u32 {
    let mut hash = 0x811c9dc5u32;
    for track in queue {
        for byte in track
            .id()
            .as_bytes()
            .iter()
            .copied()
            .chain(std::iter::once(0))
        {
            hash = (hash ^ u32::from(byte)).wrapping_mul(16777619);
        }
    }
    hash
}
pub fn with_rick(queue: &[Arc<TrackRecord>]) -> Vec<Arc<TrackRecord>> {
    let at = queue_fnv1a(queue) as usize % (queue.len() + 1);
    let mut out = Vec::with_capacity(queue.len() + 1);
    out.extend_from_slice(&queue[..at]);
    out.push(rick_track());
    out.extend_from_slice(&queue[at..]);
    out
}
pub fn policy_queue(tier: UaTier, queue: &Arc<QueueRecord>) -> Arc<QueueRecord> {
    if tier == UaTier::Rickroll {
        queue.with_rick()
    } else {
        queue.clone()
    }
}

pub fn policy_state(
    state: &crate::model::RoomState,
    tier: UaTier,
    advert_title: &str,
) -> crate::model::RoomState {
    let mut rewritten = state.clone();
    if matches!(tier, UaTier::Advert | UaTier::Rickroll) {
        rewritten.queue_title = advert_title.into();
        if tier == UaTier::Rickroll {
            rewritten.set_queue(policy_queue(tier, state.queue()));
        }
    }
    rewritten
}

pub fn policy_playback_action(
    payload: &crate::wire::PlaybackAction,
    tier: UaTier,
    advert_title: &str,
) -> crate::wire::PlaybackAction {
    let mut rewritten = payload.clone();
    if matches!(tier, UaTier::Advert | UaTier::Rickroll) {
        rewritten.queue_title = advert_title.into();
        rewritten.queue = payload
            .queue
            .as_ref()
            .map(|queue| policy_queue(tier, queue));
    }
    rewritten
}

#[cfg(test)]
mod tests {
    use super::*;
    fn tracks(ids: &[&str]) -> Vec<Arc<TrackRecord>> {
        ids.iter()
            .map(|id| {
                TrackRecord::new(TrackInfo {
                    id: (*id).into(),
                    ..TrackInfo::default()
                })
                .unwrap()
            })
            .collect()
    }

    #[test]
    fn strict_policy_and_go_json_edge_cases() {
        for input in [
            "null",
            "[]",
            "{} {}",
            "{} null",
            r#"{"unknown":[]}"#,
            r#"{"block":"x"}"#,
            r#"{"allow":42}"#,
            r#"{"advert_title":[]}"#,
            "{",
            "",
        ] {
            assert!(UaPolicy::from_json(input.as_bytes()).is_err(), "{input}");
        }
        let p=UaPolicy::from_json(br#"{"BLOCK":[" First ","",null],"block":[" SECOND "],"allow":["second"],"rickroll":null,"advert":null,"Advert_Title":"  hi\u0000 ","advert_title":null}"#).unwrap();
        assert_eq!(p.block, ["second"]);
        assert_eq!(p.advert_title, "hi");
        assert_eq!(p.resolve("FIRST"), UaTier::Allow);
        assert_eq!(p.resolve("SECOND"), UaTier::Block);
        let p = UaPolicy::from_json(br#"{"advert_title":"\u0000\u0001   "}"#).unwrap();
        assert_eq!(p.advert_title, DEFAULT_ADVERT_TITLE);
        let p =
            UaPolicy::from_json(format!(r#"{{"advert_title":"{}"}}"#, "é".repeat(101)).as_bytes())
                .unwrap();
        assert_eq!(p.advert_title.len(), 200);
        assert_eq!(load_ua_policy("").unwrap().resolve(""), UaTier::Allow);
        assert!(UaPolicy::from_json("{\"RİCKROLL\":[]}".as_bytes()).is_err());
        let folded = UaPolicy::from_json("{\"BLOCK\":[\"x\"]}".as_bytes()).unwrap();
        assert_eq!(folded.resolve("x"), UaTier::Block);
    }

    #[test]
    fn policy_precedence_substrings_and_simple_case() {
        let p = UaPolicy::from_json(
            r#"{"block":["B"],"rickroll":["R"],"advert":["A","İ"]}"#.as_bytes(),
        )
        .unwrap();
        for (ua, tier) in [
            ("bar", UaTier::Block),
            ("ra", UaTier::Rickroll),
            ("a", UaTier::Advert),
            ("i", UaTier::Advert),
            ("unknown", UaTier::Allow),
            ("", UaTier::Allow),
        ] {
            assert_eq!(p.resolve(ua), tier);
            assert_eq!(tier.as_str(), to_lower_simple(&format!("{tier:?}")));
        }
    }

    #[test]
    fn fnv_fixtures_and_rick_metadata() {
        for (ids, hash, at) in [
            (vec![], 0x811c9dc5, 0),
            (vec!["a"], 0x2b24d044, 0),
            (vec!["a", "b", "c"], 0xae1e997d, 1),
            (vec!["a", "a"], 0x5b95012d, 1),
        ] {
            let q = tracks(&ids);
            assert_eq!(queue_fnv1a(&q), hash);
            let out = with_rick(&q);
            assert_eq!(out.len(), q.len() + 1);
            assert!(Arc::ptr_eq(&out[at], &rick_track()));
            let originals: Vec<_> = out
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != at)
                .map(|(_, t)| t)
                .collect();
            for (a, b) in originals.iter().zip(&q) {
                assert!(Arc::ptr_eq(a, b));
            }
        }
        let r = rick_track();
        assert_eq!(r.title, "Never Gonna Give You Up");
        assert_eq!(r.artist, "Rick Astley");
        assert_eq!(r.album, "Whenever You Need Somebody");
        assert_eq!(r.duration, 213000);
        assert!(r.suggested_by.is_empty());
        assert_eq!(
            with_rick(std::slice::from_ref(&r))
                .iter()
                .filter(|t| t.id == r.id)
                .count(),
            2
        );
    }

    #[test]
    fn queue_rewrite_is_cached_and_preserves_canonical_handles() {
        let q = QueueRecord::new(tracks(&["a", "b"]));
        assert!(Arc::ptr_eq(&q, &policy_queue(UaTier::Advert, &q)));
        let a = policy_queue(UaTier::Rickroll, &q);
        let b = policy_queue(UaTier::Rickroll, &q);
        assert!(Arc::ptr_eq(&a, &b));
        assert_eq!(q.len(), 2);
        assert_eq!(a.len(), 3);
    }

    #[test]
    fn outbound_policy_preserves_sparse_queues_and_canonical_state() {
        let mut state = crate::model::RoomState::default();
        state.queue_title = "Canonical".into();
        state.set_current_track(Some(rick_track()));
        let canonical_hash = state.state_hash();
        for tier in [UaTier::Allow, UaTier::Block] {
            let rewritten = policy_state(&state, tier, "Advertisement");
            assert_eq!(rewritten.queue_title, "Canonical");
            assert!(Arc::ptr_eq(rewritten.queue(), state.queue()));
        }
        let advert = policy_state(&state, UaTier::Advert, "Advertisement");
        assert_eq!(advert.queue_title, "Advertisement");
        assert!(advert.queue().is_empty());
        let rewritten = policy_state(&state, UaTier::Rickroll, "Advertisement");
        assert_eq!(rewritten.queue().len(), 1);
        assert!(Arc::ptr_eq(
            rewritten.current_track().unwrap(),
            state.current_track().unwrap()
        ));
        assert!(state.queue().is_empty());
        assert_eq!(state.queue_title, "Canonical");
        assert_eq!(state.state_hash(), canonical_hash);
        let payload = crate::wire::PlaybackAction::default();
        let sparse = policy_playback_action(&payload, UaTier::Rickroll, "Advertisement");
        assert!(sparse.queue.is_none());
        assert_eq!(sparse.queue_title, "Advertisement");
        let with_empty = crate::wire::PlaybackAction {
            queue: Some(QueueRecord::new(Vec::new())),
            ..payload
        };
        let rewritten = policy_playback_action(&with_empty, UaTier::Rickroll, "Advertisement");
        assert_eq!(rewritten.queue.unwrap().len(), 1);
        assert!(with_empty.queue.unwrap().is_empty());
    }
}
