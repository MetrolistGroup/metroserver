use crate::{
    config::*,
    state::{Queue, RoomState, TrackRecord, state_hash},
    validation::sanitize_string,
    wire::pb,
};
use serde::Deserialize;
use std::{borrow::Cow, fmt, path::Path};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum UaTier {
    #[default]
    Allow,
    Advert,
    Rickroll,
    Block,
}
impl UaTier {
    pub fn rewrites_titles(self) -> bool {
        matches!(self, Self::Advert | Self::Rickroll)
    }
}

/// Lowercase User-Agent fragments per tier. The strictest matching tier wins.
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

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
#[derive(Default)]
struct PolicyFile {
    // Older policy files list allowed clients, which are the default now.
    #[serde(rename = "allow")]
    _allow: Vec<String>,
    block: Vec<String>,
    rickroll: Vec<String>,
    advert: Vec<String>,
    advert_title: String,
}

#[derive(Debug)]
pub enum PolicyError {
    Io(std::io::Error),
    Json(serde_json::Error),
}
impl fmt::Display for PolicyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "read User-Agent policy: {e}"),
            Self::Json(e) => write!(f, "parse User-Agent policy: {e}"),
        }
    }
}
impl std::error::Error for PolicyError {}

impl UaPolicy {
    pub fn from_json(data: &[u8]) -> Result<Self, PolicyError> {
        let file: PolicyFile = serde_json::from_slice(data).map_err(PolicyError::Json)?;
        let patterns = |list: Vec<String>| {
            list.iter()
                .map(|pattern| pattern.trim().to_lowercase())
                // An empty fragment would match every client.
                .filter(|pattern| !pattern.is_empty())
                .collect()
        };
        let mut policy = Self {
            block: patterns(file.block),
            rickroll: patterns(file.rickroll),
            advert: patterns(file.advert),
            ..Self::default()
        };
        let title = sanitize_string(&file.advert_title, MAX_TRACK_TITLE_LENGTH);
        if !title.is_empty() {
            policy.advert_title = title;
        }
        Ok(policy)
    }
    /// An empty path means no policy.
    pub fn load(path: &Path) -> Result<Self, PolicyError> {
        if path.as_os_str().is_empty() {
            return Ok(Self::default());
        }
        Self::from_json(&std::fs::read(path).map_err(PolicyError::Io)?)
    }
    pub fn resolve(&self, user_agent: &str) -> UaTier {
        let ua = user_agent.to_lowercase();
        [
            (&self.block, UaTier::Block),
            (&self.rickroll, UaTier::Rickroll),
            (&self.advert, UaTier::Advert),
        ]
        .into_iter()
        .find(|(patterns, _)| patterns.iter().any(|pattern| ua.contains(pattern)))
        .map_or(UaTier::Allow, |(_, tier)| tier)
    }
}

/// Slips one track into the queue at a position that stays the same until the queue changes.
fn with_rick(queue: &Queue) -> Queue {
    let mut tracks = queue.to_vec();
    tracks.insert(
        state_hash(None, queue) as usize % (queue.len() + 1),
        TrackRecord::new(pb::TrackInfo {
            id: "dQw4w9WgXcQ".into(),
            title: "Never Gonna Give You Up".into(),
            artist: "Rick Astley".into(),
            album: "Whenever You Need Somebody".into(),
            duration: 213_000,
            thumbnail: "https://i.ytimg.com/vi/dQw4w9WgXcQ/hqdefault.jpg".into(),
            suggested_by: String::new(),
        }),
    );
    tracks.into()
}

pub fn queue_for(tier: UaTier, queue: &Queue) -> Queue {
    if tier == UaTier::Rickroll {
        with_rick(queue)
    } else {
        queue.clone()
    }
}

/// The room as a client of this tier may see it. The room itself never changes.
pub fn state_for<'a>(tier: UaTier, advert_title: &str, state: &'a RoomState) -> Cow<'a, RoomState> {
    if !tier.rewrites_titles() {
        return Cow::Borrowed(state);
    }
    Cow::Owned(RoomState {
        queue_title: advert_title.into(),
        queue: queue_for(tier, &state.queue),
        ..state.clone()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn queue(ids: &[&str]) -> Queue {
        ids.iter()
            .map(|id| {
                TrackRecord::new(pb::TrackInfo {
                    id: (*id).into(),
                    ..Default::default()
                })
            })
            .collect()
    }

    #[test]
    fn policy_files_are_strict_and_normalized() {
        for input in [
            "",
            "{",
            "null",
            "{} {}",
            r#"{"unknown":[]}"#,
            r#"{"block":"x"}"#,
            r#"{"advert_title":[]}"#,
        ] {
            assert!(UaPolicy::from_json(input.as_bytes()).is_err(), "{input}");
        }
        let policy = UaPolicy::from_json(
            br#"{"allow":["second"],"block":[" SECOND ",""],"advert_title":"  hi\u0000 "}"#,
        )
        .unwrap();
        assert_eq!(policy.block, ["second"]);
        assert_eq!(policy.advert_title, "hi");
        let blank = UaPolicy::from_json(br#"{"advert_title":"\u0000   "}"#).unwrap();
        assert_eq!(blank.advert_title, DEFAULT_ADVERT_TITLE);
        UaPolicy::from_json(include_bytes!("../ua_policy.example.json")).unwrap();
        assert_eq!(
            UaPolicy::load(Path::new("")).unwrap().resolve("anything"),
            UaTier::Allow
        );
    }

    #[test]
    fn the_strictest_matching_tier_wins() {
        let policy =
            UaPolicy::from_json(br#"{"block":["B"],"rickroll":["R"],"advert":["A"]}"#).unwrap();
        for (ua, tier) in [
            ("bar", UaTier::Block),
            ("RA", UaTier::Rickroll),
            ("a", UaTier::Advert),
            ("unknown", UaTier::Allow),
            ("", UaTier::Allow),
        ] {
            assert_eq!(policy.resolve(ua), tier);
        }
    }

    #[test]
    fn rewrites_are_stable_and_leave_the_room_alone() {
        let state = RoomState {
            queue: queue(&["a", "b", "dQw4w9WgXcQ"]),
            queue_title: "Canonical".into(),
            ..Default::default()
        };
        for tier in [UaTier::Allow, UaTier::Block] {
            assert!(matches!(state_for(tier, "Ad", &state), Cow::Borrowed(_)));
        }
        let advert = state_for(UaTier::Advert, "Ad", &state);
        assert_eq!(advert.queue_title, "Ad");
        assert!(Arc::ptr_eq(&advert.queue, &state.queue));
        let ids = |queue: &Queue| queue.iter().map(|t| t.id().to_owned()).collect::<Vec<_>>();
        let first = state_for(UaTier::Rickroll, "Ad", &state);
        assert_eq!(first.queue.len(), 4);
        assert_eq!(
            ids(&first.queue),
            ids(&state_for(UaTier::Rickroll, "Ad", &state).queue)
        );
        assert_eq!(queue_for(UaTier::Rickroll, &queue(&[])).len(), 1);
        assert_eq!(state.queue_title, "Canonical");
        assert_eq!(state.queue.len(), 3);
    }
}
