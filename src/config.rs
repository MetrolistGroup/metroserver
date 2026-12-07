use ipnet::IpNet;
use std::{
    env, fmt,
    net::{IpAddr, Ipv6Addr},
    path::PathBuf,
    time::Duration,
};

pub const RECONNECT_GRACE_PERIOD: Duration = Duration::from_secs(900);
pub const HOST_FAILOVER_TIMEOUT: Duration = Duration::from_secs(30);
pub const HOST_FAILOVER_CHECK_INTERVAL: Duration = Duration::from_secs(5);
pub const SESSION_CLEANUP_INTERVAL: Duration = Duration::from_secs(60);
pub const EMPTY_ROOM_CLEANUP_TIMEOUT: Duration = Duration::from_secs(300);
pub const EMPTY_ROOM_CLEANUP_INTERVAL: Duration = Duration::from_secs(30);
pub const MIN_ROOM_RETENTION_AFTER_RESTART: Duration = Duration::from_secs(120);
pub const ROOM_CREATE_WINDOW: Duration = Duration::from_secs(60);
pub const READ_TIMEOUT: Duration = Duration::from_secs(60);
pub const WRITE_TIMEOUT: Duration = Duration::from_secs(10);
pub const PING_INTERVAL: Duration = Duration::from_secs(30);
pub const IDLE_TIMEOUT: Duration = Duration::from_secs(120);
pub const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(10);
pub const RESTART_ETA: Duration = Duration::from_secs(5);
pub const STATE_FLUSH_INTERVAL: Duration = Duration::from_secs(2);
pub const MESSAGE_RATE_WINDOW: Duration = Duration::from_secs(1);
pub const SYNC_RESPONSE_INTERVAL: Duration = Duration::from_secs(1);
pub const FLUSH_HEARTBEAT: Duration = Duration::from_secs(30);
pub const DATABASE_LOCK_TIMEOUT: Duration = Duration::from_secs(1);
pub const MAX_ACTION_TRANSIT_COMPENSATION: Duration = Duration::from_secs(30);
pub const HTTP_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);
pub const CLIENT_DRAIN_TIMEOUT: Duration = Duration::from_secs(8);
pub const FORCED_DISCONNECT_TIMEOUT: Duration = Duration::from_secs(1);
pub const MAX_USERNAME_LENGTH: usize = 50;
pub const MAX_ROOM_CODE_LENGTH: usize = 10;
pub const MAX_TRACK_ID_LENGTH: usize = 200;
pub const MAX_TRACK_TITLE_LENGTH: usize = 200;
pub const MAX_TRACK_ARTIST_LENGTH: usize = 200;
pub const MAX_TRACK_URL_LENGTH: usize = 2048;
pub const MAX_QUEUE_SIZE: usize = 1000;
pub const MAX_QUEUE_INPUT_SIZE: usize = 2000;
pub const MAX_PENDING_JOINS: usize = 100;
pub const MAX_PENDING_SUGGESTIONS: usize = 100;
pub const MAX_SUGGESTIONS_PER_USER: usize = 10;
pub const MAX_QUEUE_BYTES: usize = 204800;
pub const MAX_CLIENTS: usize = 10000;
pub const MAX_ROOMS: usize = 10000;
pub const MAX_CLIENTS_PER_ROOM: usize = 100;
pub const MAX_CONNECTIONS_PER_SOURCE: usize = 32;
pub const MAX_ROOM_CREATES_PER_SOURCE: usize = 10;
pub const MAX_READ_MESSAGE_SIZE: usize = 524288;
pub const MAX_HEADER_BYTES: usize = 65536;
pub const MAX_MESSAGES_PER_WINDOW: usize = 60;
pub const MAX_ENVELOPE_TYPE_LENGTH: usize = 64;
pub const MAX_DECODED_PAYLOAD_SIZE: usize = 2097152;
pub const MAX_CLIENT_FEATURES: usize = 32;
pub const MAX_FEATURE_NAME_LENGTH: usize = 64;
pub const MAX_USER_AGENT_LENGTH: usize = 512;
pub const MAX_TRACKED_USER_AGENTS: usize = 10000;
pub const MAX_STATE_FILE_SIZE: usize = 52428800;
pub const SEND_QUEUE_CAPACITY: usize = 256;
pub const MAX_SEND_QUEUE_BYTES: usize = 8388608;
pub const PONG_QUEUE_CAPACITY: usize = 8;
pub const COMPRESSION_THRESHOLD: usize = 100;
pub const ROOM_CODE_LENGTH: usize = 8;
pub const MAX_ROOM_CODE_ATTEMPTS: usize = 100;
pub const SESSION_TOKEN_BYTES: usize = 32;
pub const MAX_TRACK_DURATION: i64 = 86_400_000;
pub const UNKNOWN_RTT_MS: i64 = 3_600_000;
pub const MAX_DRIFT_SAMPLE_AGE_MS: i64 = 10_000;
pub const DEFAULT_DATABASE_FILE: &str = "metroserver.db";
pub const DEFAULT_PORT: &str = "8080";
pub const STATE_FILE: &str = "server_state.json";
pub const SERVER_VERSION: &str = "2";
pub const ROOM_CODE_ALPHABET: &str = "1234567890QWERTYUPASDFGHJLKZXCVBNM";
pub const DEFAULT_ADVERT_TITLE: &str =
    "⚠️ Unofficial client — get Metrolist: github.com/MetrolistGroup/Metrolist";
pub const BLOCKED_CLIENT_MESSAGE: &str = "This client is not permitted on this server. Use Metrolist: github.com/MetrolistGroup/Metrolist";
pub const DEFAULT_JOIN_REJECTION: &str = "Join request rejected by host";
pub const DEFAULT_KICK_REASON: &str = "You have been kicked from the room";
pub const ROOM_CLOSED_REASON: &str = "Room closed: nobody left can host it";
pub const ROOM_UNAVAILABLE_REASON: &str = "Room is no longer available";
pub const SERVER_RESTARTING_MESSAGE: &str = "Server restarting";
pub const RESTART_CLOSE_REASON: &str = "server restarting";
pub const BLOCK_CLOSE_REASON: &str = "blocked client";
pub const MSG_TYPE_CREATE_ROOM: &str = "create_room";
pub const MSG_TYPE_JOIN_ROOM: &str = "join_room";
pub const MSG_TYPE_LEAVE_ROOM: &str = "leave_room";
pub const MSG_TYPE_APPROVE_JOIN: &str = "approve_join";
pub const MSG_TYPE_REJECT_JOIN: &str = "reject_join";
pub const MSG_TYPE_PLAYBACK_ACTION: &str = "playback_action";
pub const MSG_TYPE_BUFFER_READY: &str = "buffer_ready";
pub const MSG_TYPE_KICK_USER: &str = "kick_user";
pub const MSG_TYPE_TRANSFER_HOST: &str = "transfer_host";
pub const MSG_TYPE_PING: &str = "ping";
pub const MSG_TYPE_REQUEST_SYNC: &str = "request_sync";
pub const MSG_TYPE_RECONNECT: &str = "reconnect";
pub const MSG_TYPE_SUGGEST_TRACK: &str = "suggest_track";
pub const MSG_TYPE_APPROVE_SUGGESTION: &str = "approve_suggestion";
pub const MSG_TYPE_REJECT_SUGGESTION: &str = "reject_suggestion";
pub const MSG_TYPE_CLIENT_CAPABILITIES: &str = "client_capabilities";
pub const MSG_TYPE_ROOM_CREATED: &str = "room_created";
pub const MSG_TYPE_JOIN_REQUEST: &str = "join_request";
pub const MSG_TYPE_JOIN_APPROVED: &str = "join_approved";
pub const MSG_TYPE_JOIN_REJECTED: &str = "join_rejected";
pub const MSG_TYPE_USER_JOINED: &str = "user_joined";
pub const MSG_TYPE_USER_LEFT: &str = "user_left";
pub const MSG_TYPE_SYNC_PLAYBACK: &str = "sync_playback";
pub const MSG_TYPE_BUFFER_WAIT: &str = "buffer_wait";
pub const MSG_TYPE_BUFFER_COMPLETE: &str = "buffer_complete";
pub const MSG_TYPE_ERROR: &str = "error";
pub const MSG_TYPE_PONG: &str = "pong";
pub const MSG_TYPE_HOST_CHANGED: &str = "host_changed";
pub const MSG_TYPE_KICKED: &str = "kicked";
pub const MSG_TYPE_SYNC_STATE: &str = "sync_state";
pub const MSG_TYPE_RECONNECTED: &str = "reconnected";
pub const MSG_TYPE_USER_RECONNECTED: &str = "user_reconnected";
pub const MSG_TYPE_USER_DISCONNECTED: &str = "user_disconnected";
pub const MSG_TYPE_SUGGESTION_RECEIVED: &str = "suggestion_received";
pub const MSG_TYPE_SUGGESTION_APPROVED: &str = "suggestion_approved";
pub const MSG_TYPE_SUGGESTION_REJECTED: &str = "suggestion_rejected";
pub const MSG_TYPE_SERVER_CAPABILITIES: &str = "server_capabilities";
pub const MSG_TYPE_ACK: &str = "ack";
pub const MSG_TYPE_SERVER_RESTARTING: &str = "server_restarting";
pub const MSG_TYPE_SUGGESTION_SUBMITTED: &str = "suggestion_submitted";
pub const FEATURE_REQUEST_ID: &str = "request_id";
pub const FEATURE_ORIGIN_TAG: &str = "origin_tag";
pub const FEATURE_DRIFT_REPORT: &str = "drift_report";
pub const FEATURE_DESYNC_CANARY: &str = "desync_canary";
pub const FEATURE_SERVER_RESTARTING: &str = "server_restarting";
pub const FEATURE_SUGGESTION_ACK: &str = "suggestion_ack";
pub const FEATURE_REPLACE_QUEUE: &str = "replace_queue";
pub const FEATURE_HOST_SEQUENCE: &str = "host_sequence";
pub const FEATURE_TRACK_REVISION: &str = "track_revision";
pub const FEATURE_UPDATE_TRACK: &str = "update_track";
pub const ACTION_PLAY: &str = "play";
pub const ACTION_PAUSE: &str = "pause";
pub const ACTION_SEEK: &str = "seek";
pub const ACTION_SKIP_NEXT: &str = "skip_next";
pub const ACTION_SKIP_PREV: &str = "skip_prev";
pub const ACTION_CHANGE_TRACK: &str = "change_track";
pub const ACTION_QUEUE_ADD: &str = "queue_add";
pub const ACTION_QUEUE_REMOVE: &str = "queue_remove";
pub const ACTION_QUEUE_CLEAR: &str = "queue_clear";
pub const ACTION_SYNC_QUEUE: &str = "sync_queue";
pub const ACTION_SET_VOLUME: &str = "set_volume";
pub const ACTION_UPDATE_TRACK: &str = "update_track";
pub const SERVER_FEATURES: [&str; 10] = [
    FEATURE_REQUEST_ID,
    FEATURE_ORIGIN_TAG,
    FEATURE_DRIFT_REPORT,
    FEATURE_DESYNC_CANARY,
    FEATURE_SERVER_RESTARTING,
    FEATURE_SUGGESTION_ACK,
    FEATURE_REPLACE_QUEUE,
    FEATURE_HOST_SEQUENCE,
    FEATURE_TRACK_REVISION,
    FEATURE_UPDATE_TRACK,
];

#[derive(Clone, Debug)]
pub struct Config {
    pub port: String,
    pub database_file: PathBuf,
    pub trusted_proxies: Vec<IpNet>,
    pub ua_policy_file: PathBuf,
    pub ua_admin_token: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError(pub String);

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for ConfigError {}

impl Config {
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_lookup(|name| env::var(name).ok())
    }

    pub fn from_lookup(
        mut lookup: impl FnMut(&str) -> Option<String>,
    ) -> Result<Self, ConfigError> {
        let port = lookup("PORT")
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_PORT.into());
        if port.len() > 5 {
            return Err(ConfigError("Invalid port".into()));
        }
        let database_file = lookup("DATABASE_FILE")
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| DEFAULT_DATABASE_FILE.into())
            .into();
        let trusted_proxies = match lookup("TRUSTED_PROXY_CIDRS") {
            Some(value) => parse_trusted_proxies(&value)?,
            None => parse_trusted_proxies("127.0.0.0/8,::1/128")?,
        };
        Ok(Self {
            port,
            database_file,
            trusted_proxies,
            ua_policy_file: lookup("UA_POLICY_FILE").unwrap_or_default().into(),
            ua_admin_token: lookup("UA_ADMIN_TOKEN").unwrap_or_default(),
        })
    }
}

pub fn parse_trusted_proxies(value: &str) -> Result<Vec<IpNet>, ConfigError> {
    value
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|entry| {
            let prefix: IpNet = entry
                .parse()
                .map_err(|e| ConfigError(format!("invalid trusted proxy CIDR {entry:?}: {e}")))?;
            let prefix = match prefix {
                IpNet::V6(v6) if v6.addr().to_ipv4_mapped().is_some() => {
                    if v6.prefix_len() < 96 {
                        return Err(ConfigError(format!(
                            "mapped trusted proxy CIDR {entry:?} must have at least 96 prefix bits"
                        )));
                    }
                    IpNet::new(
                        IpAddr::V4(v6.addr().to_ipv4_mapped().unwrap()),
                        v6.prefix_len() - 96,
                    )
                    .unwrap()
                }
                other => other,
            };
            Ok(prefix.trunc())
        })
        .collect()
}

fn unmap(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map(IpAddr::V4).unwrap_or(ip),
        _ => ip,
    }
}

pub fn extract_request_source(
    remote_addr: &str,
    cf_connecting_ip: Option<&str>,
    trusted_proxies: &[IpNet],
) -> String {
    // Go returns the original RemoteAddr when SplitHostPort fails.
    let host = if let Some(bracketed) = remote_addr.strip_prefix('[') {
        match bracketed.split_once("]:") {
            Some((host, port)) if !port.contains([':', '[', ']']) && !host.contains(['[', ']']) => {
                host
            }
            _ => return remote_addr.into(),
        }
    } else {
        match remote_addr.split_once(':') {
            Some((host, port)) if !port.contains(':') && !remote_addr.contains(['[', ']']) => host,
            _ => return remote_addr.into(),
        }
    };
    if let Some((address, zone)) = host.split_once('%') {
        return match address.parse::<Ipv6Addr>() {
            Ok(address) if !zone.is_empty() => format!("{address}%{zone}"),
            _ => host.into(),
        };
    }
    let Ok(peer) = host.parse::<IpAddr>() else {
        return host.into();
    };
    let peer = unmap(peer);
    if trusted_proxies.iter().any(|net| net.contains(&peer))
        && let Some(forwarded) = cf_connecting_ip.and_then(|s| s.trim().parse::<IpAddr>().ok())
    {
        return unmap(forwarded).to_string();
    }
    peer.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_and_environment_parity() {
        let config = Config::from_lookup(|_| None).unwrap();
        assert_eq!(config.port, "8080");
        assert_eq!(config.database_file, PathBuf::from("metroserver.db"));
        assert_eq!(config.trusted_proxies.len(), 2);
        let config = Config::from_lookup(|key| match key {
            "PORT" => Some("abc".into()),
            "TRUSTED_PROXY_CIDRS" => Some(String::new()),
            "UA_ADMIN_TOKEN" => Some(" secret ".into()),
            _ => Some(String::new()),
        })
        .unwrap();
        assert_eq!(config.port, "abc");
        assert!(config.trusted_proxies.is_empty());
        assert_eq!(config.ua_admin_token, " secret ");
        assert!(Config::from_lookup(|k| (k == "PORT").then(|| "123456".into())).is_err());
    }

    #[test]
    fn cidrs_mask_and_unmap() {
        let nets =
            parse_trusted_proxies(" 10.1.2.3/8, , ::ffff:192.0.2.123/120, ::1/128 ").unwrap();
        assert_eq!(
            nets.iter().map(ToString::to_string).collect::<Vec<_>>(),
            ["10.0.0.0/8", "192.0.2.0/24", "::1/128"]
        );
        assert_eq!(
            parse_trusted_proxies("::ffff:192.0.2.1/96").unwrap()[0].to_string(),
            "0.0.0.0/0"
        );
        for input in ["::ffff:192.0.2.1/95", "127.0.0.1", "bad", "fe80::1%lo/64"] {
            assert!(parse_trusted_proxies(input).is_err(), "{input}");
        }
    }

    #[test]
    fn source_only_trusts_configured_peer_and_single_address() {
        let nets = parse_trusted_proxies("127.0.0.0/8,::1/128").unwrap();
        for (remote, cf, expected) in [
            ("127.0.0.1:123", " 203.0.113.1 ", "203.0.113.1"),
            ("198.51.100.1:123", "203.0.113.1", "198.51.100.1"),
            (
                "[::ffff:127.0.0.1]:123",
                "::ffff:203.0.113.1",
                "203.0.113.1",
            ),
            ("[::1]:123", "203.0.113.1, 203.0.113.2", "::1"),
            ("[::1]:123", "fe80::1%lo", "::1"),
            ("localhost:123", "203.0.113.1", "localhost"),
            ("::ffff:127.0.0.1", "203.0.113.1", "::ffff:127.0.0.1"),
            ("[FE80:0000::1%lo]:123", "203.0.113.1", "fe80::1%lo"),
        ] {
            assert_eq!(extract_request_source(remote, Some(cf), &nets), expected);
        }
    }
}
