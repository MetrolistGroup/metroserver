# How Metrolist and metroserver work together

Metroserver coordinates Listen Together rooms: membership, moderation, queue
metadata and playback timing. Each Metrolist client finds and plays its own audio.
The server never handles audio, library data or downloads.

Metrolist is the reference client. When this document and the Metrolist source
disagree, follow the Metrolist source.

## Where the code is

Both repositories use the `metroproto` submodule for the protobuf schema. In
Metrolist, the client is in
`shared/src/commonMain/kotlin/com/metrolist/shared/listentogether/`.

| Topic | Metrolist | Metroserver |
| --- | --- | --- |
| Message, feature and action names | `network/Protocol.kt` | `src/config.rs` |
| Envelope encoding | `network/ListenTogetherMessageCodec.kt`, `network/PortableMessageCodec.kt` | `src/wire.rs` |
| Input checks | `network/ProtocolPayloadValidation.kt` | `src/validation.rs` |
| Connection and room session | `ListenTogetherManager.kt` | `src/websocket.rs`, `src/rooms.rs`, `src/lifecycle.rs` |
| Queue limits and drift correction | `ListenTogetherPolicies.kt` | `src/state.rs`, `src/playback.rs` |

A new message type, feature or action needs its name added in both
`Protocol.kt` and `src/config.rs`.

## A session from start to end

1. The client connects to `/ws` and sends `client_capabilities`. The server
   answers with `server_capabilities`, which lists the features it enabled and
   whether this client may host.
2. The client creates a room, asks to join one, or sends a saved reconnect token.
   The host approves each join request.
3. The host publishes the current track, the upcoming queue, the volume and the
   position. Each member loads the track and sends `buffer_ready`. The server
   answers that member with `buffer_complete`. A guest first gets the live position
   and whether to play, so nobody waits for the slowest member.
4. Clients send timestamped pings to estimate the server clock. Guests correct
   drift of 50 to 750 ms with a small speed change and seek when it is larger. A
   ping can carry a hash of the client's state. If the hash is wrong, the server sends a full
   `sync_state`.
5. A member who loses the connection keeps their seat for 15 minutes. After 30
   seconds without the host, a connected listener becomes host. The original host
   gets the room back if they return within the 15 minutes.
6. The newest connection for a token holds the seat, and the older one is closed.
7. A room ends when no member has a seat, or when nobody left can host it.

## Limits both sides rely on

| Limit | Value | Set in |
| --- | --- | --- |
| Queue | 1,000 tracks and 200 KiB by the shared estimate | Both |
| Envelope the server accepts | 512 KiB | Server |
| Envelope the client accepts | 256 KiB | Client |
| Decompressed payload | 2 MiB | Both |
| Messages from one client | 60 per second | Server |
| Members in a room | 100 | Server |
| Ping interval | 2 s at first, then 15 s | Client |
| No pong before the client reconnects | 45 s | Client |
| No data before the server disconnects a client | 60 s | Server |

The 200 KiB estimate counts 32 bytes per track plus the length of its text fields.
`publishableQueue` in Metrolist and `queue_bytes` here must use the same formula.
The queue limit is below the client's 256 KiB envelope limit so that a full
snapshot always fits. The `rickroll` policy can add one track after the check.

## Trust

- Only the current connection of the host can control playback or moderate.
- A reconnect token is 256 random bits. Whoever holds it can take the seat.
- User-Agent strings are chosen by the client. The policy is a service rule and
  does not prove who a client is.
- `CF-Connecting-IP` is used only when it comes from a range in
  `TRUSTED_PROXY_CIDRS`. The proxy must replace the header, because the
  connection and room-creation limits count that address.
- Those limits count whole IPv6 addresses. A client that owns a /64 network can
  use many addresses.

## Known gaps

- **Metadata correction.** The server supports `update_track`, which fixes the
  current track's title, artwork or duration without restarting it. Metrolist does
  not use it yet.
- **Duplicate tracks.** `queue_remove` names a track ID, so it cannot pick one of
  two copies of the same track. This needs an ID per queue entry in the schema.
- **Pending requests.** The host is not told when an applicant disconnects before
  an answer.
- **One process.** Rooms live in one server process and are saved every two
  seconds. A crash can lose the last two seconds, and two servers cannot share a
  room.
