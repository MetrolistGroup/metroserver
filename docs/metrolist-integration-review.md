# Metrolist and metroserver integration review

Reviewed on 6 December 2026. Metrolist and metroserver share the same upstream
`metroproto` revision, `c65557e90e90c23e62101e69bbdc98af9f6c7ce5`. The fixes preserve
that schema and the existing negotiation with older servers.

Metroserver coordinates Listen Together rooms, moderation, queue metadata and
playback timing. Each Metrolist client resolves and plays its own audio. This
integration does not synchronize library databases, downloaded files or audio
bytes. Device Connect has a separate protocol and lifecycle.

The main problems were inconsistent validation at message boundaries and
ordering during reconnects and host changes. Both repositories now contain
fixes and focused regressions. Faster recovery and more precise playback can
build on the existing protocol, while durable multi-node rooms need a separate
storage and consensus design.

## Connection and playback flow

1. The native client connects over WSS, negotiates protobuf, compression and
   optional capabilities, then creates a room, requests admission or presents a
   saved reconnect token. Changing servers clears the previous room and token.
2. The server owns room membership and host authority. Admission requires host
   approval. Host controls require the active connection object as well as the
   user identity, so a replaced socket cannot keep controlling the room.
3. The host publishes the current track, upcoming queue, volume and timeline.
   Guests load tracks outside the receive loop, then acknowledge buffer
   readiness. Queue and playback revisions reject older state; connection and
   playback generations discard work from replaced transports and canceled loads.
4. Timestamped pings estimate the server clock. Playback anchors account for
   transit time, and guests correct small drift with temporary speed changes.
   Larger drift uses a seek. Queue hashes can request a complete repair snapshot.
5. Disconnects retain membership for a 15-minute grace period. After 30 seconds
   without the host, a connected eligible listener can take over. The original
   owner can reclaim the room during that grace period.

The client logic is shared by Android, desktop and iOS, with platform playback
adapters. JVM and native targets use separate codecs, so validation must agree
across both implementations. The source contracts are in Metrolist's
`ListenTogetherManager.kt`, `ListenTogetherPorts.kt`, `Protocol.kt`,
`ProtocolPayloadValidation.kt`, `MessageCodec.kt` and `PortableMessageCodec.kt`.
Server handlers are under [internal/server](../internal/server).

## Security and correctness fixes

| Finding | Impact and conditions | Change |
| --- | --- | --- |
| Unconditional forwarded-address trust | Direct connections could choose the address used by connection and room-creation limits. Exposure depended on how the origin listener was reachable. | Only configured proxy CIDRs may supply `CF-Connecting-IP`; parse and canonicalize the address before using it. Default trust covers local tunnel connectors. |
| Unrestricted WebSocket origins | Arbitrary websites could open browser connections to the service. This was an abuse concern, not cookie-based account theft. | Restore Gorilla's same-host origin policy. Native clients without an Origin header continue to work. |
| Unrelated playback fields reached guests | A host could attach unused queue, track or numeric fields to another action, bypassing the validation normally applied to those fields. Guests could receive incompatible or oversized state. | Publish only action-relevant track and queue fields, use authoritative room position and volume, and validate track identifiers. |
| Capability limits ran after allocation | Repeated feature entries were decoded before the 32-entry limit was checked. | Count repeated feature fields before protobuf allocates their decoded representation, using the existing queue-counting approach. |
| Refused reconnect displaced the live host | A reconnect with a valid host token from a client forbidden to host closed the original connection before refusing the replacement. | Check current host and owner eligibility before changing the old connection. |
| Historical host status controlled reconnect | A former host could be refused when returning as a guest after an explicit ownership change. | Authorize against current room host and owner identity. |
| Host notifications arrived out of order | A new host could receive an admission request or suggestion before `host_changed`; the client would ignore the work. | Serialize submission and delivery with host changes through `room.syncMu`. |
| Canary repair snapshots bypassed delivery ordering | A repair snapshot could be queued outside the lock that orders playback updates. | Use the same synchronization lock for snapshot capture and delivery. |
| Failed actions partly changed state | A rejected queue replacement could change its title, and a rejected action could consume a host sequence. | Commit the title and sequence only after validation succeeds. |
| Tokenless members survived restart | A snapshot taken during expiry could restore a disconnected member without a reconnect token, including when no tokens remained. | Drop those members from current snapshots, clear abandoned host and owner identities, and retain legacy migration handling. |
| An irrecoverably hostless room survived reconnect | The last returning member could be ineligible to host, leaving a room that could never resume normal operation. | Close the room when no connected or disconnected member can supply a host. |
| Missing application pongs did not recover transport | An open socket could keep the client attached despite missing protocol replies. | Reconnect after 45 seconds without liveness confirmation while retaining the room session. Empty legacy pongs confirm liveness without calibrating the clock. |
| Idle snapshots retained stale upcoming tracks | The client paused an idle room without applying its empty queue. | Apply the canonical queue through the existing queue-clear path. |
| Invalid numeric playback state reached clients | Both codecs accepted non-finite volume, negative position and revisions outside the shared signed range. | Run shared numeric validation before applying decoded playback state. |
| Clock calculations could wrap | Large positions could overflow before clamping. Impossible processing intervals became zero-RTT samples. | Saturate position projection and reject impossible samples. |
| Failed host imports could resume old audio | Queue preparation returned without a success result, and the manager started playback unconditionally. | Wait for the requested track to become ready; preserve failed imports for retry. |

Two further checks harden stale internal state: expiry and reconnect compare
the disconnected-session timestamp, and room closure verifies that the room
object is still registered. These protect constructed stale states. An
externally reachable sequence causing those states was not established.

The former predictable fallback for reconnect tokens was removed. It was
unreachable under the declared Go version because `crypto/rand.Read` already
terminates the process on entropy failure. This is cleanup of a misleading
fallback, not a demonstrated token-prediction vulnerability. See the
[Go 1.24 release notes](https://go.dev/doc/go1.24).

## Dependencies and deployment

The initial CI scan identified
[GO-2026-6278](https://pkg.go.dev/vuln/GO-2026-6278) in Gorilla WebSocket v1.5.3.
The dependency now pins the upstream fix,
`v1.5.4-0.20240701034025-d67f41855da4`, which uses secure randomness for client
mask keys. Metroserver primarily accepts server connections; the advisory's
client-mask mechanism does not establish a remote account compromise here.
The vulnerable dependency is still removed rather than exempted from scanning.

Go 1.25.6 and Alpine 3.20 were outside their normal support windows. Builds and
CI now use Go 1.26.11, and the runtime image uses Alpine 3.24. Those branches are
supported according to the [Go release policy](https://go.dev/doc/devel/release)
and [Alpine release table](https://alpinelinux.org/releases/). CI now checks
reachable vulnerabilities with a pinned `govulncheck` release.

For deployment, set `TRUSTED_PROXY_CIDRS` to the actual connector ranges when
the proxy runs outside loopback. A trusted proxy must replace the client-IP
header. Keep the origin restricted to the intended ingress. The server's
documented connection and creation limits depend on correctly identifying that
source. See [configuration](../README.md#configuration).

## Controls already present

- Host approval protects room admission. Guests cannot control host playback,
  approve joins or transfer ownership. Replaced connection objects fail active
  membership checks.
- Reconnect tokens contain 256 random bits. The server database uses mode 0600.
  The Metrolist session preference belongs to its secure settings registry, and
  server changes clear the saved session before using another endpoint.
- Input has a 512 KiB wire limit and a 2 MiB decoded limit. Stored canonical
  queues have at most 1,000 tracks within a 200 KiB estimate. The recipient's
  rickroll policy can insert one additional track after those checks, so a
  published queue can contain 1,001 tracks and exceed that estimate. Clients
  must enforce their own envelope and decoded limits rather than treating
  the stored-queue budget as a received-queue limit.
- Room capacity, pending admissions, suggestions and per-user suggestions are
  bounded. Full repair snapshots are throttled. A slow client's outbound
  backlog is bounded and closes the connection instead of silently dropping
  state changes.
- The receive loop stays independent of media loading. Generation checks,
  revisions and track readiness prevent old loads from applying after newer
  state. Server broadcasts encode once per recipient policy and compression
  combination.
- The User-Agent report requires an admin token and is absent when no token is
  configured. User-Agent policy changes only the chosen recipient's payload;
  it does not rewrite canonical room state.

User-Agent strings remain client-controlled. The policy is an operator's
service rule, not proof of client identity. Actual control comes from room
membership, host authority and reconnect-token possession. Anyone controlling
an approved host can change that room's music by design. A custom server can
observe room metadata and direct playback for clients that choose it.

## Synchronization improvements

| Priority | Improvement | Benefit and required work |
| --- | --- | --- |
| Next | Publish corrected track metadata | The server already supports negotiated `update_track`. Add shared client support and publish duration, artwork and title changes without restarting the current occurrence. Keep the older-server path. |
| Next | Reconcile pending moderation work | Add cancellation events for departed applicants and removed suggestions. Include a guest's pending suggestion IDs in reconnect state so process death does not leave uncertain outcomes. This needs coordinated schema and codec changes. |
| Next | Give each queue occurrence its own identity | Full snapshots preserve duplicates, but incremental queue removal still addresses a track ID and removes matching occurrences. Occurrence IDs would make duplicate edits unambiguous. Add them upstream and negotiate their use. |
| Next | Schedule a common playback start | An additive future server timestamp can let prepared guests begin against one anchor. Define late-ready behavior and measure actual audio output delay on each platform before claiming tighter alignment. |
| Later | Tune failure detection from measurements | Current client ping intervals are 2 seconds during clock warmup and 15 seconds afterward, with a 45-second application timeout. Server read timeout is 60 seconds; host failover waits 30 seconds and runs every 5 seconds. These do not promise recovery within a few seconds. Shorter deadlines need background, cellular and battery measurements. |
| Later | Expose bounded sync diagnostics | Aggregate RTT, accepted clock samples, drift, buffer wait and reconnect outcomes without logging tokens, queues or user identifiers. These distinguish transport delay from media preparation and output latency. |
| Separate design | Durable multi-node rooms | Room state lives in one process with periodic bbolt snapshots. Acknowledged updates can precede the next two-second flush. Multiple active nodes need ordered ownership, durable acknowledgements, partition rules and a single authority for each room. Copying snapshots or adding DNS failover does not provide those guarantees. |

The smallest next protocol addition is negotiated metadata correction. It uses
an action already implemented by the server and avoids changes to room
ownership or persistence. Scheduled playback and multi-node durability require
separate measured designs.

## Verification and release limits

Existing Go protocol and lifecycle suites cover the server fixes, including
race-enabled CI. Existing Metrolist protocol suites cover JVM and portable
numeric decoding, clock bounds, idle queues, missing pongs and legacy pongs.
Formatting, whitespace checks and workflow linting run before publication.
Builds and tests run in CI, with Android, desktop and iOS checks for shared code.
Use the PR checks for the result on each exact head commit.

The first server race suite passed; its newly added dependency scan then
identified the Gorilla advisory above. The updated dependency requires a fresh
green run before merge. Physical audio alignment, cellular transitions,
background behavior and recovery across a real service restart still need
multi-device verification. Production deployment and proxy configuration were
not changed by this source review.
