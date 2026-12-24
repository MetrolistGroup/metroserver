use crate::{
    client::{Client, broadcast},
    config::*,
    playback::send_queue_title,
    rooms::{send_notice, send_suggestion},
    server::{
        AppResult, RequestContext, Room, Server, decode, error, require_hosting_tier, required,
    },
    state::{RoomInner, Seat},
    wire::{self, DecodedRequest, pb},
};
use std::sync::{Arc, atomic::Ordering};
use tokio::{
    task::JoinHandle,
    time::{Instant, MissedTickBehavior, interval_at},
};

/// The connected member with the lowest round trip among those who may host.
pub(crate) fn pick_deputy(inner: &RoomInner) -> Option<String> {
    inner
        .members
        .iter()
        .filter(|member| member.client().is_some_and(|c| c.can_host()))
        .min_by_key(|member| {
            let rtt = member
                .client()
                .map_or(0, |c| c.rtt_ms.load(Ordering::Relaxed));
            (if rtt <= 0 { UNKNOWN_RTT_MS } else { rtt }, &member.id)
        })
        .map(|member| member.id.clone())
}
/// Returns whether the host changed. An empty ID leaves the room without one.
pub(crate) fn assign_host(inner: &mut RoomInner, id: String) -> bool {
    // Sequences count per host connection.
    inner.last_host_sequence = 0;
    let changed = inner.host_id != id;
    inner.host_id = id;
    changed
}
/// Announces a changed host, then hands it every request that waits for a decision.
pub(crate) fn deliver_host(inner: &RoomInner, changed: bool, except: Option<&Arc<Client>>) {
    let Some((member, host)) = inner
        .member(&inner.host_id)
        .and_then(|member| Some((member, member.client()?)))
    else {
        return;
    };
    if changed {
        broadcast(
            inner
                .online()
                .filter(|c| except.is_none_or(|except| !Arc::ptr_eq(c, except))),
            MSG_TYPE_HOST_CHANGED,
            &pb::HostChangedPayload {
                new_host_id: member.id.clone(),
                new_host_name: member.username.clone(),
            },
        );
    }
    for (user_id, applicant) in &inner.pending_joins {
        if !applicant.is_closed() {
            host.send(
                MSG_TYPE_JOIN_REQUEST,
                &pb::JoinRequestPayload {
                    user_id: user_id.clone(),
                    username: applicant.username(),
                },
                0,
            );
        }
    }
    for suggestion in &inner.suggestions {
        send_suggestion(host, suggestion);
    }
}
fn host_absent(inner: &RoomInner, now: i64) -> bool {
    inner
        .host_away_since()
        .is_some_and(|since| now - since >= HOST_FAILOVER_TIMEOUT.as_millis() as i64)
}
fn expired(since: Option<i64>, now: i64) -> bool {
    since.is_some_and(|since| now - since > RECONNECT_GRACE_PERIOD.as_millis() as i64)
}

impl Server {
    pub async fn remove_client(&self, client: &Arc<Client>) {
        client.hard_close();
        self.cancel_join(client).await;
        if let Some(room) = client.room() {
            let _gate = room.sync_gate.lock().await;
            self.reserve_seat(&room, &mut room.inner.write(), client);
        }
        self.registry.write().clients.remove(&client.connection_id);
    }

    /// Detaches a connection from its seat, which stays reserved for a reconnect.
    fn reserve_seat(&self, room: &Room, inner: &mut RoomInner, client: &Arc<Client>) {
        client.clear_affiliation();
        let Some(id) = inner.seat_of(client).map(|member| member.id.clone()) else {
            return;
        };
        let member = inner.member_mut(&id).expect("the seat was just found");
        member.seat = Seat::Away(self.now_ms());
        let username = member.username.clone();
        self.mark_dirty(room);
        broadcast(
            inner.online(),
            MSG_TYPE_USER_DISCONNECTED,
            &pb::UserDisconnectedPayload {
                user_id: id,
                username,
            },
        );
    }

    pub(crate) async fn reconnect(
        &self,
        client: &Arc<Client>,
        request: &DecodedRequest,
        context: &mut RequestContext,
    ) -> AppResult {
        let p: pb::ReconnectPayload = decode(request, "Invalid reconnect payload")?;
        required(
            &p.session_token,
            "missing_session_token",
            "Session token is required",
        )?;
        client.require_unaffiliated(
            "Leave the current room before reconnecting",
            "Cancel the pending join request before reconnecting",
        )?;
        let not_found = || error("session_not_found", "Session not found or expired");
        let room = self.registry.read().tokens.get(&p.session_token).cloned();
        let room = room.ok_or_else(not_found)?;
        let _gate = room.sync_gate.lock().await;
        let (user_id, username, host_change, is_host, snapshot) = {
            let mut inner = room.inner.write();
            let member = inner
                .members
                .iter()
                .find(|member| member.token == p.session_token)
                .ok_or_else(not_found)?;
            if expired(member.away_since(), self.now_ms()) {
                return Err(error("session_expired", "Session has expired"));
            }
            let (id, username) = (member.id.clone(), member.username.clone());
            let previous = member.client().cloned();
            let reclaims = inner.host_id == id || inner.owner_id == id;
            if reclaims {
                require_hosting_tier(client)?;
            }
            // The server may notice a dead connection later than the client does.
            if let Some(previous) = previous {
                previous.hard_close();
                self.reserve_seat(&room, &mut inner, &previous);
            }
            client.set_member(&room, &id, &username);
            let member = inner.member_mut(&id).expect("the member keeps its seat");
            member.seat = Seat::Online(client.clone());
            let host_change = if client.can_host() && (reclaims || inner.host_id.is_empty()) {
                if inner.owner_id == id {
                    inner.owner_id.clear();
                }
                Some(assign_host(&mut inner, id.clone()))
            } else {
                None
            };
            self.mark_dirty(&room);
            let is_host = inner.is_host(client);
            (
                id,
                username,
                host_change,
                is_host,
                inner.snapshot(self.now_ms()),
            )
        };
        context.reply_payload(
            client,
            MSG_TYPE_RECONNECTED,
            wire::encode_reconnected(
                &pb::ReconnectedPayload {
                    room_code: room.code.clone(),
                    user_id: user_id.clone(),
                    state: None,
                    is_host,
                },
                &snapshot.encode_for(client, &room.code),
            ),
        );
        send_queue_title(client, &snapshot.state);

        let mut registry = self.registry.write();
        let mut inner = room.inner.write();
        if let Some(member) = inner.member_mut(&user_id) {
            let notices = std::mem::take(&mut member.notices);
            member.notices = notices
                .into_iter()
                .skip_while(|notice| send_notice(client, notice))
                .collect();
        }
        broadcast(
            inner.others(client),
            MSG_TYPE_USER_RECONNECTED,
            &pb::UserReconnectedPayload { user_id, username },
        );
        if let Some(changed) = host_change {
            // The reconnected reply already told this client who hosts.
            deliver_host(&inner, changed, Some(client));
        }
        self.close_if_abandoned(&mut registry, &room, &mut inner);
        Ok(())
    }

    /// Frees expired seats and replaces hosts that stayed away too long.
    pub async fn sweep_rooms(&self, now: i64) {
        let rooms = self
            .registry
            .read()
            .rooms
            .values()
            .cloned()
            .collect::<Vec<_>>();
        for room in rooms {
            let due = {
                let inner = room.inner.read();
                host_absent(&inner, now)
                    || inner.members.iter().any(|m| expired(m.away_since(), now))
            };
            if !due {
                continue;
            }
            let _gate = room.sync_gate.lock().await;
            let mut registry = self.registry.write();
            let mut inner = room.inner.write();
            let gone = inner
                .members
                .iter()
                .filter(|member| expired(member.away_since(), now))
                .map(|member| member.id.clone())
                .collect::<Vec<_>>();
            for id in gone {
                self.remove_and_announce(&mut registry, &room, &mut inner, &id);
            }
            if host_absent(&inner, now)
                && let Some(deputy) = pick_deputy(&inner)
            {
                if inner.owner_id.is_empty() {
                    inner.owner_id = inner.host_id.clone();
                }
                let changed = assign_host(&mut inner, deputy);
                deliver_host(&inner, changed, None);
                self.mark_dirty(&room);
            }
        }
    }

    /// Runs until the server shuts down. The final state is saved separately.
    pub fn spawn_background(self: &Arc<Self>) -> [JoinHandle<()>; 2] {
        let flusher = self.clone();
        let sweeper = self.clone();
        [
            tokio::spawn(async move {
                let mut ticks =
                    interval_at(Instant::now() + STATE_FLUSH_INTERVAL, STATE_FLUSH_INTERVAL);
                ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
                while flusher.next_tick(&mut ticks).await {
                    if let Err(failure) = flusher.flush_changes().await {
                        tracing::error!(%failure, "State flush failed");
                    }
                }
            }),
            tokio::spawn(async move {
                let mut ticks =
                    interval_at(Instant::now() + ROOM_SWEEP_INTERVAL, ROOM_SWEEP_INTERVAL);
                ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
                while sweeper.next_tick(&mut ticks).await {
                    sweeper.sweep_rooms(sweeper.now_ms()).await;
                }
            }),
        ]
    }
    async fn next_tick(&self, ticks: &mut tokio::time::Interval) -> bool {
        tokio::select! { biased;
            () = self.shutdown_started() => false,
            _ = ticks.tick() => true,
        }
    }
}
