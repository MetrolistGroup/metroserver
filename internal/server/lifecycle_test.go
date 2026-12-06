package server

import (
	"sync"
	"testing"
	"time"

	pb "github.com/MetrolistGroup/metroserver/proto"
)

func lifecycleTestRoom(host, guest *Client) *Room {
	clients := make(map[string]*Client)
	users := make([]UserInfo, 0, 2)
	if host != nil {
		clients[host.clientID()] = host
		users = append(users, UserInfo{UserID: host.clientID(), Username: host.userName(), IsHost: true, IsConnected: true})
	}
	if guest != nil {
		clients[guest.clientID()] = guest
		users = append(users, UserInfo{UserID: guest.clientID(), Username: guest.userName(), IsConnected: true})
	}
	room := &Room{
		Code:               "ROOM1234",
		Host:               host,
		Clients:            clients,
		PendingJoins:       make(map[string]*Client),
		PendingSuggestions: make(map[string]*Suggestion),
		DisconnectedUsers:  make(map[string]*Session),
		State: &RoomState{
			RoomCode: "ROOM1234",
			Users:    users,
		},
	}
	if host != nil {
		room.State.HostID = host.clientID()
		host.setRoom(room)
	}
	if guest != nil {
		guest.setRoom(room)
	}
	return room
}

func receiveLifecycleError(t *testing.T, client *Client, wantCode string) {
	t.Helper()
	var response pb.ErrorPayload
	if msgType := receiveTestMessage(t, client, &response); msgType != MsgTypeError {
		t.Fatalf("message type = %q, want %q", msgType, MsgTypeError)
	}
	if response.Code != wantCode {
		t.Fatalf("error code = %q, want %q", response.Code, wantCode)
	}
}

func TestHandleClientDisconnectGuest(t *testing.T) {
	server := testServer()
	host := newClient("host", nil)
	host.setUsername("Host")
	guest := newClient("guest", nil)
	guest.setUsername("Guest")
	guest.setSessionToken("guest-token")
	room := lifecycleTestRoom(host, guest)
	server.rooms[room.Code] = room

	server.handleClientDisconnect(guest)

	if guest.currentRoom() != nil {
		t.Fatal("disconnected guest still references room")
	}
	if _, exists := room.Clients["guest"]; exists {
		t.Fatal("disconnected guest remains active")
	}
	session := room.DisconnectedUsers["guest"]
	if session == nil || session.UserID != "guest" || session.Username != "Guest" || session.RoomCode != room.Code || session.IsHost {
		t.Fatalf("unexpected disconnected session: %#v", session)
	}
	if server.sessions["guest-token"] != session {
		t.Fatal("session was not indexed by the existing token")
	}
	if room.State.Users[1].IsConnected {
		t.Fatal("guest is still marked connected")
	}
	if room.HostDisconnectedAt != nil {
		t.Fatal("guest disconnect marked host disconnected")
	}

	var notification pb.UserDisconnectedPayload
	if msgType := receiveTestMessage(t, host, &notification); msgType != MsgTypeUserDisconnected {
		t.Fatalf("message type = %q, want %q", msgType, MsgTypeUserDisconnected)
	}
	if notification.UserId != "guest" || notification.Username != "Guest" {
		t.Fatalf("unexpected disconnect notification: %#v", &notification)
	}
}

func TestHandleClientDisconnectHostCreatesToken(t *testing.T) {
	server := testServer()
	host := newClient("host", nil)
	host.setUsername("Host")
	guest := newClient("guest", nil)
	guest.setUsername("Guest")
	room := lifecycleTestRoom(host, guest)
	server.rooms[room.Code] = room

	server.handleClientDisconnect(host)

	if host.session() == "" {
		t.Fatal("host disconnect did not generate a session token")
	}
	if session := server.sessions[host.session()]; session == nil || !session.IsHost {
		t.Fatalf("unexpected host session: %#v", session)
	}
	if room.HostDisconnectedAt == nil {
		t.Fatal("host disconnect timestamp was not recorded")
	}
	if room.State.Users[0].IsConnected {
		t.Fatal("host is still marked connected")
	}
	var notification pb.UserDisconnectedPayload
	if msgType := receiveTestMessage(t, guest, &notification); msgType != MsgTypeUserDisconnected {
		t.Fatalf("message type = %q, want %q", msgType, MsgTypeUserDisconnected)
	}
	if notification.UserId != "host" || notification.Username != "Host" {
		t.Fatalf("unexpected disconnect notification: %#v", &notification)
	}
}

func TestHandleClientDisconnectWithoutRoomDoesNothing(t *testing.T) {
	server := testServer()
	client := newClient("guest", nil)
	server.handleClientDisconnect(client)
	if client.session() != "" || len(server.sessions) != 0 {
		t.Fatal("disconnect without a room created a session")
	}
}

func TestHandleClientDisconnectDoesNotRemoveReplacementClient(t *testing.T) {
	server := testServer()
	host := newClient("host", nil)
	host.setUsername("Host")
	replacement := newClient("guest", nil)
	replacement.setUsername("Replacement")
	room := lifecycleTestRoom(host, replacement)
	stale := newClient("guest", nil)
	stale.setUsername("Stale")
	stale.setSessionToken("stale-token")
	stale.setRoom(room)
	server.rooms[room.Code] = room

	server.handleClientDisconnect(stale)

	if room.Clients["guest"] != replacement {
		t.Fatal("stale disconnect removed the replacement client")
	}
	if _, exists := room.DisconnectedUsers["guest"]; exists {
		t.Fatal("stale disconnect created a disconnected member")
	}
	if _, exists := server.sessions["stale-token"]; exists {
		t.Fatal("stale disconnect created a reconnect session")
	}
}

func TestExpiredSessionDoesNotRemoveNewerDisconnect(t *testing.T) {
	server, room, host, guest := roomTestFixture()
	t.Cleanup(server.Close)
	guest.setSessionToken("guest-token")
	server.handleClientDisconnect(guest)
	receiveTestMessage(t, host, nil)
	current := room.DisconnectedUsers["guest"]
	expired := *current
	expired.DisconnectAt = current.DisconnectAt.Add(-ReconnectGracePeriod - time.Second)
	room.PendingSuggestions["suggestion"] = &Suggestion{ID: "suggestion", FromUserID: "guest"}

	server.expireSession(room, &expired, true)

	if room.DisconnectedUsers["guest"] != current || server.sessions["guest-token"] != current {
		t.Fatal("old expiry removed the newer disconnected session")
	}
	if len(room.State.Users) != 2 || room.PendingSuggestions["suggestion"] == nil || len(host.Send) != 0 {
		t.Fatal("old expiry changed the newer member's room state")
	}
}

func TestReconnectRequiresMatchingDisconnectedSession(t *testing.T) {
	for _, stale := range []bool{false, true} {
		name := "restored copy"
		if stale {
			name = "stale disconnect"
		}
		t.Run(name, func(t *testing.T) {
			server, room, host, guest := roomTestFixture()
			t.Cleanup(server.Close)
			guest.setSessionToken("guest-token")
			server.handleClientDisconnect(guest)
			receiveTestMessage(t, host, nil)
			current := room.DisconnectedUsers["guest"]
			indexed := *current
			if stale {
				indexed.DisconnectAt = current.DisconnectAt.Add(-time.Second)
			}
			server.sessions["guest-token"] = &indexed

			returning := newClient("returning", nil)
			server.handleReconnect(returning, encodeTestPayload(t, MsgTypeReconnect, &ReconnectPayload{SessionToken: "guest-token"}))

			if stale {
				receiveLifecycleError(t, returning, "session_not_found")
				if returning.currentRoom() != nil || room.DisconnectedUsers["guest"] != current {
					t.Fatal("stale token changed the newer disconnected member")
				}
				return
			}
			if got := receiveTestMessage(t, returning, nil); got != MsgTypeReconnected || room.Clients["guest"] != returning {
				t.Fatalf("restored session copy failed to reconnect: %q", got)
			}
		})
	}
}

func TestReconnectHostPolicyUsesCurrentRole(t *testing.T) {
	t.Run("live host remains connected after denial", func(t *testing.T) {
		server, room, host, _ := roomTestFixture()
		t.Cleanup(server.Close)
		host.setSessionToken("host-token")
		server.clients[host] = true
		returning := markTier(newClient("returning", nil), uaAdvert)

		server.handleReconnect(returning, encodeTestPayload(t, MsgTypeReconnect, &ReconnectPayload{SessionToken: "host-token"}))

		receiveLifecycleError(t, returning, "host_not_allowed")
		if host.isClosed() || host.currentRoom() != room || room.Host != host || room.Clients["host"] != host {
			t.Fatal("denied replacement disconnected the active host")
		}
		if len(room.DisconnectedUsers) != 0 || len(server.sessions) != 0 {
			t.Fatal("denied replacement published a disconnected host session")
		}
	})

	t.Run("former host may reconnect as guest", func(t *testing.T) {
		server, room, host, guest := roomTestFixture()
		t.Cleanup(server.Close)
		guest.setSessionToken("guest-token")
		server.handleClientDisconnect(guest)
		receiveTestMessage(t, host, nil)
		room.DisconnectedUsers["guest"].IsHost = true
		returning := markTier(newClient("returning", nil), uaAdvert)

		server.handleReconnect(returning, encodeTestPayload(t, MsgTypeReconnect, &ReconnectPayload{SessionToken: "guest-token"}))

		var response pb.ReconnectedPayload
		if got := receiveTestMessage(t, returning, &response); got != MsgTypeReconnected || response.IsHost || room.Host != host {
			t.Fatalf("former host could not return as a guest: type=%q response=%#v", got, &response)
		}
	})

	t.Run("host seat overrides outdated guest flag", func(t *testing.T) {
		server, room, host, _ := roomTestFixture()
		t.Cleanup(server.Close)
		host.setSessionToken("host-token")
		server.handleClientDisconnect(host)
		room.DisconnectedUsers["host"].IsHost = false
		returning := markTier(newClient("returning", nil), uaAdvert)

		server.handleReconnect(returning, encodeTestPayload(t, MsgTypeReconnect, &ReconnectPayload{SessionToken: "host-token"}))

		receiveLifecycleError(t, returning, "host_not_allowed")
		if returning.currentRoom() != nil || room.State.HostID != "host" || room.DisconnectedUsers["host"] == nil {
			t.Fatal("ineligible reconnect changed the reserved host seat")
		}
	})
}

func TestHandleReconnectGuest(t *testing.T) {
	server := testServer()
	host := newClient("host", nil)
	host.setUsername("Host")
	reconnecting := newClient("temporary", nil)
	session := &Session{
		UserID:       "guest",
		Username:     "Guest",
		RoomCode:     "ROOM1234",
		DisconnectAt: time.Now(),
	}
	room := lifecycleTestRoom(host, nil)
	room.State.Position = 321
	room.State.LastUpdate = 123
	room.State.Users = append(room.State.Users, UserInfo{UserID: "guest", Username: "Guest", IsConnected: false})
	room.DisconnectedUsers["guest"] = session
	server.rooms[room.Code] = room
	server.sessions["guest-token"] = session

	server.handleReconnect(reconnecting, encodeTestPayload(t, MsgTypeReconnect, &ReconnectPayload{SessionToken: "guest-token"}))

	if reconnecting.clientID() != "guest" || reconnecting.userName() != "Guest" || reconnecting.session() != "guest-token" {
		t.Fatalf("client identity was not restored: id=%q name=%q token=%q", reconnecting.clientID(), reconnecting.userName(), reconnecting.session())
	}
	if reconnecting.currentRoom() != room || room.Clients["guest"] != reconnecting {
		t.Fatal("client was not restored to the room")
	}
	if _, exists := room.DisconnectedUsers["guest"]; exists {
		t.Fatal("reconnected user remains disconnected")
	}
	if _, exists := server.sessions["guest-token"]; exists {
		t.Fatal("successful reconnect did not consume session")
	}
	if !room.State.Users[1].IsConnected {
		t.Fatal("guest is not marked connected")
	}

	var response pb.ReconnectedPayload
	if msgType := receiveTestMessage(t, reconnecting, &response); msgType != MsgTypeReconnected {
		t.Fatalf("message type = %q, want %q", msgType, MsgTypeReconnected)
	}
	if response.RoomCode != room.Code || response.UserId != "guest" || response.IsHost || response.State == nil || response.State.Position != 321 {
		t.Fatalf("unexpected reconnect response: %#v", &response)
	}
	if response.State.LastUpdate <= 123 {
		t.Fatalf("live state last update = %d, want refreshed value", response.State.LastUpdate)
	}

	var notification pb.UserReconnectedPayload
	if msgType := receiveTestMessage(t, host, &notification); msgType != MsgTypeUserReconnected {
		t.Fatalf("message type = %q, want %q", msgType, MsgTypeUserReconnected)
	}
	if notification.UserId != "guest" || notification.Username != "Guest" {
		t.Fatalf("unexpected reconnect notification: %#v", &notification)
	}
}

func TestAdvertGuestReconnectReceivesQueueTitle(t *testing.T) {
	server := testServer()
	host := newClient("host", nil)
	host.setUsername("Host")
	reconnecting := markTier(newClient("temporary", nil), uaAdvert)
	session := &Session{UserID: "guest", Username: "Guest", RoomCode: "ROOM1234", DisconnectAt: time.Now()}
	room := lifecycleTestRoom(host, nil)
	room.State.CurrentTrack = &TrackInfo{ID: "playing", Title: "Playing", Duration: 10000}
	room.State.Queue = []TrackInfo{{ID: "next", Title: "Next", Duration: 9000}}
	room.State.Users = append(room.State.Users, UserInfo{UserID: "guest", Username: "Guest", IsConnected: false})
	room.DisconnectedUsers["guest"] = session
	server.rooms[room.Code] = room
	server.sessions["guest-token"] = session

	server.handleReconnect(reconnecting, encodeTestPayload(t, MsgTypeReconnect, &ReconnectPayload{SessionToken: "guest-token"}))
	receiveTestMessage(t, reconnecting, &pb.ReconnectedPayload{})
	var snapshot pb.PlaybackActionPayload
	if got := receiveTestMessage(t, reconnecting, &snapshot); got != MsgTypeSyncPlayback {
		t.Fatalf("message type = %q, want %q", got, MsgTypeSyncPlayback)
	}
	if snapshot.Action != ActionSyncQueue || snapshot.QueueTitle != DefaultAdvertTitle || snapshot.TrackId != "playing" || len(snapshot.Queue) != 1 || snapshot.Queue[0].Id != "next" {
		t.Fatalf("unexpected policy queue snapshot: %#v", &snapshot)
	}
}

func TestNonAllowHostCannotReconnect(t *testing.T) {
	server := testServer()
	reconnecting := markTier(newClient("temporary", nil), uaRickroll)
	session := &Session{UserID: "host", Username: "Host", RoomCode: "ROOM1234", IsHost: true, DisconnectAt: time.Now()}
	room := lifecycleTestRoom(nil, nil)
	room.State.HostID = "host"
	room.State.Users = []UserInfo{{UserID: "host", Username: "Host", IsHost: true, IsConnected: false}}
	room.DisconnectedUsers["host"] = session
	server.rooms[room.Code] = room
	server.sessions["host-token"] = session

	server.handleReconnect(reconnecting, encodeTestPayload(t, MsgTypeReconnect, &ReconnectPayload{SessionToken: "host-token"}))
	receiveLifecycleError(t, reconnecting, "host_not_allowed")
	if server.sessions["host-token"] != session || room.DisconnectedUsers["host"] != session {
		t.Fatal("rejected host reconnect consumed the session")
	}
	if reconnecting.currentRoom() != nil || room.Host != nil {
		t.Fatal("non-allow client regained the host role")
	}
}

func TestConcurrentReconnectConsumesSessionOnce(t *testing.T) {
	server := testServer()
	host := newClient("host", nil)
	host.setUsername("Host")
	session := &Session{
		UserID:       "guest",
		Username:     "Guest",
		RoomCode:     "ROOM1234",
		DisconnectAt: time.Now(),
	}
	room := lifecycleTestRoom(host, nil)
	room.State.Users = append(room.State.Users, UserInfo{UserID: "guest", Username: "Guest", IsConnected: false})
	room.DisconnectedUsers["guest"] = session
	server.rooms[room.Code] = room
	server.sessions["guest-token"] = session
	payload := encodeTestPayload(t, MsgTypeReconnect, &ReconnectPayload{SessionToken: "guest-token"})

	const contenders = 8
	clients := make([]*Client, contenders)
	start := make(chan struct{})
	completed := make(chan struct{}, contenders)
	var ready sync.WaitGroup
	ready.Add(contenders)

	server.mu.Lock()
	room.syncMu.Lock()
	for i := range clients {
		clients[i] = newClient("temporary", nil)
		go func(client *Client) {
			ready.Done()
			<-start
			server.handleReconnect(client, payload)
			completed <- struct{}{}
		}(clients[i])
	}
	ready.Wait()
	close(start)
	server.mu.Unlock()

	completedCount := 0
	timer := time.NewTimer(time.Second)
	timedOut := false
	for completedCount < contenders-1 && !timedOut {
		select {
		case <-completed:
			completedCount++
		case <-timer.C:
			timedOut = true
		}
	}
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	room.syncMu.Unlock()
	for completedCount < contenders {
		select {
		case <-completed:
			completedCount++
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for reconnect attempts")
		}
	}
	if timedOut {
		t.Fatal("reconnect contenders reached the room lock before losing the session claim")
	}

	reconnected := 0
	for _, client := range clients {
		switch messageType := receiveTestMessage(t, client, nil); messageType {
		case MsgTypeReconnected:
			reconnected++
		case MsgTypeError:
		default:
			t.Fatalf("unexpected reconnect response %q", messageType)
		}
	}
	if reconnected != 1 {
		t.Fatalf("successful reconnects = %d, want 1", reconnected)
	}
	if _, exists := server.sessions["guest-token"]; exists {
		t.Fatal("reconnect session was not consumed")
	}
	if room.Clients["guest"] == nil || len(room.Clients) != 2 {
		t.Fatalf("unexpected active clients after reconnect: %#v", room.Clients)
	}
}

func TestHandleReconnectHostReplaysPendingWork(t *testing.T) {
	server := testServer()
	reconnecting := newClient("temporary", nil)
	guest := newClient("guest", nil)
	guest.setUsername("Guest")
	pending := newClient("pending", nil)
	pending.setUsername("Pending")
	closedPending := newClient("closed", nil)
	closedPending.closeSend()
	session := &Session{
		UserID:       "host",
		Username:     "Host",
		RoomCode:     "ROOM1234",
		IsHost:       true,
		DisconnectAt: time.Now(),
	}
	room := lifecycleTestRoom(nil, guest)
	room.State.HostID = "host"
	room.State.Users = append([]UserInfo{{UserID: "host", Username: "Host", IsHost: true, IsConnected: false}}, room.State.Users...)
	room.DisconnectedUsers["host"] = session
	now := time.Now()
	room.HostDisconnectedAt = &now
	room.PendingJoins["pending"] = pending
	room.PendingJoins["nil"] = nil
	room.PendingJoins["closed"] = closedPending
	room.PendingSuggestions["suggestion"] = &Suggestion{
		ID:           "suggestion",
		FromUserID:   "guest",
		FromUsername: "Guest",
		Track:        &TrackInfo{ID: "track", Title: "Track", Artist: "Artist", Duration: 1000},
	}
	room.PendingSuggestions["nil"] = nil
	server.rooms[room.Code] = room
	server.sessions["host-token"] = session

	server.handleReconnect(reconnecting, encodeTestPayload(t, MsgTypeReconnect, &ReconnectPayload{SessionToken: "host-token"}))

	if room.Host != reconnecting || room.State.HostID != "host" || room.HostDisconnectedAt != nil {
		t.Fatal("host status was not restored")
	}
	if !room.State.Users[0].IsHost || room.State.Users[1].IsHost || !room.State.Users[0].IsConnected {
		t.Fatalf("unexpected host flags after reconnect: %#v", room.State.Users)
	}
	var reconnected pb.ReconnectedPayload
	if msgType := receiveTestMessage(t, reconnecting, &reconnected); msgType != MsgTypeReconnected || !reconnected.IsHost {
		t.Fatalf("unexpected host reconnect response type=%q payload=%#v", msgType, &reconnected)
	}
	var joinRequest pb.JoinRequestPayload
	if msgType := receiveTestMessage(t, reconnecting, &joinRequest); msgType != MsgTypeJoinRequest {
		t.Fatalf("message type = %q, want %q", msgType, MsgTypeJoinRequest)
	}
	if joinRequest.UserId != "pending" || joinRequest.Username != "Pending" {
		t.Fatalf("unexpected replayed join request: %#v", &joinRequest)
	}
	var suggestion pb.SuggestionReceivedPayload
	if msgType := receiveTestMessage(t, reconnecting, &suggestion); msgType != MsgTypeSuggestionReceived {
		t.Fatalf("message type = %q, want %q", msgType, MsgTypeSuggestionReceived)
	}
	if suggestion.SuggestionId != "suggestion" || suggestion.FromUserId != "guest" || suggestion.TrackInfo == nil || suggestion.TrackInfo.Id != "track" {
		t.Fatalf("unexpected replayed suggestion: %#v", &suggestion)
	}
	var notification pb.UserReconnectedPayload
	if msgType := receiveTestMessage(t, guest, &notification); msgType != MsgTypeUserReconnected || notification.UserId != "host" {
		t.Fatalf("unexpected host reconnect notification type=%q payload=%#v", msgType, &notification)
	}
}

func TestHandleReconnectRejectsInvalidRequests(t *testing.T) {
	tests := []struct {
		name     string
		setup    func(*Server, *Client)
		payload  func(*testing.T) []byte
		wantCode string
	}{
		{
			name:     "invalid payload",
			payload:  func(*testing.T) []byte { return []byte{0xff} },
			wantCode: "invalid_payload",
		},
		{
			name:     "missing token",
			payload:  func(t *testing.T) []byte { return encodeTestPayload(t, MsgTypeReconnect, &ReconnectPayload{}) },
			wantCode: "missing_session_token",
		},
		{
			name: "already in room",
			setup: func(_ *Server, client *Client) {
				client.setRoom(&Room{})
			},
			payload: func(t *testing.T) []byte {
				return encodeTestPayload(t, MsgTypeReconnect, &ReconnectPayload{SessionToken: "token"})
			},
			wantCode: "already_in_room",
		},
		{
			name: "unknown session",
			payload: func(t *testing.T) []byte {
				return encodeTestPayload(t, MsgTypeReconnect, &ReconnectPayload{SessionToken: "unknown"})
			},
			wantCode: "session_not_found",
		},
		{
			name: "expired session",
			setup: func(server *Server, _ *Client) {
				server.sessions["expired"] = &Session{DisconnectAt: time.Now().Add(-ReconnectGracePeriod - time.Second)}
			},
			payload: func(t *testing.T) []byte {
				return encodeTestPayload(t, MsgTypeReconnect, &ReconnectPayload{SessionToken: "expired"})
			},
			wantCode: "session_expired",
		},
		{
			name: "missing room",
			setup: func(server *Server, _ *Client) {
				server.sessions["orphan"] = &Session{RoomCode: "MISSING", DisconnectAt: time.Now()}
			},
			payload: func(t *testing.T) []byte {
				return encodeTestPayload(t, MsgTypeReconnect, &ReconnectPayload{SessionToken: "orphan"})
			},
			wantCode: "room_not_found",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server := testServer()
			client := newClient("client", nil)
			if tt.setup != nil {
				tt.setup(server, client)
			}
			server.handleReconnect(client, tt.payload(t))
			receiveLifecycleError(t, client, tt.wantCode)
			if tt.wantCode == "session_expired" {
				// Cleanup needs the token to remove the user and elect a new host.
				if _, exists := server.sessions["expired"]; !exists {
					t.Fatal("expired session was deleted before cleanup could process it")
				}
			}
			if tt.wantCode == "room_not_found" {
				if _, exists := server.sessions["orphan"]; exists {
					t.Fatal("orphaned session was not deleted")
				}
			}
		})
	}
}

func TestRemoveClientPaths(t *testing.T) {
	t.Run("active client", func(t *testing.T) {
		server := testServer()
		host := newClient("host", nil)
		host.setUsername("Host")
		guest := newClient("guest", nil)
		guest.setUsername("Guest")
		room := lifecycleTestRoom(host, guest)
		server.rooms[room.Code] = room
		server.clients[guest] = true

		server.removeClient(guest)

		if server.clients[guest] || !guest.isClosed() {
			t.Fatal("active client was not removed and closed")
		}
		if room.DisconnectedUsers["guest"] == nil {
			t.Fatal("active client did not enter disconnected state")
		}
		var notification pb.UserDisconnectedPayload
		if msgType := receiveTestMessage(t, host, &notification); msgType != MsgTypeUserDisconnected || notification.UserId != "guest" {
			t.Fatalf("unexpected disconnect notification type=%q payload=%#v", msgType, &notification)
		}
	})

	t.Run("pending client", func(t *testing.T) {
		server := testServer()
		pending := newClient("pending", nil)
		other := newClient("pending", nil)
		room1 := lifecycleTestRoom(nil, nil)
		room2 := lifecycleTestRoom(nil, nil)
		room2.Code = "ROOM5678"
		room2.State.RoomCode = room2.Code
		room1.PendingJoins["pending"] = pending
		room2.PendingJoins["pending"] = other
		pending.trySetPendingRoom(room1)
		other.trySetPendingRoom(room2)
		server.rooms[room1.Code] = room1
		server.rooms[room2.Code] = room2
		server.clients[pending] = true

		server.removeClient(pending)

		if _, exists := room1.PendingJoins["pending"]; exists {
			t.Fatal("matching pending join was not removed")
		}
		if room2.PendingJoins["pending"] != other {
			t.Fatal("a different pending client was removed")
		}
		if server.clients[pending] || !pending.isClosed() {
			t.Fatal("pending client was not removed and closed")
		}
	})

	t.Run("pending client without id", func(t *testing.T) {
		server := testServer()
		client := newClient("", nil)
		room := lifecycleTestRoom(nil, nil)
		room.PendingJoins[""] = client
		server.rooms[room.Code] = room
		server.clients[client] = true

		server.removeClient(client)

		if room.PendingJoins[""] != client {
			t.Fatal("empty-id pending join should be ignored")
		}
		if server.clients[client] || !client.isClosed() {
			t.Fatal("empty-id client was not removed and closed")
		}
	})
}

func TestDeleteRoomIfEmpty(t *testing.T) {
	t.Run("deletes registered empty room", func(t *testing.T) {
		server := testServer()
		room := lifecycleTestRoom(nil, nil)
		server.rooms[room.Code] = room
		if !server.deleteRoomIfEmpty(room) {
			t.Fatal("empty room was not deleted")
		}
		if _, exists := server.rooms[room.Code]; exists {
			t.Fatal("deleted room remains registered")
		}
	})

	t.Run("rejects missing or replaced room", func(t *testing.T) {
		server := testServer()
		room := lifecycleTestRoom(nil, nil)
		if server.deleteRoomIfEmpty(room) {
			t.Fatal("unregistered room was deleted")
		}
		server.rooms[room.Code] = lifecycleTestRoom(nil, nil)
		if server.deleteRoomIfEmpty(room) {
			t.Fatal("replaced room was deleted")
		}
	})

	t.Run("retains active and disconnected rooms", func(t *testing.T) {
		server := testServer()
		active := newClient("active", nil)
		room := lifecycleTestRoom(nil, active)
		server.rooms[room.Code] = room
		if server.deleteRoomIfEmpty(room) {
			t.Fatal("room with active client was deleted")
		}
		delete(room.Clients, "active")
		room.DisconnectedUsers["active"] = &Session{UserID: "active"}
		if server.deleteRoomIfEmpty(room) {
			t.Fatal("room with disconnected user was deleted")
		}
	})
}

func TestCleanupExpiredSessionsOnceRemovesGuestAndNotifies(t *testing.T) {
	server := testServer()
	host := newClient("host", nil)
	host.setUsername("Host")
	room := lifecycleTestRoom(host, nil)
	expired := &Session{UserID: "guest", Username: "Guest", RoomCode: room.Code, DisconnectAt: time.Unix(1, 0)}
	room.State.Users = append(room.State.Users, UserInfo{UserID: "guest", Username: "Guest", IsConnected: false})
	room.DisconnectedUsers["guest"] = expired
	server.rooms[room.Code] = room
	server.sessions["expired"] = expired
	server.sessions["current"] = &Session{UserID: "current", DisconnectAt: time.Unix(1000, 0)}
	now := time.Unix(1000, 0)

	server.cleanupExpiredSessionsOnce(now)

	if _, exists := server.sessions["expired"]; exists {
		t.Fatal("expired guest session remains indexed")
	}
	if _, exists := server.sessions["current"]; !exists {
		t.Fatal("unexpired session was removed")
	}
	if _, exists := room.DisconnectedUsers["guest"]; exists {
		t.Fatal("expired guest remains disconnected")
	}
	if len(room.State.Users) != 1 || room.State.Users[0].UserID != "host" {
		t.Fatalf("unexpected users after expiration: %#v", room.State.Users)
	}
	if room.Host != host || room.State.HostID != "host" {
		t.Fatal("guest expiration changed host")
	}
	var left pb.UserLeftPayload
	if msgType := receiveTestMessage(t, host, &left); msgType != MsgTypeUserLeft {
		t.Fatalf("message type = %q, want %q", msgType, MsgTypeUserLeft)
	}
	if left.UserId != "guest" || left.Username != "Guest" {
		t.Fatalf("unexpected user-left payload: %#v", &left)
	}
}

func TestCleanupExpiredSessionsOnceDeletesEmptyRoom(t *testing.T) {
	server := testServer()
	server.startTime = time.Unix(1, 0)
	expired := &Session{UserID: "guest", Username: "Guest", RoomCode: "ROOM1234", DisconnectAt: time.Unix(2, 0)}
	room := lifecycleTestRoom(nil, nil)
	room.DisconnectedUsers["guest"] = expired
	room.State.Users = []UserInfo{{UserID: "guest", Username: "Guest", IsConnected: false}}
	server.rooms[room.Code] = room
	server.sessions["expired"] = expired

	server.cleanupExpiredSessionsOnce(time.Unix(1000, 0))

	if _, exists := server.sessions["expired"]; exists {
		t.Fatal("expired session remains indexed")
	}
	if _, exists := server.rooms[room.Code]; exists {
		t.Fatal("empty room past retention was not deleted")
	}
}

func TestCleanupExpiredSessionsOnceRetainsRecentEmptyRoomAndHandlesOrphan(t *testing.T) {
	server := testServer()
	now := time.Unix(1000, 0)
	server.startTime = now
	hostSession := &Session{UserID: "host", Username: "Host", RoomCode: "ROOM1234", IsHost: true, DisconnectAt: time.Unix(1, 0)}
	orphan := &Session{UserID: "orphan", RoomCode: "MISSING", DisconnectAt: time.Unix(1, 0)}
	room := lifecycleTestRoom(nil, nil)
	room.State.HostID = "host"
	room.State.Users = []UserInfo{{UserID: "host", Username: "Host", IsHost: true, IsConnected: false}}
	room.DisconnectedUsers["host"] = hostSession
	stamp := time.Unix(900, 0)
	room.HostDisconnectedAt = &stamp
	server.rooms[room.Code] = room
	server.sessions["host"] = hostSession
	server.sessions["orphan"] = orphan

	server.cleanupExpiredSessionsOnce(now)

	if _, exists := server.rooms[room.Code]; !exists {
		t.Fatal("empty room inside restart retention window was deleted")
	}
	if room.Host != nil || room.State.HostID != "" || room.HostDisconnectedAt != nil || len(room.State.Users) != 0 {
		t.Fatalf("expired host was not fully cleared: host=%p state=%#v disconnectedAt=%v", room.Host, room.State, room.HostDisconnectedAt)
	}
	if len(server.sessions) != 0 {
		t.Fatalf("expired host and orphan sessions remain: %#v", server.sessions)
	}
}
