use crate::{
    client::{Client, RateWindow},
    config::*,
    server::Server,
    wire::{self, pb},
};
use bytes::{Buf, Bytes, BytesMut};
use std::{
    io::{self, IoSlice},
    sync::{Arc, atomic::Ordering},
    time::Instant,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::{Instant as TokioInstant, timeout},
};

pub(crate) fn header_len(frame: &[u8]) -> usize {
    match frame[1] & 127 {
        126 => 4,
        127 => 10,
        _ => 2,
    }
}

pub(crate) fn frame(payload: &[u8]) -> Bytes {
    let mut out = BytesMut::with_capacity(payload.len() + 10);
    out.extend_from_slice(&[0x82, 0]);
    match payload.len() {
        0..=125 => out[1] = payload.len() as u8,
        126..=65535 => {
            out[1] = 126;
            out.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        }
        _ => {
            out[1] = 127;
            out.extend_from_slice(&(payload.len() as u64).to_be_bytes());
        }
    }
    out.extend_from_slice(payload);
    out.freeze()
}

#[derive(Debug)]
struct Header {
    size: usize,
    len: usize,
    opcode: u8,
    fin: bool,
}
fn parse_header(data: &[u8], fragmented: bool, accumulated: usize) -> Result<Option<Header>, u16> {
    if data.len() < 2 {
        return Ok(None);
    }
    let opcode = data[0] & 15;
    let fin = data[0] & 128 != 0;
    if data[0] & 0x70 != 0 || data[1] & 128 == 0 {
        return Err(1002);
    }
    if !matches!(opcode, 0..=2 | 8..=10)
        || (opcode == 0 && !fragmented)
        || (matches!(opcode, 1 | 2) && fragmented)
    {
        return Err(1002);
    }
    let header = header_len(data);
    let size = header + 4;
    if opcode >= 8 && (!fin || data[1] & 127 > 125) {
        return Err(1002);
    }
    if data.len() < size {
        return Ok(None);
    }
    let len = match header {
        4 => u16::from_be_bytes(data[2..4].try_into().unwrap()) as u64,
        10 => {
            let len = u64::from_be_bytes(data[2..10].try_into().unwrap());
            if len >> 63 != 0 {
                return Err(1002);
            }
            len
        }
        _ => u64::from(data[1] & 127),
    };
    if opcode < 8 && len.saturating_add(accumulated as u64) > MAX_READ_MESSAGE_SIZE as u64 {
        return Err(1009);
    }
    let len = usize::try_from(len).map_err(|_| 1009u16)?;
    Ok(Some(Header {
        size,
        len,
        opcode,
        fin,
    }))
}

fn unmask(data: &mut [u8], mask: [u8; 4]) {
    let key = u64::from_ne_bytes([
        mask[0], mask[1], mask[2], mask[3], mask[0], mask[1], mask[2], mask[3],
    ]);
    let (chunks, rest) = data.as_chunks_mut::<8>();
    for chunk in chunks {
        let value = u64::from_ne_bytes(*chunk) ^ key;
        chunk.copy_from_slice(&value.to_ne_bytes());
    }
    for (i, byte) in rest.iter_mut().enumerate() {
        *byte ^= mask[i & 3];
    }
}

async fn wait_abort(client: &Client) {
    let notified = client.abort.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();
    if client.aborted.load(Ordering::Acquire) {
        return;
    }
    notified.await;
}

async fn wait_writable(
    stream: &TcpStream,
    deadline: TokioInstant,
    client: Option<&Client>,
) -> io::Result<()> {
    match client {
        Some(client) => {
            if client.aborted.load(Ordering::Acquire) {
                return Err(io::Error::new(
                    io::ErrorKind::ConnectionAborted,
                    "connection aborted",
                ));
            }
            tokio::select! { biased;
                _ = wait_abort(client) => Err(io::Error::new(
                    io::ErrorKind::ConnectionAborted,
                    "connection aborted",
                )),
                res = tokio::time::timeout_at(deadline, stream.writable()) => Ok(res??),
            }
        }
        None => Ok(tokio::time::timeout_at(deadline, stream.writable()).await??),
    }
}

pub(crate) async fn write_bytes(stream: &TcpStream, data: &[u8]) -> io::Result<()> {
    write_bytes_inner(stream, data, None).await
}

async fn write_client_bytes(stream: &TcpStream, data: &[u8], client: &Client) -> io::Result<()> {
    write_bytes_inner(stream, data, Some(client)).await
}

async fn write_bytes_inner(
    stream: &TcpStream,
    mut data: &[u8],
    client: Option<&Client>,
) -> io::Result<()> {
    let mut deadline = None;
    while !data.is_empty() {
        if let Some(client) = client
            && client.aborted.load(Ordering::Acquire)
        {
            return Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "connection aborted",
            ));
        }
        match stream.try_write(data) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => data = &data[n..],
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                let d = *deadline.get_or_insert_with(|| TokioInstant::now() + WRITE_TIMEOUT);
                wait_writable(stream, d, client).await?;
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

async fn write_batch(stream: &TcpStream, frames: &[Bytes], client: &Client) -> io::Result<()> {
    if frames.len() == 1 {
        return write_client_bytes(stream, &frames[0], client).await;
    }
    let mut deadline = None;
    let mut index = 0;
    let mut offset = 0;
    while index < frames.len() {
        if client.aborted.load(Ordering::Acquire) {
            return Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "connection aborted",
            ));
        }
        let mut slices = [IoSlice::new(&[]); 32];
        for (i, frame) in frames[index..].iter().enumerate() {
            slices[i] = IoSlice::new(if i == 0 { &frame[offset..] } else { frame });
        }
        match stream.try_write_vectored(&slices[..frames.len() - index]) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(mut n) => {
                while index < frames.len() && n >= frames[index].len() - offset {
                    n -= frames[index].len() - offset;
                    index += 1;
                    offset = 0;
                }
                offset += n;
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                let d = *deadline.get_or_insert_with(|| TokioInstant::now() + WRITE_TIMEOUT);
                wait_writable(stream, d, Some(client)).await?;
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

async fn control(
    stream: &TcpStream,
    opcode: u8,
    payload: &[u8],
    client: &Client,
) -> io::Result<()> {
    let mut bytes = [0u8; 127];
    bytes[0] = 128 | opcode;
    bytes[1] = payload.len() as u8;
    bytes[2..payload.len() + 2].copy_from_slice(payload);
    write_client_bytes(stream, &bytes[..payload.len() + 2], client).await
}

async fn dispatch(
    server: &Server,
    client: &Arc<Client>,
    stream: &TcpStream,
    data: &[u8],
    received_at: i64,
) -> io::Result<()> {
    if let Some((ping, request_id)) = wire::borrow_ping(data) {
        let (mut pong, _) = server.ping_report(client, &ping, received_at);
        if !pong.state_mismatch {
            pong.server_send_time = server.now_ms();
            let mut bytes = [0; 128];
            let len = wire::pong_frame(&pong, request_id, &mut bytes);
            return write_client_bytes(stream, &bytes[..len], client).await;
        }
    }
    server
        .handle_message(client, Bytes::copy_from_slice(data), received_at)
        .await;
    Ok(())
}

pub(crate) async fn run(
    server: Arc<Server>,
    client: Arc<Client>,
    mut stream: TcpStream,
    initial: Bytes,
) {
    client.framed.store(true, Ordering::Relaxed);
    let mut input = BytesMut::with_capacity(512);
    input.extend_from_slice(&initial);
    let mut fragments = Vec::new();
    let mut fragmented = false;
    let mut rate = RateWindow::default();
    let mut deadline = TokioInstant::now() + READ_TIMEOUT;
    let mut next_ping = TokioInstant::now() + PING_INTERVAL;
    let timer = tokio::time::sleep_until(deadline.min(next_ping));
    tokio::pin!(timer);
    let mut frames = Vec::new();
    let result: io::Result<()> = async {
        loop {
            if client.aborted.load(Ordering::Acquire) {
                break;
            }
            loop {
                let pong = client.outbound.lock().pongs.pop_front();
                let Some(mut pong) = pong else {
                    break;
                };
                pong.payload.server_send_time = server.now_ms();
                let mut bytes = [0; 128];
                let len = wire::pong_frame(&pong.payload, pong.request_id, &mut bytes);
                write_client_bytes(&stream, &bytes[..len], &client).await?;
            }
            if TokioInstant::now() >= next_ping {
                next_ping = TokioInstant::now() + PING_INTERVAL;
                client
                    .last_ping_sent
                    .store(server.now_ms(), Ordering::Relaxed);
                control(&stream, 9, &[], &client).await?;
            }
            let (count, has_more_outbound) = {
                let mut queue = client.outbound.lock();
                let count = queue.messages.len().min(32);
                for _ in 0..count {
                    let frame = queue.messages.pop_front().unwrap();
                    queue.queued_bytes -= frame.len() - header_len(&frame);
                    frames.push(frame);
                }
                (count, !queue.messages.is_empty() || !queue.pongs.is_empty())
            };
            if count > 0 {
                write_batch(&stream, &frames[..count], &client).await?;
                frames.clear();
                // Service immediately readable input between batches so steady outbound traffic cannot starve pings or commands.
                input.reserve(1);
                match stream.try_read_buf(&mut input) {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Err(e) => return Err(e),
                }
            }
            if client.is_closed() && !has_more_outbound {
                let close = client.outbound.lock().close;
                if let Some((code, reason)) = close
                    && code != 0
                {
                    if reason.len() > 123 {
                        break;
                    }
                    let mut payload = [0; 125];
                    payload[..2].copy_from_slice(&code.to_be_bytes());
                    payload[2..reason.len() + 2].copy_from_slice(reason.as_bytes());
                    control(&stream, 8, &payload[..reason.len() + 2], &client).await?;
                }
                break;
            }
            let header = match parse_header(&input, fragmented, fragments.len()) {
                Ok(header) => header,
                Err(code) => {
                    control(&stream, 8, &code.to_be_bytes(), &client).await?;
                    break;
                }
            };
            if let Some(h) = header
                && input.len() >= h.size + h.len
            {
                let received_at = server.now_ms();
                let mask = input[h.size - 4..h.size].try_into().unwrap();
                let payload = &mut input[h.size..h.size + h.len];
                unmask(payload, mask);
                match h.opcode {
                    0..=2 => {
                        if fragmented || !h.fin {
                            fragments.extend_from_slice(payload);
                            fragmented = !h.fin;
                        }
                        if h.fin {
                            if rate.accept(Instant::now()) {
                                deadline = TokioInstant::now() + READ_TIMEOUT;
                                let data = if h.opcode == 0 {
                                    fragments.as_slice()
                                } else {
                                    payload
                                };
                                dispatch(&server, &client, &stream, data, received_at).await?;
                            } else if !rate.notified {
                                rate.notified = true;
                                client.send(
                                    MSG_TYPE_ERROR,
                                    &pb::ErrorPayload {
                                        code: "rate_limited".into(),
                                        message: "Too many messages".into(),
                                    },
                                    0,
                                );
                            }
                            fragments.clear();
                            if fragments.capacity() > 4096 {
                                fragments = Vec::new();
                            }
                        }
                    }
                    8 => {
                        let valid = if payload.is_empty() {
                            true
                        } else if payload.len() < 2 {
                            false
                        } else {
                            let code = u16::from_be_bytes(payload[..2].try_into().unwrap());
                            (matches!(code, 1000..=1003 | 1007..=1014 | 3000..=4999))
                                && std::str::from_utf8(&payload[2..]).is_ok()
                        };
                        control(&stream, 8, if valid { payload } else { &[3, 234] }, &client)
                            .await?;
                        break;
                    }
                    9 => control(&stream, 10, payload, &client).await?,
                    10 => {
                        let sent = client.last_ping_sent.load(Ordering::Relaxed);
                        if sent > 0 {
                            client
                                .rtt_ms
                                .store(received_at.saturating_sub(sent).max(1), Ordering::Relaxed);
                        }
                        deadline = TokioInstant::now() + READ_TIMEOUT;
                    }
                    _ => unreachable!(),
                }
                input.advance(h.size + h.len);
                if input.is_empty() && input.capacity() > 8192 {
                    input = BytesMut::with_capacity(512);
                }
                continue;
            }
            let now = TokioInstant::now();
            if now >= deadline {
                break;
            }
            if has_more_outbound || client.is_closed() {
                continue;
            }
            if timer.deadline() <= now {
                timer.as_mut().reset(deadline.min(next_ping));
            }
            input.reserve(1);
            tokio::select! { biased;
                _ = wait_abort(&client) => break,
                _ = client.notify.notified() => {},
                read = stream.read_buf(&mut input) => { if read? == 0 { break; } },
                _ = &mut timer => {},
            }
        }
        Ok(())
    }
    .await;
    let _ = result;
    let was_aborted = client.aborted.load(Ordering::Acquire);
    client.hard_close();
    if !was_aborted {
        let _ = timeout(WRITE_TIMEOUT, stream.shutdown()).await;
    }
    drop(stream);
    server.remove_client(&client).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn fragmented_binary_text_and_control_frames_keep_payloads() {
        use prost::Message;
        let server = Server::new(
            crate::config::Config::from_lookup(|_| None).unwrap(),
            Arc::new(crate::store::Store::open_in_memory()),
            crate::policy::UaPolicy::default(),
        );
        let client = server.new_client("local".into(), "okhttp");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut peer = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        let task = tokio::spawn(run(server, client, stream, Bytes::new()));
        fn masked(opcode: u8, fin: bool, bytes: &[u8]) -> Vec<u8> {
            let mut out = vec![
                opcode | if fin { 128 } else { 0 },
                bytes.len() as u8 | 128,
                1,
                2,
                3,
                4,
            ];
            let mut payload = bytes.to_vec();
            unmask(&mut payload, [1, 2, 3, 4]);
            out.extend(payload);
            out
        }
        async fn receive(peer: &mut TcpStream) -> (u8, Vec<u8>) {
            let mut header = [0; 2];
            peer.read_exact(&mut header).await.unwrap();
            assert!(header[1] < 126);
            let mut data = vec![0; header[1] as usize];
            peer.read_exact(&mut data).await.unwrap();
            (header[0] & 15, data)
        }
        for opcode in [1, 2] {
            let data = wire::encode_envelope(
                "ping",
                pb::PingPayload {
                    client_time: -1,
                    sequence: 42,
                    ..Default::default()
                }
                .encode_to_vec(),
                9,
                false,
            );
            let mut bytes = masked(opcode, false, &data[..4]);
            bytes.extend(masked(9, true, b"control"));
            bytes.extend(masked(0, true, &data[4..]));
            peer.write_all(&bytes).await.unwrap();
            let (opcode, data) = receive(&mut peer).await;
            assert_eq!(opcode, 10);
            assert_eq!(data, b"control");
            let (opcode, data) = receive(&mut peer).await;
            assert_eq!(opcode, 2);
            let pong = wire::decode_request(data.into()).unwrap();
            assert_eq!(pong.request_id, 9);
            let pong: pb::PongPayload = pong.decode_payload().unwrap();
            assert_eq!(pong.client_time, -1);
            assert_eq!(pong.sequence, 42);
        }
        peer.write_all(&masked(8, true, &[])).await.unwrap();
        assert_eq!(receive(&mut peer).await, (8, Vec::new()));
        timeout(WRITE_TIMEOUT, task).await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn connection_future_stays_bounded() {
        let server = Server::new(
            crate::config::Config::from_lookup(|_| None).unwrap(),
            Arc::new(crate::store::Store::open_in_memory()),
            crate::policy::UaPolicy::default(),
        );
        let client = server.new_client("local".into(), "okhttp");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stream = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let connection = run(server, client, stream, Bytes::new());
        assert!(std::mem::size_of_val(&connection) <= 4096);
    }

    #[test]
    fn frame_headers_masks_and_fragment_limits() {
        for len in [0, 1, 125, 126, 4096, 65535, 65536, MAX_READ_MESSAGE_SIZE] {
            let payload = vec![0xa7; len];
            let frame = frame(&payload);
            let header = header_len(&frame);
            let mut incoming = frame[..header].to_vec();
            incoming[1] |= 128;
            incoming.extend_from_slice(&[1, 2, 3, 4]);
            let mut masked = payload.clone();
            unmask(&mut masked, [1, 2, 3, 4]);
            incoming.extend_from_slice(&masked);
            for cut in 0..header + 4 {
                assert!(parse_header(&incoming[..cut], false, 0).unwrap().is_none());
            }
            let h = parse_header(&incoming, false, 0).unwrap().unwrap();
            assert_eq!(h.len, len);
            unmask(&mut incoming[h.size..], [1, 2, 3, 4]);
            assert_eq!(&incoming[h.size..], payload);
            assert!(parse_header(&incoming, false, MAX_READ_MESSAGE_SIZE + 1).is_err());
        }
        assert_eq!(parse_header(&[0x82, 0], false, 0).unwrap_err(), 1002);
        assert_eq!(
            parse_header(&[0x80, 0x80, 0, 0, 0, 0], false, 0).unwrap_err(),
            1002
        );
        assert!(
            parse_header(&[0x80, 0x80, 0, 0, 0, 0], true, 0)
                .unwrap()
                .is_some()
        );
        assert_eq!(parse_header(&[0x09, 0x80], false, 0).unwrap_err(), 1002);
    }

    #[tokio::test]
    async fn hard_close_interrupts_blocked_write_and_removes_client() {
        let server = Server::new(
            crate::config::Config::from_lookup(|_| None).unwrap(),
            Arc::new(crate::store::Store::open_in_memory()),
            crate::policy::UaPolicy::default(),
        );
        let client = server.new_client("local".into(), "okhttp");
        server
            .registry
            .write()
            .clients
            .insert(client.connection_id, client.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _stalled_peer = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        // Queue enough large frames to fill the loopback socket send buffer.
        let big = frame(&vec![0x5a; 64 * 1024]);
        for _ in 0..96 {
            let mut queue = client.outbound.lock();
            queue.queued_bytes += big.len() - header_len(&big);
            queue.messages.push_back(big.clone());
        }
        client.notify.notify_one();
        let task = tokio::spawn(run(server.clone(), client.clone(), stream, Bytes::new()));
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        client.hard_close();
        timeout(std::time::Duration::from_secs(1), task)
            .await
            .expect("hard_close must interrupt blocked write promptly")
            .unwrap();
        assert!(
            !server
                .registry
                .read()
                .clients
                .contains_key(&client.connection_id)
        );
    }

    #[tokio::test]
    async fn outbound_flood_does_not_starve_incoming_ping() {
        use prost::Message;
        let server = Server::new(
            crate::config::Config::from_lookup(|_| None).unwrap(),
            Arc::new(crate::store::Store::open_in_memory()),
            crate::policy::UaPolicy::default(),
        );
        let client = server.new_client("local".into(), "okhttp");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut peer = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (stream, _) = listener.accept().await.unwrap();
        let task = tokio::spawn(run(server, client.clone(), stream, Bytes::new()));

        let flood_frame = frame(&wire::encode_envelope("ack", Bytes::new(), 0, false));
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let feeder_stop = stop.clone();
        let feeder_client = client.clone();
        let feeder = tokio::spawn(async move {
            while !feeder_stop.load(Ordering::Relaxed) {
                {
                    let mut queue = feeder_client.outbound.lock();
                    while queue.messages.len() < 48 {
                        queue.queued_bytes += flood_frame.len() - header_len(&flood_frame);
                        queue.messages.push_back(flood_frame.clone());
                    }
                }
                feeder_client.notify.notify_one();
                tokio::task::yield_now().await;
            }
        });

        let ping = wire::encode_envelope(
            "ping",
            pb::PingPayload {
                client_time: 1234,
                sequence: 99,
                ..Default::default()
            }
            .encode_to_vec(),
            77,
            false,
        );
        let mut wire_ping = vec![0x82, ping.len() as u8 | 128, 1, 2, 3, 4];
        let mut masked = ping.to_vec();
        unmask(&mut masked, [1, 2, 3, 4]);
        wire_ping.extend(masked);
        peer.write_all(&wire_ping).await.unwrap();

        let got_pong = timeout(std::time::Duration::from_secs(2), async {
            loop {
                let mut h = [0u8; 2];
                peer.read_exact(&mut h).await.unwrap();
                let len = match h[1] & 127 {
                    126 => {
                        let mut b = [0u8; 2];
                        peer.read_exact(&mut b).await.unwrap();
                        u16::from_be_bytes(b) as usize
                    }
                    127 => {
                        let mut b = [0u8; 8];
                        peer.read_exact(&mut b).await.unwrap();
                        u64::from_be_bytes(b) as usize
                    }
                    n => n as usize,
                };
                let mut body = vec![0u8; len];
                peer.read_exact(&mut body).await.unwrap();
                if let Ok(req) = wire::decode_request(Bytes::from(body))
                    && req.msg_type == MSG_TYPE_PONG
                    && req.request_id == 77
                {
                    return true;
                }
            }
        })
        .await
        .expect("incoming ping must be serviced under continuous outbound flood");
        assert!(got_pong);

        stop.store(true, Ordering::Relaxed);
        feeder.await.unwrap();
        client.hard_close();
        task.await.unwrap();
    }
}
