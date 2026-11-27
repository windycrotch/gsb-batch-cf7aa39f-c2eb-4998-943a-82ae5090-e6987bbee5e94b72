//! AP1 RTP audio streaming — UDP and TCP receiver with ALAC decode.
//!
//! Manages the full AP1 audio receive pipeline:
//!
//! ```text
//! iPhone → RTP/UDP or RTP/TCP → RaopRtp → SessionPump → RaopBuffer (decrypt+decode) → AudioSession
//! ```
//!
//! Two transport modes:
//! - **UDP** (default): data, control, and timing on separate UDP sockets.
//!   Control channel carries retransmit responses (payload type 0x56).
//! - **TCP**: single TCP connection with `$`-prefixed interleaved framing.
//!   No retransmits (reliable transport).
//!
//! Both transports funnel every ordering-relevant event — data packets,
//! retransmits, flushes, teardown — through [`SessionPump`], which enforces
//! one set of packet-ordering invariants: delivered sequence numbers advance
//! monotonically, retransmits advance playout immediately, flushed sequence
//! numbers are never delivered, and teardown leaves no residual packets or
//! pending flush state behind for the next session.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use tokio::net::{TcpListener, UdpSocket};
use tokio::sync::{Mutex, Notify, watch};
use tracing::info;

use crate::error::{NetworkError, ServerError, ShairplayError};
use crate::raop::buffer::{RAOP_PACKET_LEN, RaopBuffer, StreamFormat};
use crate::raop::{AudioCodec, AudioFormat, AudioHandler, AudioSession};

/// Sentinel value for [`RtpState::flush`] indicating no flush is pending.
const NO_FLUSH: i32 = -42;

/// RTP payload type for retransmit (RESEND) responses on the control channel.
const CTRL_PAYLOAD_TYPE: u8 = 0x56;
/// Bytes of retransmit header preceding the original RTP packet in a RESEND.
const RETRANSMIT_HEADER_LEN: usize = 4;

/// Determine the bind address for RTP sockets.
/// Uses the specific local IP for routable addresses (respects BindConfig).
/// Falls back to unspecified for link-local IPv6 — the iPhone may send RTP
/// packets from a different address than the RTSP connection used.
fn rtp_bind_addr(local: IpAddr) -> IpAddr {
    match local {
        IpAddr::V6(v6) if (v6.segments()[0] & 0xffc0) == 0xfe80 => {
            IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED)
        }
        other => other,
    }
}

fn bind_udp(addr: SocketAddr) -> Result<UdpSocket, ShairplayError> {
    let socket = std::net::UdpSocket::bind(addr).map_err(NetworkError::Io)?;
    socket.set_nonblocking(true).map_err(NetworkError::Io)?;
    UdpSocket::from_std(socket)
        .map_err(NetworkError::Io)
        .map_err(Into::into)
}

fn bind_tcp(addr: SocketAddr) -> Result<TcpListener, ShairplayError> {
    let listener = std::net::TcpListener::bind(addr).map_err(NetworkError::Io)?;
    listener.set_nonblocking(true).map_err(NetworkError::Io)?;
    TcpListener::from_std(listener)
        .map_err(NetworkError::Io)
        .map_err(Into::into)
}

/// Parse the SDP `c=` remote address to raw IP bytes for DACP callbacks.
/// Handles "IP6 ::1" prefix and IPv4-mapped IPv6 addresses.
pub(crate) fn remote_addr_bytes(remote: &str) -> Vec<u8> {
    let addr_str = remote.strip_prefix("IP6 ").unwrap_or(remote);
    if let Ok(ip) = addr_str.parse::<IpAddr>() {
        match ip {
            IpAddr::V4(v4) => v4.octets().to_vec(),
            IpAddr::V6(v6) => v6.octets().to_vec(),
        }
    } else {
        vec![]
    }
}

/// Mutable state shared between the RTP receive loop and the RTSP handler thread.
/// Updated via async message passing (tokio Mutex), consumed in the receive loop.
struct RtpState {
    /// Sequence number to flush to, or [`NO_FLUSH`] if no flush pending.
    flush: i32,
    /// Set once the receive task has finished its teardown. Flush requests
    /// arriving afterwards are rejected so they cannot dangle in the shared
    /// state and leak into a later session.
    closed: bool,
}

/// Configuration for creating an AP1 RTP session, parsed from SDP.
pub(crate) struct RtpConfig {
    /// SDP `c=` remote address string (e.g. "192.168.1.5").
    pub(crate) remote: String,
    /// Local IP address to bind sockets to.
    pub(crate) local_addr: IpAddr,
    /// SDP `a=rtpmap` attribute.
    pub(crate) rtpmap: String,
    /// Optional SDP `a=fmtp` attribute. Required for ALAC and unused for L16.
    pub(crate) fmtp: Option<String>,
    /// AES-CBC parameters when encryption was negotiated; `None` for plaintext RTP.
    pub(crate) encryption: Option<RtpEncryption>,
    /// If set, resample decoded audio to this rate.
    pub(crate) output_sample_rate: Option<u32>,
    /// Full socket address of the remote peer (preserves scope_id for link-local IPv6).
    pub(crate) remote_socket: std::net::SocketAddr,
}

/// Validated AES-CBC parameters for an encrypted RTP session.
pub(crate) struct RtpEncryption {
    pub(crate) key: [u8; 16],
    pub(crate) iv: [u8; 16],
}

/// Receive-loop core for one AP1 audio session.
///
/// Owns the packet buffer and the audio session so that every event able to
/// change packet order — data packets, control-channel retransmits, flushes,
/// teardown — funnels through one place under a single set of invariants:
///
/// - sequence numbers delivered to the session advance monotonically;
/// - a retransmit advances playout as soon as it lands, not when the next
///   data packet happens to arrive;
/// - a flush discards queued-but-undelivered frames, and nothing older than
///   the flush position is delivered afterwards — whether a stale packet
///   arrives before or after the flush is irrelevant, the sequence number
///   decides;
/// - teardown discards residual frames and gives the session a final flush,
///   so the next session inherits neither packets nor flush state.
struct SessionPump {
    buffer: RaopBuffer,
    session: Box<dyn AudioSession>,
    /// True when the transport has no retransmit channel (TCP, or the sender
    /// opened no control port): missing frames are substituted with silence
    /// instead of waiting for a retransmit.
    no_resend: bool,
    #[cfg(feature = "resample")]
    resampler: Option<crate::codec::resample::StreamResampler>,
}

impl SessionPump {
    fn new(buffer: RaopBuffer, session: Box<dyn AudioSession>, no_resend: bool) -> Self {
        Self {
            buffer,
            session,
            no_resend,
            #[cfg(feature = "resample")]
            resampler: None,
        }
    }

    /// Data-channel packet: queue by sequence number, deliver everything playable.
    fn on_data_packet(&mut self, packet: &[u8], use_seqnum: bool) {
        if packet.len() >= 12 {
            self.buffer.queue(packet, use_seqnum);
            self.drain();
        }
    }

    /// Control-channel packet (UDP only): a retransmit response carrying the
    /// original RTP packet behind a 4-byte header. Drains immediately — a
    /// retransmit that fills a gap must advance playout now, not when the
    /// next data packet arrives.
    fn on_control_packet(&mut self, packet: &[u8]) {
        if packet.len() < 12 || (packet[1] & !0x80) != CTRL_PAYLOAD_TYPE {
            return;
        }
        if packet.len() > RETRANSMIT_HEADER_LEN {
            self.buffer.queue(&packet[RETRANSMIT_HEADER_LEN..], true);
            self.drain();
        }
    }

    /// Flush request from the RTSP side: drop every queued-but-undelivered
    /// frame, notify the session, and resume at `next_seq`.
    fn on_flush(&mut self, next_seq: i32) {
        self.buffer.flush(next_seq);
        self.session.audio_flush();
    }

    /// Deterministic teardown on connection close or rebuild: discard
    /// residual frames and give the session a final flush, so no half-frame
    /// or pending-flush state leaks into the next session.
    fn teardown(mut self) {
        self.buffer.flush(-1);
        self.session.audio_flush();
    }

    /// Dequeue every frame that is currently playable, in sequence order.
    fn drain(&mut self) {
        while let Some(samples) = self.buffer.dequeue(self.no_resend) {
            #[cfg(feature = "resample")]
            if let Some(ref mut rs) = self.resampler {
                let resampled = rs.process(samples);
                self.session.audio_process(&resampled);
                continue;
            }
            self.session.audio_process(samples);
        }
    }
}

/// AP1 RTP streaming session.
///
/// Owns the UDP/TCP sockets, the packet buffer, and the ALAC decoder.
/// Created when the iPhone sends the SDP ANNOUNCE. Started during RTSP SETUP,
/// which binds ports and spawns the receive task.
///
/// Dropped when the RTSP connection closes, which sends a shutdown signal
/// to the receive task via the [`watch`] channel.
pub(crate) struct RaopRtp {
    handler: Arc<dyn AudioHandler>,
    /// SDP `c=` remote address string (e.g. "192.168.1.5").
    remote: String,
    /// Local IP address to bind sockets to (matches the RTSP connection's interface).
    local_addr: IpAddr,
    /// If set, resample decoded audio to this rate before delivery.
    output_sample_rate: Option<u32>,
    /// Decoded output stream format (channels + source sample rate).
    format: StreamFormat,
    /// Packet buffer (decrypt + decode on queue, dequeue in order).
    /// Taken into the receive task by [`start`](Self::start).
    buffer: Option<RaopBuffer>,
    /// Shared mutable state for cross-task event delivery.
    state: Arc<Mutex<RtpState>>,
    /// Wakes the receive loop when a flush is posted, so a flush is applied
    /// promptly even while no packets are arriving.
    flush_notify: Arc<Notify>,
    /// Send `true` to shut down the receive task.
    shutdown_tx: Option<watch::Sender<bool>>,
    /// iPhone's control port (0 = no retransmits).
    control_rport: u16,
    /// Local control port (bound by us).
    pub(crate) control_lport: u16,
    /// Local timing port (bound by us).
    pub(crate) timing_lport: u16,
    /// Local data port (bound by us).
    pub(crate) data_lport: u16,
    /// Full socket address of the remote peer.
    remote_socket: std::net::SocketAddr,
}

/// Build a resampler for the AP1 RTP path: `Some` when an explicit output rate
/// differs from the source rate, otherwise `None` (native-rate passthrough).
/// Shared by the UDP and TCP receive arms of [`RaopRtp::start`].
#[cfg(feature = "resample")]
fn make_resampler(
    output_sample_rate: Option<u32>,
    src_sample_rate: u32,
    channels: usize,
) -> Option<crate::codec::resample::StreamResampler> {
    match output_sample_rate {
        Some(target) if target != src_sample_rate => {
            crate::codec::resample::StreamResampler::new(src_sample_rate, target, channels)
        }
        _ => None,
    }
}

impl RaopRtp {
    /// Create a new RTP session from SDP parameters and AES session keys.
    /// Does not bind sockets or start receiving — call [`start`](Self::start) for that.
    ///
    /// Returns `None` if the peer-supplied codec configuration is unsupported or malformed.
    pub(crate) fn new(callbacks: Arc<dyn AudioHandler>, config: RtpConfig) -> Option<Self> {
        let fmtp = config.fmtp.as_deref().unwrap_or_default();
        let buffer = match config.encryption {
            Some(encryption) => {
                RaopBuffer::new(&config.rtpmap, fmtp, &encryption.key, &encryption.iv)
            }
            None => RaopBuffer::new_unencrypted(&config.rtpmap, fmtp),
        }?;
        let format = buffer.format();
        Some(Self {
            handler: callbacks,
            remote: config.remote,
            local_addr: config.local_addr,
            output_sample_rate: config.output_sample_rate,
            remote_socket: config.remote_socket,
            format,
            buffer: Some(buffer),
            state: Arc::new(Mutex::new(RtpState {
                flush: NO_FLUSH,
                closed: false,
            })),
            flush_notify: Arc::new(Notify::new()),
            shutdown_tx: None,
            control_rport: 0,
            control_lport: 0,
            timing_lport: 0,
            data_lport: 0,
        })
    }

    /// Take the packet buffer into the receive task. Fails if [`start`](Self::start)
    /// was already called — one RTP session drives exactly one receive task.
    fn take_buffer(&mut self) -> Result<RaopBuffer, ShairplayError> {
        self.buffer.take().ok_or_else(|| {
            ServerError::InvalidConfiguration("AP1 RTP session already started").into()
        })
    }

    /// Bind UDP/TCP sockets and spawn the async receive task.
    ///
    /// Returns `(control_port, timing_port, data_port)` — the local ports
    /// that the iPhone should send RTP packets to.
    ///
    /// # Transport modes
    ///
    /// - `use_udp = true`: binds 3 UDP sockets (data, control, timing).
    ///   Control channel receives retransmit responses (RTP payload type 0x56).
    /// - `use_udp = false`: binds 1 TCP listener. iPhone connects and sends
    ///   `$`-prefixed interleaved RTP frames.
    pub(crate) fn start(
        &mut self,
        use_udp: bool,
        control_rport: u16,
        timing_rport: u16,
    ) -> Result<(u16, u16, u16), ShairplayError> {
        self.control_rport = control_rport;
        info!(use_udp, control_rport, timing_rport, remote = %self.remote, "AP1 RTP starting");
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        self.shutdown_tx = Some(shutdown_tx);

        if use_udp {
            let bind_addr = SocketAddr::new(rtp_bind_addr(self.local_addr), 0);
            let csock = bind_udp(bind_addr)?;
            let tsock = bind_udp(bind_addr)?;
            let dsock = bind_udp(bind_addr)?;
            self.control_lport = csock.local_addr().map_err(NetworkError::Io)?.port();
            self.timing_lport = tsock.local_addr().map_err(NetworkError::Io)?.port();
            self.data_lport = dsock.local_addr().map_err(NetworkError::Io)?.port();

            // Spawn NTP timing responder for this connection.
            let remote_sockaddr = self.remote_socket;
            let mut timing_addr = remote_sockaddr;
            timing_addr.set_port(timing_rport);
            super::ntp::spawn_ntp_responder(tsock, timing_addr);

            let buffer = self.take_buffer()?;
            let format = self.format;
            let session = self.handler.audio_init(AudioFormat {
                codec: AudioCodec::Pcm,
                bits: 32,
                channels: format.num_channels,
                // When resampling is enabled the audio delivered downstream is at
                // the output rate, so announce that (matching the non-UDP path);
                // fall back to the stream's native rate when not resampling.
                sample_rate: self.output_sample_rate.unwrap_or(format.sample_rate),
            });

            #[cfg(feature = "resample")]
            let resampler = make_resampler(
                self.output_sample_rate,
                format.sample_rate,
                format.num_channels as usize,
            );

            let state = self.state.clone();
            let flush_notify = self.flush_notify.clone();
            // If control_rport is 0, the iPhone doesn't support retransmits.
            let no_resend = control_rport == 0;

            tokio::spawn(async move {
                let mut pump = SessionPump::new(buffer, session, no_resend);
                #[cfg(feature = "resample")]
                {
                    pump.resampler = resampler;
                }
                let mut shutdown_rx = shutdown_rx;
                let mut data_packet = [0u8; RAOP_PACKET_LEN];
                let mut ctrl_packet = [0u8; RAOP_PACKET_LEN];
                loop {
                    // Apply a pending flush before touching any packet: when a
                    // flush and a packet race in the same loop iteration, the
                    // flush wins and the packet is then accepted or dropped
                    // purely by its sequence number.
                    {
                        let mut st = state.lock().await;
                        if st.flush != NO_FLUSH {
                            pump.on_flush(st.flush);
                            st.flush = NO_FLUSH;
                        }
                    }

                    tokio::select! {
                        // Data channel: audio RTP packets.
                        result = dsock.recv_from(&mut data_packet) => {
                            if let Ok((len, _)) = result {
                                pump.on_data_packet(&data_packet[..len], true);
                            }
                        }
                        // Control channel: retransmit responses (payload type 0x56).
                        result = csock.recv_from(&mut ctrl_packet) => {
                            if let Ok((len, _)) = result {
                                pump.on_control_packet(&ctrl_packet[..len]);
                            }
                        }
                        // Flush posted while idle: re-loop to apply it.
                        _ = flush_notify.notified() => {}
                        _ = shutdown_rx.changed() => break,
                    }
                }
                // Deterministic teardown: stop accepting new flush requests,
                // discard residual frames, give the session a final flush.
                {
                    let mut st = state.lock().await;
                    st.flush = NO_FLUSH;
                    st.closed = true;
                }
                pump.teardown();
            });
        } else {
            // TCP interleaved mode: single connection, `$`-prefixed framing.
            let listener = bind_tcp(SocketAddr::new(rtp_bind_addr(self.local_addr), 0))?;
            self.data_lport = listener.local_addr().map_err(NetworkError::Io)?.port();

            let buffer = self.take_buffer()?;
            let format = self.format;
            let session = self.handler.audio_init(AudioFormat {
                codec: AudioCodec::Pcm,
                bits: 32,
                channels: format.num_channels,
                sample_rate: self.output_sample_rate.unwrap_or(format.sample_rate),
            });

            #[cfg(feature = "resample")]
            let resampler = make_resampler(
                self.output_sample_rate,
                format.sample_rate,
                format.num_channels as usize,
            );

            let state = self.state.clone();
            let flush_notify = self.flush_notify.clone();

            tokio::spawn(async move {
                use tokio::io::AsyncReadExt;
                // TCP is reliable and ordered: no retransmit channel, missing
                // frames are never waited for.
                let mut pump = SessionPump::new(buffer, session, true);
                #[cfg(feature = "resample")]
                {
                    pump.resampler = resampler;
                }
                let mut shutdown_rx = shutdown_rx;

                // Wait for the iPhone to connect.
                let stream = tokio::select! {
                    result = listener.accept() => result.ok().map(|(s, _)| s),
                    _ = shutdown_rx.changed() => None,
                };

                if let Some(stream) = stream {
                    let mut reader = tokio::io::BufReader::new(stream);
                    let mut packet_buf = Vec::with_capacity(RAOP_PACKET_LEN + 4);
                    let mut read_buf = [0u8; 4096];

                    'tcp: loop {
                        // Apply a pending flush before touching any packet
                        // (same ordering rule as the UDP loop).
                        {
                            let mut st = state.lock().await;
                            if st.flush != NO_FLUSH {
                                pump.on_flush(st.flush);
                                st.flush = NO_FLUSH;
                            }
                        }

                        tokio::select! {
                            result = reader.read(&mut read_buf) => {
                                match result {
                                    Ok(0) | Err(_) => break,
                                    Ok(n) => packet_buf.extend_from_slice(&read_buf[..n]),
                                }
                                if packet_buf.len() > RAOP_PACKET_LEN * 4 {
                                    tracing::warn!("TCP RTP buffer exceeded safety limit");
                                    break;
                                }
                                // TCP interleaved: each frame is `$ <channel> <len_hi> <len_lo> <rtp...>`.
                                while packet_buf.len() >= 4 {
                                    if packet_buf[0] != b'$' || packet_buf[1] != 0 {
                                        packet_buf.drain(..1);
                                        continue;
                                    }
                                    let rtp_len = ((packet_buf[2] as usize) << 8) | packet_buf[3] as usize;
                                    if rtp_len > RAOP_PACKET_LEN {
                                        tracing::warn!(rtp_len, "TCP RTP frame exceeded maximum size, closing");
                                        packet_buf.clear();
                                        break 'tcp;
                                    }
                                    if packet_buf.len() < 4 + rtp_len { break; }
                                    // TCP frames carry no usable sequence
                                    // numbering of their own here: they are
                                    // appended in arrival order and delivered
                                    // immediately.
                                    pump.on_data_packet(&packet_buf[4..4 + rtp_len], false);
                                    packet_buf.drain(..4 + rtp_len);
                                }
                            }
                            // Flush posted while idle: re-loop to apply it.
                            _ = flush_notify.notified() => {}
                            _ = shutdown_rx.changed() => break,
                        }
                    }
                }

                // Deterministic teardown (also when the peer never connected):
                // stop accepting new flush requests, discard residual frames,
                // give the session a final flush.
                {
                    let mut st = state.lock().await;
                    st.flush = NO_FLUSH;
                    st.closed = true;
                }
                pump.teardown();
            });
        }

        Ok((self.control_lport, self.timing_lport, self.data_lport))
    }

    /// Request a buffer flush up to the given sequence number.
    ///
    /// The request is applied asynchronously by the receive loop. If the
    /// receive task has already exited, the request is dropped instead of
    /// dangling in the shared state where a later session could pick it up.
    pub(crate) fn flush(&self, next_seq: i32) {
        let state = self.state.clone();
        let notify = self.flush_notify.clone();
        tokio::spawn(async move {
            let mut st = state.lock().await;
            if st.closed {
                return;
            }
            st.flush = next_seq;
            drop(st);
            notify.notify_one();
        });
    }

    /// Stop the receive task.
    ///
    /// The task performs the deterministic teardown itself before exiting:
    /// residual packets are discarded, the audio session receives a final
    /// flush, and the shared flush flag is cleared so nothing leaks into the
    /// next session.
    pub(crate) fn stop(&mut self) {
        if let Some(tx) = &self.shutdown_tx {
            let _ = tx.send(true);
        }
    }
}

#[cfg(test)]
mod tests {
    //! Packet-ordering tests for the AP1 receive chain. All tests drive the
    //! receive loop with self-made RTP packets — no real sender device.
    //! Sync tests exercise [`SessionPump`] directly; the async tests run the
    //! real UDP/TCP receive tasks over loopback sockets.

    use super::*;
    use std::net::Ipv4Addr;
    use std::time::Duration;

    /// What the mock audio session observed, in order.
    #[derive(Default)]
    struct Recording {
        /// One entry per `audio_process` call (the delivered frame).
        frames: Vec<Vec<f32>>,
        /// Number of `audio_flush` calls.
        flushes: usize,
    }

    type Rec = Arc<std::sync::Mutex<Recording>>;

    struct MockSession {
        rec: Rec,
    }

    impl AudioSession for MockSession {
        fn audio_process(&mut self, samples: &[f32]) {
            self.rec.lock().unwrap().frames.push(samples.to_vec());
        }
        fn audio_flush(&mut self) {
            self.rec.lock().unwrap().flushes += 1;
        }
    }

    struct MockHandler {
        rec: Rec,
    }

    impl AudioHandler for MockHandler {
        fn audio_init(&self, _format: AudioFormat) -> Box<dyn AudioSession> {
            Box::new(MockSession {
                rec: self.rec.clone(),
            })
        }
    }

    fn recording() -> Rec {
        Arc::new(std::sync::Mutex::new(Recording::default()))
    }

    /// Marker of each delivered frame, recovering the `i16` test payload.
    fn delivered(rec: &Rec) -> Vec<i32> {
        rec.lock()
            .unwrap()
            .frames
            .iter()
            .map(|f| (f[0] * 32768.0).round() as i32)
            .collect()
    }

    fn flushes(rec: &Rec) -> usize {
        rec.lock().unwrap().flushes
    }

    /// Build an unencrypted L16 RTP packet whose payload samples all encode
    /// `marker`, so delivered frames can be traced back to their packet.
    fn rtp_packet(seq: u16, marker: i16) -> Vec<u8> {
        let mut pkt = Vec::with_capacity(20);
        pkt.push(0x80); // V=2, no padding/extension
        pkt.push(96); // payload type
        pkt.extend_from_slice(&seq.to_be_bytes());
        pkt.extend_from_slice(&44100u32.to_be_bytes()); // timestamp
        pkt.extend_from_slice(&0xABCD_EF01u32.to_be_bytes()); // ssrc
        for _ in 0..4 {
            pkt.extend_from_slice(&marker.to_be_bytes());
        }
        pkt
    }

    /// Wrap an RTP packet in a control-channel retransmit (payload type 0x56).
    fn retransmit_packet(seq: u16, marker: i16) -> Vec<u8> {
        let inner = rtp_packet(seq, marker);
        let mut pkt = Vec::with_capacity(4 + inner.len());
        pkt.extend_from_slice(&[0x80, CTRL_PAYLOAD_TYPE, 0, 1]);
        pkt.extend_from_slice(&inner);
        pkt
    }

    /// Wrap an RTP packet in a TCP interleaved frame (`$ 0 len rtp...`).
    fn tcp_frame(pkt: &[u8]) -> Vec<u8> {
        let mut frame = Vec::with_capacity(4 + pkt.len());
        frame.push(b'$');
        frame.push(0);
        frame.extend_from_slice(&(pkt.len() as u16).to_be_bytes());
        frame.extend_from_slice(pkt);
        frame
    }

    /// Pump over an unencrypted L16/44100/2 stereo buffer.
    fn test_pump(rec: &Rec, no_resend: bool) -> SessionPump {
        let buffer = RaopBuffer::new_unencrypted("96 L16/44100/2", "").expect("buffer");
        SessionPump::new(
            buffer,
            Box::new(MockSession { rec: rec.clone() }),
            no_resend,
        )
    }

    fn test_config() -> RtpConfig {
        RtpConfig {
            remote: "127.0.0.1".to_string(),
            local_addr: IpAddr::V4(Ipv4Addr::LOCALHOST),
            rtpmap: "96 L16/44100/2".to_string(),
            fmtp: None,
            encryption: None,
            output_sample_rate: None,
            remote_socket: "127.0.0.1:5000".parse().unwrap(),
        }
    }

    async fn wait_until(what: &str, cond: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !cond() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
    }

    // ----------------------------------------------------------
    // SessionPump: normal playback
    // ----------------------------------------------------------

    #[test]
    fn data_packets_delivered_in_sequence_order() {
        let rec = recording();
        let mut pump = test_pump(&rec, false);
        for seq in 1..=5u16 {
            pump.on_data_packet(&rtp_packet(seq, seq as i16), true);
        }
        assert_eq!(delivered(&rec), vec![1, 2, 3, 4, 5]);
        assert_eq!(flushes(&rec), 0);
    }

    #[test]
    fn sequence_numbers_wrap_around() {
        let rec = recording();
        let mut pump = test_pump(&rec, false);
        for (seq, marker) in [(0xFFFEu16, 1i16), (0xFFFF, 2), (0, 3), (1, 4)] {
            pump.on_data_packet(&rtp_packet(seq, marker), true);
        }
        assert_eq!(delivered(&rec), vec![1, 2, 3, 4]);
    }

    // ----------------------------------------------------------
    // SessionPump: loss + retransmit
    // ----------------------------------------------------------

    #[test]
    fn retransmit_advances_playout_without_waiting_for_data() {
        let rec = recording();
        let mut pump = test_pump(&rec, false);
        pump.on_data_packet(&rtp_packet(1, 1), true);
        pump.on_data_packet(&rtp_packet(2, 2), true);
        // Packet 3 is lost; 4 and 5 queue up and playout stalls after 2.
        pump.on_data_packet(&rtp_packet(4, 4), true);
        pump.on_data_packet(&rtp_packet(5, 5), true);
        assert_eq!(delivered(&rec), vec![1, 2]);

        // The retransmit of 3 must advance playout immediately — no further
        // data packet may be required.
        pump.on_control_packet(&retransmit_packet(3, 3));
        assert_eq!(delivered(&rec), vec![1, 2, 3, 4, 5]);
    }

    #[test]
    fn control_channel_rejects_non_retransmit_packets() {
        let rec = recording();
        let mut pump = test_pump(&rec, false);

        // Wrong payload type.
        let mut pkt = retransmit_packet(1, 1);
        pkt[1] = 0x57;
        pump.on_control_packet(&pkt);
        // Truncated packet.
        pump.on_control_packet(&[0x80, CTRL_PAYLOAD_TYPE, 0]);
        assert!(delivered(&rec).is_empty());

        // Marker bit set in the payload type byte is still a retransmit.
        let mut pkt = retransmit_packet(1, 1);
        pkt[1] = CTRL_PAYLOAD_TYPE | 0x80;
        pump.on_control_packet(&pkt);
        assert_eq!(delivered(&rec), vec![1]);
    }

    // ----------------------------------------------------------
    // SessionPump: flush
    // ----------------------------------------------------------

    #[test]
    fn flush_discards_queued_frames_and_resumes_at_new_position() {
        let rec = recording();
        let mut pump = test_pump(&rec, false);
        pump.on_data_packet(&rtp_packet(1, 1), true);
        // Gap at 2: packets 3 and 4 are queued but not yet delivered.
        pump.on_data_packet(&rtp_packet(3, 3), true);
        pump.on_data_packet(&rtp_packet(4, 4), true);
        assert_eq!(delivered(&rec), vec![1]);

        pump.on_flush(10);
        assert_eq!(flushes(&rec), 1);

        // The stream resumes at the flush position; 3 and 4 are never delivered.
        pump.on_data_packet(&rtp_packet(10, 10), true);
        pump.on_data_packet(&rtp_packet(11, 11), true);
        assert_eq!(delivered(&rec), vec![1, 10, 11]);
    }

    #[test]
    fn retransmit_after_flush_is_dropped_by_seqnum() {
        let rec = recording();
        let mut pump = test_pump(&rec, false);
        pump.on_data_packet(&rtp_packet(1, 1), true);
        pump.on_data_packet(&rtp_packet(3, 3), true); // queued, waiting on 2

        pump.on_flush(10);
        // Retransmits for pre-flush sequence numbers arrive *after* the
        // flush: the sequence number, not the arrival order, decides — both
        // are dropped and never delivered past the new position.
        pump.on_control_packet(&retransmit_packet(2, 2));
        pump.on_control_packet(&retransmit_packet(3, 3));
        assert_eq!(delivered(&rec), vec![1]);

        pump.on_data_packet(&rtp_packet(10, 10), true);
        assert_eq!(delivered(&rec), vec![1, 10]);
    }

    #[test]
    fn retransmit_before_flush_is_delivered_then_flush_wins() {
        let rec = recording();
        let mut pump = test_pump(&rec, false);
        pump.on_data_packet(&rtp_packet(1, 1), true);
        pump.on_data_packet(&rtp_packet(3, 3), true); // queued, waiting on 2

        // The retransmit arrives before the flush is seen: it is delivered.
        pump.on_control_packet(&retransmit_packet(2, 2));
        assert_eq!(delivered(&rec), vec![1, 2, 3]);

        // The flush still applies to everything from its position on.
        pump.on_flush(10);
        pump.on_control_packet(&retransmit_packet(4, 4)); // stale: dropped
        pump.on_data_packet(&rtp_packet(10, 10), true);
        assert_eq!(delivered(&rec), vec![1, 2, 3, 10]);
    }

    #[test]
    fn consecutive_flushes_each_take_effect() {
        let rec = recording();
        let mut pump = test_pump(&rec, false);
        pump.on_data_packet(&rtp_packet(1, 1), true);
        pump.on_flush(10);
        pump.on_flush(20);
        assert_eq!(flushes(&rec), 2);

        // 15 is skipped by the second flush; delivery resumes at 20.
        pump.on_data_packet(&rtp_packet(15, 15), true);
        pump.on_data_packet(&rtp_packet(20, 20), true);
        assert_eq!(delivered(&rec), vec![1, 20]);
    }

    // ----------------------------------------------------------
    // SessionPump: TCP mode (no retransmit channel)
    // ----------------------------------------------------------

    #[test]
    fn tcp_mode_delivers_immediately_and_applies_flush() {
        let rec = recording();
        let mut pump = test_pump(&rec, true);
        // No retransmit wait: every packet is delivered as it arrives.
        pump.on_data_packet(&rtp_packet(1, 11), false);
        pump.on_data_packet(&rtp_packet(2, 12), false);
        assert_eq!(delivered(&rec), vec![11, 12]);

        pump.on_flush(50);
        assert_eq!(flushes(&rec), 1);

        pump.on_data_packet(&rtp_packet(3, 13), false);
        assert_eq!(delivered(&rec), vec![11, 12, 13]);
    }

    // ----------------------------------------------------------
    // SessionPump: teardown and session isolation
    // ----------------------------------------------------------

    #[test]
    fn teardown_discards_residual_and_notifies_session() {
        let rec = recording();
        let mut pump = test_pump(&rec, false);
        pump.on_data_packet(&rtp_packet(1, 1), true);
        // Queued but undelivered (gap at 2) when the connection drops.
        pump.on_data_packet(&rtp_packet(3, 3), true);
        pump.on_data_packet(&rtp_packet(4, 4), true);
        assert_eq!(delivered(&rec), vec![1]);

        pump.teardown();
        // Residual frames are discarded, not delivered; the session gets a
        // final flush notification.
        assert_eq!(delivered(&rec), vec![1]);
        assert_eq!(flushes(&rec), 1);
    }

    #[test]
    fn new_session_starts_without_inherited_state() {
        // Old session: residual queued packets and a flush, then teardown.
        let rec_old = recording();
        let mut old = test_pump(&rec_old, false);
        old.on_data_packet(&rtp_packet(100, 100), true);
        old.on_data_packet(&rtp_packet(102, 102), true); // gap at 101: queued
        old.on_flush(200);
        old.teardown();
        assert_eq!(delivered(&rec_old), vec![100]);

        // Reconnect: the new session starts at a different initial sequence
        // number and inherits nothing from the old one.
        let rec_new = recording();
        let mut new = test_pump(&rec_new, false);
        new.on_data_packet(&rtp_packet(7, 7), true);
        new.on_data_packet(&rtp_packet(8, 8), true);
        assert_eq!(delivered(&rec_new), vec![7, 8]);
    }

    // ----------------------------------------------------------
    // Receive tasks over loopback sockets (UDP and TCP)
    // ----------------------------------------------------------

    #[tokio::test]
    async fn udp_receive_loop_retransmit_flush_and_teardown() {
        let rec = recording();
        let handler: Arc<dyn AudioHandler> = Arc::new(MockHandler { rec: rec.clone() });
        let mut rtp = RaopRtp::new(handler, test_config()).expect("rtp session");
        let (cport, _tport, dport) = rtp.start(true, 6001, 6002).expect("start");
        let data_addr = format!("127.0.0.1:{dport}");
        let ctrl_addr = format!("127.0.0.1:{cport}");

        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();

        // Data 1, 2, then 4 (gap at 3): playout must stall after 2.
        client
            .send_to(&rtp_packet(1, 101), &data_addr)
            .await
            .unwrap();
        client
            .send_to(&rtp_packet(2, 102), &data_addr)
            .await
            .unwrap();
        client
            .send_to(&rtp_packet(4, 104), &data_addr)
            .await
            .unwrap();
        wait_until("first frames", || delivered(&rec) == vec![101, 102]).await;
        // Prove 104 is not delivered while 3 is missing.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(delivered(&rec), vec![101, 102]);

        // Retransmit of 3 on the control channel advances playout immediately.
        client
            .send_to(&retransmit_packet(3, 103), &ctrl_addr)
            .await
            .unwrap();
        wait_until("retransmit fills gap", || {
            delivered(&rec) == vec![101, 102, 103, 104]
        })
        .await;

        // Flush to 10: applied even though no packets are arriving.
        rtp.flush(10);
        wait_until("flush applied", || flushes(&rec) == 1).await;

        // A late retransmit from before the flush is dropped by seqnum.
        client
            .send_to(&retransmit_packet(5, 105), &ctrl_addr)
            .await
            .unwrap();
        client
            .send_to(&rtp_packet(10, 110), &data_addr)
            .await
            .unwrap();
        wait_until("post-flush delivery", || {
            delivered(&rec) == vec![101, 102, 103, 104, 110]
        })
        .await;

        // Teardown: final flush notification, then silence.
        rtp.stop();
        wait_until("teardown flush", || flushes(&rec) == 2).await;
        let delivered_at_stop = delivered(&rec);
        client
            .send_to(&rtp_packet(11, 111), &data_addr)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(delivered(&rec), delivered_at_stop);
    }

    #[tokio::test]
    async fn flush_after_receive_task_exit_does_not_dangle() {
        let rec = recording();
        let handler: Arc<dyn AudioHandler> = Arc::new(MockHandler { rec: rec.clone() });
        let mut rtp = RaopRtp::new(handler, test_config()).expect("rtp session");
        rtp.start(true, 0, 0).expect("start");
        rtp.stop();
        // The receive task tears down: final session flush, state closed.
        wait_until("teardown", || flushes(&rec) == 1).await;

        // A flush arriving after the task exited must not dangle in the
        // shared state.
        rtp.flush(7);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let st = rtp.state.lock().await;
        assert_eq!(st.flush, NO_FLUSH);
        assert!(st.closed);
    }

    #[tokio::test]
    async fn tcp_receive_loop_flush_and_teardown() {
        use tokio::io::AsyncWriteExt;

        let rec = recording();
        let handler: Arc<dyn AudioHandler> = Arc::new(MockHandler { rec: rec.clone() });
        let mut rtp = RaopRtp::new(handler, test_config()).expect("rtp session");
        let (_cport, _tport, dport) = rtp.start(false, 0, 0).expect("start");

        let mut stream = tokio::net::TcpStream::connect(("127.0.0.1", dport))
            .await
            .unwrap();
        for (seq, marker) in [(1u16, 201i16), (2, 202), (3, 203)] {
            let frame = tcp_frame(&rtp_packet(seq, marker));
            stream.write_all(&frame).await.unwrap();
        }
        wait_until("tcp frames", || delivered(&rec) == vec![201, 202, 203]).await;

        // Flush applies on TCP too, even with no packets in flight.
        rtp.flush(50);
        wait_until("tcp flush", || flushes(&rec) == 1).await;

        // The stream continues after the flush.
        let frame = tcp_frame(&rtp_packet(4, 204));
        stream.write_all(&frame).await.unwrap();
        wait_until("tcp post-flush", || {
            delivered(&rec) == vec![201, 202, 203, 204]
        })
        .await;

        // Teardown on connection close: final flush, deterministic end.
        rtp.stop();
        wait_until("tcp teardown", || flushes(&rec) == 2).await;
    }
}
