use std::{
    collections::{HashMap, VecDeque},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    time::{Duration, Instant},
};

use bitvec::vec::BitVec;
use bt_bencode::{Deserializer, Value};
use bytes::Bytes;
use rayon::Scope;
use serde::Deserialize;
use sha1::Digest;
use socket2::Socket;

use crate::{
    connection_manager::ConnectionId,
    file_store::{DiskOp, DiskOpType},
    peer_comm::{
        extended_protocol::{EXTENSIONS, MetadataProgress, UPLOAD_ONLY, init_extension},
        peer_protocol::{PeerId, PeerMessage, PeerMessageDecoder},
    },
    piece_selector::{DownloadedPiece, PieceSelector, SUBPIECE_SIZE, Subpiece},
    torrent::{InitializedState, PeerMetrics, StateRef},
};

use super::{extended_protocol::ExtensionProtocol, peer_protocol::ParsedHandshake};

// Inspired by
// https://github.com/arvidn/moving_average/blob/master/moving_average.hpp
#[derive(Debug)]
pub struct MovingRttAverage {
    // u32?
    mean: i32,
    average_deviation: i32,
    num_samples: i32,
    inverted_gain: i32,
}

impl Default for MovingRttAverage {
    fn default() -> Self {
        Self {
            mean: 0,
            average_deviation: 0,
            num_samples: 0,
            inverted_gain: 10,
        }
    }
}

impl MovingRttAverage {
    pub fn add_sample(&mut self, rtt_sample: &Duration) {
        let mut sample = rtt_sample.as_millis() as i32;
        sample *= 64;

        let old_mean = self.mean;

        if self.num_samples < self.inverted_gain {
            self.num_samples += 1;
        }

        self.mean += (sample - self.mean) / self.num_samples;
        if self.num_samples > 1 {
            let deviation = (old_mean - sample).abs();
            self.average_deviation += (deviation - self.average_deviation) / (self.num_samples - 1);
        }
    }

    #[inline]
    pub fn mean(&self) -> Duration {
        if self.num_samples > 0 {
            let mean = (self.mean + 32) / 64;
            Duration::from_millis(mean as u64)
        } else {
            Duration::from_millis(0)
        }
    }

    #[inline]
    pub fn average_deviation(&self) -> Duration {
        if self.num_samples > 1 {
            let avg_mean = (self.average_deviation + 32) / 64;
            Duration::from_millis(avg_mean as u64)
        } else {
            Duration::from_millis(0)
        }
    }
}

fn generate_fast_set(
    set_size: u32,
    num_pieces: u32,
    info_hash: &[u8; 20],
    ip: Ipv4Addr,
    fast_set: &mut Vec<i32>,
) {
    fast_set.clear();
    let mut x = Vec::with_capacity(24);
    let ip = ip.to_bits() & 0xffffff00;
    x.extend_from_slice(&ip.to_be_bytes());
    x.extend_from_slice(info_hash);
    let mut max_attempts = 300;
    while fast_set.len() < set_size as usize && max_attempts > 0 {
        max_attempts -= 1;
        let mut hasher = sha1::Sha1::new();
        hasher.update(&x);
        x = hasher.finalize().to_vec();
        for i in 0..5 {
            if fast_set.len() >= set_size as usize {
                break;
            }
            let j = i * 4;
            let y = u32::from_be_bytes(x[j..j + 4].try_into().unwrap());
            let index = (y % num_pieces) as i32;
            if !fast_set.contains(&index) {
                fast_set.push(index);
            }
        }
    }
}

#[derive(thiserror::Error, Debug)]
pub enum DisconnectReason {
    #[error("Peer was idle for too long")]
    Idle,
    #[error("Protocol error {0}")]
    ProtocolError(&'static str),
    #[error("Invalid message received")]
    InvalidMessage,
    /// The example of this is that both peers are upload only
    #[error("Connection is no longer meaningful for any peer")]
    RedundantConnection,
    #[error("This peer has not provided the expected data, or the trust in the peer is too low")]
    BadPeer,
}

#[derive(Debug, Default, Clone)]
pub struct NetworkStats {
    /// Download throughput in the current tick
    pub download_throughput: u64,
    /// Download throughput in the previous tick
    pub prev_download_throughput: u64,
    /// Total piece data downloaded since last
    /// unchoke distribution round
    pub downloaded_in_last_round: u64,
    /// Total piece data uploaded since last
    /// unchoke distribution round
    pub uploaded_in_last_round: u64,
    /// Upload throughput in the current tick
    pub upload_throughput: u64,
    /// Upload throughput in the previous tick
    pub prev_upload_throughput: u64,
    /// Total upload since this peer was last unchoked
    /// only relevant for unchoke algorithm atm
    pub upload_since_unchoked: u64,
}

impl NetworkStats {
    pub fn reset_round(&mut self) {
        self.downloaded_in_last_round = 0;
        self.uploaded_in_last_round = 0;
    }
}

pub struct PeerConnection {
    pub socket: Socket,
    pub peer_addr: SocketAddr,
    pub conn_id: ConnectionId,
    pub peer_id: PeerId,
    /// This peer is currently optimistically unchoked by us
    pub optimistically_unchoked: bool,
    /// Last time this peer was optimistically unchoked or None if
    /// it hasn't happen yet
    pub last_optimistically_unchoked: Option<Instant>,
    /// Last time the peer was unchoked for any reason
    pub last_unchoked: Option<Instant>,
    /// This side is choking the peer
    pub is_choking: bool,
    /// This side is interested what the peer has to offer
    pub is_interesting: bool,
    /// Have we sent allowed fast set yet too the peer
    pub sent_allowed_fast: bool,
    /// The peer supports the fast extension
    pub fast_ext: bool,
    /// The peer supports extended extension
    pub extended_extension: bool,
    /// Progress for downloading metadata if supported
    pub metadata_progress: Option<MetadataProgress>,
    /// The peer have informed us that it is choking us.
    pub peer_choking: bool,
    /// The peer is interested what we have to offer
    pub peer_interested: bool,
    // Target number of inflight requests
    pub target_inflight: usize,
    pub max_queue_size: usize,
    // Current inflight requests, may have timed out
    pub inflight: VecDeque<Subpiece>,
    // Queued requests
    pub queued: VecDeque<Subpiece>,
    // Time since any data was received
    pub last_seen: Instant,
    // Is this peer in endgame mode?
    pub endgame: bool,
    // Is this peer a pure seeder?
    // This might not always be accurate since
    // it's not updated after 'Have' messages.
    // But it's fine to be conservative and assume
    // upload_only is false for pure seeders.
    pub is_upload_only: bool,
    // Time since last received subpiece request, used to timeout
    // requests
    pub last_received_subpiece: Option<Instant>,
    // Time since any request/response at all
    pub last_req_resp: Instant,
    pub slow_start: bool,
    pub snubbed: bool,
    // The averge time between pieces being received
    pub moving_rtt: MovingRttAverage,
    pub network_stats: NetworkStats,
    // If this connection is about to be disconnected
    pub pending_disconnect: Option<DisconnectReason>,
    pub stateful_decoder: PeerMessageDecoder,
    /// Maps our ID:s to respective extension. The ID is the
    /// one the peer is expected to use when sending to us
    pub extensions: HashMap<u8, Box<dyn ExtensionProtocol>>,
    // Stored here to prevent reallocations
    pub outgoing_msgs_buffer: Vec<PeerMessage>,
    // Uses vec instead of hashset since this is expected to be small
    pub allowed_fast_pieces: Vec<i32>,
    // The pieces we allow others to request when choked
    pub accept_fast_pieces: Vec<i32>,
    // When was the last time we sent a keep alive message to the peer?
    pub last_keepalive_sent: Instant,
    // TODO improve
    pub pre_meta_have_msgs: Vec<PeerMessage>,
    // Is there an inflight network write operation?
    // If so we need to wait for it to complete before
    // starting a new one otherwise we risk interleaved writes
    // when the TCP send buffer is full.
    // Imagine the following scenario:
    // 1. Message A is encoded into buffer A
    // 2. Message B is encoded into buffer B
    // 3. Both are sent as a single vectored write to the kernel.
    // 4. Message C is encoded into buffer C
    // 5. C is also sent to the kernel
    // 6. #3 completes but only a portion of A+B has been written
    // due to the send buffer being full.
    // 7. C completes normally <- The receiver will see corrupted data of the following form:
    // Messag A + Partial B + C (which gets intepreted as part of B due to length prefixed
    // messages)
    pub network_write_inflight: bool,
    // How much do we trust this peer? Based off the data received, if it matches the
    // expected hashes or not
    trust: i32,
}

impl<'scope, 'f_store: 'scope> PeerConnection {
    pub fn new(
        socket: Socket,
        peer_addr: SocketAddr,
        conn_id: ConnectionId,
        parsed_handshake: ParsedHandshake,
    ) -> Self {
        PeerConnection {
            socket,
            peer_addr,
            conn_id,
            peer_id: parsed_handshake.peer_id,
            optimistically_unchoked: false,
            last_unchoked: None,
            last_optimistically_unchoked: None,
            is_choking: true,
            is_interesting: false,
            sent_allowed_fast: false,
            peer_choking: true,
            peer_interested: false,
            endgame: false,
            is_upload_only: false,
            last_received_subpiece: None,
            fast_ext: parsed_handshake.fast_ext,
            extended_extension: parsed_handshake.extension_protocol,
            inflight: VecDeque::with_capacity(64),
            queued: VecDeque::with_capacity(64),
            target_inflight: 4,
            last_seen: Instant::now(),
            slow_start: true,
            snubbed: false,
            max_queue_size: 200,
            moving_rtt: Default::default(),
            pending_disconnect: None,
            // this isn't totally accurate but doesn't matter
            // when the connection is starting up
            last_req_resp: Instant::now(),
            // We've just connected which is good enough as a last keep alive
            last_keepalive_sent: Instant::now(),
            network_stats: Default::default(),
            outgoing_msgs_buffer: Default::default(),
            extensions: Default::default(),
            stateful_decoder: PeerMessageDecoder::new(2 << 15),
            allowed_fast_pieces: Default::default(),
            accept_fast_pieces: Default::default(),
            pre_meta_have_msgs: Default::default(),
            network_write_inflight: false,
            metadata_progress: None,
            trust: 0,
        }
    }

    #[cfg(test)]
    pub fn trust(&self) -> i32 {
        self.trust
    }

    #[inline]
    pub fn peer_untrusted(&self) -> bool {
        self.trust < -7
    }

    #[inline]
    pub fn increment_trust(&mut self) {
        self.trust += 1;
        self.trust = self.trust.min(8);
    }

    // Lost trust is harder to regain
    #[inline]
    pub fn decrement_trust(&mut self) {
        self.trust -= 2;
        self.trust = self.trust.max(-8);
    }

    /// Release everything the connection holds on to in the shared torrent state.
    /// Called by [`crate::connection_manager::ConnectionManager::disconnect`] right
    /// before the connection is dropped and its socket closed.
    pub fn on_disconnect(&mut self, state_ref: &mut StateRef<'f_store>) {
        let Some(torrent_state) = state_ref.state() else {
            return;
        };
        // Nothing more will arrive so inflight pieces must be released as well
        self.release_all_pieces(torrent_state);
        // Don't count disconnected peers
        if !self.is_choking {
            torrent_state.num_unchoked -= 1;
        }
        if self.optimistically_unchoked {
            // Reset time scaler so another peer can be optimistically unchoked
            self.optimistically_unchoked = false;
            torrent_state.ticks_to_recalc_optimistic_unchoke = 0;
        }
    }

    /// Release every piece that has queued subpieces and clear the queue.
    /// Inflight subpieces are kept so late data is still accepted.
    pub fn release_queued_pieces(&mut self, torrent_state: &mut InitializedState) {
        Self::release_pieces(self.queued.drain(..), self.conn_id, torrent_state);
    }

    /// Release every piece this connection holds and forget all requests, both
    /// queued and inflight. Used when none of the outstanding requests will be
    /// answered, when disconnecting or being choked (in for non fast ext peers).
    pub fn release_all_pieces(&mut self, torrent_state: &mut InitializedState) {
        Self::release_pieces(
            self.queued.drain(..).chain(self.inflight.drain(..)),
            self.conn_id,
            torrent_state,
        );
    }

    fn release_pieces(
        subpieces: impl Iterator<Item = Subpiece>,
        conn_id: ConnectionId,
        torrent_state: &mut InitializedState,
    ) {
        let mut last_index = None;
        for subpiece in subpieces {
            // Subpieces of the same piece are usually adjacent so this skips most of
            // the redundant calls. It's safe to call deallocate_piece multiple times
            if last_index != Some(subpiece.index) {
                last_index = Some(subpiece.index);
                torrent_state.deallocate_piece(subpiece.index, conn_id);
            }
        }
    }

    /// Pick the next piece to download from this peer.
    /// Pieces with queued subpieces are excluded as well as the inflight ones.
    /// This prevents a held piece from being picked again
    #[inline]
    pub fn next_piece(&mut self, piece_selector: &mut PieceSelector) -> Option<i32> {
        piece_selector.next_piece(
            self.conn_id,
            &mut self.endgame,
            self.inflight.iter().chain(self.queued.iter()),
        )
    }

    pub fn optimistically_unchoke(&mut self, torrent_state: &mut InitializedState) {
        self.optimistically_unchoked = true;
        self.last_optimistically_unchoked = Some(Instant::now());
        self.unchoke(torrent_state);
    }

    pub fn unchoke(&mut self, torrent_state: &mut InitializedState) {
        if self.is_choking {
            log::info!("[Peer: {}] is unchoked", self.peer_id);
            torrent_state.num_unchoked += 1;
        }
        // Reset when unchoked, regardless of previous state.
        // (Shouldn't really happen when already unchoked though)
        // This is so we don't end up prioritising this peer again
        // for the next unchoke.
        self.network_stats.upload_since_unchoked = 0;
        self.last_unchoked = Some(Instant::now());
        self.is_choking = false;
        self.outgoing_msgs_buffer.push(PeerMessage::Unchoke);
    }

    pub fn have(&mut self, index: i32) {
        self.outgoing_msgs_buffer.push(PeerMessage::Have { index });
    }

    fn reject_request(&mut self, index: i32, begin: i32, length: i32) {
        // TODO: Disconnect on too many rejected pieces
        self.outgoing_msgs_buffer.push(PeerMessage::RejectRequest {
            index,
            begin,
            length,
        });
    }

    pub fn send_piece(&mut self, index: i32, offset: i32, data: Bytes) {
        self.outgoing_msgs_buffer.push(PeerMessage::Piece {
            index,
            begin: offset,
            data,
        });
    }

    fn interested(&mut self) {
        // Consider requesting pieces here if we are unchoked
        // this might happen after an unchoke request
        self.is_interesting = true;
        self.outgoing_msgs_buffer.push(PeerMessage::Interested);
    }

    pub fn keep_alive(&mut self) {
        self.last_keepalive_sent = Instant::now();
        self.outgoing_msgs_buffer.push(PeerMessage::KeepAlive);
    }

    pub fn not_interested(&mut self) {
        self.is_interesting = false;
        self.outgoing_msgs_buffer.push(PeerMessage::NotInterested);
    }

    pub fn choke(&mut self, torrent_state: &mut InitializedState) {
        if !self.is_choking {
            torrent_state.num_unchoked -= 1;
        }
        if self.optimistically_unchoked {
            self.optimistically_unchoked = false;
        }
        self.is_choking = true;
        self.outgoing_msgs_buffer.push(PeerMessage::Choke);
    }

    pub fn update_target_inflight(&mut self, target_inflight: usize) {
        if self.snubbed {
            self.target_inflight = 1;
            return;
        }
        self.target_inflight = target_inflight.clamp(0, self.max_queue_size);
        self.target_inflight = self.target_inflight.max(1);
    }

    pub fn append_and_fill(&mut self, to_append: &mut VecDeque<Subpiece>) {
        self.queued.append(to_append);
        self.fill_request_queue();
    }

    pub fn fill_request_queue(&mut self) {
        while self.inflight.len() < self.target_inflight {
            if let Some(subpiece) = self.queued.pop_front() {
                Self::push_subpiece_request(
                    &mut self.outgoing_msgs_buffer,
                    &mut self.inflight,
                    &mut self.last_received_subpiece,
                    &mut self.last_req_resp,
                    subpiece,
                );
            } else {
                break;
            }
        }
    }

    /// Non-fast choke: move inflight back to queued (so `release_pieces` can
    /// release the allocated pieces) and reset the subpiece timeout timer.
    pub(crate) fn on_non_fast_choke(&mut self) {
        self.queued.append(&mut self.inflight);
        self.inflight.clear();
        self.last_received_subpiece = None;
    }

    /// Drop queued and inflight requests for one piece and reset the subpiece
    /// timeout timer. Used for non-fast-extension peers when they send
    /// `lt_donthave` for that piece.
    pub(crate) fn clear_requests_for_piece(&mut self, index: i32) {
        self.queued.retain(|s| s.index != index);
        self.inflight.retain(|s| s.index != index);
        self.last_received_subpiece = None;
    }

    pub fn request_timeout(&mut self) -> Duration {
        const ADAPTIVE_TIMEOUT_CEILING: Duration = Duration::from_secs(45);
        let timeout_threshold = if self.moving_rtt.num_samples < 2 {
            if self.moving_rtt.num_samples == 0 {
                ADAPTIVE_TIMEOUT_CEILING
            } else {
                self.moving_rtt.mean() + self.moving_rtt.mean() / 5
            }
        } else {
            self.moving_rtt.mean() + (self.moving_rtt.average_deviation() * 4)
        };
        let capped_timeout = timeout_threshold.min(ADAPTIVE_TIMEOUT_CEILING);
        // Timeout floor
        capped_timeout.max(Duration::from_secs(2))
    }

    fn push_subpiece_request(
        outgoing_msgs_buffer: &mut Vec<PeerMessage>,
        inflight: &mut VecDeque<Subpiece>,
        timeout_timer: &mut Option<Instant>,
        req_resp_timer: &mut Instant,
        subpiece: Subpiece,
    ) {
        let subpiece_request = PeerMessage::Request {
            index: subpiece.index,
            begin: subpiece.offset,
            length: subpiece.size,
        };
        inflight.push_back(subpiece);
        let time = Instant::now();
        *req_resp_timer = time;
        // only if we didnt previously have
        if timeout_timer.is_none() {
            *timeout_timer = Some(time);
        }

        outgoing_msgs_buffer.push(subpiece_request);
    }

    pub fn remaining_request_queue_spots(&self) -> usize {
        if self.peer_choking {
            return 0;
        }
        if self.snubbed {
            // A snubbed peer only gets a single request at a time. Like libtorrent,
            // requests that are still inflight count towards it.
            return usize::from(self.inflight.is_empty());
        }
        // This will work even if we are in a slow start since
        // the window will continue to increase until a timeout is hit
        // TODO: Should we really return 0 here?
        self.target_inflight - self.inflight.len().min(self.target_inflight)
    }

    pub fn update_stats(&mut self, m_index: i32, m_begin: i32, length: u32) -> bool {
        // horribly inefficient
        let Some(pos) = self
            .inflight
            .iter()
            .position(|sub| sub.index == m_index && m_begin == sub.offset)
        else {
            log::error!("Received unexpected piece message, index: {m_index}");
            return false;
        };
        let time = Instant::now();
        self.last_req_resp = time;
        let rtt = self.last_received_subpiece.take().unwrap().elapsed();
        if rtt < self.request_timeout() && self.snubbed {
            self.snubbed = false;
        }

        if self.slow_start {
            self.update_target_inflight(self.target_inflight + 1);
        }
        self.network_stats.download_throughput += length as u64;
        self.network_stats.downloaded_in_last_round += length as u64;
        let request = self.inflight.remove(pos).unwrap();
        log::trace!("Subpiece completed: {}, {}", request.index, request.offset);
        if !self.inflight.is_empty() {
            self.last_received_subpiece = Some(time);
        }
        self.moving_rtt.add_sample(&rtt);
        true
    }

    pub fn report_metrics(&self) -> PeerMetrics {
        #[cfg(feature = "metrics")]
        {
            let gauge =
                metrics::gauge!("peer.throughput.bytes", "peer_id" => self.peer_id.to_string());
            // Prev throughput is used since the mertics are reported at the end of TICK and
            // throughput have been reset and stored here at that point
            gauge.set(self.network_stats.prev_download_throughput as u32);

            let gauge =
                metrics::gauge!("peer.target_inflight", "peer_id" => self.peer_id.to_string());
            gauge.set(self.target_inflight as u32);

            let gauge = metrics::gauge!("peer.queued", "peer_id" => self.peer_id.to_string());
            gauge.set(self.queued.len() as u32);

            let gauge = metrics::gauge!("peer.snubbed", "peer_id" => self.peer_id.to_string());
            gauge.set(if self.snubbed { 1 } else { 0 } as u32);

            let gauge = metrics::gauge!("peer.endgame", "peer_id" => self.peer_id.to_string());
            gauge.set(if self.endgame { 1 } else { 0 } as u32);

            let gauge = metrics::gauge!("peer.inflight", "peer_id" => self.peer_id.to_string());
            gauge.set(self.inflight.len() as u32);

            let histogram = metrics::histogram!("rtt", "peer_id" => self.peer_id.to_string());
            histogram.record(self.moving_rtt.mean());
        }
        PeerMetrics {
            // Prev throughput is used since the mertics are reported at the end of TICK and
            // throughput have been reset and stored here at that point
            download_throughput: self.network_stats.prev_download_throughput,
            // Same goes for upload data
            upload_throughput: self.network_stats.prev_upload_throughput,
            metadata_progress: self.metadata_progress,
        }
    }

    /// Called when a network write has occurred
    pub fn on_network_write(&mut self, bytes_written: usize) {
        self.network_stats.upload_throughput += bytes_written as u64;
        if !self.is_choking {
            self.network_stats.upload_since_unchoked += bytes_written as u64;
            self.network_stats.uploaded_in_last_round += bytes_written as u64;
        }
    }

    pub fn on_request_timeout(&mut self, torrent_state: &mut InitializedState) {
        if !self.snubbed {
            self.snubbed = true;
            self.slow_start = false;
        }
        // Inflight subpieces of pieces that are no longer held have already been
        // handled (or the piece was completed elsewhere) so skip those
        let conn_id = self.conn_id;
        let timed_out = self
            .inflight
            .iter()
            .rev()
            .find(|subpiece| torrent_state.holds_piece(subpiece.index, conn_id))
            .copied();
        if let Some(timed_out) = timed_out {
            log::warn!(
                "[PeerId {}]: Subpiece timed out: {}, {}",
                self.peer_id,
                timed_out.index,
                timed_out.offset
            );
            // Request a new different piece and do it before releasing
            // so the same pieces aren't picked again
            let maybe_new_piece = self.next_piece(&mut torrent_state.piece_selector);
            // Release the timed out piece and everything else that's queued
            torrent_state.deallocate_piece(timed_out.index, self.conn_id);
            self.release_queued_pieces(torrent_state);
            // Make it possible to request one more piece if this
            // is the final inflight piece
            self.target_inflight = 2;
            if let Some(new_piece) = maybe_new_piece {
                let mut subpieces = torrent_state.allocate_piece(new_piece, self.conn_id);
                self.append_and_fill(&mut subpieces);
            }
        } else {
            // No inflight request belongs to a piece this connection still holds (they were
            // released earlier or completed by another peer) so there is nothing inflight to
            // time out. The queued pieces must still be released or they stay allocated to an
            // unresponsive peer whose request window is filled by the stale inflight requests.
            self.release_queued_pieces(torrent_state);
        }
        // Update to actual target
        self.target_inflight = 1;
    }

    #[inline]
    fn is_valid_piece_req(
        &self,
        index: i32,
        begin: i32,
        length: i32,
        num_pieces: usize,
        piece_len: u32,
    ) -> bool {
        let begin = if begin >= 0 {
            begin as u32
        } else {
            return false;
        };
        index >= 0
            && index < num_pieces as i32
            && begin.is_multiple_of(SUBPIECE_SIZE as u32)
            && (0..=SUBPIECE_SIZE).contains(&length)
            && begin + length as u32 <= piece_len
    }

    pub fn handle_message(
        &mut self,
        peer_message: PeerMessage,
        state_ref: &mut StateRef<'f_store>,
        pending_disk_operations: &mut Vec<DiskOp>,
        scope: &Scope<'scope>,
    ) {
        self.last_seen = Instant::now();
        match peer_message {
            PeerMessage::KeepAlive => {
                log::debug!("[Peer: {}] sent keep alive", self.peer_id);
            }
            PeerMessage::Choke => {
                log::debug!("[Peer: {}] Peer is choking us!", self.peer_id);
                self.peer_choking = true;
                // Interpret all sent pieces as rejected
                if !self.fast_ext {
                    self.on_non_fast_choke();
                }
                if let Some(torrent_state) = state_ref.state() {
                    if self.fast_ext {
                        // Every inflight request will be answered with a piece or a
                        // reject (BEP 6) so only the queued ones are released
                        self.release_queued_pieces(torrent_state);
                    } else {
                        // Choke implicitly rejects all requests
                        self.release_all_pieces(torrent_state);
                    }
                }
            }
            PeerMessage::Unchoke => {
                self.peer_choking = false;
                if !self.is_interesting {
                    // Not interested so don't do anything
                    return;
                }
                if let Some(torrent_state) = state_ref.state() {
                    if let Some(piece_idx) = self.next_piece(&mut torrent_state.piece_selector) {
                        log::info!("[Peer: {}] Unchoked us, start downloading", self.peer_id);
                        let mut subpieces = torrent_state.allocate_piece(piece_idx, self.conn_id);
                        // TODO: might be more than the peer can handle
                        self.append_and_fill(&mut subpieces);
                    } else {
                        log::info!("[Peer: {}] No more pieces available", self.peer_id);
                    }
                }
            }
            PeerMessage::Interested => {
                log::info!("[Peer: {}] Peer is interested in us!", self.peer_id);
                self.peer_interested = true;

                let info_hash = *state_ref.info_hash();
                if let Some(torrent_state) = state_ref.state() {
                    if !self.sent_allowed_fast && self.fast_ext {
                        self.sent_allowed_fast = true;
                        const ALLOWED_FAST_SET_SIZE: usize = 6;
                        // TODO: don't send pieces the peer already have
                        if ALLOWED_FAST_SET_SIZE >= torrent_state.num_pieces() {
                            for index in 0..torrent_state.num_pieces() {
                                let index = index as i32;
                                if !self.accept_fast_pieces.contains(&index) {
                                    self.accept_fast_pieces.push(index);
                                }
                                self.outgoing_msgs_buffer
                                    .push(PeerMessage::AllowedFast { index });
                            }
                        } else {
                            let IpAddr::V4(ipv4) = self.peer_addr.ip() else {
                                unreachable!();
                            };
                            generate_fast_set(
                                ALLOWED_FAST_SET_SIZE as u32,
                                torrent_state.num_pieces() as u32,
                                &info_hash,
                                ipv4,
                                &mut self.accept_fast_pieces,
                            );
                            for index in self.accept_fast_pieces.iter().copied() {
                                self.outgoing_msgs_buffer
                                    .push(PeerMessage::AllowedFast { index });
                            }
                        }
                    }
                    if !self.is_choking {
                        // if we are not choking them we might need to send a
                        // unchoke to avoid some race conditions. Libtorrent
                        // uses the same type of logic
                        self.unchoke(torrent_state);
                    } else if torrent_state.can_preemtively_unchoke() {
                        log::debug!("[Peer: {}] Unchoking peer after intrest", self.peer_id);
                        self.unchoke(torrent_state);
                    }
                }
            }
            PeerMessage::NotInterested => {
                self.peer_interested = false;
                log::info!(
                    "[Peer: {}] Peer is no longer interested in us!",
                    self.peer_id
                );
                if let Some(torrent_state) = state_ref.state() {
                    self.choke(torrent_state);
                }
            }
            PeerMessage::Have { index } => {
                if let Some(torrent_state) = state_ref.state() {
                    if 0 > index || index >= torrent_state.num_pieces() as i32 {
                        self.pending_disconnect = Some(DisconnectReason::ProtocolError(
                            "Invalid have index received",
                        ));
                        return;
                    }
                    log::info!(
                        "[Peer: {}] Peer have piece with index: {index}",
                        self.peer_id
                    );
                    let index = index as usize;
                    let is_interesting = torrent_state
                        .piece_selector
                        .peer_gained_piece(self.conn_id, index);
                    if is_interesting && !self.is_interesting {
                        self.interested();
                    }
                } else {
                    self.pre_meta_have_msgs.push(PeerMessage::Have { index });
                }
            }
            PeerMessage::AllowedFast { index } => {
                if !self.fast_ext {
                    self.pending_disconnect = Some(DisconnectReason::ProtocolError(
                        "Allowed fast received when fast_ext wasn't enabled",
                    ));
                    return;
                }
                let valid_range = state_ref
                    .state()
                    .map(|state| index < state.num_pieces() as i32)
                    // Assume it's valid
                    .unwrap_or(true);
                if index < 0 || !valid_range {
                    log::warn!("[PeerId: {}] Invalid allowed fast message", self.peer_id);
                } else if !self.allowed_fast_pieces.contains(&index) {
                    self.allowed_fast_pieces.push(index);
                    if let Some(torrent_state) = state_ref.state()
                        && let Some(interesting_pieces) = torrent_state
                            .piece_selector
                            .interesting_peer_pieces(self.conn_id)
                        && interesting_pieces[index as usize]
                        && !torrent_state.piece_selector.is_allocated(index as usize)
                    {
                        log::info!(
                            "[PeerId: {}] Requesting new piece {index} via Allowed fast set!",
                            self.peer_id
                        );
                        // Mark ourselves as interested
                        self.interested();
                        let mut subpieces = torrent_state.allocate_piece(index, self.conn_id);
                        self.append_and_fill(&mut subpieces);
                    }
                }
            }
            PeerMessage::HaveAll => {
                if !self.fast_ext {
                    self.pending_disconnect = Some(DisconnectReason::ProtocolError(
                        "Have all received when fast_ext wasn't enabled",
                    ));
                    return;
                }
                self.is_upload_only = true;
                if let Some(torrent_state) = state_ref.state() {
                    if torrent_state.piece_selector.bitfield_received(self.conn_id) {
                        log::warn!(
                            "[PeerId: {}] (HaveAll) Bitfield already received",
                            self.peer_id
                        );
                    }
                    let num_pieces = torrent_state.num_pieces();
                    log::info!("[Peer: {}] Have all received", self.peer_id);
                    let bitfield = BitVec::repeat(true, num_pieces).into();
                    torrent_state
                        .piece_selector
                        .peer_bitfield(self.conn_id, bitfield);
                    if !torrent_state.is_complete {
                        // Mark ourselves as interested
                        self.interested();
                    }
                } else {
                    self.pre_meta_have_msgs.push(PeerMessage::HaveAll);
                }
            }
            PeerMessage::HaveNone => {
                if !self.fast_ext {
                    self.pending_disconnect = Some(DisconnectReason::ProtocolError(
                        "Have none received when fast_ext wasn't enabled",
                    ));
                    return;
                }
                if let Some(torrent_state) = state_ref.state() {
                    if torrent_state.piece_selector.bitfield_received(self.conn_id) {
                        log::warn!(
                            "[PeerId: {}] (HaveNone) Bitfield already received",
                            self.peer_id
                        );
                    }
                    let num_pieces = torrent_state.num_pieces();
                    log::info!("[Peer: {}] Have None received", self.peer_id);
                    let bitfield = BitVec::repeat(false, num_pieces).into();
                    self.not_interested();
                    torrent_state
                        .piece_selector
                        .peer_bitfield(self.conn_id, bitfield);
                } else {
                    // TODO: Send not interested regardless if metadata is available
                    // and ensure it's not sent again when this is handled, it should only
                    // populate bifield
                    self.pre_meta_have_msgs.push(PeerMessage::HaveNone);
                }
            }
            PeerMessage::Bitfield(mut field) => {
                if let Some(torrent_state) = state_ref.state() {
                    if torrent_state.piece_selector.bitfield_received(self.conn_id) && self.fast_ext
                    {
                        log::warn!("[PeerId: {}] Bitfield already received", self.peer_id);
                    }
                    if torrent_state.num_pieces() != field.len() {
                        if field.len() < torrent_state.num_pieces() {
                            log::error!(
                                "[Peer: {}] Received invalid bitfield, expected {}, got: {}",
                                self.peer_id,
                                torrent_state.num_pieces(),
                                field.len()
                            );
                            self.pending_disconnect =
                                Some(DisconnectReason::ProtocolError("Invalid bitfield"));
                            return;
                        }
                        // The bitfield might be padded with zeros, remove them first
                        log::debug!(
                            "[Peer: {}] Received padded bitfield, expected {}, got: {}",
                            self.peer_id,
                            torrent_state.num_pieces(),
                            field.len()
                        );
                        field.truncate(torrent_state.num_pieces());
                    }
                    let field = field.into_boxed_bitslice();
                    log::info!("[Peer: {}] Bifield received", self.peer_id);
                    // Does the peer have all pieces?
                    if field.all() {
                        self.is_upload_only = true;
                    }
                    let is_interesting = torrent_state
                        .piece_selector
                        .peer_bitfield(self.conn_id, field);

                    // Mark ourselves as interested if there are pieces we would like request
                    if !self.is_interesting && is_interesting {
                        self.interested();
                    }
                    // TODO: if unchocked already we should request stuff (in case they are recvd out
                    // of order)
                } else {
                    self.pre_meta_have_msgs.push(PeerMessage::Bitfield(field));
                }
            }
            PeerMessage::SuggestPiece { index } => {
                if !self.fast_ext {
                    self.pending_disconnect = Some(DisconnectReason::ProtocolError(
                        "Received suggest piece without fast_ext being enabled",
                    ));
                    return;
                }
                log::info!("[Peer: {}] received suggested piece: {index}", self.peer_id);
            }
            PeerMessage::Request {
                index,
                begin,
                length,
            } => {
                log::trace!(
                    "[Peer: {}] received piece request for index: {index}, begin: {begin}",
                    self.peer_id
                );
                // returns if it was accepted or not
                let mut handle_req = || -> bool {
                    let Some(torrent_state) = state_ref.state() else {
                        return false;
                    };
                    let piece_len = torrent_state.piece_selector.piece_len(index);
                    if !self.is_valid_piece_req(
                        index,
                        begin,
                        length,
                        torrent_state.num_pieces(),
                        piece_len,
                    ) {
                        log::warn!(
                            "[Peer: {}] Piece request ignored/rejected, invalid request",
                            self.peer_id
                        );
                        false
                    } else {
                        if !self.peer_interested {
                            self.peer_interested = true;
                        }
                        let should_unchoke = torrent_state.can_preemtively_unchoke();
                        if should_unchoke && self.is_choking {
                            self.unchoke(torrent_state);
                        }
                        // We are either not choking or the piece is part of the fast set and they
                        // support the fast ext
                        if !self.is_choking
                            || (self.accept_fast_pieces.contains(&index) && self.fast_ext)
                        {
                            // TODO: downloaded should be enough and then reading from the piece
                            // buffer directly before it's been written to disk
                            if !torrent_state.piece_selector.is_complete(index as usize) {
                                log::warn!(
                                    "[Peer: {}] Piece request ignored/rejected, piece not completed yet",
                                    self.peer_id
                                );
                                return false;
                            }
                            assert!(torrent_state.pieces[index as usize].is_none());
                            // TODO: cache the entire piece and store it with some TTL
                            // to avoid reading the entire piece for each subpiece request
                            let data = torrent_state.piece_buffer_pool.get_buffer();
                            torrent_state.file_store.queue_piece_disk_operation(
                                index,
                                data,
                                piece_len as usize,
                                DiskOpType::Read {
                                    connection_idx: self.conn_id,
                                    piece_offset: begin,
                                },
                                pending_disk_operations,
                            );
                            true
                        } else {
                            log::warn!(
                                "[Peer: {}] Piece request ignored/rejected, peer can't be unchoked",
                                self.peer_id
                            );
                            false
                        }
                    }
                };
                if !handle_req() && self.fast_ext {
                    self.reject_request(index, begin, length);
                }
            }
            PeerMessage::RejectRequest {
                index,
                begin,
                length,
            } => {
                if !self.fast_ext {
                    self.pending_disconnect = Some(DisconnectReason::ProtocolError(
                        "Received reject request without fast_ext being enabled",
                    ));
                    return;
                }
                let Some(torrent_state) = state_ref.state() else {
                    log::error!(
                        "[Peer: {}] Reject request received before metadata completed",
                        self.peer_id
                    );
                    return;
                };
                let piece_len = torrent_state.piece_selector.piece_len(index);
                if !self.is_valid_piece_req(
                    index,
                    begin,
                    length,
                    torrent_state.num_pieces(),
                    piece_len,
                ) {
                    log::error!(
                        "[Peer: {}] Piece Reject request was invalid, index={index} begin={begin} length={length}",
                        self.peer_id
                    );
                    self.pending_disconnect = Some(DisconnectReason::ProtocolError(
                        "Received invalid reject request",
                    ));
                    return;
                }
                // A piece can only be completed by this peer if all of its subpieces are
                // received so the first reject releases it, along with its queued
                // subpieces. Rejects of its other inflight subpieces may arrive later but
                // releasing a piece that isn't held is a no-op.
                let mut rejected = false;
                if let Some(i) = self.inflight.iter().position(|q_sub| {
                    q_sub.index == index && q_sub.offset == begin && q_sub.size == length
                }) {
                    log::warn!(
                        "[PeerId {}]: Subpiece request rejected: {index}, {begin}",
                        self.peer_id,
                    );
                    self.inflight.remove(i).unwrap();
                    self.queued.retain(|subpiece| subpiece.index != index);
                    rejected = true;
                } else {
                    log::error!(
                        "[PeerId {}]: Subpiece not inflight rejected: {index}, {begin}",
                        self.peer_id,
                    );
                }
                // TODO disconnect if receiving a reject for a never requested piece
                let mut new_piece = None;
                if self.peer_choking {
                    // Remove from the allowed fast set if it was reported there since it
                    // apparently wasn't allowed fast
                    if let Some(i) = self.allowed_fast_pieces.iter().position(|i| index == *i) {
                        self.allowed_fast_pieces.swap_remove(i);
                    }
                } else if self.inflight.len() < 2 && self.queued.is_empty() {
                    // Pick before deallocating so the rejected piece isn't picked again
                    new_piece = self.next_piece(&mut torrent_state.piece_selector);
                }
                if rejected {
                    torrent_state.deallocate_piece(index, self.conn_id);
                }
                if let Some(new_index) = new_piece {
                    let mut subpieces = torrent_state.allocate_piece(new_index, self.conn_id);
                    self.append_and_fill(&mut subpieces);
                }
                self.fill_request_queue();
            }
            PeerMessage::Cancel {
                index,
                begin,
                length,
            } => {
                log::trace!(
                    "[Peer: {}] Received cancel request, index: {index}, begin: {begin}, length: {length}",
                    self.peer_id
                );
                // if we are talking to a fast_ext peer we need to respond with something here,
                // either reject or a piece
                if self.fast_ext {
                    let subpiece = Subpiece {
                        index,
                        offset: begin,
                        size: length,
                    };
                    if !self.outgoing_msgs_buffer.iter().any(|msg| match *msg {
                        PeerMessage::RejectRequest {
                            index,
                            begin,
                            length,
                        } if index == subpiece.index
                            && subpiece.offset == begin
                            && subpiece.size == length =>
                        {
                            true
                        }
                        PeerMessage::Piece { index, begin, .. }
                            if index == subpiece.index && subpiece.offset == begin =>
                        {
                            true
                        }
                        _ => false,
                    }) {
                        // We've not already queued up a response
                        // so reject the request
                        self.reject_request(subpiece.index, subpiece.offset, subpiece.size);
                    }
                }
            }
            PeerMessage::Piece { index, begin, data } => {
                let Some(torrent_state) = state_ref.state() else {
                    log::error!(
                        "[Peer: {}] Piece request received before metadata completed",
                        self.peer_id
                    );
                    return;
                };
                let piece_len = torrent_state.piece_selector.piece_len(index);
                if !self.is_valid_piece_req(
                    index,
                    begin,
                    data.len() as i32,
                    torrent_state.num_pieces(),
                    piece_len,
                ) {
                    self.pending_disconnect = Some(DisconnectReason::ProtocolError(
                        "Invalid piece message received",
                    ));
                    return;
                }
                log::trace!(
                    "[Peer: {}] Recived a piece index: {index}, begin: {begin}, length: {}",
                    self.peer_id,
                    data.len(),
                );
                let expected_piece = self.update_stats(index, begin, data.len() as u32);
                if !expected_piece {
                    if self.fast_ext {
                        self.pending_disconnect = Some(DisconnectReason::ProtocolError(
                            "Unexpected piece message received",
                        ));
                    }
                    return;
                }

                if let Some((downloaders, buffer)) = torrent_state.pieces[index as usize]
                    .take_if(|piece| {
                        if !piece.on_subpiece(self.conn_id, index, begin, &data[..]) {
                            self.pending_disconnect =
                                Some(DisconnectReason::ProtocolError("Invalid subpiece received"));
                            false
                        } else {
                            piece.is_complete()
                        }
                    })
                    .map(|completed_piece| completed_piece.into_downloaders_and_buffer())
                {
                    // We assume the hash will match, if not we will just request it again
                    if torrent_state.piece_selector.has_downloaded(index as usize)
                        || torrent_state.piece_selector.is_complete(index as usize)
                    {
                        torrent_state.piece_buffer_pool.return_buffer(buffer);
                        // This might happen in end game mode when multiple peers race to complete the
                        // piece. Haven't implemented it yet though
                        log::debug!("Piece {index} already completed or pending hashing, skipping");
                        return;
                    }
                    log::debug!("Piece {index} download completed, sending to hash thread");
                    torrent_state.piece_selector.mark_downloaded(index as usize);
                    let complete_tx = torrent_state.downloaded_piece_tx.clone();
                    let conn_id = self.conn_id;
                    let piece_len = torrent_state.piece_selector.piece_len(index);
                    let metadata = state_ref.metadata().unwrap();
                    scope.spawn(move |_| {
                        let hash = &metadata.pieces[index as usize];
                        let mut hasher = sha1::Sha1::new();
                        hasher.update(&buffer.raw_slice()[..piece_len as usize]);
                        let hash_matched = hasher.finalize().as_slice() == hash;
                        complete_tx
                            .send(DownloadedPiece {
                                index: index as usize,
                                conn_id,
                                hash_matched,
                                buffer,
                                downloaders,
                            })
                            .unwrap();
                    });
                }
            }
            PeerMessage::Extended { id, data } => {
                if id == 0 {
                    log::debug!(
                        "[Peer: {}] Extended message handshake from peer",
                        self.peer_id
                    );
                    // ID for an extension is the message id that should be used
                    // in further communication ex ut_metadata = 3 then the id should be 3
                    // when sending such extension messages
                    let mut de = Deserializer::from_slice(&data[..]);
                    let Ok(value) = <Value>::deserialize(&mut de) else {
                        self.pending_disconnect = Some(DisconnectReason::InvalidMessage);
                        return;
                    };
                    if let Some(dict) = value.as_dict() {
                        let Some(m) = dict.get("m".as_bytes()).and_then(|val| val.as_dict()) else {
                            self.pending_disconnect = Some(DisconnectReason::ProtocolError(
                                "Missing m member of metadata",
                            ));
                            return;
                        };

                        for (key, val) in m {
                            let Some(their_id) =
                                val.as_u64().and_then(|val| u8::try_from(val).ok())
                            else {
                                self.pending_disconnect =
                                    Some(DisconnectReason::ProtocolError("metadata id not an u8"));
                                return;
                            };
                            let Ok(extension_name) = str::from_utf8(key.as_slice()) else {
                                self.pending_disconnect =
                                    Some(DisconnectReason::ProtocolError("Invalid extension name"));
                                return;
                            };
                            let our_ext =
                                EXTENSIONS.iter().find(|(name, _)| *name == extension_name);
                            if let Some((_, our_id)) = our_ext
                                && self.extensions.contains_key(our_id)
                            {
                                continue;
                            }
                            log::debug!(
                                "[Peer: {}] Claims to support: {extension_name}",
                                self.peer_id
                            );
                            match init_extension(
                                their_id,
                                extension_name,
                                dict,
                                state_ref,
                                &mut self.outgoing_msgs_buffer,
                            ) {
                                Ok(Some(extension)) => {
                                    let (extension_name, our_id) =
                                        our_ext.expect("Extension ID expected to be found");
                                    log::debug!(
                                        "[Peer: {}] Initialized extension: {extension_name}",
                                        self.peer_id
                                    );
                                    self.extensions.insert(*our_id, extension);
                                }
                                Ok(None) => {
                                    log::debug!(
                                        "[Peer: {}] unsupported extension: {extension_name}",
                                        self.peer_id
                                    );
                                }
                                Err(disconnect_reason) => {
                                    log::debug!(
                                        "[Peer: {}] Failed to init extension: {extension_name}",
                                        self.peer_id
                                    );
                                    self.pending_disconnect = Some(disconnect_reason);
                                    return;
                                }
                            }
                        }
                        if let Some(our_ip) = dict
                            .get("yourip".as_bytes())
                            .and_then(|val| val.as_byte_str())
                        {
                            let maybe_ip = match our_ip.as_slice().len() {
                                4 if self.peer_addr.is_ipv4() => Some(
                                    Ipv4Addr::from_octets(our_ip.as_slice().try_into().unwrap())
                                        .into(),
                                ),
                                16 if self.peer_addr.is_ipv6() => Some(
                                    Ipv6Addr::from_octets(our_ip.as_slice().try_into().unwrap())
                                        .into(),
                                ),
                                _ => None,
                            };
                            if let Some(ip) = maybe_ip {
                                state_ref.determined_ip.add_vote(self.conn_id, ip);
                            }
                        }
                        if let Some(max_queue_size) =
                            dict.get("reqq".as_bytes()).and_then(|val| val.as_u64())
                        {
                            self.max_queue_size = max_queue_size as usize;
                        }
                        if let Some(upload_only) = dict
                            .get(UPLOAD_ONLY.as_bytes())
                            .and_then(|val| val.as_u64())
                        {
                            self.is_upload_only = upload_only > 0;
                        }
                    }
                } else if let Some(mut ext) = self.extensions.remove(&id) {
                    if let Err(disconnect_reason) = ext.handle_message(data, state_ref, self) {
                        self.pending_disconnect = Some(disconnect_reason);
                    }
                    self.extensions.insert(id, ext);
                } else {
                    log::error!("Unexpected extended msg");
                }
            }
        }
    }
}
