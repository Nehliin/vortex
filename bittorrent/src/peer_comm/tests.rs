use std::{
    net::{IpAddr, SocketAddr, SocketAddrV4, TcpListener, TcpStream},
    rc::Rc,
    time::{Duration, Instant},
};

use bt_bencode::Deserializer;
use bytes::Buf;
use heapless::spsc::{Consumer, Producer, Queue};
use serde::Deserialize;

use crate::{
    connection_manager::{ConnectionId, ConnectionManager},
    event_loop::{EventType, conn_parse_and_handle_msgs, tick},
    file_store::{DiskOp, DiskOpType},
    io::{BackloggedSubmissionQueue, Io, SubmissionQueue},
    peer_comm::{extended_protocol::MetadataMessage, peer_connection::DisconnectReason},
    peer_protocol::PeerId,
    piece_selector::{PieceSelector, SUBPIECE_SIZE, Subpiece},
    test_utils::{
        generate_peer, setup_seeding_test, setup_test, setup_test_with_large_metadata,
        setup_uninitialized_test, setup_uninitialized_test_with_metadata_size,
    },
    torrent::{self, InitializedState, TorrentEvent},
};

use super::{
    peer_connection::{MAX_QUEUED_REJECTS, PeerConnection},
    peer_protocol::{HANDSHAKE_SIZE, PeerMessage},
};

// Mock SubmissionQueue for tests that need to call disconnect
struct MockSubmissionQueue;

impl SubmissionQueue for MockSubmissionQueue {
    fn sync(&mut self) {}

    fn capacity(&self) -> usize {
        128
    }

    fn len(&self) -> usize {
        0
    }

    fn is_full(&self) -> bool {
        false
    }

    unsafe fn push(
        &mut self,
        _entry: &io_uring::squeue::Entry,
    ) -> Result<(), io_uring::squeue::PushError> {
        Ok(())
    }
}

/// Request everything that is left of a piece from the peer, regardless of what would have been
/// picked for it and how much it can handle. If other peers already have requested the piece
/// this will race them, as in endgame mode.
#[track_caller]
fn request_piece(peer: &mut PeerConnection, torrent_state: &mut InitializedState, index: i32) {
    let piece_selector = &mut torrent_state.piece_selector;
    assert!(piece_selector.peer_has_piece(peer.conn_id, index as usize));
    piece_selector.take_free(index, usize::MAX).for_each(drop);
    let piece_len = piece_selector.piece_len(index) as i32;
    for offset in (0..piece_len).step_by(SUBPIECE_SIZE as usize) {
        if !piece_selector.has_received(index, offset) {
            peer.push_subpiece_request(Subpiece {
                index,
                offset,
                size: piece_selector.subpiece_len(index, offset),
                released: false,
            });
        }
    }
    peer.requesting_from = Some(index);
}

/// Request the next piece that would have been picked for the peer in its entirety
fn request_next_piece(
    peer: &mut PeerConnection,
    torrent_state: &mut InitializedState,
) -> Option<i32> {
    let index = torrent_state.piece_selector.find_piece(peer.conn_id, &[])?;
    request_piece(peer, torrent_state, index);
    Some(index)
}

/// Pretend that an entire piece has been received
fn receive_piece(piece_selector: &mut PieceSelector, index: usize) {
    let piece_len = piece_selector.piece_len(index as i32) as i32;
    for offset in (0..piece_len).step_by(SUBPIECE_SIZE as usize) {
        piece_selector.mark_received(index as i32, offset);
    }
}

/// Answer a request with valid data
fn deliver<'scope, 'state: 'scope>(
    peer: &mut PeerConnection,
    subpiece: Subpiece,
    state_ref: &mut torrent::StateRef<'state>,
    pending_disk_operations: &mut Vec<DiskOp>,
    scope: &rayon::Scope<'scope>,
) {
    peer.handle_message(
        PeerMessage::Piece {
            index: subpiece.index,
            begin: subpiece.offset,
            data: vec![3; subpiece.size as usize].into(),
        },
        state_ref,
        pending_disk_operations,
        scope,
    );
}

fn reject<'scope, 'state: 'scope>(
    peer: &mut PeerConnection,
    subpiece: Subpiece,
    state_ref: &mut torrent::StateRef<'state>,
    pending_disk_operations: &mut Vec<DiskOp>,
    scope: &rayon::Scope<'scope>,
) {
    peer.handle_message(
        PeerMessage::RejectRequest {
            index: subpiece.index,
            begin: subpiece.offset,
            length: subpiece.size,
        },
        state_ref,
        pending_disk_operations,
        scope,
    );
}

#[track_caller]
fn sent_and_marked_interested(peer: &PeerConnection) {
    assert!(peer.is_interesting);
    assert!(peer.outgoing_msgs_buffer.contains(&PeerMessage::Interested));
}

#[track_caller]
fn sent_and_marked_not_interested(peer: &PeerConnection) {
    assert!(!peer.is_interesting);
    assert!(
        peer.outgoing_msgs_buffer
            .contains(&PeerMessage::NotInterested)
    );
}

/// Sends a piece message that is expected to be rejected as invalid and resets
/// the pending disconnect so the same connection can be reused for the next case
#[track_caller]
fn assert_piece_msg_rejected<'scope, 'f_store: 'scope>(
    peer: &mut PeerConnection,
    state_ref: &mut torrent::StateRef<'f_store>,
    pending_disk_operations: &mut Vec<DiskOp>,
    scope: &rayon::Scope<'scope>,
    index: i32,
    begin: i32,
    data_len: usize,
) {
    assert!(peer.pending_disconnect.is_none());
    peer.handle_message(
        PeerMessage::Piece {
            index,
            begin,
            data: vec![3; data_len].into(),
        },
        state_ref,
        pending_disk_operations,
        scope,
    );
    assert!(
        matches!(
            peer.pending_disconnect,
            Some(DisconnectReason::ProtocolError(_))
        ),
        "Piece index: {index}, begin: {begin}, len: {data_len} should have been rejected"
    );
    peer.pending_disconnect = None;
}

/// Sends a request message that is expected to be considered invalid and asserts
/// that it's neither served nor accepted
#[track_caller]
fn assert_request_rejected<'scope, 'f_store: 'scope>(
    peer: &mut PeerConnection,
    state_ref: &mut torrent::StateRef<'f_store>,
    pending_disk_operations: &mut Vec<DiskOp>,
    scope: &rayon::Scope<'scope>,
    index: i32,
    begin: i32,
    length: i32,
) {
    peer.outgoing_msgs_buffer.clear();
    peer.handle_message(
        PeerMessage::Request {
            index,
            begin,
            length,
        },
        state_ref,
        pending_disk_operations,
        scope,
    );
    assert!(
        pending_disk_operations.is_empty(),
        "Request index: {index}, begin: {begin}, length: {length} should not be served"
    );
    // The peer supports the fast extension so it's rejected explicitly
    assert!(
        peer.outgoing_msgs_buffer
            .contains(&PeerMessage::RejectRequest {
                index,
                begin,
                length
            }),
        "Request index: {index}, begin: {begin}, length: {length} should have been rejected"
    );
    peer.outgoing_msgs_buffer.clear();
}

/// Sends a reject request message that is expected to be considered invalid and
/// resets the pending disconnect so the same connection can be reused
#[track_caller]
fn assert_reject_request_rejected<'scope, 'f_store: 'scope>(
    peer: &mut PeerConnection,
    state_ref: &mut torrent::StateRef<'f_store>,
    pending_disk_operations: &mut Vec<DiskOp>,
    scope: &rayon::Scope<'scope>,
    index: i32,
    begin: i32,
    length: i32,
) {
    assert!(peer.pending_disconnect.is_none());
    peer.handle_message(
        PeerMessage::RejectRequest {
            index,
            begin,
            length,
        },
        state_ref,
        pending_disk_operations,
        scope,
    );
    assert!(
        matches!(
            peer.pending_disconnect,
            Some(DisconnectReason::ProtocolError(_))
        ),
        "Reject request index: {index}, begin: {begin}, length: {length} should have been rejected"
    );
    peer.pending_disconnect = None;
}

#[track_caller]
fn simulate_disk_write_completion(
    torrent_state: &mut InitializedState,
    pending_disk_operations: &mut Vec<DiskOp>,
    connections: &mut ConnectionManager,
    event_tx: &mut Producer<'_, TorrentEvent>,
    expected_pieces: &[i32],
) {
    // Queue disk writes for downloaded pieces and update peer trust
    torrent_state.handle_completed_pieces(pending_disk_operations, connections);

    // Verify the correct pieces were queued
    let mut queued_pieces: Vec<i32> = pending_disk_operations
        .iter()
        .map(|op| op.piece_idx)
        .collect();
    queued_pieces.sort_unstable();
    let mut expected_sorted = expected_pieces.to_vec();
    expected_sorted.sort_unstable();

    assert_eq!(
        queued_pieces, expected_sorted,
        "Queued disk operations don't match expected pieces"
    );

    // Verify all operations are writes
    for op in pending_disk_operations.iter() {
        assert!(
            matches!(op.op_type, DiskOpType::Write),
            "Expected Write operation, got {:?}",
            op.op_type
        );
    }

    // Simulate disk write completion
    for disk_op in pending_disk_operations.drain(..) {
        let buffer =
            Rc::try_unwrap(disk_op.buffer).expect("Buffer should have single owner in tests");

        torrent_state.complete_piece(disk_op.piece_idx, connections, event_tx, buffer);
    }
}

#[test]
fn fast_ext_have_all() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        assert!(!connections[key_a].is_interesting);
        connections[key_a].handle_message(
            PeerMessage::HaveAll,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        {
            let torrent_state = state_ref.state().unwrap();
            assert!(
                torrent_state
                    .piece_selector
                    .bitfield_received(connections[key_a].conn_id)
            );
        }
        sent_and_marked_interested(&connections[key_a]);
        assert!(connections[key_a].pending_disconnect.is_none());
        let num_pieces = state_ref.metadata().unwrap().pieces.len();
        {
            let torrent_state = state_ref.state().unwrap();
            for piece_id in 0..num_pieces {
                assert!(
                    torrent_state
                        .piece_selector
                        .peer_has_piece(connections[key_a].conn_id, piece_id)
                );
            }
        }

        // Peers that do not state they support fast_ext are disconnected
        let key_b = connections.insert_established_with_key(|k| generate_peer(false, k));
        connections[key_b].handle_message(
            PeerMessage::HaveAll,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key_b].pending_disconnect.is_some());

        // Do not mark as interestead if we've already completed the torrent
        let key_c = connections.insert_established_with_key(|k| generate_peer(true, k));
        let torrent_state = state_ref.state().unwrap();
        torrent_state.is_complete = true;
        assert!(!connections[key_c].is_interesting);
        connections[key_c].handle_message(
            PeerMessage::HaveAll,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        let torrent_state = state_ref.state().unwrap();
        assert!(
            torrent_state
                .piece_selector
                .bitfield_received(connections[key_c].conn_id)
        );
        assert!(!connections[key_c].is_interesting);
    });
}

#[test]
fn fast_ext_have_none() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key_a].is_interesting = true;
        connections[key_a].handle_message(
            PeerMessage::HaveNone,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // we are not interestead in peers that have nothing
        sent_and_marked_not_interested(&connections[key_a]);
        let torrent_state = state_ref.state().unwrap();
        assert!(
            torrent_state
                .piece_selector
                .bitfield_received(connections[key_a].conn_id)
        );
        assert!(connections[key_a].pending_disconnect.is_none());
        assert!(
            !torrent_state
                .piece_selector
                .is_interesting(connections[key_a].conn_id)
        );
        // Peers that do not state they support fast_ext are disconnected
        let key_b = connections.insert_established_with_key(|k| generate_peer(false, k));
        connections[key_b].handle_message(
            PeerMessage::HaveNone,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key_b].pending_disconnect.is_some());
    });
}

#[test]
fn have() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key_a].handle_message(
            PeerMessage::Have { index: 7 },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // Interpret the Have as HaveNone, the bitfield might have been omitted
        {
            let torrent_state = state_ref.state().unwrap();
            assert!(torrent_state.piece_selector.bitfield_received(key_a));
        }
        assert!(connections[key_a].pending_disconnect.is_none());
        // We should be interestead now since we do not have the piece
        sent_and_marked_interested(&connections[key_a]);
        connections[key_a].outgoing_msgs_buffer.clear();
        let num_pieces = state_ref.metadata().unwrap().pieces.len();
        {
            let torrent_state = state_ref.state().unwrap();
            for piece_id in 0..num_pieces {
                if piece_id == 7 {
                    assert!(torrent_state.piece_selector.peer_has_piece(key_a, piece_id));
                } else {
                    assert!(!torrent_state.piece_selector.peer_has_piece(key_a, piece_id));
                }
            }
        }
        // Does not send interested again
        connections[key_a].handle_message(
            PeerMessage::Have { index: 7 },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key_a].outgoing_msgs_buffer.is_empty());
        let torrent_state = state_ref.state().unwrap();
        let index = request_next_piece(&mut connections[key_a], torrent_state).unwrap();
        assert_eq!(index, 7);

        let key_b = connections.insert_established_with_key(|k| generate_peer(true, k));
        assert!(!connections[key_b].is_interesting);
        let torrent_state = state_ref.state().unwrap();
        assert!(
            torrent_state
                .piece_selector
                .is_piece_requested(index as usize)
        );
        connections[key_b].handle_message(
            PeerMessage::Have { index },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // Piece is still interesting since it's not completed
        sent_and_marked_interested(&connections[key_b]);
        let torrent_state = state_ref.state().unwrap();
        assert!(
            torrent_state
                .piece_selector
                .peer_has_piece(key_b, index as usize)
        );

        let key_c = connections.insert_established_with_key(|k| generate_peer(true, k));

        // Complete the piece
        connections[key_a].handle_message(
            PeerMessage::Piece {
                index,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key_a].handle_message(
            PeerMessage::Piece {
                index,
                begin: SUBPIECE_SIZE,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key_a].inflight.is_empty());
        let torrent_state = state_ref.state().unwrap();
        assert_eq!(torrent_state.piece_selector.total_requested(), 0);
        // To ensure we do not miss the completion event
        std::thread::sleep(Duration::from_millis(100));
        let torrent_state = state_ref.state().unwrap();
        simulate_disk_write_completion(
            torrent_state,
            &mut pending_disk_operations,
            &mut connections,
            &mut event_tx,
            &[index],
        );

        // C is not interesting
        assert!(!connections[key_c].is_interesting);
        connections[key_c].handle_message(
            PeerMessage::Have { index },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // Piece is NOT interesting since it's completed
        assert!(!connections[key_c].is_interesting);
        let torrent_state = state_ref.state().unwrap();
        assert!(!torrent_state.piece_selector.is_interesting(key_c));
    });
}

#[test]
fn have_invalid_indicies() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key_a].handle_message(
            PeerMessage::Have { index: -1 },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key_a].pending_disconnect.is_some());
        let key_b = connections.insert_established_with_key(|k| generate_peer(false, k));
        let torrent_state = state_ref.state().unwrap();
        connections[key_b].handle_message(
            PeerMessage::Have {
                index: torrent_state.num_pieces() as i32,
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key_b].pending_disconnect.is_some());
    });
}

#[test]
fn have_without_interest() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();

        let torrent_state = state_ref.state().unwrap();
        // Needed to avoid hitting asserts
        receive_piece(&mut torrent_state.piece_selector, 7);
        torrent_state.piece_selector.mark_complete(7);
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key_a].handle_message(
            PeerMessage::Have { index: 7 },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // Interpret the Have as HaveNone, the bitfield might have been omitted
        let torrent_state = state_ref.state().unwrap();
        assert!(
            torrent_state
                .piece_selector
                .bitfield_received(connections[key_a].conn_id)
        );
        assert!(connections[key_a].pending_disconnect.is_none());
        // We should not be interestead now since we do already have the piece
        assert!(!connections[key_a].is_interesting);
        assert!(
            !torrent_state
                .piece_selector
                .is_interesting(connections[key_a].conn_id)
        );
    });
}

#[test]
fn slow_start() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        tick(
            &Duration::from_secs(1),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );
        assert!(connections[key].slow_start);
        assert_eq!(connections[key].network_stats.prev_download_throughput, 0);
        assert_eq!(connections[key].network_stats.download_throughput, 0);
        assert!(connections[key].target_inflight > 1);
        let old_desired_queue = connections[key].target_inflight;

        connections[key].peer_choking = false;

        // To control exactly how much is requested we set up
        // Have messages just before next_piece calls, otherwise
        // tick will allocate other pieces
        connections[key].handle_message(
            PeerMessage::Have { index: 1 },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        let torrent_state = state_ref.state().unwrap();
        let index = request_next_piece(&mut connections[key], torrent_state).unwrap();
        assert_eq!(index, 1);
        connections[key].handle_message(
            PeerMessage::Piece {
                index: 1,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].handle_message(
            PeerMessage::Piece {
                index: 1,
                begin: SUBPIECE_SIZE,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert_eq!(
            connections[key].network_stats.download_throughput,
            (SUBPIECE_SIZE * 2) as u64
        );
        assert!(connections[key].slow_start);
        assert_eq!(connections[key].network_stats.prev_download_throughput, 0);
        assert_eq!(connections[key].target_inflight, old_desired_queue + 2);

        tick(
            &Duration::from_millis(1500),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );

        assert_eq!(
            connections[key].network_stats.prev_download_throughput,
            21845
        );
        assert_eq!(connections[key].network_stats.download_throughput, 0);
        assert!(connections[key].slow_start);
        assert_eq!(connections[key].target_inflight, old_desired_queue + 2);

        connections[key].handle_message(
            PeerMessage::Have { index: 2 },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        let torrent_state = state_ref.state().unwrap();
        let index = request_next_piece(&mut connections[key], torrent_state).unwrap();
        assert_eq!(index, 2);
        connections[key].handle_message(
            PeerMessage::Piece {
                index: 2,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].handle_message(
            PeerMessage::Piece {
                index: 2,
                begin: SUBPIECE_SIZE,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        tick(
            &Duration::from_secs(1),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );

        assert_eq!(
            connections[key].network_stats.prev_download_throughput,
            (SUBPIECE_SIZE * 2) as u64
        );
        assert!(connections[key].slow_start);
        assert_eq!(connections[key].target_inflight, old_desired_queue + 4);

        connections[key].handle_message(
            PeerMessage::Have { index: 3 },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        let torrent_state = state_ref.state().unwrap();
        let index = request_next_piece(&mut connections[key], torrent_state).unwrap();
        assert_eq!(index, 3);
        connections[key].handle_message(
            PeerMessage::Piece {
                index: 3,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].handle_message(
            PeerMessage::Piece {
                index: 3,
                begin: SUBPIECE_SIZE,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        tick(
            &Duration::from_secs(1),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );

        assert_eq!(
            connections[key].network_stats.prev_download_throughput,
            (SUBPIECE_SIZE * 2) as u64
        );
        // No longer slow start
        assert!(!connections[key].slow_start);
        assert_eq!(connections[key].target_inflight, old_desired_queue + 6);
    });
}

#[test]
fn desired_queue_size() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));

        connections[key].handle_message(
            PeerMessage::HaveAll,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].peer_choking = false;
        connections[key].slow_start = false;
        let torrent_state = state_ref.state().unwrap();
        let index = request_next_piece(&mut connections[key], torrent_state).unwrap();
        connections[key].handle_message(
            PeerMessage::Piece {
                index,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].handle_message(
            PeerMessage::Piece {
                index,
                begin: SUBPIECE_SIZE,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        tick(
            &Duration::from_secs(1),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );

        // 2 subpieces * 3
        assert_eq!(connections[key].target_inflight, 6);

        tick(
            &Duration::from_secs(1),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );

        // Never go below 1
        assert_eq!(connections[key].target_inflight, 1);
        // TODO: Test max
    });
}

// Test that we deal with peers that support the fast extension correctly
// when receving chokes
#[test]
fn peer_choke_recv_supports_fast() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));

        // First, the peer needs to have pieces to be interesting
        for index in 1..7 {
            connections[key].handle_message(
                PeerMessage::Have { index },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
        }

        connections[key].slow_start = false;

        assert!(connections[key].peer_choking);
        connections[key].handle_message(
            PeerMessage::Unchoke,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(!connections[key].peer_choking);

        // Two pieces are requested straight away
        assert_eq!(connections[key].target_inflight, 4);
        assert_eq!(connections[key].inflight.len(), 4);
        let torrent_state = state_ref.state().unwrap();
        assert_eq!(torrent_state.piece_selector.total_requested(), 2);

        // Complete the first piece
        let first_piece = connections[key].inflight[0].index;
        connections[key].handle_message(
            PeerMessage::Piece {
                index: first_piece,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].handle_message(
            PeerMessage::Piece {
                index: first_piece,
                begin: SUBPIECE_SIZE,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        tick(
            &Duration::from_millis(650),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );

        // Want an odd number here to test releasing in flight pieces
        assert_eq!(connections[key].target_inflight, 9);
        assert_eq!(connections[key].inflight.len(), 9);
        // Everything but a single subpiece has been requested by now
        let torrent_state = state_ref.state().unwrap();
        assert_eq!(torrent_state.piece_selector.total_requested(), 5);

        connections[key].handle_message(
            PeerMessage::Choke,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key].peer_choking);
        assert_eq!(connections[key].target_inflight, 9);
        // The peer still has to answer all requests
        assert_eq!(connections[key].inflight.len(), 9);
        let torrent_state = state_ref.state().unwrap();
        assert_eq!(torrent_state.piece_selector.total_requested(), 5);

        while let Some(subpiece) = connections[key].inflight.front().copied() {
            connections[key].handle_message(
                PeerMessage::RejectRequest {
                    index: subpiece.index,
                    begin: subpiece.offset,
                    length: subpiece.size,
                },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
        }
        // Everything is up for grabs again but nothing new is requested from this peer
        assert!(connections[key].pending_disconnect.is_none());
        let torrent_state = state_ref.state().unwrap();
        assert_eq!(torrent_state.piece_selector.total_requested(), 0);
    });
}

#[test]
fn peer_choke_recv_does_not_support_fast() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(false, k));

        // First, the peer needs to have pieces to be interesting
        for index in 1..7 {
            connections[key].handle_message(
                PeerMessage::Have { index },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
        }

        connections[key].slow_start = false;

        assert!(connections[key].peer_choking);
        connections[key].handle_message(
            PeerMessage::Unchoke,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(!connections[key].peer_choking);

        // Two pieces are requested straight away
        assert_eq!(connections[key].target_inflight, 4);
        assert_eq!(connections[key].inflight.len(), 4);
        let torrent_state = state_ref.state().unwrap();
        assert_eq!(torrent_state.piece_selector.total_requested(), 2);

        // Complete the first piece
        let first_piece = connections[key].inflight[0].index;
        connections[key].handle_message(
            PeerMessage::Piece {
                index: first_piece,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].handle_message(
            PeerMessage::Piece {
                index: first_piece,
                begin: SUBPIECE_SIZE,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        tick(
            &Duration::from_millis(650),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );

        // Want an odd number here to test releasing in flight pieces
        assert_eq!(connections[key].target_inflight, 9);
        assert_eq!(connections[key].inflight.len(), 9);
        // Everything but a single subpiece has been requested by now
        let torrent_state = state_ref.state().unwrap();
        assert_eq!(torrent_state.piece_selector.total_requested(), 5);

        connections[key].handle_message(
            PeerMessage::Choke,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key].peer_choking);
        assert_eq!(connections[key].target_inflight, 9);
        // All requests are implicitly rejected
        assert_eq!(connections[key].inflight.len(), 0);
        let torrent_state = state_ref.state().unwrap();
        assert_eq!(torrent_state.piece_selector.total_requested(), 0);
    });
}

#[test]
fn unchoke_recv() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(false, k));

        assert!(connections[key].peer_choking);
        connections[key].is_interesting = false;
        connections[key].handle_message(
            PeerMessage::Unchoke,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(!connections[key].peer_choking);
        // No intrest so nothing is downloaded
        assert!(connections[key].inflight.is_empty());
        let torrent_state = state_ref.state().unwrap();
        assert_eq!(torrent_state.piece_selector.total_requested(), 0);

        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key].handle_message(
            PeerMessage::HaveAll,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key].peer_choking);
        assert!(connections[key].is_interesting);
        connections[key].handle_message(
            PeerMessage::Unchoke,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(!connections[key].peer_choking);
        // Peer is interesting so we start downloading
        assert!(!connections[key].inflight.is_empty());
        let torrent_state = state_ref.state().unwrap();
        assert!(torrent_state.piece_selector.total_requested() > 0);
    });
}

// TODO: num_unchoked after disconnecting (tick maybe should return num disconnected? for easy testing)

#[test]
fn bitfield_recv() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);

        {
            let key_b = connections.insert_established_with_key(|k| generate_peer(true, k));
            assert!(connections[key_b].pending_disconnect.is_none());
            let torrent_state = state_ref.state().unwrap();
            let invalid_field =
                bitvec::bitvec!(u8, bitvec::order::Msb0; 1; torrent_state.num_pieces() - 1);
            connections[key_b].handle_message(
                PeerMessage::Bitfield(invalid_field),
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
            assert!(connections[key_b].pending_disconnect.is_some());
        }

        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        assert!(!connections[key_a].is_interesting);
        let torrent_state = state_ref.state().unwrap();
        assert!(
            !torrent_state
                .piece_selector
                .bitfield_received(connections[key_a].conn_id)
        );
        let mut field = bitvec::bitvec!(u8, bitvec::order::Msb0; 1; torrent_state.num_pieces());
        field.set(2, false);
        field.set(4, false);
        connections[key_a].handle_message(
            PeerMessage::Bitfield(field),
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // We are interestead since we do not have the pieces
        sent_and_marked_interested(&connections[key_a]);
        let torrent_state = state_ref.state().unwrap();
        assert!(
            torrent_state
                .piece_selector
                .bitfield_received(connections[key_a].conn_id)
        );

        for i in 0..torrent_state.num_pieces() {
            if i == 2 || i == 4 {
                assert!(
                    !torrent_state
                        .piece_selector
                        .peer_has_piece(connections[key_a].conn_id, i)
                );
            } else {
                assert!(
                    torrent_state
                        .piece_selector
                        .peer_has_piece(connections[key_a].conn_id, i)
                );
                // MOCK that the pieces have been completed by a
                receive_piece(&mut torrent_state.piece_selector, i);
                torrent_state.piece_selector.mark_complete(i);
            }
        }

        let key_b = connections.insert_established_with_key(|k| generate_peer(true, k));
        assert!(!connections[key_b].is_interesting);
        let torrent_state = state_ref.state().unwrap();
        assert!(
            !torrent_state
                .piece_selector
                .bitfield_received(connections[key_b].conn_id)
        );
        let num_pieces = torrent_state.num_pieces();
        let mut field = bitvec::bitvec!(u8, bitvec::order::Msb0; 1; num_pieces);
        field.set(2, false);
        field.set(4, false);
        connections[key_b].handle_message(
            PeerMessage::Bitfield(field),
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // Still not interestead since no new pieces can be downloaded received
        assert!(!connections[key_b].is_interesting);
        let torrent_state = state_ref.state().unwrap();
        assert!(
            torrent_state
                .piece_selector
                .bitfield_received(connections[key_b].conn_id)
        );

        let key_c = connections.insert_established_with_key(|k| generate_peer(true, k));
        assert!(!connections[key_c].is_interesting);
        assert!(
            !torrent_state
                .piece_selector
                .bitfield_received(connections[key_c].conn_id)
        );
        let num_pieces = torrent_state.num_pieces();
        let mut field = bitvec::bitvec!(u8, bitvec::order::Msb0; 1; num_pieces);
        field.set(2, false);
        connections[key_c].handle_message(
            PeerMessage::Bitfield(field),
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // New piece can be downloaded
        sent_and_marked_interested(&connections[key_c]);
        let torrent_state = state_ref.state().unwrap();
        assert!(
            torrent_state
                .piece_selector
                .bitfield_received(connections[key_c].conn_id)
        );
    });
}

// TODO test we do not resend the not_interested message
#[test]
fn interest_is_updated_when_recv_piece() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));

        assert!(!connections[key].is_interesting);
        let torrent_state = state_ref.state().unwrap();
        assert!(
            !torrent_state
                .piece_selector
                .bitfield_received(connections[key].conn_id)
        );
        let num_pieces = torrent_state.num_pieces();
        let mut field = bitvec::bitvec!(u8, bitvec::order::Msb0; 0; num_pieces);
        field.set(2, true);
        field.set(4, true);
        connections[key].handle_message(
            PeerMessage::Bitfield(field),
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // We are interestead since we do not have the pieces
        sent_and_marked_interested(&connections[key]);
        let torrent_state = state_ref.state().unwrap();
        assert!(
            torrent_state
                .piece_selector
                .bitfield_received(connections[key].conn_id)
        );

        let index_a = request_next_piece(&mut connections[key], torrent_state).unwrap();
        let index_b = request_next_piece(&mut connections[key], torrent_state).unwrap();
        assert_eq!(connections[key].inflight.len(), 4);

        connections[key].handle_message(
            PeerMessage::Piece {
                index: index_a,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].handle_message(
            PeerMessage::Piece {
                index: index_a,
                begin: SUBPIECE_SIZE,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // To ensure we do not miss the completion event
        std::thread::sleep(Duration::from_millis(100));
        let torrent_state = state_ref.state().unwrap();
        simulate_disk_write_completion(
            torrent_state,
            &mut pending_disk_operations,
            &mut connections,
            &mut event_tx,
            &[index_a],
        );
        assert!(connections[key].is_interesting);
        connections[key].handle_message(
            PeerMessage::Piece {
                index: index_b,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].handle_message(
            PeerMessage::Piece {
                index: index_b,
                begin: SUBPIECE_SIZE,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // To ensure we do not miss the completion event
        std::thread::sleep(Duration::from_millis(100));
        let torrent_state = state_ref.state().unwrap();
        simulate_disk_write_completion(
            torrent_state,
            &mut pending_disk_operations,
            &mut connections,
            &mut event_tx,
            &[index_b],
        );
        sent_and_marked_not_interested(&connections[key]);
    });
}

#[test]
fn send_have_to_peers_when_piece_completes() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        let key_b = connections.insert_established_with_key(|k| generate_peer(true, k));
        let _key_c = connections.insert_established_with_key(|k| generate_peer(true, k));

        let torrent_state = state_ref.state().unwrap();
        let num_pieces = torrent_state.num_pieces();
        let mut field = bitvec::bitvec!(u8, bitvec::order::Msb0; 0; num_pieces);
        field.set(2, true);
        connections[key_a].handle_message(
            PeerMessage::Bitfield(field),
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        let mut field = bitvec::bitvec!(u8, bitvec::order::Msb0; 0; num_pieces);
        field.set(4, true);
        connections[key_b].handle_message(
            PeerMessage::Bitfield(field),
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        let torrent_state = state_ref.state().unwrap();
        let index_a = request_next_piece(&mut connections[key_a], torrent_state).unwrap();
        let index_b = request_next_piece(&mut connections[key_b], torrent_state).unwrap();

        connections[key_a].handle_message(
            PeerMessage::Piece {
                index: index_a,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key_a].handle_message(
            PeerMessage::Piece {
                index: index_a,
                begin: SUBPIECE_SIZE,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // To ensure we do not miss the completion event
        std::thread::sleep(Duration::from_millis(150));
        let torrent_state = state_ref.state().unwrap();
        simulate_disk_write_completion(
            torrent_state,
            &mut pending_disk_operations,
            &mut connections,
            &mut event_tx,
            &[index_a],
        );
        for (_, peer) in connections.iter_established_mut() {
            assert!(
                peer.outgoing_msgs_buffer
                    .contains(&PeerMessage::Have { index: index_a })
            );
            // Clear for next check
            peer.outgoing_msgs_buffer.clear();
        }
        connections[key_b].handle_message(
            PeerMessage::Piece {
                index: index_b,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key_b].handle_message(
            PeerMessage::Piece {
                index: index_b,
                begin: SUBPIECE_SIZE,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // To ensure we do not miss the completion event
        std::thread::sleep(Duration::from_millis(100));
        let torrent_state = state_ref.state().unwrap();
        simulate_disk_write_completion(
            torrent_state,
            &mut pending_disk_operations,
            &mut connections,
            &mut event_tx,
            &[index_b],
        );
        for peer in connections.values() {
            assert!(
                peer.outgoing_msgs_buffer
                    .contains(&PeerMessage::Have { index: index_b })
            )
        }
    });
}

#[test]
fn assume_intrest_when_request_recv() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key_a].handle_message(
            PeerMessage::HaveAll,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(!connections[key_a].peer_interested);
        connections[key_a].handle_message(
            PeerMessage::Request {
                index: 2,
                begin: 0,
                length: SUBPIECE_SIZE,
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // Assume the peer is interestead we recv a request from them
        assert!(connections[key_a].peer_interested);
    });
}

#[test]
fn piece_recv() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));

        connections[key].handle_message(
            PeerMessage::HaveAll,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        let torrent_state = state_ref.state().unwrap();
        let index = request_next_piece(&mut connections[key], torrent_state).unwrap();
        let prev_target_infligt = connections[key].target_inflight;
        assert_eq!(torrent_state.piece_selector.total_requested(), 1);
        // Nothing is kept in memory until the first subpiece arrives
        assert!(torrent_state.pieces[index as usize].is_none());
        assert_eq!(connections[key].inflight.len(), 2);
        assert_eq!(torrent_state.piece_selector.total_requested(), 1);
        assert!(
            torrent_state
                .piece_selector
                .is_piece_requested(index as usize)
        );
        assert_eq!(torrent_state.piece_selector.total_completed(), 0);

        let now = Instant::now();
        connections[key].handle_message(
            PeerMessage::Piece {
                index,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        let torrent_state = state_ref.state().unwrap();
        assert!(torrent_state.piece_selector.has_received(index, 0));
        assert_eq!(connections[key].inflight.len(), 1);
        assert_eq!(connections[key].target_inflight, prev_target_infligt + 1);
        assert!(now - connections[key].last_seen < Duration::from_millis(1));
        assert!(now - connections[key].last_received_subpiece.unwrap() < Duration::from_millis(1));
        assert!(torrent_state.pieces[index as usize].is_some());
        assert!(!torrent_state.piece_selector.has_downloaded(index as usize));

        connections[key].handle_message(
            PeerMessage::Piece {
                index,
                begin: SUBPIECE_SIZE,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key].inflight.is_empty());
        assert_eq!(connections[key].target_inflight, prev_target_infligt + 2);
        let torrent_state = state_ref.state().unwrap();
        assert_eq!(torrent_state.piece_selector.total_requested(), 0);
        // To ensure we do not miss the completion event
        std::thread::sleep(Duration::from_millis(100));
        simulate_disk_write_completion(
            torrent_state,
            &mut pending_disk_operations,
            &mut connections,
            &mut event_tx,
            &[index],
        );
        assert_eq!(torrent_state.piece_selector.total_requested(), 0);
        assert!(
            !torrent_state
                .piece_selector
                .is_piece_requested(index as usize)
        );
        assert!(torrent_state.piece_selector.has_downloaded(index as usize));
        assert_eq!(torrent_state.piece_selector.total_completed(), 1);
    });
}

#[test]
fn handles_duplicate_piece_recv_non_fast_ext() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(false, k));
        let num_pieces = state_ref.state().unwrap().num_pieces();
        let field = bitvec::bitvec!(u8, bitvec::order::Msb0; 1; num_pieces);
        connections[key].handle_message(
            PeerMessage::Bitfield(field),
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        let prev_target_infligt = connections[key].target_inflight;
        let torrent_state = state_ref.state().unwrap();
        let index = request_next_piece(&mut connections[key], torrent_state).unwrap();
        connections[key].handle_message(
            PeerMessage::Piece {
                index,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert_eq!(connections[key].target_inflight, prev_target_infligt + 1);
        assert_eq!(connections[key].inflight.len(), 1);
        std::thread::sleep(Duration::from_millis(100));
        // Same message again
        connections[key].handle_message(
            PeerMessage::Piece {
                index,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key].last_seen.elapsed() < Duration::from_millis(1));
        // Timestamps for last_received_subpiece are not updated
        assert!(
            connections[key].last_received_subpiece.unwrap().elapsed() > Duration::from_millis(100)
        );
        assert_eq!(connections[key].target_inflight, prev_target_infligt + 1);
        assert_eq!(connections[key].inflight.len(), 1);
        // Okay for non fast_ext peers
        connections[key].pending_disconnect = None;
        connections[key].handle_message(
            PeerMessage::Piece {
                index,
                begin: SUBPIECE_SIZE,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key].inflight.is_empty());
        let torrent_state = state_ref.state().unwrap();
        assert_eq!(torrent_state.piece_selector.total_requested(), 0);
        // To ensure we do not miss the completion event
        std::thread::sleep(Duration::from_millis(100));
        simulate_disk_write_completion(
            torrent_state,
            &mut pending_disk_operations,
            &mut connections,
            &mut event_tx,
            &[index],
        );
        assert_eq!(torrent_state.piece_selector.total_requested(), 0);
        assert!(
            !torrent_state
                .piece_selector
                .is_piece_requested(index as usize)
        );
        assert!(torrent_state.piece_selector.has_downloaded(index as usize));
        assert_eq!(torrent_state.piece_selector.total_completed(), 1);
        connections[key].handle_message(
            PeerMessage::Piece {
                index,
                begin: SUBPIECE_SIZE,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        let torrent_state = state_ref.state().unwrap();
        assert_eq!(torrent_state.piece_selector.total_requested(), 0);
        assert!(
            !torrent_state
                .piece_selector
                .is_piece_requested(index as usize)
        );
        assert!(torrent_state.piece_selector.has_downloaded(index as usize));
        assert_eq!(torrent_state.piece_selector.total_completed(), 1);
    });
}

#[test]
fn invalid_piece() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key].handle_message(
            PeerMessage::HaveAll,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        let torrent_state = state_ref.state().unwrap();
        let num_pieces = torrent_state.num_pieces() as i32;
        let piece_len = torrent_state.piece_selector.piece_len(2);
        request_piece(&mut connections[key], torrent_state, 2);
        assert!(connections[key].pending_disconnect.is_none());

        // Negative piece index
        assert_piece_msg_rejected(
            &mut connections[key],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            -2,
            0,
            SUBPIECE_SIZE as usize,
        );
        // One past the last valid piece index
        assert_piece_msg_rejected(
            &mut connections[key],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            num_pieces,
            0,
            SUBPIECE_SIZE as usize,
        );
        // Negative offset
        assert_piece_msg_rejected(
            &mut connections[key],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            2,
            -SUBPIECE_SIZE,
            SUBPIECE_SIZE as usize,
        );
        // Offset not aligned with the subpiece size
        assert_piece_msg_rejected(
            &mut connections[key],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            2,
            SUBPIECE_SIZE + 1,
            SUBPIECE_SIZE as usize,
        );
        // Larger than the maximum subpiece size
        assert_piece_msg_rejected(
            &mut connections[key],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            2,
            0,
            SUBPIECE_SIZE as usize + 1,
        );
        // Offset + length reaches outside of the piece
        assert_piece_msg_rejected(
            &mut connections[key],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            2,
            piece_len as i32,
            SUBPIECE_SIZE as usize,
        );

        // None of the invalid messages affected the piece being downloaded
        let torrent_state = state_ref.state().unwrap();
        assert!(torrent_state.pieces[2].is_none());
        assert_eq!(connections[key].inflight.len(), 2);
        assert!(pending_disk_operations.is_empty());
    });
}

#[test]
fn unrequested_piece_disconnects_fast_ext_peer() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        // The peer actually downloading the piece
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        // The peer sending us data we never asked for
        let key_b = connections.insert_established_with_key(|k| generate_peer(true, k));
        for key in [key_a, key_b] {
            connections[key].handle_message(
                PeerMessage::HaveAll,
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
        }
        request_piece(&mut connections[key_a], state_ref.state().unwrap(), 2);
        assert!(connections[key_b].inflight.is_empty());

        connections[key_b].handle_message(
            PeerMessage::Piece {
                index: 2,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(matches!(
            connections[key_b].pending_disconnect,
            Some(DisconnectReason::ProtocolError(_))
        ));
        // The data is discarded and the peer that actually requested the subpiece
        // is left untouched
        let torrent_state = state_ref.state().unwrap();
        assert!(!torrent_state.piece_selector.has_received(2, 0));
        assert!(connections[key_a].pending_disconnect.is_none());
        assert_eq!(connections[key_a].inflight.len(), 2);
        assert!(pending_disk_operations.is_empty());
    });
}

#[test]
fn duplicate_piece_recv_disconnects_fast_ext_peer() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key].handle_message(
            PeerMessage::HaveAll,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        request_piece(&mut connections[key], state_ref.state().unwrap(), 2);
        assert_eq!(connections[key].inflight.len(), 2);

        connections[key].handle_message(
            PeerMessage::Piece {
                index: 2,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key].pending_disconnect.is_none());
        assert_eq!(connections[key].inflight.len(), 1);
        let download_throughput = connections[key].network_stats.download_throughput;
        let last_received_subpiece = connections[key].last_received_subpiece.unwrap();

        std::thread::sleep(Duration::from_millis(100));
        // The subpiece is no longer inflight so receiving it a second time is a
        // protocol error for peers supporting the fast extension
        connections[key].handle_message(
            PeerMessage::Piece {
                index: 2,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(matches!(
            connections[key].pending_disconnect,
            Some(DisconnectReason::ProtocolError(_))
        ));
        // The duplicate is discarded without affecting the connection stats
        assert_eq!(
            connections[key].network_stats.download_throughput,
            download_throughput
        );
        assert_eq!(
            connections[key].last_received_subpiece.unwrap(),
            last_received_subpiece
        );
        // Only the first copy of the subpiece was stored and the piece is still
        // waiting for the remaining subpiece
        let torrent_state = state_ref.state().unwrap();
        assert!(torrent_state.piece_selector.has_received(2, 0));
        assert!(!torrent_state.piece_selector.has_received(2, SUBPIECE_SIZE));
        assert!(pending_disk_operations.is_empty());
    });
}

#[test]
fn truncated_subpiece_response_disconnects() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        // One connection per truncated response since they are disconnected
        for data_len in [SUBPIECE_SIZE as usize - 1, 0] {
            let key = connections.insert_established_with_key(|k| generate_peer(true, k));
            connections[key].handle_message(
                PeerMessage::HaveAll,
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
            request_piece(&mut connections[key], state_ref.state().unwrap(), 2);
            assert_eq!(connections[key].inflight.len(), 2);

            // The subpiece was requested but the peer responds with less data than
            // the full subpiece
            connections[key].handle_message(
                PeerMessage::Piece {
                    index: 2,
                    begin: 0,
                    data: vec![3; data_len].into(),
                },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
            assert!(
                matches!(
                    connections[key].pending_disconnect,
                    Some(DisconnectReason::ProtocolError(_))
                ),
                "A {data_len} byte subpiece response should be rejected"
            );
            // The partial data is not stored
            let torrent_state = state_ref.state().unwrap();
            assert!(!torrent_state.piece_selector.has_received(2, 0));
            assert!(torrent_state.pieces[2].is_none());
            assert!(pending_disk_operations.is_empty());
            // and the subpiece can be requested from someone else
            connections[key].on_disconnect(&mut state_ref);
            let torrent_state = state_ref.state().unwrap();
            assert!(!torrent_state.piece_selector.is_piece_requested(2));
        }
    });
}

#[test]
fn duplicate_piece_recv_from_separate_peers_is_accepted() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        let key_b = connections.insert_established_with_key(|k| generate_peer(true, k));
        for key in [key_a, key_b] {
            connections[key].handle_message(
                PeerMessage::HaveAll,
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
        }
        // Both peers request the same piece, as happens in endgame mode
        for key in [key_a, key_b] {
            request_piece(&mut connections[key], state_ref.state().unwrap(), 2);
            assert_eq!(connections[key].inflight.len(), 2);
        }

        for key in [key_a, key_b] {
            connections[key].handle_message(
                PeerMessage::Piece {
                    index: 2,
                    begin: 0,
                    data: vec![3; SUBPIECE_SIZE as usize].into(),
                },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
            // Both peers requested the subpiece so neither is disconnected
            assert!(connections[key].pending_disconnect.is_none());
            assert_eq!(connections[key].inflight.len(), 1);
        }
        let torrent_state = state_ref.state().unwrap();
        assert!(torrent_state.piece_selector.has_received(2, 0));
        assert!(pending_disk_operations.is_empty());

        connections[key_a].handle_message(
            PeerMessage::Piece {
                index: 2,
                begin: SUBPIECE_SIZE,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key_a].pending_disconnect.is_none());
        // To ensure we do not miss the completion event
        std::thread::sleep(Duration::from_millis(100));
        let torrent_state = state_ref.state().unwrap();
        simulate_disk_write_completion(
            torrent_state,
            &mut pending_disk_operations,
            &mut connections,
            &mut event_tx,
            &[2],
        );
        let torrent_state = state_ref.state().unwrap();
        assert!(torrent_state.piece_selector.has_downloaded(2));

        // The remaining subpiece is still inflight for the other peer, receiving it
        // after the piece completed is not an error
        connections[key_b].handle_message(
            PeerMessage::Piece {
                index: 2,
                begin: SUBPIECE_SIZE,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key_b].pending_disconnect.is_none());
    });
}

// TODO: ensure we request as many pieces as possible to actuall fill up all available queue spots
// when starting up connections
// #[test]
// fn request_piece() {}

// TODO timeout tests + Tests that ensure we handle redundant data
#[test]
fn snubbed_peer() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key].handle_message(
            PeerMessage::HaveAll,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // Hack to prevent this from requesting things
        connections[key].is_interesting = false;
        connections[key].handle_message(
            PeerMessage::Unchoke,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].is_interesting = true;
        let torrent_state = state_ref.state().unwrap();
        let index = request_next_piece(&mut connections[key], torrent_state).unwrap();
        assert_eq!(connections[key].inflight.len(), 2);
        assert_eq!(torrent_state.piece_selector.total_requested(), 1);
        connections[key].handle_message(
            PeerMessage::Piece {
                index,
                begin: 0,
                // TODO: THIS MIGHT BE INCORRECT
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key].last_received_subpiece.is_some());
        assert!(connections[key].slow_start);
        assert!(!connections[key].snubbed);
        // Simulate time passing
        connections[key].last_received_subpiece = Some(Instant::now() - Duration::from_secs(3));
        assert_eq!(connections[key].inflight.len(), 1);
        assert!(!connections[key].inflight[0].released);
        tick(
            &Duration::from_secs(1),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );
        assert!(!connections[key].slow_start);
        assert!(connections[key].snubbed);
        assert!(connections[key].inflight[0].released);
        let torrent_state = state_ref.state().unwrap();
        // Nobody is working on the piece anymore but the progress is kept
        assert!(torrent_state.pieces[index as usize].is_some());
        assert!(torrent_state.piece_selector.has_received(index, 0));
        assert!(
            !torrent_state
                .piece_selector
                .is_piece_requested(index as usize)
        );
        assert_eq!(torrent_state.piece_selector.total_requested(), 1);
        assert_eq!(connections[key].target_inflight, 1);
        assert_eq!(connections[key].inflight.len(), 2);
        let inflight = connections[key].inflight[1];
        connections[key].handle_message(
            PeerMessage::Piece {
                index: inflight.index,
                begin: inflight.offset,
                data: vec![3; inflight.size as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // Still snubbed since adaptive timeout needs more samples haven't recovered yet
        assert!(connections[key].snubbed);

        // simulate the first piece arriving
        let second = connections[key].inflight[0];
        connections[key].handle_message(
            PeerMessage::Piece {
                index: second.index,
                begin: second.offset,
                data: vec![3; second.size as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // snub is cleared since it's within adaptive timeout
        assert!(!connections[key].snubbed);
        assert_eq!(connections[key].inflight.len(), 0);

        tick(
            &Duration::from_secs(1),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );
        // target is recalculated based off adaptive timeout
        assert!(connections[key].target_inflight > 1);
    });
}

// Regression test: a peer that chokes us must not be timed out / snubbed.
// A non fast_ext Choke clears our outstanding requests (inflight) but leaves the
// adaptive timeout counter (last_received_subpiece) stale. The tick must therefore guard
// the adaptive timeout with `!inflight.is_empty()`, otherwise on_request_timeout
// fires on a peer we have nothing outstanding with and spuriously snubs it.
#[test]
fn choked_peer_with_empty_inflight_is_not_snubbed() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(false, k));

        let num_pieces = state_ref.state().unwrap().num_pieces();
        let field = bitvec::bitvec!(u8, bitvec::order::Msb0; 1; num_pieces);
        connections[key].handle_message(
            PeerMessage::Bitfield(field),
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // Hack to prevent the unchoke from auto-requesting so the inflight queue
        // can be set up manually below.
        connections[key].is_interesting = false;
        connections[key].handle_message(
            PeerMessage::Unchoke,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].is_interesting = true;

        let torrent_state = state_ref.state().unwrap();
        let index = request_next_piece(&mut connections[key], torrent_state).unwrap();
        // Receive a subpiece so we have an rtt sample (request_timeout drops to
        // its 2s floor) and a populated timeout anchor.
        connections[key].handle_message(
            PeerMessage::Piece {
                index,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(!connections[key].inflight.is_empty());
        assert!(connections[key].last_received_subpiece.is_some());

        // The peer chokes us. As a non fast_ext peer this clears inflight
        // and resets the timeout anchor (last_received_subpiece = None).
        connections[key].handle_message(
            PeerMessage::Choke,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key].peer_choking);
        assert!(connections[key].inflight.is_empty());
        assert!(connections[key].last_received_subpiece.is_none());

        // Let the timeout window elapse on the now-stale anchor.
        connections[key].last_received_subpiece = Some(Instant::now() - Duration::from_secs(3));

        // The peer is choking us and we have nothing in flight, so the adaptive
        // timeout must NOT fire.
        tick(
            &Duration::from_secs(1),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );
        assert!(!connections[key].snubbed);
        assert!(connections[key].slow_start);
    });
}

// Regression test, fast_ext variant of the above. Here the RejectRequests are needed
// to reach an empty inflight queue
#[test]
fn fast_ext_peer_rejecting_while_choked_is_not_snubbed() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key].handle_message(
            PeerMessage::HaveAll,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // Hack to prevent the unchoke from auto-requesting so the inflight queue
        // can be set up manually below.
        connections[key].is_interesting = false;
        connections[key].handle_message(
            PeerMessage::Unchoke,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].is_interesting = true;

        let torrent_state = state_ref.state().unwrap();
        let index = request_next_piece(&mut connections[key], torrent_state).unwrap();
        // Receive a subpiece so we have an rtt sample (request_timeout drops to
        // its 2s floor) and a populated timeout anchor.
        connections[key].handle_message(
            PeerMessage::Piece {
                index,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // The peer chokes us. Unlike a non fast_ext peer, inflight is kept.
        connections[key].handle_message(
            PeerMessage::Choke,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key].peer_choking);
        assert!(!connections[key].inflight.is_empty());

        // It then explicitly rejects every still-outstanding request. While
        // choked these are removed from inflight without refilling.
        while let Some(subpiece) = connections[key].inflight.front().copied() {
            connections[key].handle_message(
                PeerMessage::RejectRequest {
                    index: subpiece.index,
                    begin: subpiece.offset,
                    length: subpiece.size,
                },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
        }
        assert!(connections[key].pending_disconnect.is_none());
        assert!(connections[key].inflight.is_empty());
        // The anchor is cleared with the last request, otherwise the next request would
        // be measured from a stale one and time out right away.
        assert!(connections[key].last_received_subpiece.is_none());

        // Nothing is in flight, so the adaptive timeout must NOT fire even if there
        // would be a stale anchor.
        connections[key].last_received_subpiece = Some(Instant::now() - Duration::from_secs(3));
        tick(
            &Duration::from_secs(1),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );
        assert!(!connections[key].snubbed);
        assert!(connections[key].slow_start);
    });
}

#[test]
fn stalled_connection_is_snubbed() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key].handle_message(
            PeerMessage::HaveAll,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // Hack to prevent the unchoke from auto-requesting so the inflight queue
        // can be set up manually below.
        connections[key].is_interesting = false;
        connections[key].handle_message(
            PeerMessage::Unchoke,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].is_interesting = true;

        let torrent_state = state_ref.state().unwrap();
        request_next_piece(&mut connections[key], torrent_state).unwrap();
        assert!(!connections[key].inflight.is_empty());
        assert!(!connections[key].snubbed);
        assert!(connections[key].slow_start);

        // No subpiece is ever delivered, so there are no rtt samples and the
        // adaptive timeout sits at its ceiling, far above the stall window - it
        // must NOT be what triggers here.
        assert!(connections[key].request_timeout() > Duration::from_secs(16));

        // The peer goes silent: no request sent and no response received for
        // longer than the stall window. Both anchors age together, but only the
        // coarse last_req_resp timer has elapsed.
        connections[key].last_req_resp = Instant::now() - Duration::from_secs(16);
        connections[key].last_received_subpiece = Some(Instant::now() - Duration::from_secs(16));

        tick(
            &Duration::from_secs(1),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );
        // The stall timeout fired and snubbed the peer (also dropping slow start).
        assert!(connections[key].snubbed);
        assert!(!connections[key].slow_start);
    });
}

#[test]
fn reject_request_requests_new() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key_a].handle_message(
            PeerMessage::HaveAll,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // Hack to prevent this from requesting things
        connections[key_a].is_interesting = false;
        connections[key_a].handle_message(
            PeerMessage::Unchoke,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key_a].is_interesting = true;
        let torrent_state = state_ref.state().unwrap();
        let index = request_next_piece(&mut connections[key_a], torrent_state).unwrap();
        assert_eq!(connections[key_a].inflight.len(), 2);
        let rejected = connections[key_a].inflight[0];
        assert_eq!((rejected.index, rejected.offset), (index, 0));
        assert_eq!(torrent_state.piece_selector.total_requested(), 1);
        connections[key_a].handle_message(
            PeerMessage::RejectRequest {
                index,
                begin: 0,
                length: SUBPIECE_SIZE,
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(!connections[key_a].inflight.contains(&rejected));
        // The request window is filled up with other pieces, nothing
        // more is requested from the piece that was rejected
        assert_eq!(connections[key_a].inflight.len(), 4);
        assert_eq!(
            connections[key_a]
                .inflight
                .iter()
                .filter(|subpiece| subpiece.index == index)
                .count(),
            1
        );
        // Other peers may request it though
        let key_b = connections.insert_established_with_key(|k| generate_peer(true, k));
        let piece_selector = &mut state_ref.state().unwrap().piece_selector;
        piece_selector.peer_gained_piece(key_b, index as usize);
        assert_eq!(piece_selector.find_piece(key_b, &[]), Some(index));
        assert!(piece_selector.take_free(index, 2).eq([rejected]));
    });
}

#[test]
fn invalid_reject_request() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_b = connections.insert_established_with_key(|k| generate_peer(false, k));
        connections[key_b].handle_message(
            PeerMessage::RejectRequest {
                index: 2,
                begin: 0,
                length: SUBPIECE_SIZE,
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(matches!(
            connections[key_b].pending_disconnect,
            Some(DisconnectReason::ProtocolError(_))
        ));
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key_a].handle_message(
            PeerMessage::HaveAll,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // Hack to prevent this from requesting things
        connections[key_a].is_interesting = false;
        connections[key_a].handle_message(
            PeerMessage::Unchoke,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key_a].is_interesting = true;
        let torrent_state = state_ref.state().unwrap();
        let num_pieces = torrent_state.num_pieces() as i32;
        let piece_len = torrent_state.piece_selector.piece_len(2);
        request_piece(&mut connections[key_a], torrent_state, 2);
        assert!(connections[key_a].pending_disconnect.is_none());

        // Negative piece index
        assert_reject_request_rejected(
            &mut connections[key_a],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            -2,
            0,
            SUBPIECE_SIZE,
        );
        // One past the last valid piece index
        assert_reject_request_rejected(
            &mut connections[key_a],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            num_pieces,
            0,
            SUBPIECE_SIZE,
        );
        // Negative offset
        assert_reject_request_rejected(
            &mut connections[key_a],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            2,
            -SUBPIECE_SIZE,
            SUBPIECE_SIZE,
        );
        // Offset not aligned with the subpiece size
        assert_reject_request_rejected(
            &mut connections[key_a],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            2,
            SUBPIECE_SIZE + 1,
            SUBPIECE_SIZE,
        );
        // Negative lengths, the last one would wrap around when added to the offset
        assert_reject_request_rejected(
            &mut connections[key_a],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            2,
            0,
            -1,
        );
        assert_reject_request_rejected(
            &mut connections[key_a],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            2,
            SUBPIECE_SIZE,
            -SUBPIECE_SIZE,
        );
        // Larger than the maximum subpiece size
        assert_reject_request_rejected(
            &mut connections[key_a],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            2,
            0,
            SUBPIECE_SIZE + 1,
        );
        // Offset + length reaches outside of the piece
        assert_reject_request_rejected(
            &mut connections[key_a],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            2,
            piece_len as i32,
            SUBPIECE_SIZE,
        );
        // None of the invalid rejects affected the inflight requests
        assert_eq!(connections[key_a].inflight.len(), 2);
    });
}

#[test]
fn endgame_mode() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = unchoked_seed(
            &mut connections,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            true,
        );
        let key_b = unchoked_seed(
            &mut connections,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            true,
        );
        let torrent_state = state_ref.state().unwrap();
        // no need for this test
        torrent_state.piece_buffer_pool.stop_tracking();
        let num_subpieces = torrent_state.num_pieces() * 2;

        // Everything is requested from the first peer
        connections[key_a].target_inflight = num_subpieces + 1;
        connections[key_a].fill_request_queue(&mut state_ref.state().unwrap().piece_selector);
        assert_eq!(connections[key_a].inflight.len(), num_subpieces);
        assert!(!connections[key_a].endgame);

        // The other peer is idle so it helps out, but only with a single subpiece at a time
        let mut duplicates = Vec::new();
        for _ in 0..num_subpieces {
            connections[key_b].fill_request_queue(&mut state_ref.state().unwrap().piece_selector);
            assert!(connections[key_b].endgame);
            assert_eq!(connections[key_b].inflight.len(), 1);
            let duplicate = connections[key_b].inflight[0];
            assert!(connections[key_a].inflight.contains(&duplicate));
            // Never request something that already has been received
            assert!(!duplicates.contains(&duplicate));
            duplicates.push(duplicate);
            deliver(
                &mut connections[key_b],
                duplicate,
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
        }
        // Nothing is left
        connections[key_b].fill_request_queue(&mut state_ref.state().unwrap().piece_selector);
        assert!(connections[key_b].inflight.is_empty());

        // The first peer hasn't done anything wrong if it answers as well
        for duplicate in duplicates {
            deliver(
                &mut connections[key_a],
                duplicate,
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
            assert!(connections[key_a].pending_disconnect.is_none());
        }
    });
}

// BEP 10 and BEP 9 Tests

#[test]
fn extension_protocol_handshake() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        // Create peer with extension protocol support
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key_a].extended_extension = true;
        assert!(connections[key_a].extensions.is_empty());
        let expected_size = state_ref
            .metadata()
            .unwrap()
            .construct_info()
            .encode()
            .len();

        // Simulate receiving extension handshake with ut_metadata support
        let handshake_data = format!(
            "d1:md11:ut_metadatai3ee13:metadata_sizei{expected_size}e1:v14:TestClient 1.0ee"
        );
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: handshake_data.as_bytes().to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Should have created metadata extension
        assert!(!connections[key_a].extensions.is_empty());
        assert!(connections[key_a].extensions.contains_key(&1)); // ut_metadata extension ID
        assert_eq!(connections[key_a].max_queue_size, 200); // Default value since no reqq specified
        assert!(connections[key_a].pending_disconnect.is_none());
    });
}

#[test]
fn extension_handshake_with_reqq() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key_a].extended_extension = true;

        let expected_size = state_ref
            .metadata()
            .unwrap()
            .construct_info()
            .encode()
            .len();

        // Handshake with custom queue size
        let handshake_data =
            format!("d1:md11:ut_metadatai3ee13:metadata_sizei{expected_size}e4:reqqi100eee");
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: handshake_data.as_bytes().to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        assert_eq!(connections[key_a].max_queue_size, 100);
        assert!(connections[key_a].pending_disconnect.is_none());
    });
}

#[test]
fn extension_handshake_malformed() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key_a].extended_extension = true;

        let invalid_data = b"invalid bencoded data";
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: invalid_data.to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        assert!(connections[key_a].pending_disconnect.is_some());
    });
}

#[test]
fn extension_handshake_missing_m_field() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key_a].extended_extension = true;

        // Missing 'm' field
        let handshake_data = br#"d1:v14:TestClient 1.0ee"#;
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: handshake_data.to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        assert!(connections[key_a].pending_disconnect.is_some());
        assert!(matches!(
            connections[key_a].pending_disconnect,
            Some(DisconnectReason::ProtocolError(_))
        ));
    });
}

#[test]
fn metadata_extension_request_message() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key_a].extended_extension = true;

        let expected_size = state_ref
            .metadata()
            .unwrap()
            .construct_info()
            .encode()
            .len();
        // First send handshake to set up extension
        let handshake_data = format!("d1:md11:ut_metadatai3ee13:metadata_sizei{expected_size}eee");
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: handshake_data.as_bytes().to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Clear any messages from handshake
        connections[key_a].outgoing_msgs_buffer.clear();

        // Send metadata request (message type 0, piece 0)
        let request_data = br#"d8:msg_typei0e5:piecei0ee"#;
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 1, // ut_metadata extension ID
                data: request_data.to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        let metadata = state_ref.metadata().unwrap().construct_info().encode();

        assert!(!connections[key_a].outgoing_msgs_buffer.is_empty());
        let response = &connections[key_a].outgoing_msgs_buffer[0];
        if let PeerMessage::Extended { id, data } = &response {
            let mut de = Deserializer::from_slice(&data[..]);
            let message: MetadataMessage = <MetadataMessage>::deserialize(&mut de).unwrap();
            assert_eq!(
                message,
                MetadataMessage {
                    msg_type: 1, // DATA
                    piece: 0,
                    total_size: Some(metadata.len() as i32)
                }
            );
            let metadata_piece = &data[de.byte_offset()..];
            assert_eq!(metadata_piece, &metadata);
            assert_eq!(*id, 3); // The peer should use the ID we told it to use (3)
        } else {
            panic!("Expected Extended message");
        }
        assert!(connections[key_a].pending_disconnect.is_none());
    });
}

#[test]
fn metadata_extension_request_response_capped_to_piece_size() {
    let mut download_state = setup_test_with_large_metadata();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key_a].extended_extension = true;

        let metadata = state_ref.metadata().unwrap().construct_info().encode();
        let expected_size = metadata.len();

        // Metadata must span multiple pieces for this test to be meaningful
        assert!(
            expected_size > SUBPIECE_SIZE as usize,
            "Metadata should be larger than {SUBPIECE_SIZE} bytes, got {expected_size}"
        );

        // Set up extension handshake
        let handshake_data = format!("d1:md11:ut_metadatai3ee13:metadata_sizei{expected_size}eee");
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: handshake_data.as_bytes().to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key_a].outgoing_msgs_buffer.clear();

        // Request piece 0
        let request_data = b"d8:msg_typei0e5:piecei0ee";
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 1,
                data: request_data.to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        assert!(!connections[key_a].outgoing_msgs_buffer.is_empty());
        let response = &connections[key_a].outgoing_msgs_buffer[0];
        if let PeerMessage::Extended { data, .. } = &response {
            let mut de = Deserializer::from_slice(&data[..]);
            let message: MetadataMessage = <MetadataMessage>::deserialize(&mut de).unwrap();
            assert_eq!(message.msg_type, 1); // DATA
            assert_eq!(message.piece, 0);
            assert_eq!(message.total_size, Some(expected_size as i32));

            let metadata_piece = &data[de.byte_offset()..];
            // The piece MUST be exactly SUBPIECE_SIZE, not the entire remaining metadata
            assert_eq!(
                metadata_piece.len(),
                SUBPIECE_SIZE as usize,
                "Piece 0 should be exactly {SUBPIECE_SIZE} bytes, got {} bytes (full metadata is {expected_size} bytes)",
                metadata_piece.len()
            );
            assert_eq!(metadata_piece, &metadata[..SUBPIECE_SIZE as usize]);
        } else {
            panic!("Expected Extended message");
        }
        assert!(connections[key_a].pending_disconnect.is_none());
    });
}

#[test]
fn metadata_extension_request_last_piece_smaller_than_subpiece() {
    let mut download_state = setup_test_with_large_metadata();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key_a].extended_extension = true;

        let metadata = state_ref.metadata().unwrap().construct_info().encode();
        let expected_size = metadata.len();
        let piece_size = SUBPIECE_SIZE as usize;
        let num_pieces = expected_size.div_ceil(piece_size);
        let last_piece_size = expected_size - (num_pieces - 1) * piece_size;

        // The last piece must be smaller than a full piece for this test to be meaningful
        assert!(
            last_piece_size < piece_size,
            "Metadata size ({expected_size}) happens to be a multiple of {piece_size}; \
             last piece would be full-sized, so this test is not exercising the right path"
        );

        // Set up extension handshake
        let handshake_data = format!("d1:md11:ut_metadatai3ee13:metadata_sizei{expected_size}eee");
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: handshake_data.as_bytes().to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key_a].outgoing_msgs_buffer.clear();

        // Request the last piece
        let last_piece_idx = num_pieces - 1;
        let request_data = format!("d8:msg_typei0e5:piecei{last_piece_idx}ee");
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 1,
                data: request_data.as_bytes().to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        assert!(!connections[key_a].outgoing_msgs_buffer.is_empty());
        let response = &connections[key_a].outgoing_msgs_buffer[0];
        if let PeerMessage::Extended { data, .. } = &response {
            let mut de = Deserializer::from_slice(&data[..]);
            let message: MetadataMessage = <MetadataMessage>::deserialize(&mut de).unwrap();
            assert_eq!(message.msg_type, 1); // DATA
            assert_eq!(message.piece, last_piece_idx as i32);
            assert_eq!(message.total_size, Some(expected_size as i32));

            let metadata_piece = &data[de.byte_offset()..];
            assert_eq!(
                metadata_piece.len(),
                last_piece_size,
                "Last piece should be {last_piece_size} bytes, got {} bytes",
                metadata_piece.len()
            );
            let start_offset = last_piece_idx * piece_size;
            assert_eq!(metadata_piece, &metadata[start_offset..]);
        } else {
            panic!("Expected Extended message");
        }
        assert!(connections[key_a].pending_disconnect.is_none());
    });
}

#[test]
fn metadata_extension_data_message() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key_a].extended_extension = true;

        let expected_size = state_ref
            .metadata()
            .unwrap()
            .construct_info()
            .encode()
            .len();
        let handshake_data = format!("d1:md11:ut_metadatai3ee13:metadata_sizei{expected_size}eee");
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: handshake_data.as_bytes().to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        let mut data_msg = format!("d8:msg_typei1e5:piecei0e10:total_sizei{expected_size}ee")
            .as_bytes()
            .to_vec();
        // Append some dummy metadata
        data_msg.extend_from_slice(&vec![0u8; expected_size]);

        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 1,
                data: data_msg.into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        assert!(connections[key_a].pending_disconnect.is_none());
    });
}

#[test]
fn metadata_extension_reject_message() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key_a].extended_extension = true;

        let expected_size = state_ref
            .metadata()
            .unwrap()
            .construct_info()
            .encode()
            .len();
        // Set up extension
        let handshake_data = format!("d1:md11:ut_metadatai3ee13:metadata_sizei{expected_size}eee");
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: handshake_data.as_bytes().to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        let reject_data = br#"d8:msg_typei2e5:piecei0ee"#;
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 1,
                data: reject_data.to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        assert!(connections[key_a].pending_disconnect.is_none());
    });
}

#[test]
fn metadata_extension_invalid_message_type() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key_a].extended_extension = true;

        let expected_size = state_ref
            .metadata()
            .unwrap()
            .construct_info()
            .encode()
            .len();
        // Set up extension
        let handshake_data = format!("d1:md11:ut_metadatai3ee13:metadata_sizei{expected_size}eee");
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: handshake_data.as_bytes().to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Send invalid message type (message type 99)
        let invalid_data = br#"d8:msg_typei99e5:piecei0ee"#;
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 1,
                data: invalid_data.to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Should not disconnect for unknown message types (as per BEP 9)
        assert!(connections[key_a].pending_disconnect.is_none());
    });
}

#[test]
fn extension_message_unknown_id() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key_a].extended_extension = true;

        // Send message with unknown extension ID (no handshake first)
        let data = br#"d8:msg_typei0e5:piecei0ee"#;
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 99, // Unknown extension ID
                data: data.to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Should not disconnect for unknown extension IDs
        assert!(connections[key_a].pending_disconnect.is_none());
    });
}

#[test]
fn metadata_extension_piece_bounds_validation() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key_a].extended_extension = true;

        let expected_size = state_ref
            .metadata()
            .unwrap()
            .construct_info()
            .encode()
            .len();

        // Set up extension with known metadata size
        let handshake_data = format!("d1:md11:ut_metadatai3ee13:metadata_sizei{expected_size}eee");
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: handshake_data.as_bytes().to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Send request for negative piece index
        let invalid_request = br#"d8:msg_typei0e5:piecei-1ee"#;
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 1,
                data: invalid_request.to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Should handle gracefully (implementation specific)
        // This test ensures the implementation doesn't panic

        // Send request for very large piece index
        let large_request = br#"d8:msg_typei0e5:piecei999999ee"#;
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 1,
                data: large_request.to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        assert!(connections[key_a].pending_disconnect.is_some());
    });
}

#[test]
fn extension_handshake_generates_correct_message() {
    use crate::peer_comm::extended_protocol::extension_handshake_msg;
    let mut download_state = setup_test();
    download_state.listener_port = Some(1234);

    let mut state_ref = download_state.as_ref();
    let handshake = extension_handshake_msg(
        &mut state_ref,
        &torrent::Config::default(),
        IpAddr::from([203, 0, 113, 200]),
    );

    if let PeerMessage::Extended { id, data } = handshake {
        assert_eq!(id, 0); // Handshake uses ID 0

        let expected_size = state_ref
            .metadata()
            .unwrap()
            .construct_info()
            .encode()
            .len();
        // Parse the bencoded data to verify structure
        let parsed: bt_bencode::Value = bt_bencode::from_slice(&data).unwrap();
        let dict = parsed.as_dict().unwrap();

        assert_eq!(
            dict.get("yourip".as_bytes())
                .unwrap()
                .as_byte_str()
                .unwrap()
                .as_ref(),
            &[203, 0, 113, 200]
        );

        // Should contain 'm' field with ut_metadata
        assert!(dict.contains_key("m".as_bytes()));
        let m = dict.get("m".as_bytes()).unwrap().as_dict().unwrap();
        assert!(m.contains_key("ut_metadata".as_bytes()));

        assert!(dict.contains_key("v".as_bytes()));
        assert_eq!(dict.get("p".as_bytes()).unwrap().as_u64().unwrap(), 1234);
        assert_eq!(
            dict.get("reqq".as_bytes()).unwrap().as_u64().unwrap(),
            state_ref.config.max_reported_outstanding_requests
        );
        assert_eq!(
            dict.get("metadata_size".as_bytes())
                .unwrap()
                .as_u64()
                .unwrap(),
            expected_size as u64
        );
    } else {
        panic!("Expected Extended message");
    }
}

#[test]
fn extension_handshake_encodes_ipv6_yourip_without_metadata() {
    use crate::peer_comm::extended_protocol::extension_handshake_msg;

    let (mut download_state, _) = setup_uninitialized_test();
    let mut state_ref = download_state.as_ref();
    let peer_ip = "2001:db8:1234:5678:90ab:cdef:80ff:1".parse().unwrap();
    let handshake = extension_handshake_msg(&mut state_ref, &torrent::Config::default(), peer_ip);

    let PeerMessage::Extended { id: 0, data } = handshake else {
        panic!("Expected extension handshake");
    };
    let parsed: bt_bencode::Value = bt_bencode::from_slice(&data).unwrap();
    let dict = parsed.as_dict().unwrap();
    assert_eq!(
        dict.get("yourip".as_bytes())
            .unwrap()
            .as_byte_str()
            .unwrap()
            .as_ref(),
        &[
            0x20, 0x01, 0x0d, 0xb8, 0x12, 0x34, 0x56, 0x78, 0x90, 0xab, 0xcd, 0xef, 0x80, 0xff,
            0x00, 0x01
        ]
    );
    assert!(!dict.contains_key("metadata_size".as_bytes()));
}

#[test]
fn metadata_download_single_piece() {
    let (mut download_state, torrent_info) = setup_uninitialized_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        // Verify state is not initialized
        assert!(!state_ref.is_initialzied());
        assert!(state_ref.state().is_none());

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key_a].extended_extension = true;

        // Get the actual metadata that should be downloaded
        let metadata_bytes = torrent_info.construct_info().encode();

        // Set up extension handshake - peer tells us they have metadata of this size
        let handshake_data = format!(
            "d1:md11:ut_metadatai3ee13:metadata_sizei{}ee",
            metadata_bytes.len()
        );
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: handshake_data.as_bytes().to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Should have created metadata extension and sent requests
        assert!(!connections[key_a].extensions.is_empty());
        assert!(connections[key_a].extensions.contains_key(&1)); // ut_metadata extension ID
        assert!(!connections[key_a].outgoing_msgs_buffer.is_empty()); // Should have sent metadata requests

        // Clear outgoing messages
        connections[key_a].outgoing_msgs_buffer.clear();

        // Since metadata is small (< 16KiB), it should be a single piece
        let mut data_msg = format!(
            "d8:msg_typei1e5:piecei0e10:total_sizei{}ee",
            metadata_bytes.len()
        )
        .as_bytes()
        .to_vec();
        data_msg.extend_from_slice(&metadata_bytes);

        // Send the metadata as a DATA message
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 1, // ut_metadata extension ID from our side
                data: data_msg.into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Check if there was a hash mismatch or other error
        if let Some(reason) = &connections[key_a].pending_disconnect {
            panic!("Peer got disconnected: {reason:?}");
        }

        // State should now be initialized with the downloaded metadata
        if !state_ref.is_initialzied() {
            // Let's check what went wrong - maybe the metadata size doesn't match?
            panic!(
                "State was not initialized after receiving metadata. Metadata size: {}, Expected info hash: {:?}",
                metadata_bytes.len(),
                state_ref.info_hash()
            );
        }

        // Verify the metadata matches what we sent
        assert_eq!(
            state_ref.metadata().unwrap().construct_info().encode(),
            metadata_bytes
        );
        {
            let torrent_state = state_ref.state().unwrap();
            assert_eq!(torrent_state.num_pieces(), torrent_info.pieces.len());
        }

        assert!(connections[key_a].pending_disconnect.is_none());
    });
}

#[test]
fn metadata_download_multiple_pieces() {
    // Use large metadata to test real multi-piece download
    let (mut download_state, torrent_info) = setup_uninitialized_test_with_metadata_size(true);

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        // Verify state is not initialized
        assert!(!state_ref.is_initialzied());

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key_a].extended_extension = true;

        // Get the actual metadata - this should now be large enough to require multiple pieces
        let metadata_bytes = torrent_info.construct_info().encode();
        println!(
            "Metadata size: {} bytes (should be > {} for multi-piece)",
            metadata_bytes.len(),
            SUBPIECE_SIZE
        );

        // Verify we have large enough metadata to test multi-piece download
        assert!(
            metadata_bytes.len() > SUBPIECE_SIZE as usize,
            "Metadata should be larger than {SUBPIECE_SIZE} bytes to test multi-piece download"
        );

        // Set up extension handshake
        let handshake_data = format!(
            "d1:md11:ut_metadatai3ee13:metadata_sizei{}ee",
            metadata_bytes.len()
        );
        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: handshake_data.as_bytes().to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Should have requested multiple pieces
        assert!(!connections[key_a].outgoing_msgs_buffer.is_empty());
        connections[key_a].outgoing_msgs_buffer.clear();

        // Calculate the number of pieces needed
        let piece_size = SUBPIECE_SIZE as usize;
        let num_pieces = metadata_bytes.len().div_ceil(piece_size);
        println!(
            "Will need {} pieces to download {} bytes of metadata",
            num_pieces,
            metadata_bytes.len()
        );

        // Send all pieces except the last one
        for piece_idx in 0..(num_pieces - 1) {
            let start_offset = piece_idx * piece_size;
            let end_offset = start_offset + piece_size;

            let mut data_msg = format!(
                "d8:msg_typei1e5:piecei{}e10:total_sizei{}ee",
                piece_idx,
                metadata_bytes.len()
            )
            .as_bytes()
            .to_vec();
            data_msg.extend_from_slice(&metadata_bytes[start_offset..end_offset]);

            connections[key_a].handle_message(
                PeerMessage::Extended {
                    id: 1,
                    data: data_msg.into(),
                },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );

            // Should still not be initialized, but may request next piece
            assert!(!state_ref.is_initialzied());
            connections[key_a].outgoing_msgs_buffer.clear();
        }

        // Send the final piece
        let final_piece_idx = num_pieces - 1;
        let start_offset = final_piece_idx * piece_size;

        let mut data_msg = format!(
            "d8:msg_typei1e5:piecei{}e10:total_sizei{}ee",
            final_piece_idx,
            metadata_bytes.len()
        )
        .as_bytes()
        .to_vec();
        data_msg.extend_from_slice(&metadata_bytes[start_offset..]);

        connections[key_a].handle_message(
            PeerMessage::Extended {
                id: 1,
                data: data_msg.into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Now the state should be initialized with the complete metadata
        if let Some(reason) = &connections[key_a].pending_disconnect {
            panic!("Peer got disconnected: {reason:?}");
        }

        assert!(
            state_ref.is_initialzied(),
            "State should be initialized after receiving all metadata pieces"
        );
        // Verify the metadata matches what we sent
        assert_eq!(
            state_ref.metadata().unwrap().construct_info().encode(),
            metadata_bytes
        );
        {
            let torrent_state = state_ref.state().unwrap();
            assert_eq!(torrent_state.num_pieces(), torrent_info.pieces.len());
        }

        assert!(connections[key_a].pending_disconnect.is_none());
    });
}

#[test]
fn updates_upload_throughput() {
    let mut download_state = setup_seeding_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));

        // Unchoke the peer so upload stats are tracked properly
        let torrent_state = state_ref.state().unwrap();
        connections[key].unchoke(torrent_state);

        assert_eq!(connections[key].network_stats.upload_throughput, 0);
        assert_eq!(connections[key].network_stats.prev_upload_throughput, 0);

        connections[key].on_network_write(SUBPIECE_SIZE as usize);

        // After sending the piece, upload throughput should be tracked
        assert_eq!(
            connections[key].network_stats.upload_throughput,
            SUBPIECE_SIZE as u64
        );

        connections[key].on_network_write(SUBPIECE_SIZE as usize);

        // Upload throughput should accumulate
        assert_eq!(
            connections[key].network_stats.upload_throughput,
            (SUBPIECE_SIZE * 2) as u64
        );

        // Simulate a tick to move current throughput to prev_throughput
        let mut event_q = Queue::<TorrentEvent, 512>::new();
        let (mut event_tx, _event_rx) = event_q.split();
        tick(
            &Duration::from_millis(1500),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );

        // After tick, current throughput is reset and moved to prev
        assert_eq!(
            connections[key].network_stats.prev_upload_throughput,
            ((SUBPIECE_SIZE * 2) as f64 / 1.5) as u64
        );
        assert_eq!(connections[key].network_stats.upload_throughput, 0);
    });
}

#[test]
fn request_message_queues_disk_reads() {
    let mut download_state = setup_seeding_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        state_ref.state().unwrap().disk_read_pool.stop_tracking();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));

        // Setup: peer have no pieces and is interested in our data
        connections[key].handle_message(
            PeerMessage::HaveNone,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].handle_message(
            PeerMessage::Interested,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Should have no pending disk operations yet
        assert_eq!(pending_disk_operations.len(), 0);

        // Send a Request message
        connections[key].handle_message(
            PeerMessage::Request {
                index: 0,
                begin: 0,
                length: SUBPIECE_SIZE,
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // After receiving the request, a disk read per file that overlaps the subpiece should be
        // triggered. That's 3 for this test data setup
        assert_eq!(pending_disk_operations.len(), 3);
        for disk_op in pending_disk_operations.iter() {
            assert_eq!(disk_op.piece_idx, 0);
            assert!(matches!(
                disk_op.op_type,
                DiskOpType::Read {
                    connection_idx,
                    piece_offset: 0,
                    length,
                } if connection_idx == key && length == SUBPIECE_SIZE as usize
            ));
        }
        // Only the requested subpiece is read, not the rest of the piece
        let read_len: usize = pending_disk_operations
            .iter()
            .map(|op| op.operation_len)
            .sum();
        assert_eq!(read_len, SUBPIECE_SIZE as usize);

        pending_disk_operations.clear();
        // Request another subpiece
        connections[key].handle_message(
            PeerMessage::Request {
                index: 0,
                begin: SUBPIECE_SIZE,
                length: SUBPIECE_SIZE,
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        assert_eq!(pending_disk_operations.len(), 1);
        for disk_op in pending_disk_operations.iter() {
            assert_eq!(disk_op.piece_idx, 0);
            assert!(matches!(
                disk_op.op_type,
                DiskOpType::Read {
                    connection_idx,
                    piece_offset: SUBPIECE_SIZE,
                    ..
                } if connection_idx == key
            ));
            // The data always goes to the start of the buffer
            assert_eq!(disk_op.buffer_offset, 0);
            assert_eq!(disk_op.operation_len, SUBPIECE_SIZE as usize);
        }

        pending_disk_operations.clear();
        // Request from a different piece
        connections[key].handle_message(
            PeerMessage::Request {
                index: 1,
                begin: 0,
                length: SUBPIECE_SIZE,
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Only one file overlaps with this piece and subpiece
        assert_eq!(pending_disk_operations.len(), 1);
        let disk_op = &pending_disk_operations[0];
        assert_eq!(disk_op.piece_idx, 1);
        assert!(matches!(
            disk_op.op_type,
            DiskOpType::Read {
                connection_idx,
                piece_offset: 0,
                ..
            } if connection_idx == key
        ));

        pending_disk_operations.clear();
        // Requests may be shorter than a subpiece
        connections[key].handle_message(
            PeerMessage::Request {
                index: 1,
                begin: 0,
                length: 100,
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert_eq!(pending_disk_operations.len(), 1);
        assert_eq!(pending_disk_operations[0].operation_len, 100);
    });
}

#[test]
fn requests_above_outstanding_limit_are_rejected() {
    let mut download_state = setup_seeding_test();
    download_state.config.max_reported_outstanding_requests = 2;

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        state_ref.state().unwrap().disk_read_pool.stop_tracking();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        let peer = &mut connections[key];
        peer.unchoke(state_ref.state().unwrap());

        let request = PeerMessage::Request {
            index: 1,
            begin: 0,
            length: SUBPIECE_SIZE,
        };
        let reject = PeerMessage::RejectRequest {
            index: 1,
            begin: 0,
            length: SUBPIECE_SIZE,
        };
        for _ in 0..3 {
            peer.handle_message(
                request.clone(),
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
        }
        // Only the last one is above the limit
        assert_eq!(pending_disk_operations.len(), 2);
        assert_eq!(peer.inflight_subpiece_reads, 2);
        assert_eq!(peer.outgoing_msgs_buffer.last(), Some(&reject));
        pending_disk_operations.clear();

        // The requests are still outstanding when the data has been read but not sent
        peer.inflight_subpiece_reads = 0;
        for _ in 0..2 {
            peer.send_piece(1, 0, vec![3; SUBPIECE_SIZE as usize].into());
        }
        peer.handle_message(
            request.clone(),
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(pending_disk_operations.is_empty());
        assert_eq!(peer.outgoing_msgs_buffer.last(), Some(&reject));

        // The event loop clears the buffer when the messages are sent
        peer.outgoing_msgs_buffer.clear();
        peer.handle_message(request, &mut state_ref, &mut pending_disk_operations, scope);
        assert_eq!(pending_disk_operations.len(), 1);
        assert!(peer.outgoing_msgs_buffer.is_empty());
        assert!(peer.pending_disconnect.is_none());
    });
}

#[test]
fn disconnects_peer_with_too_many_queued_rejects() {
    let mut download_state = setup_seeding_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        state_ref.state().unwrap().disk_read_pool.stop_tracking();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        let peer = &mut connections[key];
        peer.unchoke(state_ref.state().unwrap());
        peer.outgoing_msgs_buffer.clear();

        let limit = state_ref.config.max_reported_outstanding_requests as usize;
        // Nothing is sent to the peer in between
        for i in 0..limit + MAX_QUEUED_REJECTS + 100 {
            assert_eq!(
                peer.pending_disconnect.is_some(),
                i > limit + MAX_QUEUED_REJECTS,
                "after {i} requests"
            );
            peer.handle_message(
                PeerMessage::Request {
                    index: 1,
                    begin: 0,
                    length: SUBPIECE_SIZE,
                },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
        }
        assert!(matches!(
            peer.pending_disconnect,
            Some(DisconnectReason::ProtocolError(_))
        ));
        // Stops growing even though the peer hasn't been disconnected yet
        assert_eq!(pending_disk_operations.len(), limit);
        assert_eq!(peer.outgoing_msgs_buffer.len(), MAX_QUEUED_REJECTS);
    });
}

#[test]
fn unchoke_selection_based_on_download_throughput() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let torrent_state = state_ref.state().unwrap();

        // Set max_unchoked to 10 so we have room for regular and optimistic unchokes
        torrent_state.config.max_unchoked = 10;

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);

        // Create 12 interested peers with varying download throughputs
        // All peers start choked
        let peer_ids: Vec<_> = (0..12)
            .map(|i| {
                let key = connections.insert_established_with_key(|k| generate_peer(true, k));
                connections[key].peer_interested = true;
                connections[key].is_choking = true;
                // Simulate different download amounts in last round
                connections[key].network_stats.downloaded_in_last_round = i * 1000;
                key
            })
            .collect();

        // Verify initial state
        assert_eq!(torrent_state.num_unchoked, 0);

        // Recalculate unchokes
        torrent_state.recalculate_unchokes(&mut connections);

        // With max_unchoked = 10, we expect:
        // - 8 regular unchoke slots (10 - 10/5)
        // - 2 optimistic unchoke slots reserved

        // The top 8 peers by download throughput should be unchoked (indices 11 down to 4)
        for i in 4..12 {
            assert!(
                !connections[peer_ids[i]].is_choking,
                "Peer {} with throughput {} should be unchoked",
                i,
                connections[peer_ids[i]]
                    .network_stats
                    .downloaded_in_last_round
            );
            assert!(!connections[peer_ids[i]].optimistically_unchoked);
        }

        // The bottom 4 peers should still be choked
        for i in 0..4 {
            assert!(
                connections[peer_ids[i]].is_choking,
                "Peer {} with throughput {} should be choked",
                i,
                connections[peer_ids[i]]
                    .network_stats
                    .downloaded_in_last_round
            );
        }

        // Verify num_unchoked matches actual unchoked count
        let actual_unchoked = connections.values().filter(|p| !p.is_choking).count();
        assert_eq!(torrent_state.num_unchoked as usize, actual_unchoked);
        assert_eq!(torrent_state.num_unchoked, 8);
    });
}

#[test]
fn unchoke_chokes_non_interested_peers() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let torrent_state = state_ref.state().unwrap();

        torrent_state.config.max_unchoked = 5;

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);

        // Create 3 peers - 2 start unchoked, 1 starts choked
        let interested_peer = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[interested_peer].peer_interested = true;
        connections[interested_peer].is_choking = false; // Currently unchoked
        connections[interested_peer]
            .network_stats
            .downloaded_in_last_round = 5000;
        torrent_state.num_unchoked += 1; // Track unchoked peer

        let not_interested_peer =
            connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[not_interested_peer].peer_interested = false;
        connections[not_interested_peer].is_choking = false; // Currently unchoked
        connections[not_interested_peer]
            .network_stats
            .downloaded_in_last_round = 10000;
        torrent_state.num_unchoked += 1; // Track unchoked peer

        let new_interested_peer =
            connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[new_interested_peer].peer_interested = true;
        connections[new_interested_peer].is_choking = true;
        connections[new_interested_peer]
            .network_stats
            .downloaded_in_last_round = 3000;

        // Verify initial state: 2 unchoked
        assert_eq!(torrent_state.num_unchoked, 2);

        // Recalculate unchokes
        torrent_state.recalculate_unchokes(&mut connections);

        // Not interested peer should be choked even with high throughput
        assert!(connections[not_interested_peer].is_choking);

        // Interested peers should remain or become unchoked
        assert!(!connections[interested_peer].is_choking);
        assert!(!connections[new_interested_peer].is_choking);

        // Verify num_unchoked matches actual unchoked count
        let actual_unchoked = connections.values().filter(|p| !p.is_choking).count();
        assert_eq!(torrent_state.num_unchoked as usize, actual_unchoked);
        assert_eq!(torrent_state.num_unchoked, 2);
    });
}

#[test]
fn unchoke_chokes_pending_disconnect_peers() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let torrent_state = state_ref.state().unwrap();

        torrent_state.config.max_unchoked = 5;

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);

        let pending_disconnect_peer =
            connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[pending_disconnect_peer].peer_interested = true;
        connections[pending_disconnect_peer].is_choking = false; // Currently unchoked
        connections[pending_disconnect_peer].pending_disconnect = Some(DisconnectReason::Idle);
        connections[pending_disconnect_peer]
            .network_stats
            .downloaded_in_last_round = 10000;
        torrent_state.num_unchoked += 1; // Track unchoked peer

        let healthy_peer = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[healthy_peer].peer_interested = true;
        connections[healthy_peer].is_choking = true;
        connections[healthy_peer]
            .network_stats
            .downloaded_in_last_round = 3000;

        // Verify initial state: 1 unchoked
        assert_eq!(torrent_state.num_unchoked, 1);

        // Recalculate unchokes
        torrent_state.recalculate_unchokes(&mut connections);

        // Pending disconnect peer should be choked
        assert!(connections[pending_disconnect_peer].is_choking);

        // Healthy peer should be unchoked
        assert!(!connections[healthy_peer].is_choking);

        // Verify num_unchoked matches actual unchoked count
        let actual_unchoked = connections.values().filter(|p| !p.is_choking).count();
        assert_eq!(torrent_state.num_unchoked as usize, actual_unchoked);
        assert_eq!(torrent_state.num_unchoked, 1);
    });
}

#[test]
fn unchoke_promotes_optimistic_unchoke_to_regular() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let torrent_state = state_ref.state().unwrap();

        torrent_state.config.max_unchoked = 5;

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);

        // Create a peer that was optimistically unchoked and has good throughput
        let opt_unchoked_peer = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[opt_unchoked_peer].peer_interested = true;
        connections[opt_unchoked_peer].is_choking = false;
        connections[opt_unchoked_peer].optimistically_unchoked = true;
        connections[opt_unchoked_peer]
            .network_stats
            .downloaded_in_last_round = 10000;
        torrent_state.num_unchoked += 1; // Track unchoked peer

        // Create some lower throughput peers
        for i in 0..3 {
            let key = connections.insert_established_with_key(|k| generate_peer(true, k));
            connections[key].peer_interested = true;
            connections[key].is_choking = true;
            connections[key].network_stats.downloaded_in_last_round = i * 1000;
        }

        // Verify initial state: 1 unchoked (optimistically)
        assert_eq!(torrent_state.num_unchoked, 1);

        // Recalculate unchokes
        torrent_state.recalculate_unchokes(&mut connections);

        // Optimistically unchoked peer should be promoted (no longer optimistically unchoked)
        assert!(!connections[opt_unchoked_peer].is_choking);
        assert!(!connections[opt_unchoked_peer].optimistically_unchoked);

        // The optimistic unchoke time scaler should be reset
        assert_eq!(torrent_state.ticks_to_recalc_optimistic_unchoke, 0);

        // Verify num_unchoked matches actual unchoked count
        let actual_unchoked = connections.values().filter(|p| !p.is_choking).count();
        assert_eq!(torrent_state.num_unchoked as usize, actual_unchoked);
        assert_eq!(torrent_state.num_unchoked, 4);
    });
}

#[test]
fn optimistic_unchoke_selection() {
    use std::time::Instant;

    let mut download_state = setup_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let torrent_state = state_ref.state().unwrap();

        torrent_state.config.max_unchoked = 10;

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);

        // Create choked interested peers with different last_optimistically_unchoked times
        let old_peer = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[old_peer].peer_interested = true;
        connections[old_peer].is_choking = true;
        connections[old_peer].last_optimistically_unchoked =
            Some(Instant::now() - std::time::Duration::from_secs(100));

        let recent_peer = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[recent_peer].peer_interested = true;
        connections[recent_peer].is_choking = true;
        connections[recent_peer].last_optimistically_unchoked =
            Some(Instant::now() - std::time::Duration::from_secs(10));

        let never_unchoked_peer =
            connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[never_unchoked_peer].peer_interested = true;
        connections[never_unchoked_peer].is_choking = true;
        connections[never_unchoked_peer].last_optimistically_unchoked = None;

        // Verify initial state: all choked
        assert_eq!(torrent_state.num_unchoked, 0);

        // Recalculate optimistic unchokes
        torrent_state.recalculate_optimistic_unchokes(&mut connections);

        // With max_unchoked = 10, num_opt_unchoked = max(1, 10/5) = 2
        // Both never_unchoked_peer and old_peer should be optimistically unchoked
        // (they have the longest wait times: infinity and 100 seconds)
        // Note: must be both optimistically_unchoked AND not choking (active)
        let num_actively_opt_unchoked = connections
            .values()
            .filter(|p| p.optimistically_unchoked && !p.is_choking)
            .count();

        assert_eq!(num_actively_opt_unchoked, 2);

        // The peers with longest wait should be selected and actually unchoked
        assert!(
            connections[old_peer].optimistically_unchoked && !connections[old_peer].is_choking,
            "Old peer should be optimistically unchoked and not choking"
        );
        assert!(
            connections[never_unchoked_peer].optimistically_unchoked
                && !connections[never_unchoked_peer].is_choking,
            "Never unchoked peer should be optimistically unchoked and not choking"
        );

        // Verify num_unchoked matches actual unchoked count
        let actual_unchoked = connections.values().filter(|p| !p.is_choking).count();
        assert_eq!(torrent_state.num_unchoked as usize, actual_unchoked);
        assert_eq!(torrent_state.num_unchoked, 2);
    });
}

#[test]
fn optimistic_unchoke_rotates_out_previous() {
    use std::time::Instant;

    let mut download_state = setup_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let torrent_state = state_ref.state().unwrap();

        torrent_state.config.max_unchoked = 5;

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);

        // Create a peer that's currently optimistically unchoked
        let current_opt = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[current_opt].peer_interested = true;
        connections[current_opt].is_choking = false;
        connections[current_opt].optimistically_unchoked = true;
        connections[current_opt].last_optimistically_unchoked =
            Some(Instant::now() - std::time::Duration::from_secs(5));
        torrent_state.num_unchoked += 1; // Track unchoked peer

        // Create a peer that has been waiting longer
        let waiting_peer = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[waiting_peer].peer_interested = true;
        connections[waiting_peer].is_choking = true;
        connections[waiting_peer].last_optimistically_unchoked =
            Some(Instant::now() - std::time::Duration::from_secs(100));

        // Verify initial state: 1 unchoked (optimistically)
        assert_eq!(torrent_state.num_unchoked, 1);

        // Recalculate optimistic unchokes
        torrent_state.recalculate_optimistic_unchokes(&mut connections);

        // With max_unchoked = 5, num_opt_unchoked = max(1, 5/5) = 1
        // The waiting peer should now be optimistically unchoked and not choking
        assert!(
            connections[waiting_peer].optimistically_unchoked
                && !connections[waiting_peer].is_choking
        );

        // Only 1 peer should be actively (not choked) optimistically unchoked
        let num_actively_opt_unchoked = connections
            .values()
            .filter(|p| p.optimistically_unchoked && !p.is_choking)
            .count();

        assert_eq!(num_actively_opt_unchoked, 1);

        // The current_opt should have been choked (rotated out)
        assert!(connections[current_opt].is_choking);

        // Verify num_unchoked matches actual unchoked count
        let actual_unchoked = connections.values().filter(|p| !p.is_choking).count();
        assert_eq!(torrent_state.num_unchoked as usize, actual_unchoked);
        assert_eq!(torrent_state.num_unchoked, 1);
    });
}

#[test]
fn optimistic_unchoke_ignores_non_interested_peers() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let torrent_state = state_ref.state().unwrap();

        torrent_state.config.max_unchoked = 5;

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);

        // Create a not-interested peer
        let not_interested = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[not_interested].peer_interested = false;
        connections[not_interested].is_choking = true;

        // Create an interested peer
        let interested = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[interested].peer_interested = true;
        connections[interested].is_choking = true;

        // Verify initial state: all choked
        assert_eq!(torrent_state.num_unchoked, 0);

        // Recalculate optimistic unchokes
        torrent_state.recalculate_optimistic_unchokes(&mut connections);

        // Only the interested peer should be optimistically unchoked
        assert!(!connections[not_interested].optimistically_unchoked);
        assert!(
            connections[interested].optimistically_unchoked && !connections[interested].is_choking
        );

        // Verify num_unchoked matches actual unchoked count
        let actual_unchoked = connections.values().filter(|p| !p.is_choking).count();
        assert_eq!(torrent_state.num_unchoked as usize, actual_unchoked);
        assert_eq!(torrent_state.num_unchoked, 1);
    });
}

#[test]
fn optimistic_unchoke_ignores_pending_disconnect_peers() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let torrent_state = state_ref.state().unwrap();

        torrent_state.config.max_unchoked = 5;

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);

        // Create a peer pending disconnect
        let pending = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[pending].peer_interested = true;
        connections[pending].is_choking = true;
        connections[pending].pending_disconnect = Some(DisconnectReason::Idle);

        // Create a healthy peer
        let healthy = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[healthy].peer_interested = true;
        connections[healthy].is_choking = true;

        // Verify initial state: all choked
        assert_eq!(torrent_state.num_unchoked, 0);

        // Recalculate optimistic unchokes
        torrent_state.recalculate_optimistic_unchokes(&mut connections);

        // Only the healthy peer should be optimistically unchoked
        assert!(!connections[pending].optimistically_unchoked);
        assert!(connections[healthy].optimistically_unchoked);

        // Verify num_unchoked matches actual unchoked count
        let actual_unchoked = connections.values().filter(|p| !p.is_choking).count();
        assert_eq!(torrent_state.num_unchoked as usize, actual_unchoked);
        assert_eq!(torrent_state.num_unchoked, 1);
    });
}

#[test]
fn unchoke_reserves_slots_for_optimistic() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let torrent_state = state_ref.state().unwrap();

        torrent_state.config.max_unchoked = 10;

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);

        // Create 15 interested peers with varying throughput - all start choked
        for i in 0..15 {
            let key = connections.insert_established_with_key(|k| generate_peer(true, k));
            connections[key].peer_interested = true;
            connections[key].is_choking = true;
            connections[key].network_stats.downloaded_in_last_round = i * 1000;
        }

        // Verify initial state: all choked
        assert_eq!(torrent_state.num_unchoked, 0);

        // Recalculate unchokes
        torrent_state.recalculate_unchokes(&mut connections);

        // With max_unchoked = 10:
        // - optimistic_slots = max(1, 10/5) = 2
        // - regular_slots = 10 - 2 = 8

        // Should have exactly 8 non-optimistically unchoked peers
        let regular_unchoked = connections
            .values()
            .filter(|p| !p.is_choking && !p.optimistically_unchoked)
            .count();

        assert_eq!(regular_unchoked, 8);
        assert_eq!(torrent_state.num_unchoked, 8);

        // Verify num_unchoked matches actual unchoked count
        let actual_unchoked = connections.values().filter(|p| !p.is_choking).count();
        assert_eq!(torrent_state.num_unchoked as usize, actual_unchoked);
    });
}

#[test]
fn optimistically_unchoked_disconnect_resets_timer() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        {
            let torrent_state = state_ref.state().unwrap();

            torrent_state.config.max_unchoked = 5;

            // A single peer that is optimistically unchoked
            connections[key].peer_interested = true;
            connections[key].is_choking = false;
            connections[key].optimistically_unchoked = true;
            torrent_state.num_unchoked += 1;
            assert!(torrent_state.ticks_to_recalc_optimistic_unchoke > 0);
        }

        let mut io = Io::new(
            BackloggedSubmissionQueue::new(MockSubmissionQueue),
            &torrent::Config::default(),
        );

        connections.disconnect(key, &mut io, &mut state_ref);

        {
            let torrent_state = state_ref.state().unwrap();
            assert_eq!(torrent_state.ticks_to_recalc_optimistic_unchoke, 0);
            assert_eq!(torrent_state.num_unchoked, 0);
        }
    });
}

// The connection ids of all scheduled but not yet completed socket closes
fn scheduled_closes(io: &Io<MockSubmissionQueue>) -> Vec<Option<ConnectionId>> {
    io.events
        .values()
        .filter_map(|event| match event.typ {
            EventType::Close {
                maybe_connection_idx,
            } => Some(maybe_connection_idx),
            _ => None,
        })
        .collect()
}

// The connection ids of all scheduled but not yet completed connects
fn scheduled_connects(io: &Io<MockSubmissionQueue>) -> Vec<ConnectionId> {
    io.events
        .values()
        .filter_map(|event| match event.typ {
            EventType::Connect { connection_idx, .. } => Some(connection_idx),
            _ => None,
        })
        .collect()
}

#[test]
fn established_connection_slot_is_kept_until_close_completes() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        let mut io = Io::new(
            BackloggedSubmissionQueue::new(MockSubmissionQueue),
            &torrent::Config::default(),
        );

        assert!(
            connections
                .disconnect(key, &mut io, &mut state_ref)
                .is_some()
        );
        assert_eq!(scheduled_closes(&io), vec![Some(key)]);
        // The slot is kept until the close completes so the socket can't be
        // closed twice and the peer can't be reconnected to in the meantime
        assert!(!connections.is_empty());

        // The connection itself is gone though, so completions arriving after the
        // disconnect can't end up operating on a peer whose socket is closing
        assert!(connections.established_mut(key).is_none());
        assert!(!connections.any_established());
        assert_eq!(connections.num_established(), 0);
        assert!(connections.fd(key).is_none());

        // Disconnecting again is a no-op, only a single close is ever scheduled
        assert!(
            connections
                .disconnect(key, &mut io, &mut state_ref)
                .is_none()
        );
        assert_eq!(scheduled_closes(&io), vec![Some(key)]);

        connections.remove_closed(key);
        assert!(connections.is_empty());
    });
}

#[test]
fn only_peers_marked_for_disconnect_are_disconnected() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let (mut event_tx, _event_rx) = event_q.split();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let marked = connections.insert_established_with_key(|k| generate_peer(true, k));
        let kept = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[marked].pending_disconnect = Some(DisconnectReason::Idle);
        let mut io = Io::new(
            BackloggedSubmissionQueue::new(MockSubmissionQueue),
            &torrent::Config::default(),
        );

        connections.execute_pending_disconnects(&mut io, &mut state_ref, &mut event_tx);

        assert_eq!(scheduled_closes(&io), vec![Some(marked)]);
        assert!(connections.established_mut(marked).is_none());
        assert!(connections.established_mut(kept).is_some());
        assert_eq!(connections.num_established(), 1);
    });
}

// The addresses reported by every `BadPeer` event sitting in the queue. Any
// other event is unexpected in these tests and fails loudly rather than being
// silently skipped over
#[track_caller]
fn bad_peer_addrs(event_rx: &mut Consumer<'_, TorrentEvent>) -> Vec<SocketAddr> {
    let mut addrs = Vec::new();
    while let Some(event) = event_rx.dequeue() {
        match event {
            TorrentEvent::BadPeer { peer_addr: ip } => addrs.push(ip),
            other => panic!("unexpected event emitted: {other:?}"),
        }
    }
    addrs
}

#[track_caller]
fn insert_established_at(connections: &mut ConnectionManager, addr: SocketAddr) -> ConnectionId {
    let conn_id = connections.insert_established_with_key(|k| generate_peer(true, k));
    connections[conn_id].peer_addr = addr;
    conn_id
}

#[track_caller]
fn mark_for_disconnect(
    connections: &mut ConnectionManager,
    addr: &str,
    reason: DisconnectReason,
) -> ConnectionId {
    let conn_id = insert_established_at(connections, addr.parse().unwrap());
    connections[conn_id].pending_disconnect = Some(reason);
    conn_id
}

// Peers disconnected for something that is their own fault are reported to the
// client so that it can stop trusting them
#[test]
fn disconnects_that_blame_the_peer_emit_bad_peer_event() {
    for (reason, addr) in [
        (
            DisconnectReason::ProtocolError("invalid piece message"),
            "127.0.0.1:6881",
        ),
        (DisconnectReason::InvalidMessage, "127.0.0.1:6882"),
        (DisconnectReason::BadPeer, "127.0.0.1:6883"),
    ] {
        let mut download_state = setup_test();
        let mut event_q = Queue::<TorrentEvent, 512>::new();
        rayon::in_place_scope(|_scope| {
            let mut state_ref = download_state.as_ref();
            let (mut event_tx, mut event_rx) = event_q.split();
            let mut connections = ConnectionManager::new(PeerId::generate(), 128);
            let described = reason.to_string();
            let conn_id = mark_for_disconnect(&mut connections, addr, reason);
            let mut io = Io::new(
                BackloggedSubmissionQueue::new(MockSubmissionQueue),
                &torrent::Config::default(),
            );

            connections.execute_pending_disconnects(&mut io, &mut state_ref, &mut event_tx);

            assert_eq!(
                bad_peer_addrs(&mut event_rx),
                vec![addr.parse().unwrap()],
                "\"{described}\" should be reported as a bad peer"
            );
            assert!(connections.established_mut(conn_id).is_none());
        });
    }
}

// Disconnecting for a reason that isn't the peer's fault must not get it
// blamed, it may well be a perfectly good peer to reconnect to later on
#[test]
fn disconnects_that_dont_blame_the_peer_emit_no_event() {
    for reason in [
        DisconnectReason::Idle,
        DisconnectReason::RedundantConnection,
    ] {
        let mut download_state = setup_test();
        let mut event_q = Queue::<TorrentEvent, 512>::new();
        rayon::in_place_scope(|_scope| {
            let mut state_ref = download_state.as_ref();
            let (mut event_tx, mut event_rx) = event_q.split();
            let mut connections = ConnectionManager::new(PeerId::generate(), 128);
            let described = reason.to_string();
            let conn_id = mark_for_disconnect(&mut connections, "127.0.0.1:6881", reason);
            let mut io = Io::new(
                BackloggedSubmissionQueue::new(MockSubmissionQueue),
                &torrent::Config::default(),
            );

            connections.execute_pending_disconnects(&mut io, &mut state_ref, &mut event_tx);

            assert!(
                bad_peer_addrs(&mut event_rx).is_empty(),
                "\"{described}\" should not be reported as a bad peer"
            );
            // The peer is still disconnected, it just isn't blamed for it
            assert!(connections.established_mut(conn_id).is_none());
            assert_eq!(scheduled_closes(&io), vec![Some(conn_id)]);
        });
    }
}

// A single pass may tear down several peers for different reasons. Only the
// blameworthy ones are reported and each event has to carry the address of the
// peer it actually refers to
#[test]
fn only_blameworthy_peers_of_a_mixed_batch_are_reported() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let (mut event_tx, mut event_rx) = event_q.split();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let lied = mark_for_disconnect(
            &mut connections,
            "127.0.0.1:1111",
            DisconnectReason::ProtocolError("invalid bitfield"),
        );
        let idle = mark_for_disconnect(&mut connections, "127.0.0.1:2222", DisconnectReason::Idle);
        let untrusted = mark_for_disconnect(
            &mut connections,
            "127.0.0.1:3333",
            DisconnectReason::BadPeer,
        );
        let kept = connections.insert_established_with_key(|k| generate_peer(true, k));
        let mut io = Io::new(
            BackloggedSubmissionQueue::new(MockSubmissionQueue),
            &torrent::Config::default(),
        );

        connections.execute_pending_disconnects(&mut io, &mut state_ref, &mut event_tx);

        // Connections are not iterated in insertion order
        let mut reported = bad_peer_addrs(&mut event_rx);
        reported.sort();
        assert_eq!(
            reported,
            vec![
                "127.0.0.1:1111".parse().unwrap(),
                "127.0.0.1:3333".parse().unwrap()
            ],
            "the idle peer should not be blamed, and each event carries its own peer address"
        );

        for disconnected in [lied, idle, untrusted] {
            assert!(connections.established_mut(disconnected).is_none());
        }
        assert!(connections.established_mut(kept).is_some());
        assert_eq!(connections.num_established(), 1);
    });
}

// A client that isn't draining its events fast enough must never keep a peer
// connected, the event is dropped instead
#[test]
fn bad_peer_is_disconnected_even_when_the_event_queue_is_full() {
    let mut download_state = setup_test();
    // The usable capacity of a heapless queue is N - 1, so this holds one event
    let mut event_q = Queue::<TorrentEvent, 2>::new();
    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let (mut event_tx, mut event_rx) = event_q.split();
        event_tx.enqueue(TorrentEvent::Paused).unwrap();
        assert!(!event_tx.ready(), "the queue should be full");

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let conn_id = mark_for_disconnect(
            &mut connections,
            "127.0.0.1:6881",
            DisconnectReason::BadPeer,
        );
        let mut io = Io::new(
            BackloggedSubmissionQueue::new(MockSubmissionQueue),
            &torrent::Config::default(),
        );

        connections.execute_pending_disconnects(&mut io, &mut state_ref, &mut event_tx);

        assert!(connections.established_mut(conn_id).is_none());
        assert_eq!(scheduled_closes(&io), vec![Some(conn_id)]);
        // The dropped event didn't displace the one that was already queued
        assert!(matches!(event_rx.dequeue(), Some(TorrentEvent::Paused)));
        assert!(event_rx.dequeue().is_none());
    });
}

// Every disconnect is counted under its own reason, so that a single
// disconnect is one increment on one series rather than being spread out over
// all of them
#[cfg(feature = "metrics")]
#[test]
fn disconnects_are_counted_per_reason() {
    use metrics::{Key, Label};
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use metrics_util::{CompositeKey, MetricKind};

    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let (mut event_tx, _event_rx) = event_q.split();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        for reason in [
            DisconnectReason::InvalidMessage,
            DisconnectReason::InvalidMessage,
            DisconnectReason::RedundantConnection,
        ] {
            mark_for_disconnect(&mut connections, "127.0.0.1:6881", reason);
        }
        let mut io = Io::new(
            BackloggedSubmissionQueue::new(MockSubmissionQueue),
            &torrent::Config::default(),
        );

        metrics::with_local_recorder(&recorder, || {
            connections.execute_pending_disconnects(&mut io, &mut state_ref, &mut event_tx);
        });
    });

    #[allow(clippy::mutable_key_type)]
    let metrics = snapshotter.snapshot().into_hashmap();
    let count_for = |reason: &'static str| {
        let key = CompositeKey::new(
            MetricKind::Counter,
            Key::from_parts("disconnects", vec![Label::new("reason", reason)]),
        );
        let Some((_, _, DebugValue::Counter(count))) = metrics.get(&key) else {
            panic!("no counter was recorded for reason {reason}");
        };
        *count
    };

    assert_eq!(count_for("invalid_message"), 2);
    assert_eq!(count_for("redundant_connection"), 1);
    // Reasons that never happened must not show up as series of their own
    assert_eq!(
        metrics.len(),
        2,
        "only the reasons that actually occurred should be recorded"
    );
}

#[test]
fn pending_connection_slot_is_kept_until_close_completes() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let mut io = Io::new(
            BackloggedSubmissionQueue::new(MockSubmissionQueue),
            &torrent::Config::default(),
        );

        let peer_addr: SocketAddrV4 = "127.0.0.1:6881".parse().unwrap();
        connections.maybe_connect_to_peer(peer_addr.into(), &mut io);
        let [key] = scheduled_connects(&io)[..] else {
            panic!("the peer should have a connect scheduled");
        };

        let addr = connections
            .disconnect(key, &mut io, &mut state_ref)
            .expect("connecting peer should be disconnected");
        assert_eq!(addr, SocketAddr::V4(peer_addr));
        assert_eq!(scheduled_closes(&io), vec![Some(key)]);
        assert!(!connections.is_empty());
        // The socket is gone so there is nothing left to rearm a handshake recv on
        assert!(connections.fd(key).is_none());

        // Reconnects are rejected until the socket has actually been closed
        connections.maybe_connect_to_peer(peer_addr.into(), &mut io);
        assert_eq!(scheduled_connects(&io), vec![key]);

        assert!(
            connections
                .disconnect(key, &mut io, &mut state_ref)
                .is_none()
        );
        connections.remove_closed(key);
        assert!(connections.is_empty());

        // ...and allowed again once the slot is freed
        connections.maybe_connect_to_peer(peer_addr.into(), &mut io);
        assert_eq!(scheduled_connects(&io).len(), 2);
    });
}

#[test]
fn completions_for_a_disconnected_pending_connection_are_ignored() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let info_hash = *state_ref.info_hash();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let mut io = Io::new(
            BackloggedSubmissionQueue::new(MockSubmissionQueue),
            &torrent::Config::default(),
        );

        let peer_addr: SocketAddrV4 = "127.0.0.1:6881".parse().unwrap();
        connections.maybe_connect_to_peer(peer_addr.into(), &mut io);
        let [key] = scheduled_connects(&io)[..] else {
            panic!("the peer should have a connect scheduled");
        };
        // Pausing and shutting down tears pending connections down without
        // waiting for their inflight operations to complete first
        connections.disconnect_all(&mut io, &mut state_ref);

        // So their completions may arrive afterwards and must be ignored
        connections.on_connect(key, info_hash, &mut io);
        connections.on_write(key, HANDSHAKE_SIZE, HANDSHAKE_SIZE, &mut io, &mut state_ref);
        // Dummy bid that isn't read by anything
        connections
            .on_read(key, Some(0), HANDSHAKE_SIZE, &mut io, &mut state_ref, scope)
            .unwrap();

        // None of which scheduled any further io for the connection
        assert_eq!(scheduled_closes(&io), vec![Some(key)]);
        assert_eq!(scheduled_connects(&io), vec![key]);

        connections.remove_closed(key);
        assert!(connections.is_empty());
    });
}

#[test]
fn rejected_incoming_connection_is_closed_without_being_tracked() {
    let download_state = setup_test();
    let mut io = Io::new(
        BackloggedSubmissionQueue::new(MockSubmissionQueue),
        &torrent::Config::default(),
    );
    // A cap of zero rejects every incoming connection
    let mut connections = ConnectionManager::new(PeerId::generate(), 0);

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (accepted, _) = listener.accept().unwrap();

    connections
        .on_accepted(accepted.into(), download_state.info_hash, &mut io)
        .unwrap();

    // The connection never entered the manager so its close carries no id
    assert!(connections.is_empty());
    assert_eq!(scheduled_closes(&io), vec![None]);
}

// Banning a peer tears down the connection it currently has and keeps it out
// for good, even after the slot of the closed connection has been freed
#[test]
fn banned_peer_is_disconnected_and_kept_out() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let mut io = Io::new(
            BackloggedSubmissionQueue::new(MockSubmissionQueue),
            &torrent::Config::default(),
        );

        let banned: SocketAddrV4 = "127.0.0.1:6881".parse().unwrap();
        let conn_id = insert_established_at(&mut connections, SocketAddr::V4(banned));

        connections.ban_peer(IpAddr::V4(*banned.ip()), &mut io, &mut state_ref);

        // The established connection is torn down like any other disconnect
        assert_eq!(scheduled_closes(&io), vec![Some(conn_id)]);
        assert!(connections.established_mut(conn_id).is_none());
        assert_eq!(connections.num_established(), 0);

        // Freeing the slot doesn't make the peer connectable again
        connections.remove_closed(conn_id);
        assert!(connections.is_empty());
        connections.maybe_connect_to_peer(banned.into(), &mut io);
        // Neither does showing up on another port, the ban is on the peer and
        // not on the address it happened to be reported on
        let same_peer_other_port: SocketAddrV4 = "127.0.0.1:51413".parse().unwrap();
        connections.maybe_connect_to_peer(same_peer_other_port.into(), &mut io);
        assert!(
            scheduled_connects(&io).is_empty(),
            "a banned peer should never be connected to again"
        );
        assert!(connections.is_empty());
    });
}

// The ban applies to connections the peer initiates as well, which is the case
// that matters most since those are the ones that can't be filtered out before
// a socket exists
#[test]
fn incoming_connection_from_a_banned_peer_is_rejected() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let info_hash = *state_ref.info_hash();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let mut io = Io::new(
            BackloggedSubmissionQueue::new(MockSubmissionQueue),
            &torrent::Config::default(),
        );

        // The peer is banned by the address it listens on, while the connection
        // it opens to us comes from an ephemeral port that is different every time
        let listening_addr: SocketAddrV4 = "127.0.0.1:6881".parse().unwrap();
        connections.ban_peer(IpAddr::V4(*listening_addr.ip()), &mut io, &mut state_ref);

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        assert_ne!(
            client.local_addr().unwrap().port(),
            listening_addr.port(),
            "the connection should come from an ephemeral port"
        );
        let (accepted, _) = listener.accept().unwrap();
        connections
            .on_accepted(accepted.into(), info_hash, &mut io)
            .unwrap();

        // Rejected before being tracked, so the close carries no connection id
        assert!(connections.is_empty());
        assert_eq!(scheduled_closes(&io), vec![None]);
    });
}

// Only the banned peer is affected, connections to everyone else are untouched
#[test]
fn banning_a_peer_leaves_other_connections_alone() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let mut io = Io::new(
            BackloggedSubmissionQueue::new(MockSubmissionQueue),
            &torrent::Config::default(),
        );

        // Both peers are connected to before either of them is banned
        let banned: SocketAddrV4 = "127.0.0.1:6881".parse().unwrap();
        let other: SocketAddrV4 = "127.0.0.2:6881".parse().unwrap();
        connections.maybe_connect_to_peer(banned.into(), &mut io);
        let [banned_conn] = scheduled_connects(&io)[..] else {
            panic!("the peer about to be banned should have a connect scheduled");
        };
        connections.maybe_connect_to_peer(other.into(), &mut io);
        let other_connects: Vec<_> = scheduled_connects(&io)
            .into_iter()
            .filter(|conn_id| *conn_id != banned_conn)
            .collect();
        let [other_conn] = other_connects[..] else {
            panic!("the other peer should have a connect scheduled");
        };
        assert_eq!(connections.total_connections(), 2);

        connections.ban_peer(IpAddr::V4(*banned.ip()), &mut io, &mut state_ref);

        // Only the banned peer is torn down
        assert_eq!(scheduled_closes(&io), vec![Some(banned_conn)]);
        assert!(connections.fd(banned_conn).is_none());
        // while the other one keeps its socket and is left to finish connecting
        assert!(connections.fd(other_conn).is_some());
        connections.remove_closed(banned_conn);
        assert_eq!(connections.total_connections(), 1);
        // and everyone that isn't banned can still be connected to. The banned
        // peer's connect event is still counted here, it lives until its cancel
        // completes, which never happens against a mocked submission queue
        let not_banned: SocketAddrV4 = "127.0.0.3:6881".parse().unwrap();
        let connects_before = scheduled_connects(&io).len();
        connections.maybe_connect_to_peer(not_banned.into(), &mut io);
        assert_eq!(
            scheduled_connects(&io).len(),
            connects_before + 1,
            "a peer that isn't banned should still be connected to"
        );
    });
}

// Bans show up in the disconnect metrics like every other teardown, and a
// connection that is already on its way out isn't counted a second time
#[cfg(feature = "metrics")]
#[test]
fn banning_a_peer_records_a_banned_disconnect() {
    use metrics::{Key, Label};
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use metrics_util::{CompositeKey, MetricKind};

    let mut download_state = setup_test();
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let mut io = Io::new(
            BackloggedSubmissionQueue::new(MockSubmissionQueue),
            &torrent::Config::default(),
        );

        let banned: SocketAddrV4 = "127.0.0.1:6881".parse().unwrap();
        let conn_id = insert_established_at(&mut connections, SocketAddr::V4(banned));

        metrics::with_local_recorder(&recorder, || {
            connections.ban_peer(IpAddr::V4(*banned.ip()), &mut io, &mut state_ref);
            // The second ban finds the connection closing, its teardown has
            // already been counted
            connections.ban_peer(IpAddr::V4(*banned.ip()), &mut io, &mut state_ref);
        });

        assert!(connections.established_mut(conn_id).is_none());
        assert_eq!(scheduled_closes(&io), vec![Some(conn_id)]);
    });

    let snapshot = snapshotter.snapshot();
    #[allow(clippy::mutable_key_type)]
    let metrics = snapshot.into_hashmap();
    let banned_disconnects = CompositeKey::new(
        MetricKind::Counter,
        Key::from_parts("disconnects", vec![Label::new("reason", "banned")]),
    );
    let Some((_, _, DebugValue::Counter(disconnects))) = metrics.get(&banned_disconnects) else {
        panic!("the ban should have been counted as a disconnect: {metrics:?}");
    };
    assert_eq!(*disconnects, 1);
}

// Unbanning lifts the ban so the peer can be connected to again, but it does
// not undo the disconnect the ban caused: the connection only comes back once
// the caller asks for it again
#[test]
fn unbanned_peer_can_be_connected_to_again() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let mut io = Io::new(
            BackloggedSubmissionQueue::new(MockSubmissionQueue),
            &torrent::Config::default(),
        );

        let peer: SocketAddrV4 = "127.0.0.1:6881".parse().unwrap();
        let conn_id = insert_established_at(&mut connections, SocketAddr::V4(peer));
        connections.ban_peer(IpAddr::V4(*peer.ip()), &mut io, &mut state_ref);
        connections.remove_closed(conn_id);
        connections.maybe_connect_to_peer(peer.into(), &mut io);
        assert!(
            scheduled_connects(&io).is_empty(),
            "the peer should still be banned"
        );

        connections.unban_peer(IpAddr::V4(*peer.ip()));

        // Lifting the ban doesn't reconnect on its own, the caller is the one
        // that decides when the peer is worth another connection
        assert!(connections.is_empty());
        assert!(scheduled_connects(&io).is_empty());

        connections.maybe_connect_to_peer(peer.into(), &mut io);
        assert_eq!(
            scheduled_connects(&io).len(),
            1,
            "an unbanned peer should be connectable again"
        );
        // Reported on another port it is still the same, no longer banned, peer
        let same_peer_other_port: SocketAddrV4 = "127.0.0.1:51413".parse().unwrap();
        connections.maybe_connect_to_peer(same_peer_other_port.into(), &mut io);
        assert_eq!(scheduled_connects(&io).len(), 2);
    });
}

// The lifted ban also applies to the connections the peer initiates, which
// arrive from an ephemeral port rather than the address that was unbanned. The
// very same connection attempt is rejected before the unban and kept after it
#[test]
fn incoming_connection_from_an_unbanned_peer_is_accepted() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let info_hash = *state_ref.info_hash();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let mut io = Io::new(
            BackloggedSubmissionQueue::new(MockSubmissionQueue),
            &torrent::Config::default(),
        );

        // Accepts a connection from the peer, which comes from an ephemeral port
        // rather than the address the ban is keyed on
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let listening_addr: SocketAddrV4 = "127.0.0.1:6881".parse().unwrap();
        let connect_to_us = || {
            let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
            assert_ne!(
                client.local_addr().unwrap().port(),
                listening_addr.port(),
                "the connection should come from an ephemeral port"
            );
            let (accepted, _) = listener.accept().unwrap();
            // The client end is kept alive for the duration of the test, a peer
            // that hung up would be rejected for reasons that have nothing to
            // do with the ban
            (accepted, client)
        };

        connections.ban_peer(IpAddr::V4(*listening_addr.ip()), &mut io, &mut state_ref);

        let (accepted, _banned_client) = connect_to_us();
        connections
            .on_accepted(accepted.into(), info_hash, &mut io)
            .unwrap();

        // Rejected before being tracked, so the close carries no connection id
        assert!(
            connections.is_empty(),
            "the banned peer should not have been let in"
        );
        assert_eq!(scheduled_closes(&io), vec![None]);

        connections.unban_peer(IpAddr::V4(*listening_addr.ip()));

        let (accepted, _unbanned_client) = connect_to_us();
        connections
            .on_accepted(accepted.into(), info_hash, &mut io)
            .unwrap();

        assert_eq!(connections.total_connections(), 1);
        assert_eq!(
            scheduled_closes(&io),
            vec![None],
            "the connection should have been kept now that the ban is lifted, \
             leaving only the close of the one rejected while banned"
        );
        // Kept and handshaked with like any other accepted connection
        let [write_event_id] = io
            .events
            .iter()
            .filter_map(|(event_id, event)| match event.typ {
                EventType::Write { .. } => Some(event_id),
                _ => None,
            })
            .collect::<Vec<_>>()[..]
        else {
            panic!("the accepted peer should have a handshake write scheduled");
        };
        // The write completion, which returns the buffer to the pool, is never
        // handled against a mocked submission queue so do it here
        let handshake_write = io.events.remove(write_event_id).unwrap();
        for buffer in handshake_write.buffers.into_iter().flatten() {
            io.write_pool.return_buffer(buffer);
        }
    });
}

// Only the given peer is unbanned, everyone else keeps the ban they were given
#[test]
fn unbanning_a_peer_leaves_other_bans_in_place() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let mut io = Io::new(
            BackloggedSubmissionQueue::new(MockSubmissionQueue),
            &torrent::Config::default(),
        );

        let unbanned: SocketAddrV4 = "127.0.0.1:6881".parse().unwrap();
        let still_banned: SocketAddrV4 = "127.0.0.2:6881".parse().unwrap();
        connections.ban_peer(IpAddr::V4(*unbanned.ip()), &mut io, &mut state_ref);
        connections.ban_peer(IpAddr::V4(*still_banned.ip()), &mut io, &mut state_ref);

        connections.unban_peer(IpAddr::V4(*unbanned.ip()));
        // Unbanning a peer that was never banned changes nothing either
        let never_banned: SocketAddrV4 = "127.0.0.3:6881".parse().unwrap();
        connections.unban_peer(IpAddr::V4(*never_banned.ip()));

        connections.maybe_connect_to_peer(still_banned.into(), &mut io);
        assert!(
            scheduled_connects(&io).is_empty(),
            "the peer that wasn't unbanned should still be banned"
        );
        connections.maybe_connect_to_peer(unbanned.into(), &mut io);
        connections.maybe_connect_to_peer(never_banned.into(), &mut io);
        assert_eq!(scheduled_connects(&io).len(), 2);
    });
}

// A handshake as it would arrive from a peer, advertising the fast extension
// (BEP 6) or not. The extension protocol is deliberately left unadvertised so
// that the only message queued up in response is the initial bitfield one.
fn peer_handshake(info_hash: [u8; 20], fast_ext: bool) -> [u8; HANDSHAKE_SIZE] {
    const PROTOCOL: &[u8] = b"BitTorrent protocol";
    let mut handshake = [0_u8; HANDSHAKE_SIZE];
    handshake[0] = PROTOCOL.len() as u8;
    handshake[1..20].copy_from_slice(PROTOCOL);
    if fast_ext {
        // Reserved byte 7, bit 0x04
        handshake[27] |= 0x04;
    }
    handshake[28..48].copy_from_slice(&info_hash);
    handshake[48..].copy_from_slice(b"-VT0000-abcdefghijkl");
    handshake
}

// Drives an incoming connection through a complete handshake and returns the
// messages that were queued up for the peer as a result
fn msgs_queued_after_handshake(
    download_state: &mut torrent::State,
    fast_ext: bool,
) -> Vec<PeerMessage> {
    msgs_queued_after_handshake_with_pipelined(download_state, fast_ext, &[])
}

// Same as above but with `pipelined` msgs arriving in the same recv as the
// handshake, which is what peers writing their handshake and bitfield in one
// go look like on the wire
fn msgs_queued_after_handshake_with_pipelined(
    download_state: &mut torrent::State,
    fast_ext: bool,
    pipelined: &[PeerMessage],
) -> Vec<PeerMessage> {
    let mut io = Io::new(
        BackloggedSubmissionQueue::new(MockSubmissionQueue),
        &torrent::Config::default(),
    );
    let mut connections = ConnectionManager::new(PeerId::generate(), 128);
    let info_hash = download_state.info_hash();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let _client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (accepted, _) = listener.accept().unwrap();
    connections
        .on_accepted(accepted.into(), info_hash, &mut io)
        .unwrap();

    let [(write_event_id, conn_id)] = io
        .events
        .iter()
        .filter_map(|(event_id, event)| match event.typ {
            EventType::Write { connection_idx, .. } => Some((event_id, connection_idx)),
            _ => None,
        })
        .collect::<Vec<_>>()[..]
    else {
        panic!("the accepted peer should have a handshake write scheduled");
    };
    // The event loop removes the event and returns the write buffers to the pool
    // when the completion is handled, so do the same here
    let handshake_write = io.events.remove(write_event_id).unwrap();
    for buffer in handshake_write.buffers.into_iter().flatten() {
        io.write_pool.return_buffer(buffer);
    }

    let mut recv_data = peer_handshake(info_hash, fast_ext).to_vec();
    for msg in pipelined {
        msg.encode(&mut recv_data);
    }

    let mut state_ref = download_state.as_ref();
    rayon::in_place_scope(|scope| {
        connections.on_write(
            conn_id,
            HANDSHAKE_SIZE,
            HANDSHAKE_SIZE,
            &mut io,
            &mut state_ref,
        );
        io.read_ring.fill(0, &recv_data);
        connections
            .on_read(
                conn_id,
                Some(0),
                recv_data.len(),
                &mut io,
                &mut state_ref,
                scope,
            )
            .unwrap();
    });

    assert_eq!(connections.num_established(), 1);
    assert_eq!(connections[conn_id].fast_ext, fast_ext);
    assert!(connections[conn_id].pending_disconnect.is_none());
    connections[conn_id].outgoing_msgs_buffer.clone()
}

#[test]
fn handshake_queues_bitfield_when_nothing_is_downloaded() {
    let mut download_state = setup_test();
    let num_pieces = download_state.as_ref().state().unwrap().num_pieces();

    assert_eq!(
        msgs_queued_after_handshake(&mut download_state, true),
        vec![PeerMessage::HaveNone]
    );
    // HaveNone is a fast extension message, peers without it must be sent an
    // ordinary (empty) bitfield instead
    assert_eq!(
        msgs_queued_after_handshake(&mut download_state, false),
        vec![PeerMessage::Bitfield(
            bitvec::bitvec!(u8, bitvec::order::Msb0; 0; num_pieces)
        )]
    );
}

#[test]
fn handshake_queues_bitfield_when_partially_completed() {
    let mut download_state = setup_test();
    let num_pieces = download_state.as_ref().state().unwrap().num_pieces();
    {
        // Piece 2 downloaded and hash verified, piece 5 still awaiting its hash
        // check so it must not be announced
        let mut state_ref = download_state.as_ref();
        let piece_selector = &mut state_ref.state().unwrap().piece_selector;
        receive_piece(piece_selector, 2);
        piece_selector.mark_complete(2);
        receive_piece(piece_selector, 5);
    }

    let mut expected = bitvec::bitvec!(u8, bitvec::order::Msb0; 0; num_pieces);
    expected.set(2, true);
    // A partial bitfield is sent as is regardless of the fast extension
    for fast_ext in [true, false] {
        assert_eq!(
            msgs_queued_after_handshake(&mut download_state, fast_ext),
            vec![PeerMessage::Bitfield(expected.clone())]
        );
    }
}

#[test]
fn handshake_queues_bitfield_when_seeding() {
    let mut download_state = setup_seeding_test();
    let num_pieces = download_state.as_ref().state().unwrap().num_pieces();

    assert_eq!(
        msgs_queued_after_handshake(&mut download_state, true),
        vec![PeerMessage::HaveAll]
    );
    // HaveAll is a fast extension message, peers without it must be sent a
    // full bitfield instead
    assert_eq!(
        msgs_queued_after_handshake(&mut download_state, false),
        vec![PeerMessage::Bitfield(
            bitvec::bitvec!(u8, bitvec::order::Msb0; 1; num_pieces)
        )]
    );
}

#[test]
fn handshake_queues_no_bitfield_without_metadata() {
    let (mut download_state, _metadata) = setup_uninitialized_test();

    // Without metadata the piece count is unknown so no bitfield can be built,
    // fast extension peers are told we have nothing and the rest are sent
    // nothing at all
    assert_eq!(
        msgs_queued_after_handshake(&mut download_state, true),
        vec![PeerMessage::HaveNone]
    );
    assert!(msgs_queued_after_handshake(&mut download_state, false).is_empty());
}

#[test]
fn handshake_bitfield_is_queued_before_pipelined_msgs_are_handled() {
    let mut download_state = setup_test();

    // Peers commonly write their bitfield in the same segment as the handshake,
    // and replying to it queues up messages of our own
    let msgs = msgs_queued_after_handshake_with_pipelined(
        &mut download_state,
        true,
        &[PeerMessage::HaveAll],
    );

    // Which must not jump ahead of the bitfield, it is only ever sent as the
    // first message (BEP 3/6)
    assert_eq!(msgs.first(), Some(&PeerMessage::HaveNone));
    // The pipelined message is still handled
    assert!(
        msgs.contains(&PeerMessage::Interested),
        "expected an interested reply to the pipelined HaveAll, got {msgs:?}"
    );
}

#[test]
fn upload_only_field_in_extended_handshake() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        let metadata_size = state_ref
            .metadata()
            .unwrap()
            .construct_info()
            .encode()
            .len() as i64;

        // Peer hasn't declared upload_only yet
        assert!(!connections[key].is_upload_only);

        // Simulate receiving extended handshake with upload_only field set to 1
        let mut handshake = std::collections::BTreeMap::new();
        let m: std::collections::BTreeMap<&str, u8> = [("ut_metadata", 1u8)].into_iter().collect();
        handshake.insert("m", bt_bencode::to_value(&m).unwrap());
        handshake.insert("upload_only", bt_bencode::to_value(&1i64).unwrap());
        // Needed for ut_metadata
        handshake.insert(
            "metadata_size",
            bt_bencode::to_value(dbg!(&metadata_size)).unwrap(),
        );

        let handshake_data = bt_bencode::to_vec(&handshake).unwrap();
        connections[key].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: handshake_data.into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Peer should now be marked as upload_only based on handshake field
        assert!(connections[key].is_upload_only);

        // Test with upload_only = 0
        let key2 = connections.insert_established_with_key(|k| generate_peer(true, k));
        let mut handshake2 = std::collections::BTreeMap::new();
        let m2: std::collections::BTreeMap<&str, u8> = [("ut_metadata", 1u8)].into_iter().collect();
        handshake2.insert("m", bt_bencode::to_value(&m2).unwrap());
        handshake2.insert("upload_only", bt_bencode::to_value(&0i64).unwrap());
        // Needed for ut_metadata
        handshake2.insert(
            "metadata_size",
            bt_bencode::to_value(dbg!(&metadata_size)).unwrap(),
        );

        let handshake_data2 = bt_bencode::to_vec(&handshake2).unwrap();
        connections[key2].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: handshake_data2.into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        assert!(!connections[key2].is_upload_only);
    });
}

#[test]
fn upload_only_extension_message_received() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));

        // Peer hasn't declared upload_only yet
        assert!(!connections[key].is_upload_only);

        // Simulate receiving extended handshake with upload_only extension enabled
        let mut handshake = std::collections::BTreeMap::new();
        // 3 explicitly does not match our implementations extension id for it
        let m: std::collections::BTreeMap<&str, u8> = [("upload_only", 3u8)].into_iter().collect();
        handshake.insert("m", bt_bencode::to_value(&m).unwrap());

        let handshake_data = bt_bencode::to_vec(&handshake).unwrap();
        connections[key].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: handshake_data.into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Test receiving upload_only extension message (value = 1)
        let upload_only_msg = [1_u8].as_slice();
        connections[key].handle_message(
            PeerMessage::Extended {
                id: 2, // ID for upload_only extension
                data: upload_only_msg.into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        assert!(connections[key].is_upload_only);

        // Test receiving upload_only = 0 (peer is no longer upload only)
        let upload_only_msg = [0_u8].as_slice();
        connections[key].handle_message(
            PeerMessage::Extended {
                id: 2,
                data: upload_only_msg.into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        assert!(!connections[key].is_upload_only);
    });
}

#[test]
fn upload_only_extension_message_sent_on_torrent_complete() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        let other_peer = connections.insert_established_with_key(|k| generate_peer(true, k));
        // Doesn't support the extension
        let third_peer = connections.insert_established_with_key(|k| generate_peer(true, k));

        // Set up extension support
        let mut handshake = std::collections::BTreeMap::new();
        let m: std::collections::BTreeMap<&str, u8> = [("upload_only", 3u8)].into_iter().collect();
        handshake.insert("m", bt_bencode::to_value(&m).unwrap());
        let handshake_data = bt_bencode::to_vec(&handshake).unwrap();
        connections[key].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: handshake_data.into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        let mut handshake = std::collections::BTreeMap::new();
        let m: std::collections::BTreeMap<&str, u8> = [("upload_only", 3u8)].into_iter().collect();
        handshake.insert("m", bt_bencode::to_value(&m).unwrap());
        let handshake_data = bt_bencode::to_vec(&handshake).unwrap();
        connections[other_peer].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: handshake_data.into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        connections[key].outgoing_msgs_buffer.clear();

        // Note that the peer is marked as upload only with this message
        connections[key].handle_message(
            PeerMessage::HaveAll,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        let torrent_state = state_ref.state().unwrap();
        let num_pieces = torrent_state.num_pieces();

        // Download all pieces to complete the torrent
        for _i in 0..num_pieces {
            let torrent_state = state_ref.state().unwrap();
            let index = request_next_piece(&mut connections[key], torrent_state).unwrap();

            // Complete the piece
            connections[key].handle_message(
                PeerMessage::Piece {
                    index,
                    begin: 0,
                    data: vec![3; SUBPIECE_SIZE as usize].into(),
                },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
            connections[key].handle_message(
                PeerMessage::Piece {
                    index,
                    begin: SUBPIECE_SIZE,
                    data: vec![3; SUBPIECE_SIZE as usize].into(),
                },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
        }

        let torrent_state = state_ref.state().unwrap();
        std::thread::sleep(Duration::from_millis(100));
        simulate_disk_write_completion(
            torrent_state,
            &mut pending_disk_operations,
            &mut connections,
            &mut event_tx,
            &[0, 1, 2, 3, 4, 5, 6, 7],
        );
        assert!(torrent_state.is_complete);

        // Should have sent upload_only extension message with value 1
        let has_upload_only_msg = connections[key].outgoing_msgs_buffer.iter_mut().any(|msg| {
            if let PeerMessage::Extended { id: 3, data } = msg {
                data.len() == 1 && data.get_u8() == 1
            } else {
                false
            }
        });
        dbg!(&connections[key].outgoing_msgs_buffer);
        assert!(
            has_upload_only_msg,
            "Should send upload_only extension message when torrent completes"
        );
        let has_upload_only_msg =
            connections[other_peer]
                .outgoing_msgs_buffer
                .iter_mut()
                .any(|msg| {
                    if let PeerMessage::Extended { id: 3, data } = msg {
                        data.len() == 1 && data.get_u8() == 1
                    } else {
                        false
                    }
                });
        assert!(
            has_upload_only_msg,
            "Should send upload_only extension message when torrent completes"
        );
        let has_upload_only_msg =
            connections[third_peer]
                .outgoing_msgs_buffer
                .iter_mut()
                .any(|msg| {
                    if let PeerMessage::Extended { id: 3, data } = msg {
                        data.len() == 1 && data.get_u8() == 1
                    } else {
                        false
                    }
                });
        assert!(
            !has_upload_only_msg,
            "Should not send upload_only extension message to peer that doesn't support it"
        );
    });
}

#[test]
fn redundant_connection_disconnect_both_upload_only() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));

        // HaveAll automatically marks peer as upload_only
        connections[key].handle_message(
            PeerMessage::HaveAll,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key].is_upload_only);

        let torrent_state = state_ref.state().unwrap();
        let num_pieces = torrent_state.num_pieces();

        // Download all pieces to complete the torrent
        for _i in 0..num_pieces {
            let torrent_state = state_ref.state().unwrap();
            let index = request_next_piece(&mut connections[key], torrent_state).unwrap();

            // Complete the piece
            connections[key].handle_message(
                PeerMessage::Piece {
                    index,
                    begin: 0,
                    data: vec![3; SUBPIECE_SIZE as usize].into(),
                },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
            connections[key].handle_message(
                PeerMessage::Piece {
                    index,
                    begin: SUBPIECE_SIZE,
                    data: vec![3; SUBPIECE_SIZE as usize].into(),
                },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
        }

        let torrent_state = state_ref.state().unwrap();
        std::thread::sleep(Duration::from_millis(100));
        simulate_disk_write_completion(
            torrent_state,
            &mut pending_disk_operations,
            &mut connections,
            &mut event_tx,
            &[0, 1, 2, 3, 4, 5, 6, 7],
        );

        // Both sides are upload only, should have pending disconnect
        assert!(
            connections[key].pending_disconnect.is_some(),
            "Should disconnect when both sides are upload only"
        );
        assert!(
            matches!(
                connections[key].pending_disconnect,
                Some(DisconnectReason::RedundantConnection)
            ),
            "Disconnect reason should be RedundantConnection"
        );
    });
}

#[test]
fn no_disconnect_when_peer_not_upload_only() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));

        connections[key].handle_message(
            PeerMessage::HaveAll,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // simulate it's not upload_only
        connections[key].is_upload_only = false;

        let torrent_state = state_ref.state().unwrap();
        let num_pieces = torrent_state.num_pieces();

        // Download all pieces to complete the torrent
        for _i in 0..num_pieces {
            let torrent_state = state_ref.state().unwrap();
            let index = request_next_piece(&mut connections[key], torrent_state).unwrap();

            // Complete the piece
            connections[key].handle_message(
                PeerMessage::Piece {
                    index,
                    begin: 0,
                    data: vec![3; SUBPIECE_SIZE as usize].into(),
                },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
            connections[key].handle_message(
                PeerMessage::Piece {
                    index,
                    begin: SUBPIECE_SIZE,
                    data: vec![3; SUBPIECE_SIZE as usize].into(),
                },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
        }

        let torrent_state = state_ref.state().unwrap();
        std::thread::sleep(Duration::from_millis(100));
        simulate_disk_write_completion(
            torrent_state,
            &mut pending_disk_operations,
            &mut connections,
            &mut event_tx,
            &[0, 1, 2, 3, 4, 5, 6, 7],
        );

        // Peer is not upload only, so we should NOT disconnect (they might want to download from us)
        assert!(
            connections[key].pending_disconnect.is_none(),
            "Should NOT disconnect when peer is not upload only (they might download from us)"
        );
    });
}

#[test]
fn disconnect_upload_only_peer_when_no_longer_interesting() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        let key_b = connections.insert_established_with_key(|k| generate_peer(true, k));

        // key_a is upload only (via HaveAll) and has all pieces
        connections[key_a].handle_message(
            PeerMessage::HaveAll,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key_a].is_upload_only);

        // key_b has all pieces but sent bitfield (not all set initially)
        let torrent_state = state_ref.state().unwrap();
        let num_pieces = torrent_state.num_pieces();
        let mut field = bitvec::bitvec!(u8, bitvec::order::Msb0; 1; num_pieces);
        field.set(0, false);
        connections[key_b].handle_message(
            PeerMessage::Bitfield(field),
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(!connections[key_b].is_upload_only);

        // Now send Have for piece 0 to key_b
        connections[key_b].handle_message(
            PeerMessage::Have { index: 0 },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Download a piece from key_b to make progress
        let torrent_state = state_ref.state().unwrap();
        let index = request_next_piece(&mut connections[key_b], torrent_state).unwrap();

        connections[key_b].handle_message(
            PeerMessage::Piece {
                index,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key_b].handle_message(
            PeerMessage::Piece {
                index,
                begin: SUBPIECE_SIZE,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        let torrent_state = state_ref.state().unwrap();
        std::thread::sleep(Duration::from_millis(100));
        simulate_disk_write_completion(
            torrent_state,
            &mut pending_disk_operations,
            &mut connections,
            &mut event_tx,
            &[index],
        );

        // We're still interested in both peers, so no disconnect yet
        assert!(connections[key_a].pending_disconnect.is_none());
        assert!(connections[key_b].pending_disconnect.is_none());

        // Now complete all remaining pieces
        let torrent_state = state_ref.state().unwrap();
        let num_pieces = torrent_state.num_pieces();
        let mut expected_pieces = Vec::new();
        for _i in 0..(num_pieces - 1) {
            let torrent_state = state_ref.state().unwrap();
            let index = request_next_piece(&mut connections[key_b], torrent_state);

            if index.is_none() {
                break;
            }
            let index = index.unwrap();
            expected_pieces.push(index);

            connections[key_b].handle_message(
                PeerMessage::Piece {
                    index,
                    begin: 0,
                    data: vec![3; SUBPIECE_SIZE as usize].into(),
                },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
            connections[key_b].handle_message(
                PeerMessage::Piece {
                    index,
                    begin: SUBPIECE_SIZE,
                    data: vec![3; SUBPIECE_SIZE as usize].into(),
                },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
        }

        let torrent_state = state_ref.state().unwrap();
        std::thread::sleep(Duration::from_millis(100));
        simulate_disk_write_completion(
            torrent_state,
            &mut pending_disk_operations,
            &mut connections,
            &mut event_tx,
            &expected_pieces,
        );
        assert!(torrent_state.is_complete);
        assert!(!connections[key_a].is_interesting);
        // key_a is upload only and we're no longer interested
        // but we're also upload only now, so it should disconnect
        assert!(
            connections[key_a].pending_disconnect.is_some(),
            "Should disconnect upload_only peer when both sides are upload only"
        );
        assert!(
            matches!(
                connections[key_a].pending_disconnect,
                Some(DisconnectReason::RedundantConnection)
            ),
            "Disconnect reason should be RedundantConnection"
        );

        assert!(!connections[key_b].is_interesting);
        // key_b is not upload only, so we keep the connection (they might download from us)
        assert!(
            connections[key_b].pending_disconnect.is_none(),
            "Should NOT disconnect non-upload_only peer"
        );
    });
}

#[test]
fn seeding_round_robin_rotation_after_quota() {
    let mut download_state = setup_seeding_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let torrent_state = state_ref.state().unwrap();

        // Verify we're in seeding mode
        assert!(torrent_state.is_complete);

        torrent_state.config.max_unchoked = 3;

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);

        // Create 3 interested peers
        let peer_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[peer_a].peer_interested = true;

        let peer_b = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[peer_b].peer_interested = true;

        let peer_c = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[peer_c].peer_interested = true;

        // Unchoke peer A manually and set it up as having completed its quota
        connections[peer_a].is_choking = false;
        connections[peer_a].last_unchoked = Some(Instant::now() - Duration::from_secs(90)); // 1.5 minutes ago
        torrent_state.num_unchoked = 1;

        // Calculate quota: piece_length * SEEDING_PIECE_QUOTA
        // piece_length = SUBPIECE_SIZE * 2 = 32768
        // quota = 32768 * 20 = 655360 bytes
        let piece_length = torrent_state.piece_selector.avg_piece_length();
        let quota_bytes = (piece_length * 20) as u64; // SEEDING_PIECE_QUOTA = 20

        // Set peer A as having uploaded more than quota
        connections[peer_a].network_stats.upload_since_unchoked = quota_bytes + 100_000;
        connections[peer_a].network_stats.uploaded_in_last_round = 50_000;

        // Peers B and C have never been unchoked
        assert!(connections[peer_b].is_choking);
        assert!(connections[peer_c].is_choking);
        assert_eq!(connections[peer_b].last_unchoked, None);
        assert_eq!(connections[peer_c].last_unchoked, None);

        // Recalculate unchokes
        torrent_state.recalculate_unchokes(&mut connections);

        // Peer A should now be choked (completed quota)
        assert!(
            connections[peer_a].is_choking,
            "Peer A should be choked after completing quota"
        );

        // At least one of peers B or C should be unchoked
        let b_unchoked = !connections[peer_b].is_choking;
        let c_unchoked = !connections[peer_c].is_choking;
        assert!(
            b_unchoked && c_unchoked,
            "Both of peers B or C should be unchoked"
        );

        // Verify num_unchoked is consistent
        let actual_unchoked = connections.values().filter(|p| !p.is_choking).count();
        assert_eq!(torrent_state.num_unchoked as usize, actual_unchoked);
        assert_eq!(torrent_state.num_unchoked as usize, 2);
    });
}

#[test]
fn incoming_keepalive_updates_last_seen() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));

        // Fake that this peer hasn't been seen in a while
        connections[key].last_seen = Instant::now() - Duration::from_secs(60);
        assert!(connections[key].last_seen.elapsed() >= Duration::from_secs(59));

        connections[key].handle_message(
            PeerMessage::KeepAlive,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // last_seen should have been refreshed
        assert!(connections[key].last_seen.elapsed() < Duration::from_millis(50));
        // No disconnect should be pending
        assert!(connections[key].pending_disconnect.is_none());
    });
}

#[test]
fn keepalive_not_sent_before_100s_elapsed() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));

        // Freshly created connection - last_keepalive_sent is now
        tick(
            &Duration::from_secs(1),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );

        assert!(
            !connections[key]
                .outgoing_msgs_buffer
                .contains(&PeerMessage::KeepAlive),
            "Should not send keepalive right after connecting"
        );

        // Simulate 50 seconds elapsed - still under the 100s threshold
        connections[key].last_keepalive_sent = Instant::now() - Duration::from_secs(50);
        tick(
            &Duration::from_secs(1),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );

        assert!(
            !connections[key]
                .outgoing_msgs_buffer
                .contains(&PeerMessage::KeepAlive),
            "Should not send keepalive before 100s threshold"
        );
    });
}

#[test]
fn keepalive_sent_after_100s_elapsed() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));

        // Simulate 101 seconds since last keepalive
        connections[key].last_keepalive_sent = Instant::now() - Duration::from_secs(101);

        tick(
            &Duration::from_secs(1),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );
        assert!(connections[key].last_keepalive_sent.elapsed() < Duration::from_millis(50));
        assert!(
            connections[key]
                .outgoing_msgs_buffer
                .contains(&PeerMessage::KeepAlive),
            "Should send keepalive after 100s of inactivity"
        );

        // last_keepalive_sent should have been refreshed, so a second tick won't spam another
        connections[key].outgoing_msgs_buffer.clear();
        tick(
            &Duration::from_secs(1),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );

        assert!(
            !connections[key]
                .outgoing_msgs_buffer
                .contains(&PeerMessage::KeepAlive),
            "Should not send a second keepalive immediately after the first"
        );
    });
}

#[test]
fn seeding_quota_not_met_keeps_unchoked() {
    let mut download_state = setup_seeding_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let torrent_state = state_ref.state().unwrap();

        // Verify we're in seeding mode
        assert!(torrent_state.is_complete);

        torrent_state.config.max_unchoked = 3;

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);

        // Create 3 interested peers
        let peer_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[peer_a].peer_interested = true;

        let peer_b = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[peer_b].peer_interested = true;

        let peer_c = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[peer_c].peer_interested = true;

        // Unchoke peer A manually
        connections[peer_a].is_choking = false;
        connections[peer_a].last_unchoked = Some(Instant::now() - Duration::from_secs(90)); // 1.5 minutes ago
        torrent_state.num_unchoked = 1;

        // Calculate quota
        let piece_length = torrent_state.piece_selector.avg_piece_length();
        let quota_bytes = (piece_length * 20) as u64; // SEEDING_PIECE_QUOTA = 20

        // Set peer A as having uploaded LESS than quota (only half)
        connections[peer_a].network_stats.upload_since_unchoked = quota_bytes / 2;
        connections[peer_a].network_stats.uploaded_in_last_round = 50_000;

        // Recalculate unchokes
        torrent_state.recalculate_unchokes(&mut connections);

        // Peer A should remain unchoked (quota not met)
        assert!(
            !connections[peer_a].is_choking,
            "Peer A should remain unchoked since quota not met"
        );

        // Verify num_unchoked is consistent
        let actual_unchoked = connections.values().filter(|p| !p.is_choking).count();
        assert_eq!(torrent_state.num_unchoked as usize, actual_unchoked);
    });
}

#[test]
fn seeding_time_threshold_not_met_keeps_unchoked() {
    let mut download_state = setup_seeding_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let torrent_state = state_ref.state().unwrap();

        // Verify we're in seeding mode
        assert!(torrent_state.is_complete);

        torrent_state.config.max_unchoked = 3;

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);

        // Create 3 interested peers
        let peer_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[peer_a].peer_interested = true;

        let peer_b = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[peer_b].peer_interested = true;

        let peer_c = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[peer_c].peer_interested = true;

        // Unchoke peer A manually but only 30 seconds ago (< 1 minute)
        connections[peer_a].is_choking = false;
        connections[peer_a].last_unchoked = Some(Instant::now() - Duration::from_secs(30));
        torrent_state.num_unchoked = 1;

        // Calculate quota
        let piece_length = torrent_state.piece_selector.avg_piece_length();
        let quota_bytes = (piece_length * 20) as u64; // SEEDING_PIECE_QUOTA = 20

        // Set peer A as having uploaded MORE than quota, but not enough time has passed
        connections[peer_a].network_stats.upload_since_unchoked = quota_bytes + 100_000;
        connections[peer_a].network_stats.uploaded_in_last_round = 50_000;

        // Recalculate unchokes
        torrent_state.recalculate_unchokes(&mut connections);

        // Peer A should remain unchoked (time threshold not met)
        assert!(
            !connections[peer_a].is_choking,
            "Peer A should remain unchoked since time threshold (1 minute) not met"
        );

        // Verify num_unchoked is consistent
        let actual_unchoked = connections.values().filter(|p| !p.is_choking).count();
        assert_eq!(torrent_state.num_unchoked as usize, actual_unchoked);
    });
}

#[test]
fn extension_handshake_with_upload_only_and_ut_metadata() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key].extended_extension = true;

        let expected_size = state_ref
            .metadata()
            .unwrap()
            .construct_info()
            .encode()
            .len();

        // Simulate a libtorrent-based peer (e.g. qBittorrent)
        // libtorrent currently assigns: upload_only=3, ut_metadata=2, ut_holepunch=4
        // Bencode dicts are sorted alphabetically, so the order is:
        //   upload_only (id=3) -> ut_holepunch (id=4) -> ut_metadata (id=2) -> ut_pex (id=1)
        let mut handshake = std::collections::BTreeMap::new();
        let m: std::collections::BTreeMap<&str, u8> = [
            ("upload_only", 3u8),
            ("ut_holepunch", 4u8),
            ("ut_metadata", 2u8),
            ("ut_pex", 1u8),
        ]
        .into_iter()
        .collect();
        handshake.insert("m", bt_bencode::to_value(&m).unwrap());
        handshake.insert(
            "metadata_size",
            bt_bencode::to_value(&expected_size).unwrap(),
        );

        let handshake_data = bt_bencode::to_vec(&handshake).unwrap();
        connections[key].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: handshake_data.into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        assert!(
            connections[key].pending_disconnect.is_none(),
            "Should not disconnect"
        );

        // Both our extensions (ut_metadata = 1, upload_only = 2) should be initialized
        assert!(
            connections[key].extensions.contains_key(&2),
            "upload_only extension (our ID=2) should be initialized"
        );
        assert!(
            connections[key].extensions.contains_key(&1),
            "ut_metadata extension (our ID=1) should be initialized, \
             but gets skipped because the peer's ut_metadata ID (2) \
             collides with our internal upload_only ID (2) in the extensions map"
        );
    });
}

#[test]
fn seeding_quota_complete_peers_deprioritized() {
    let mut download_state = setup_seeding_test();

    rayon::in_place_scope(|_scope| {
        let mut state_ref = download_state.as_ref();
        let torrent_state = state_ref.state().unwrap();

        // Verify we're in seeding mode
        assert!(torrent_state.is_complete);

        // Set max_unchoked to 2 so we have limited slots
        torrent_state.config.max_unchoked = 3;

        let mut connections = ConnectionManager::new(PeerId::generate(), 128);

        // Calculate quota
        let piece_length = torrent_state.piece_selector.avg_piece_length();
        let quota_bytes = (piece_length * 20) as u64; // SEEDING_PIECE_QUOTA = 20

        // Create peer A and B - both unchoked and have completed their quota
        let peer_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[peer_a].peer_interested = true;
        connections[peer_a].is_choking = false;
        connections[peer_a].last_unchoked = Some(Instant::now() - Duration::from_secs(90));
        connections[peer_a].network_stats.upload_since_unchoked = quota_bytes + 100_000;
        connections[peer_a].network_stats.uploaded_in_last_round = 50_000;

        let peer_b = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[peer_b].peer_interested = true;
        connections[peer_b].is_choking = false;
        connections[peer_b].last_unchoked = Some(Instant::now() - Duration::from_secs(120));
        connections[peer_b].network_stats.upload_since_unchoked = quota_bytes + 80_000;
        connections[peer_b].network_stats.uploaded_in_last_round = 30_000;

        torrent_state.num_unchoked = 2;

        // Create peer C and D - never been unchoked
        let peer_c = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[peer_c].peer_interested = true;

        let peer_d = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[peer_d].peer_interested = true;

        // Verify initial state: 2 unchoked (A and B, both quota complete)
        assert_eq!(torrent_state.num_unchoked, 2);

        // Recalculate unchokes with max_unchoked = 3
        // With optimistic unchoke slots (3/5 = 0, max(1, 0) = 1), we have 2 regular slots
        torrent_state.recalculate_unchokes(&mut connections);

        // Peers A and B (quota complete) should be choked
        // Peers C and/or D (never unchoked) should be unchoked
        let a_choked = connections[peer_a].is_choking;
        let b_choked = connections[peer_b].is_choking;
        let c_unchoked = !connections[peer_c].is_choking;
        let d_unchoked = !connections[peer_d].is_choking;

        // At least one of the quota-complete peers should be choked
        assert!(
            a_choked && b_choked,
            "Both quota-complete peer (A and B) should be choked"
        );

        // At least one of the never-unchoked peers should be unchoked
        assert!(
            c_unchoked && d_unchoked,
            "Both never-unchoked peer (C and D) should be unchoked"
        );

        // Verify num_unchoked is consistent
        let actual_unchoked = connections.values().filter(|p| !p.is_choking).count();
        assert_eq!(torrent_state.num_unchoked as usize, actual_unchoked);
        assert_eq!(torrent_state.num_unchoked as usize, 2);
    });
}

#[test]
fn request_rejected_when_begin_plus_length_exceeds_piece_len() {
    // piece_length = SUBPIECE_SIZE * 2 in the seeding test setup
    let mut download_state = setup_seeding_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        state_ref.state().unwrap().disk_read_pool.stop_tracking();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));

        // Setup: peer has no pieces and is interested
        connections[key].handle_message(
            PeerMessage::HaveNone,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].handle_message(
            PeerMessage::Interested,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Valid request: begin=0, length=SUBPIECE_SIZE within piece_len (SUBPIECE_SIZE * 2)
        connections[key].handle_message(
            PeerMessage::Request {
                index: 0,
                begin: 0,
                length: SUBPIECE_SIZE,
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // Should trigger disk reads (valid request accepted)
        assert!(
            !pending_disk_operations.is_empty(),
            "Valid request should queue disk operations"
        );

        pending_disk_operations.clear();
        connections[key].outgoing_msgs_buffer.clear();

        // Invalid request: length=SUBPIECE_SIZE+1 exceeds subpiece size
        connections[key].handle_message(
            PeerMessage::Request {
                index: 0,
                begin: 0,
                length: SUBPIECE_SIZE + 1,
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // Should NOT trigger any disk reads (invalid request rejected)
        assert!(
            pending_disk_operations.is_empty(),
            "Request exceeding piece boundary should be rejected"
        );
        // With fast_ext enabled, a RejectRequest should be queued
        assert!(
            connections[key]
                .outgoing_msgs_buffer
                .contains(&PeerMessage::RejectRequest {
                    index: 0,
                    begin: 0,
                    length: SUBPIECE_SIZE + 1,
                }),
            "Should queue RejectRequest for invalid request when fast_ext is enabled"
        );

        connections[key].outgoing_msgs_buffer.clear();

        // Invalid request: begin at the very end of the piece, any nonzero length overflows
        connections[key].handle_message(
            PeerMessage::Request {
                index: 0,
                begin: SUBPIECE_SIZE * 2,
                length: 123,
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(
            pending_disk_operations.is_empty(),
            "Request at piece boundary should be rejected"
        );
        assert!(
            connections[key]
                .outgoing_msgs_buffer
                .contains(&PeerMessage::RejectRequest {
                    index: 0,
                    begin: SUBPIECE_SIZE * 2,
                    length: 123,
                }),
            "Should queue RejectRequest for request at piece boundary"
        );
    });
}

#[test]
fn request_validation_rejects_out_of_range_values() {
    let mut download_state = setup_seeding_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        state_ref.state().unwrap().disk_read_pool.stop_tracking();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));

        connections[key].handle_message(
            PeerMessage::HaveNone,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].handle_message(
            PeerMessage::Interested,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        let torrent_state = state_ref.state().unwrap();
        let num_pieces = torrent_state.num_pieces() as i32;
        let last_piece = num_pieces - 1;
        // The last piece is shorter than a full subpiece in this setup
        let last_piece_len = torrent_state.piece_selector.piece_len(last_piece) as i32;
        assert!(last_piece_len < SUBPIECE_SIZE);

        // Negative piece index
        assert_request_rejected(
            &mut connections[key],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            -1,
            0,
            SUBPIECE_SIZE,
        );
        // One past the last valid piece index
        assert_request_rejected(
            &mut connections[key],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            num_pieces,
            0,
            SUBPIECE_SIZE,
        );
        // Negative offset
        assert_request_rejected(
            &mut connections[key],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            0,
            -SUBPIECE_SIZE,
            SUBPIECE_SIZE,
        );
        // Negative lengths, the last one would wrap around when added to the offset
        assert_request_rejected(
            &mut connections[key],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            0,
            0,
            -1,
        );
        assert_request_rejected(
            &mut connections[key],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            0,
            SUBPIECE_SIZE,
            -SUBPIECE_SIZE,
        );
        // Nothing to send
        assert_request_rejected(
            &mut connections[key],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            0,
            0,
            0,
        );
        // Reaches outside of the shorter last piece
        assert_request_rejected(
            &mut connections[key],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            last_piece,
            0,
            last_piece_len + 1,
        );

        // A request for the entire last piece is still served
        connections[key].handle_message(
            PeerMessage::Request {
                index: last_piece,
                begin: 0,
                length: last_piece_len,
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(
            !pending_disk_operations.is_empty(),
            "Valid request for the last piece should queue disk operations"
        );
    });
}

/// The piece hash is computed on a rayon worker, so the verdict is reported back
/// over a channel rather than being available when the last subpiece lands. Poll
/// until it has been applied to the connections.
#[track_caller]
fn await_hash_result<'f_store>(
    state_ref: &mut torrent::StateRef<'f_store>,
    pending_disk_operations: &mut Vec<DiskOp>,
    connections: &mut ConnectionManager,
    index: i32,
    expect_match: bool,
) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let torrent_state = state_ref.state().unwrap();
        torrent_state.handle_completed_pieces(pending_disk_operations, connections);
        let applied = if expect_match {
            // A piece that passed is queued for writing
            pending_disk_operations
                .iter()
                .any(|op| op.piece_idx == index)
        } else {
            // A piece that failed is put back up for download
            !state_ref
                .state()
                .unwrap()
                .piece_selector
                .has_downloaded(index as usize)
        };
        if applied {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "Hash result for piece {index} never arrived"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// A piece assembled from a single peer leaves no doubt about who corrupted it,
/// so that peer is disconnected on the first failure rather than being given the
/// benefit of the trust ladder.
#[test]
fn hash_failure_from_single_downloader_disconnects_immediately() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key].handle_message(
            PeerMessage::HaveAll,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        let index = 0;
        request_piece(&mut connections[key], state_ref.state().unwrap(), index);

        assert_eq!(connections[key].trust(), 0);
        // The test torrent is all `3`s, so `9`s are a protocol legal response
        // that fails the piece hash check
        for begin in [0, SUBPIECE_SIZE] {
            connections[key].handle_message(
                PeerMessage::Piece {
                    index,
                    begin,
                    data: vec![9; SUBPIECE_SIZE as usize].into(),
                },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
        }
        await_hash_result(
            &mut state_ref,
            &mut pending_disk_operations,
            &mut connections,
            index,
            false,
        );

        assert_eq!(connections[key].trust(), -2);
        assert!(
            matches!(
                connections[key].pending_disconnect,
                Some(DisconnectReason::BadPeer)
            ),
            "The only downloader of a corrupt piece should be disconnected right away, got {:?}",
            connections[key].pending_disconnect
        );
    });
}

/// When several peers contributed to a corrupt piece we cannot tell which one is
/// at fault, so every contributor is penalized but none is disconnected yet.
#[test]
fn hash_failure_with_multiple_downloaders_penalizes_without_disconnecting() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        let key_b = connections.insert_established_with_key(|k| generate_peer(true, k));
        for key in [key_a, key_b] {
            connections[key].handle_message(
                PeerMessage::HaveAll,
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
        }

        let index = 0;
        // Both peers race the same piece, as they would in endgame mode
        for key in [key_a, key_b] {
            request_piece(&mut connections[key], state_ref.state().unwrap(), index);
        }

        // Only peer A sent corrupt data (the torrent is all `3`s), but that is
        // not knowable from here
        connections[key_a].handle_message(
            PeerMessage::Piece {
                index,
                begin: 0,
                data: vec![9; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key_b].handle_message(
            PeerMessage::Piece {
                index,
                begin: SUBPIECE_SIZE,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        await_hash_result(
            &mut state_ref,
            &mut pending_disk_operations,
            &mut connections,
            index,
            false,
        );

        for key in [key_a, key_b] {
            assert_eq!(
                connections[key].trust(),
                -2,
                "Every contributor to a corrupt piece should be penalized"
            );
            assert!(
                connections[key].pending_disconnect.is_none(),
                "A shared piece is not enough evidence to disconnect anyone, got {:?}",
                connections[key].pending_disconnect
            );
        }

        // Peer A corrupts another piece but leaves before peer B has downloaded the rest
        request_piece(&mut connections[key_a], state_ref.state().unwrap(), 1);
        connections[key_a].handle_message(
            PeerMessage::Piece {
                index: 1,
                begin: 0,
                data: vec![9; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key_a].pending_disconnect = Some(DisconnectReason::Idle);
        let mut io = Io::new(
            BackloggedSubmissionQueue::new(MockSubmissionQueue),
            &torrent::Config::default(),
        );
        connections.execute_pending_disconnects(&mut io, &mut state_ref, &mut event_tx);
        request_piece(&mut connections[key_b], state_ref.state().unwrap(), 1);
        let remaining = connections[key_b].inflight.back().copied().unwrap();
        assert_eq!((remaining.index, remaining.offset), (1, SUBPIECE_SIZE));
        deliver(
            &mut connections[key_b],
            remaining,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        await_hash_result(
            &mut state_ref,
            &mut pending_disk_operations,
            &mut connections,
            1,
            false,
        );
        assert_eq!(
            connections[key_b].trust(),
            -2,
            "Peer B shouldn't be blamed when another contributor has left"
        );
    });
}

/// In endgame several peers download the same piece. If the one that finishes it
/// sent corrupt data the others must be able to provide it instead, otherwise the
/// download can get stuck even though connected peers have the piece.
#[test]
fn hash_failure_makes_piece_pickable_from_peers_that_lost_the_race() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let index = 5;
        // Both peers can only provide this piece
        let mut keys = Vec::new();
        for _ in 0..2 {
            let key = connections.insert_established_with_key(|k| generate_peer(true, k));
            connections[key].handle_message(
                PeerMessage::Have { index },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
            connections[key].peer_choking = false;
            keys.push(key);
        }
        for key in &keys {
            request_piece(&mut connections[*key], state_ref.state().unwrap(), index);
        }

        // The first peer completes the piece with corrupt data (the torrent is all
        // `3`s) and the valid data from the second one arrives too late
        let (corrupt, late) = (keys[0], keys[1]);
        for (key, byte) in [(corrupt, 9), (late, 3)] {
            for begin in [0, SUBPIECE_SIZE] {
                connections[key].handle_message(
                    PeerMessage::Piece {
                        index,
                        begin,
                        data: vec![byte; SUBPIECE_SIZE as usize].into(),
                    },
                    &mut state_ref,
                    &mut pending_disk_operations,
                    scope,
                );
            }
        }
        assert!(connections[late].inflight.is_empty());
        await_hash_result(
            &mut state_ref,
            &mut pending_disk_operations,
            &mut connections,
            index,
            false,
        );
        assert!(matches!(
            connections[corrupt].pending_disconnect,
            Some(DisconnectReason::BadPeer)
        ));

        // The piece is requested from the remaining peer
        tick(
            &Duration::from_secs(1),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );
        assert_eq!(connections[late].inflight.len(), 2);
        assert!(connections[late].inflight.iter().all(|s| s.index == index));
    });
}

/// The hash might not match so a piece stays interesting until it has been verified
#[test]
fn pieces_are_interesting_until_the_hash_is_verified() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let index = 5;
        let [corrupt, has_piece, has_nothing] = std::array::from_fn(|_| {
            connections.insert_established_with_key(|k| generate_peer(true, k))
        });
        connections[has_nothing].handle_message(
            PeerMessage::HaveNone,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[corrupt].handle_message(
            PeerMessage::Have { index },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        request_piece(&mut connections[corrupt], state_ref.state().unwrap(), index);
        for begin in [0, SUBPIECE_SIZE] {
            connections[corrupt].handle_message(
                PeerMessage::Piece {
                    index,
                    begin,
                    data: vec![9; SUBPIECE_SIZE as usize].into(),
                },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
        }

        // Announced before the hash result has been handled
        connections[has_piece].handle_message(
            PeerMessage::Have { index },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        sent_and_marked_interested(&connections[has_piece]);

        await_hash_result(
            &mut state_ref,
            &mut pending_disk_operations,
            &mut connections,
            index,
            false,
        );

        assert!(connections[has_piece].is_interesting);
        assert!(!connections[has_nothing].is_interesting);
        // It can be requested from the peer right away
        connections[has_piece].peer_choking = false;
        connections[has_piece].fill_request_queue(&mut state_ref.state().unwrap().piece_selector);
        assert_eq!(connections[has_piece].inflight.len(), 2);
    });
}

/// Peers that keep contributing to corrupt pieces are eventually disconnected
/// even when the blame is always shared. Trust drops by two per failure and the
/// fourth one takes it below the threshold.
#[test]
fn repeated_shared_hash_failures_disconnect_on_the_fourth() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        let key_b = connections.insert_established_with_key(|k| generate_peer(true, k));
        for key in [key_a, key_b] {
            connections[key].handle_message(
                PeerMessage::HaveAll,
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
        }

        for index in 0..4 {
            for key in [key_a, key_b] {
                request_piece(&mut connections[key], state_ref.state().unwrap(), index);
            }
            // Peer A corrupts every piece, but peer B always shares the blame
            connections[key_a].handle_message(
                PeerMessage::Piece {
                    index,
                    begin: 0,
                    data: vec![9; SUBPIECE_SIZE as usize].into(),
                },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
            connections[key_b].handle_message(
                PeerMessage::Piece {
                    index,
                    begin: SUBPIECE_SIZE,
                    data: vec![3; SUBPIECE_SIZE as usize].into(),
                },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
            await_hash_result(
                &mut state_ref,
                &mut pending_disk_operations,
                &mut connections,
                index,
                false,
            );

            let expected_trust = -2 * (index + 1);
            for key in [key_a, key_b] {
                assert_eq!(
                    connections[key].trust(),
                    expected_trust,
                    "Unexpected trust after {} failures",
                    index + 1
                );
                assert_eq!(
                    connections[key].pending_disconnect.is_some(),
                    index == 3,
                    "Unexpected disconnect state after {} failures",
                    index + 1
                );
            }
        }
    });
}

/// Trust is earned by the peers whose bytes actually made it into the piece. A
/// peer that lost the race for a subpiece contributed nothing, so it is neither
/// credited for the piece nor treated as having sent something unrequested.
#[test]
fn hash_pass_only_credits_peers_that_contributed_bytes() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut event_q: Queue<TorrentEvent, 512> = Queue::new();
        let (mut event_tx, _event_rc) = event_q.split();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = connections.insert_established_with_key(|k| generate_peer(true, k));
        let key_b = connections.insert_established_with_key(|k| generate_peer(true, k));
        let key_c = connections.insert_established_with_key(|k| generate_peer(true, k));
        for key in [key_a, key_b, key_c] {
            connections[key].handle_message(
                PeerMessage::HaveAll,
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
        }

        let index = 0;
        // All three peers race the same piece
        for key in [key_a, key_b, key_c] {
            request_piece(&mut connections[key], state_ref.state().unwrap(), index);
        }

        // Peer a wins the race for the first subpiece
        connections[key_a].handle_message(
            PeerMessage::Piece {
                index,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // Peer c answers the same request, but its copy is dropped
        connections[key_c].handle_message(
            PeerMessage::Piece {
                index,
                begin: 0,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        // Peer b completes the piece
        connections[key_b].handle_message(
            PeerMessage::Piece {
                index,
                begin: SUBPIECE_SIZE,
                data: vec![3; SUBPIECE_SIZE as usize].into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        await_hash_result(
            &mut state_ref,
            &mut pending_disk_operations,
            &mut connections,
            index,
            true,
        );
        // Finish the write so the piece buffer makes it back to the pool
        let torrent_state = state_ref.state().unwrap();
        simulate_disk_write_completion(
            torrent_state,
            &mut pending_disk_operations,
            &mut connections,
            &mut event_tx,
            &[index],
        );

        assert_eq!(connections[key_a].trust(), 1);
        assert_eq!(connections[key_b].trust(), 1);
        assert_eq!(
            connections[key_c].trust(),
            0,
            "A peer whose data was discarded should not be credited for the piece"
        );
        assert!(
            connections[key_c].pending_disconnect.is_none(),
            "Losing a race is not a protocol violation, got {:?}",
            connections[key_c].pending_disconnect
        );
    });
}

/// Set up an unchoked peer that has every piece, without it requesting anything
/// on its own, so the request queues can be set up manually.
fn unchoked_seed<'scope, 'state: 'scope>(
    connections: &mut ConnectionManager,
    state_ref: &mut torrent::StateRef<'state>,
    pending_disk_operations: &mut Vec<DiskOp>,
    scope: &rayon::Scope<'scope>,
    fast_ext: bool,
) -> ConnectionId {
    let key = connections.insert_established_with_key(|k| generate_peer(fast_ext, k));
    connections[key].handle_message(
        PeerMessage::HaveAll,
        state_ref,
        pending_disk_operations,
        scope,
    );
    // Hack to prevent the unchoke from auto-requesting
    connections[key].is_interesting = false;
    connections[key].handle_message(
        PeerMessage::Unchoke,
        state_ref,
        pending_disk_operations,
        scope,
    );
    connections[key].is_interesting = true;
    key
}

// Requests that timed out are up for grabs for other peers but the old peer might still
// answer, time out again or disconnect. None of that may affect whoever requested it since then.
#[test]
fn released_requests_are_not_released_again() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = unchoked_seed(
            &mut connections,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            true,
        );
        let key_b = unchoked_seed(
            &mut connections,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            true,
        );

        let torrent_state = state_ref.state().unwrap();
        let index = request_next_piece(&mut connections[key_a], torrent_state).unwrap();
        connections[key_a].on_request_timeout(torrent_state);
        assert_eq!(connections[key_a].inflight.len(), 2);
        assert!(connections[key_a].inflight.iter().all(|s| s.released));
        assert_eq!(torrent_state.piece_selector.total_requested(), 0);

        // Another peer picks it up
        request_piece(&mut connections[key_b], torrent_state, index);
        let nothing_free = |state_ref: &mut torrent::StateRef<'_>| {
            let piece_selector = &state_ref.state().unwrap().piece_selector;
            !piece_selector.piece_has_free(index as usize)
        };
        assert!(nothing_free(&mut state_ref));

        connections[key_a].on_request_timeout(state_ref.state().unwrap());
        assert!(nothing_free(&mut state_ref));

        let rejected = connections[key_a].inflight[0];
        reject(
            &mut connections[key_a],
            rejected,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key_a].pending_disconnect.is_none());
        assert!(nothing_free(&mut state_ref));

        connections[key_a].on_disconnect(&mut state_ref);
        assert!(nothing_free(&mut state_ref));

        connections[key_b].on_disconnect(&mut state_ref);
        let torrent_state = state_ref.state().unwrap();
        assert_eq!(torrent_state.piece_selector.total_requested(), 0);
    });
}

// The peer might just be slow so it isn't stripped of everything at once
#[test]
fn request_timeout_releases_one_piece_at_a_time() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = unchoked_seed(
            &mut connections,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            true,
        );

        let torrent_state = state_ref.state().unwrap();
        let first = request_next_piece(&mut connections[key], torrent_state).unwrap();
        let second = request_next_piece(&mut connections[key], torrent_state).unwrap();
        assert_ne!(first, second);

        connections[key].on_request_timeout(torrent_state);
        assert!(
            torrent_state
                .piece_selector
                .is_piece_requested(first as usize)
        );
        assert!(
            !torrent_state
                .piece_selector
                .is_piece_requested(second as usize)
        );

        connections[key].on_request_timeout(torrent_state);
        assert!(
            !torrent_state
                .piece_selector
                .is_piece_requested(first as usize)
        );

        // The requests that weren't answered fill up the entire request
        // window so nothing else is requested
        assert_eq!(connections[key].inflight.len(), 4);
        assert_eq!(connections[key].target_inflight, 1);
        assert_eq!(torrent_state.piece_selector.total_requested(), 0);
    });
}

// The peer owes a response to each request that timed out so there is
// no point in requesting the same thing from it again.
#[test]
fn piece_with_released_requests_is_not_requested_again() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key].handle_message(
            PeerMessage::Have { index: 5 },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].peer_choking = false;
        connections[key].fill_request_queue(&mut state_ref.state().unwrap().piece_selector);
        let requests: Vec<_> = connections[key].inflight.iter().copied().collect();
        assert_eq!(requests.len(), 2);

        connections[key].on_request_timeout(state_ref.state().unwrap());
        connections[key].target_inflight = 4;
        connections[key].fill_request_queue(&mut state_ref.state().unwrap().piece_selector);
        assert_eq!(connections[key].inflight.len(), 2);

        // It's not released anymore once the peer has answered
        deliver(
            &mut connections[key],
            requests[0],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].fill_request_queue(&mut state_ref.state().unwrap().piece_selector);
        assert_eq!(connections[key].inflight.len(), 1);
        // The late data was accepted
        let torrent_state = state_ref.state().unwrap();
        assert!(torrent_state.piece_selector.has_received(5, 0));
        deliver(
            &mut connections[key],
            requests[1],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key].pending_disconnect.is_none());
        let torrent_state = state_ref.state().unwrap();
        assert!(torrent_state.piece_selector.has_downloaded(5));
        torrent_state.piece_buffer_pool.stop_tracking();
    });
}

#[test]
fn reannounced_piece_is_not_requested_again() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key].peer_choking = false;
        for _ in 0..2 {
            connections[key].handle_message(
                PeerMessage::Have { index: 5 },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
            connections[key].fill_request_queue(&mut state_ref.state().unwrap().piece_selector);
            assert_eq!(connections[key].inflight.len(), 2);
        }
    });
}

// A single reject doesn't mean that the peer never can provide the piece and there might not be
// anyone else that has it. It shouldn't be requested over and over again either.
#[test]
fn rejected_piece_is_requested_again_after_tick() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key].peer_choking = false;
        connections[key].handle_message(
            PeerMessage::Have { index: 5 },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].fill_request_queue(&mut state_ref.state().unwrap().piece_selector);
        while let Some(rejected) = connections[key].inflight.front().copied() {
            let num_inflight = connections[key].inflight.len();
            reject(
                &mut connections[key],
                rejected,
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
            assert_eq!(connections[key].inflight.len(), num_inflight - 1);
        }
        assert!(connections[key].is_interesting);

        tick(
            &Duration::from_secs(1),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );
        assert_eq!(connections[key].inflight.len(), 2);
        assert!(connections[key].inflight.iter().all(|s| s.index == 5));
    });
}

// Regression test: the piece must be remembered when all requests
// are answered, otherwise it's abandoned halfway through
#[test]
fn piece_is_finished_before_starting_on_another() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = unchoked_seed(
            &mut connections,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            true,
        );
        let torrent_state = state_ref.state().unwrap();
        // no need for this test
        torrent_state.piece_buffer_pool.stop_tracking();
        let num_pieces = torrent_state.num_pieces();
        connections[key].slow_start = false;
        connections[key].target_inflight = 1;

        let mut requested = Vec::new();
        for _ in 0..num_pieces * 2 {
            connections[key].fill_request_queue(&mut state_ref.state().unwrap().piece_selector);
            assert_eq!(connections[key].inflight.len(), 1);
            let subpiece = connections[key].inflight[0];
            requested.push(subpiece.index);
            deliver(
                &mut connections[key],
                subpiece,
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
        }
        for piece in requested.chunks(2) {
            assert_eq!(piece[0], piece[1]);
        }
        requested.sort_unstable();
        requested.dedup();
        assert_eq!(requested.len(), num_pieces);
    });
}

#[test]
fn new_requests_are_sent_as_data_arrives() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = unchoked_seed(
            &mut connections,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            true,
        );
        connections[key].fill_request_queue(&mut state_ref.state().unwrap().piece_selector);
        assert_eq!(connections[key].inflight.len(), 4);
        // Two pieces arrive at once
        let mut incoming = Vec::new();
        for subpiece in connections[key].inflight.iter() {
            PeerMessage::Piece {
                index: subpiece.index,
                begin: subpiece.offset,
                data: vec![3; subpiece.size as usize].into(),
            }
            .encode(&mut incoming);
        }
        connections[key].outgoing_msgs_buffer.clear();
        connections[key].stateful_decoder.append_data(&incoming);
        conn_parse_and_handle_msgs(
            &mut connections[key],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        state_ref.state().unwrap().piece_buffer_pool.stop_tracking();

        // The window grows in slow start and it's filled up without having to wait for a tick
        assert_eq!(connections[key].target_inflight, 8);
        assert_eq!(connections[key].inflight.len(), 8);
        assert_eq!(connections[key].outgoing_msgs_buffer.len(), 8);
    });
}

#[test]
fn progress_is_kept_when_nobody_works_on_the_piece() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = unchoked_seed(
            &mut connections,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            true,
        );
        let key_b = unchoked_seed(
            &mut connections,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            true,
        );
        let torrent_state = state_ref.state().unwrap();
        let index = request_next_piece(&mut connections[key_a], torrent_state).unwrap();
        let requests: Vec<_> = connections[key_a].inflight.iter().copied().collect();
        deliver(
            &mut connections[key_a],
            requests[0],
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Nobody is left to finish the piece
        connections[key_a].on_disconnect(&mut state_ref);
        connections[key_a].is_interesting = false;
        connections[key_b].is_interesting = false;
        tick(
            &Duration::from_secs(1),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );
        let torrent_state = state_ref.state().unwrap();
        assert_eq!(torrent_state.piece_selector.total_requested(), 0);
        assert!(torrent_state.pieces[index as usize].is_some());

        // The next peer starts with the part that's missing
        connections[key_b].is_interesting = true;
        connections[key_b].fill_request_queue(&mut torrent_state.piece_selector);
        let first = connections[key_b].inflight[0];
        assert_eq!((first.index, first.offset), (index, SUBPIECE_SIZE));
        assert_ne!(connections[key_b].inflight[1].index, index);
        deliver(
            &mut connections[key_b],
            first,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        await_hash_result(
            &mut state_ref,
            &mut pending_disk_operations,
            &mut connections,
            index,
            true,
        );
        state_ref.state().unwrap().piece_buffer_pool.stop_tracking();
    });
}

// Whoever completes the piece would be blamed for the corrupt data otherwise
#[test]
fn partial_pieces_from_bad_peers_are_discarded() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let [bad, idle, other] = std::array::from_fn(|_| {
            unchoked_seed(
                &mut connections,
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
                true,
            )
        });
        for (key, index) in [(bad, 1), (bad, 2), (idle, 3)] {
            request_piece(&mut connections[key], state_ref.state().unwrap(), index);
            let subpiece = connections[key].inflight[0];
            deliver(
                &mut connections[key],
                subpiece,
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
            connections[key].release_piece(index, &mut state_ref.state().unwrap().piece_selector);
            connections[key].inflight.clear();
        }
        // Somebody else has already started on the rest of this one
        request_piece(&mut connections[other], state_ref.state().unwrap(), 2);

        connections[bad].pending_disconnect = Some(DisconnectReason::BadPeer);
        connections[bad].on_disconnect(&mut state_ref);

        let torrent_state = state_ref.state().unwrap();
        assert!(torrent_state.pieces[1].is_none());
        assert!(!torrent_state.piece_selector.is_in_progress(1));
        assert!(torrent_state.pieces[2].is_some());
        assert!(torrent_state.pieces[3].is_some());
    });
}

#[test]
fn first_received_copy_is_kept() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key_a = unchoked_seed(
            &mut connections,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            true,
        );
        let key_b = unchoked_seed(
            &mut connections,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            true,
        );
        let torrent_state = state_ref.state().unwrap();
        for key in [key_a, key_b] {
            request_piece(&mut connections[key], torrent_state, 2);
        }
        let data = |byte| vec![byte; SUBPIECE_SIZE as usize];
        assert!(torrent_state.on_subpiece(key_a, 2, 0, &data(1)).is_none());
        // Peer B loses the race for the same subpiece. Its copy is dropped, so it must not be
        // credited or blamed for data that never landed in the buffer
        assert!(torrent_state.on_subpiece(key_b, 2, 0, &data(2)).is_none());
        let piece = torrent_state.pieces[2].as_ref().unwrap();
        assert_eq!(&piece.downloaders[..], &[key_a]);

        // It does deliver the last one
        let piece = torrent_state
            .on_subpiece(key_b, 2, SUBPIECE_SIZE, &data(2))
            .unwrap();
        assert_eq!(&piece.downloaders[..], &[key_a, key_b]);
        assert_eq!(piece.piece_data.raw_slice(), [data(1), data(2)].concat());
        assert!(torrent_state.pieces[2].is_none());
        torrent_state
            .piece_buffer_pool
            .return_buffer(piece.piece_data);
    });
}

#[test]
fn disconnect_releases_requests() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = unchoked_seed(
            &mut connections,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            true,
        );
        let torrent_state = state_ref.state().unwrap();
        request_next_piece(&mut connections[key], torrent_state).unwrap();
        assert_eq!(torrent_state.piece_selector.total_requested(), 1);

        connections[key].on_disconnect(&mut state_ref);

        let torrent_state = state_ref.state().unwrap();
        assert_eq!(torrent_state.piece_selector.total_requested(), 0);
        // The peer doesn't count towards the availability anymore
        assert!(!torrent_state.piece_selector.bitfield_received(key));
    });
}

// The request window of a snubbed peer might be filled by timed out
// requests that never are answered, nothing new should be requested.
#[test]
fn full_request_window_gets_no_new_requests() {
    let mut download_state = setup_test();
    let mut event_q = Queue::<TorrentEvent, 512>::new();
    let (mut event_tx, _event_rx) = event_q.split();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = unchoked_seed(
            &mut connections,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            true,
        );
        let torrent_state = state_ref.state().unwrap();
        request_next_piece(&mut connections[key], torrent_state).unwrap();
        assert_eq!(connections[key].inflight.len(), 2);

        // Snubbed with the request window filled by the inflight requests
        connections[key].snubbed = true;
        connections[key].slow_start = false;
        connections[key].target_inflight = 1;
        // Not timed out (again) during this tick
        connections[key].last_received_subpiece = Some(Instant::now());
        assert_eq!(connections[key].remaining_request_queue_spots(), 0);
        tick(
            &Duration::from_secs(1),
            &mut connections,
            &mut state_ref,
            &mut event_tx,
        );
        assert_eq!(connections[key].inflight.len(), 2);
    });
}

// ─────────────── BEP 54: lt_donthave ───────────────

#[test]
fn dont_have_extension_registers_in_handshake() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(false, k));
        connections[key].extended_extension = true;

        assert!(connections[key].extensions.is_empty());

        // Peer's handshake: { m: { "lt_donthave": 5 } }
        // The 5 is THEIR chosen id (arbitrary). We store it but only
        // use it when WE send. Incoming dispatch uses OUR id (3).
        connections[key].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: b"d1:md11:lt_donthavei5eee".to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Registered under OUR id (3), not theirs (5)
        assert!(connections[key].extensions.contains_key(&3u8));
        assert!(!connections[key].extensions.contains_key(&5u8));
        assert!(connections[key].pending_disconnect.is_none());
    });
}

#[test]
fn dont_have_basic_makes_peer_uninteresting() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(false, k));
        connections[key].extended_extension = true;

        connections[key].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: b"d1:md11:lt_donthavei5eee".to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Peer announces piece 5
        connections[key].handle_message(
            PeerMessage::Have { index: 5 },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key].is_interesting);
        connections[key].outgoing_msgs_buffer.clear();

        // Peer drops piece 5. id=3 is OUR id from EXTENSIONS.
        connections[key].handle_message(
            PeerMessage::Extended {
                id: 3,
                data: (5u32).to_be_bytes().to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        assert!(connections[key].pending_disconnect.is_none());
        assert!(!connections[key].is_interesting);
        assert!(
            connections[key]
                .outgoing_msgs_buffer
                .contains(&PeerMessage::NotInterested)
        );

        let torrent_state = state_ref.state().unwrap();
        assert!(
            !torrent_state
                .piece_selector
                .peer_has_piece(connections[key].conn_id, 5)
        );
    });
}

#[test]
fn dont_have_with_other_pieces_keeps_interest() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(false, k));
        connections[key].extended_extension = true;

        connections[key].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: b"d1:md11:lt_donthavei5eee".to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Peer has pieces 5 and 6
        for idx in [5, 6] {
            connections[key].handle_message(
                PeerMessage::Have { index: idx },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
        }
        assert!(connections[key].is_interesting);
        connections[key].outgoing_msgs_buffer.clear();

        // Drop only piece 5
        connections[key].handle_message(
            PeerMessage::Extended {
                id: 3,
                data: (5u32).to_be_bytes().to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // Still interested — piece 6 remains
        assert!(connections[key].is_interesting);
        assert!(
            !connections[key]
                .outgoing_msgs_buffer
                .contains(&PeerMessage::NotInterested)
        );

        let torrent_state = state_ref.state().unwrap();
        assert!(!torrent_state.piece_selector.peer_has_piece(key, 5));
        assert!(torrent_state.piece_selector.peer_has_piece(key, 6));
    });
}

#[test]
fn dont_have_clears_inflight_non_fast_ext() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        // fast_ext = false
        let key = connections.insert_established_with_key(|k| generate_peer(false, k));
        connections[key].extended_extension = true;

        connections[key].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: b"d1:md11:lt_donthavei5eee".to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].handle_message(
            PeerMessage::Have { index: 5 },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].peer_choking = false;

        // Allocate piece 5 and fill the request queue
        request_piece(&mut connections[key], state_ref.state().unwrap(), 5);

        assert!(
            connections[key].inflight.iter().any(|s| s.index == 5),
            "precondition: piece 5 must be inflight"
        );

        // DontHave — without fast_ext we must clean up ourselves
        connections[key].handle_message(
            PeerMessage::Extended {
                id: 3,
                data: (5u32).to_be_bytes().to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        assert!(
            connections[key].inflight.iter().all(|s| s.index != 5),
            "inflight for piece 5 must be cleared without fast_ext"
        );
        assert!(
            !state_ref
                .state()
                .unwrap()
                .piece_selector
                .is_piece_requested(5)
        );
        assert!(connections[key].pending_disconnect.is_none());
    });
}

#[test]
fn dont_have_keeps_inflight_with_fast_ext() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        // fast_ext = true
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key].extended_extension = true;

        connections[key].handle_message(
            PeerMessage::Extended {
                id: 0,
                data: b"d1:md11:lt_donthavei5eee".to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].handle_message(
            PeerMessage::Have { index: 5 },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].peer_choking = false;

        request_piece(&mut connections[key], state_ref.state().unwrap(), 5);

        let inflight_before = connections[key].inflight.len();
        assert!(inflight_before > 0);
        assert!(connections[key].inflight.iter().all(|s| s.index == 5));

        // DontHave — WITH fast_ext, peer will send RejectRequest,
        // so we must NOT clear inflight ourselves
        connections[key].handle_message(
            PeerMessage::Extended {
                id: 3,
                data: (5u32).to_be_bytes().to_vec().into(),
            },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );

        // inflight untouched
        assert_eq!(connections[key].inflight.len(), inflight_before);
        assert!(connections[key].inflight.iter().all(|s| s.index == 5));
        // but the piece can be requested from other peers
        assert!(
            !state_ref
                .state()
                .unwrap()
                .piece_selector
                .is_piece_requested(5)
        );
        assert!(connections[key].pending_disconnect.is_none());
    });
}

#[test]
fn choking_peer_is_only_asked_for_allowed_fast_pieces() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let other = unchoked_seed(
            &mut connections,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            true,
        );
        request_piece(&mut connections[other], state_ref.state().unwrap(), 2);

        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key].handle_message(
            PeerMessage::HaveAll,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key].is_interesting);
        assert!(connections[key].peer_choking);
        connections[key].fill_request_queue(&mut state_ref.state().unwrap().piece_selector);
        // Not even things that others have requested
        assert!(connections[key].inflight.is_empty());

        connections[key].handle_message(
            PeerMessage::AllowedFast { index: 3 },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert_eq!(connections[key].inflight.len(), 2);
        assert!(connections[key].inflight.iter().all(|s| s.index == 3));

        // It's not asked again if it doesn't answer
        connections[key].on_request_timeout(state_ref.state().unwrap());
        connections[key].target_inflight = 4;
        connections[key].fill_request_queue(&mut state_ref.state().unwrap().piece_selector);
        assert_eq!(connections[key].inflight.len(), 2);
    });
}

#[test]
fn rejected_endgame_request_is_not_repeated() {
    let mut download_state = setup_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let other = unchoked_seed(
            &mut connections,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
            true,
        );
        request_piece(&mut connections[other], state_ref.state().unwrap(), 5);

        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        connections[key].peer_choking = false;
        connections[key].handle_message(
            PeerMessage::Have { index: 5 },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].fill_request_queue(&mut state_ref.state().unwrap().piece_selector);
        assert!(connections[key].endgame);
        assert_eq!(connections[key].inflight.len(), 1);

        let rejected = connections[key].inflight[0];
        reject(
            &mut connections[key],
            rejected,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key].inflight.is_empty());

        // Endgame mode ends once there is something else to request
        connections[key].handle_message(
            PeerMessage::Have { index: 6 },
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        connections[key].fill_request_queue(&mut state_ref.state().unwrap().piece_selector);
        assert!(!connections[key].endgame);
        assert_eq!(connections[key].inflight.len(), 2);
        assert!(connections[key].inflight.iter().all(|s| s.index == 6));
    });
}

// Pieces are allowed fast before we know how many pieces there are so the index can't be
// trusted
#[test]
fn invalid_allowed_fast_index_before_metadata_is_ignored() {
    let (mut download_state, metadata) = setup_uninitialized_test();

    rayon::in_place_scope(|scope| {
        let mut state_ref = download_state.as_ref();
        let mut pending_disk_operations: Vec<DiskOp> = Vec::new();
        let mut connections = ConnectionManager::new(PeerId::generate(), 128);
        let key = connections.insert_established_with_key(|k| generate_peer(true, k));
        for index in [i32::MAX, 3] {
            connections[key].handle_message(
                PeerMessage::AllowedFast { index },
                &mut state_ref,
                &mut pending_disk_operations,
                scope,
            );
        }
        state_ref.init(metadata).unwrap();
        connections[key].handle_message(
            PeerMessage::HaveAll,
            &mut state_ref,
            &mut pending_disk_operations,
            scope,
        );
        assert!(connections[key].peer_choking);
        connections[key].fill_request_queue(&mut state_ref.state().unwrap().piece_selector);
        // Only the valid one is requested
        assert!(!connections[key].inflight.is_empty());
        assert!(connections[key].inflight.iter().all(|s| s.index == 3));
    });
}
