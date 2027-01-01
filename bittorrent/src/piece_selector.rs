use std::ops::Range;

use bitvec::{
    prelude::{BitBox, Msb0},
    vec::BitVec,
};
use lava_torrent::torrent::v1::Torrent;
#[cfg(test)]
use rand::SeedableRng;
use rand::{RngExt, rngs::SmallRng, seq::IndexedRandom};
use slotmap::SecondaryMap;
use smallvec::SmallVec;

use crate::{buf_pool::Buffer, connection_manager::ConnectionId, torrent::TorrentProgress};

pub const SUBPIECE_SIZE: i32 = 16_384;

// TODO
/*pub trait PieceSelectionStrategy {
    // peer list
    fn next_piece(
        &self,
        peer_list: &PeerList,
        completed_pieces: BitBox<u8, Msb0>,
        inflight_pieces: BitBox<u8, Msb0>,
    ) -> Option<i32>;
}

pub struct RandomPiece;*/

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Subpiece {
    pub index: i32,
    pub offset: i32,
    pub size: i32,
    /// Set when we've given up on the request so that the subpiece can be requested from
    /// someone else. The data is still accepted if it arrives.
    pub released: bool,
}

// The order of the variants matters, the first one has the highest priority.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum PiecePriority {
    /// Partially received but nobody is downloading the rest
    Abandoned,
    /// Nothing is received or requested
    Untouched,
    /// Other peers are already downloading it
    Requested,
}

/// A subpiece is either free, requested or received. A piece is downloaded when all of
/// its subpieces are received and completed when the hash has been verified as well.
pub struct PieceSelector {
    // One bit per subpiece, set for the ones that can be requested. Never set for received
    // subpieces. Subpieces that are neither free nor received are currently requested
    free: BitBox<u8, Msb0>,
    // One bit per subpiece
    received: BitBox<u8, Msb0>,
    // Completed -> 1 completed 0 = not completed (global)
    completed_pieces: BitBox<u8, Msb0>,
    peer_has_pieces: SecondaryMap<ConnectionId, BitBox<u8, Msb0>>,
    subpieces_per_piece: usize,
    last_piece_length: u32,
    piece_length: u32,
    rng_gen: SmallRng,
}

impl PieceSelector {
    pub fn new(torrent_info: &Torrent) -> Self {
        let num_pieces = torrent_info.pieces.len();
        let piece_length = torrent_info.piece_length;
        let mut last_piece_length = torrent_info.length % piece_length;
        // if it's perfectly divisible the last piece size is the normal
        // piece_length
        if last_piece_length == 0 {
            last_piece_length = piece_length;
        }
        let subpieces_per_piece = (piece_length as usize).div_ceil(SUBPIECE_SIZE as usize);
        let num_subpieces = num_pieces.saturating_sub(1) * subpieces_per_piece
            + (last_piece_length as usize).div_ceil(SUBPIECE_SIZE as usize);
        Self {
            free: BitVec::repeat(true, num_subpieces).into(),
            received: BitVec::repeat(false, num_subpieces).into(),
            completed_pieces: BitVec::repeat(false, num_pieces).into(),
            peer_has_pieces: Default::default(),
            subpieces_per_piece,
            last_piece_length: last_piece_length as u32,
            piece_length: piece_length as u32,
            #[cfg(not(test))]
            rng_gen: rand::make_rng(),
            #[cfg(test)]
            rng_gen: SmallRng::seed_from_u64(0xbeefdead),
        }
    }

    pub(crate) fn set_completed_bitfield(&mut self, completed_pieces: BitBox<u8, Msb0>) {
        assert_eq!(self.completed_pieces.len(), completed_pieces.len());
        for index in completed_pieces.iter_ones() {
            let range = self.subpiece_range(index);
            self.free[range.clone()].fill(false);
            self.received[range].fill(true);
        }
        self.completed_pieces = completed_pieces;
    }

    /// The bits that belong to the piece in `free` and `received`
    #[inline]
    fn subpiece_range(&self, index: usize) -> Range<usize> {
        let start = index * self.subpieces_per_piece;
        start..(start + self.subpieces_per_piece).min(self.received.len())
    }

    #[inline]
    fn subpiece_bit(&self, index: i32, offset: i32) -> usize {
        index as usize * self.subpieces_per_piece + (offset / SUBPIECE_SIZE) as usize
    }

    fn subpiece_from_bit(&self, bit: usize) -> Subpiece {
        let index = (bit / self.subpieces_per_piece) as i32;
        let offset = (bit % self.subpieces_per_piece) as i32 * SUBPIECE_SIZE;
        Subpiece {
            index,
            offset,
            size: self.subpiece_len(index, offset),
            released: false,
        }
    }

    /// All subpieces have the same length except for the last one in a piece
    #[inline]
    pub fn subpiece_len(&self, index: i32, offset: i32) -> i32 {
        SUBPIECE_SIZE.min(self.piece_len(index) as i32 - offset)
    }

    /// Request up to `max` free subpieces in the piece, in order
    pub fn take_free(&mut self, index: i32, max: usize) -> impl Iterator<Item = Subpiece> {
        let range = self.subpiece_range(index as usize);
        std::iter::from_fn(move || {
            let bit = range.start + self.free[range.clone()].first_one()?;
            self.free.set(bit, false);
            Some(self.subpiece_from_bit(bit))
        })
        .take(max)
    }

    // Can we request anything in the piece?
    #[inline]
    pub fn piece_has_free(&self, index: usize) -> bool {
        self.free[self.subpiece_range(index)].any()
    }

    /// Only relevant for pieces that have free subpieces
    fn piece_priority(&self, index: usize) -> PiecePriority {
        if self.is_piece_requested(index) {
            PiecePriority::Requested
        } else if self.received[self.subpiece_range(index)].any() {
            PiecePriority::Abandoned
        } else {
            PiecePriority::Untouched
        }
    }

    /// Everything the peer has is already requested, find a subpiece that is worth requesting from
    /// this peer as well
    pub fn endgame_subpiece(
        &mut self,
        connection_id: ConnectionId,
        excluded: &[i32],
    ) -> Option<Subpiece> {
        let peer_pieces = self.peer_has_pieces.get(connection_id)?;
        let requested: Vec<usize> = self
            .completed_pieces
            .iter_zeros()
            .filter(|index| peer_pieces[*index] && !excluded.contains(&(*index as i32)))
            .flat_map(|index| self.subpiece_range(index))
            .filter(|bit| !self.free[*bit] && !self.received[*bit])
            .collect();
        // Pick randomly to prevent everyone requesting the same piece
        let bit = *requested.choose(&mut self.rng_gen)?;
        Some(self.subpiece_from_bit(bit))
    }

    // Find the piece the peer should be requesting from skipping the excluded list
    pub fn find_piece(&mut self, connection_id: ConnectionId, excluded: &[i32]) -> Option<i32> {
        let peer_pieces = self.peer_has_pieces.get(connection_id)?;
        let num_pieces = self.completed_pieces.len();
        // Start out with random pieces to quickly get something that others don't have
        if (self.completed_pieces.count_ones() as f32) < num_pieces as f32 * 0.05 {
            // Pick abandoned pieces first
            let abandoned = peer_pieces.iter_ones().find(|index| {
                self.piece_has_free(*index)
                    && self.piece_priority(*index) == PiecePriority::Abandoned
                    && !excluded.contains(&(*index as i32))
            });
            if let Some(index) = abandoned {
                return Some(index as i32);
            }
            for _ in 0..5 {
                let index = self.rng_gen.random_range(0..num_pieces);
                if peer_pieces[index]
                    && self.free[self.subpiece_range(index)].all()
                    && !excluded.contains(&(index as i32))
                {
                    return Some(index as i32);
                }
            }
        }
        // Highest priority first and then the rarest one
        peer_pieces
            .iter_ones()
            .filter(|index| self.piece_has_free(*index) && !excluded.contains(&(*index as i32)))
            .min_by_key(|index| {
                (
                    self.piece_priority(*index),
                    self.num_peers_with_piece(*index),
                )
            })
            .map(|index| index as i32)
    }

    fn num_peers_with_piece(&self, index: usize) -> usize {
        self.peer_has_pieces
            .values()
            .filter(|peer_pieces| peer_pieces[index])
            .count()
    }

    /// Give up on a request so that the subpiece can be requested from other peers. This
    /// is a no-op if the request already has been released
    pub fn release(&mut self, subpiece: &mut Subpiece) {
        if std::mem::replace(&mut subpiece.released, true) {
            return;
        }
        let bit = self.subpiece_bit(subpiece.index, subpiece.offset);
        // It might have been received from another peer
        self.free.set(bit, !self.received[bit]);
    }

    #[inline]
    pub fn has_received(&self, index: i32, offset: i32) -> bool {
        self.received[self.subpiece_bit(index, offset)]
    }

    pub fn mark_received(&mut self, index: i32, offset: i32) {
        let bit = self.subpiece_bit(index, offset);
        debug_assert!(!self.received[bit]);
        self.received.set(bit, true);
        self.free.set(bit, false);
    }

    /// Forget the received parts of a piece, it has to be downloaded from scratch. Nothing in it
    /// may be requested.
    pub fn mark_not_received(&mut self, index: usize) {
        debug_assert!(!self.completed_pieces[index]);
        debug_assert!(!self.is_piece_requested(index));
        let range = self.subpiece_range(index);
        self.free[range.clone()].fill(true);
        self.received[range].fill(false);
    }

    #[inline]
    pub fn mark_complete(&mut self, index: usize) {
        debug_assert!(!self.completed_pieces[index]);
        debug_assert!(self.has_downloaded(index));
        self.completed_pieces.set(index, true);
    }

    #[inline]
    pub fn bitfield_received(&self, connection_id: ConnectionId) -> bool {
        self.peer_has_pieces.contains_key(connection_id)
    }

    /// Set all the pieces the peer has, returns if any of them are interesting
    pub fn peer_bitfield(
        &mut self,
        connection_id: ConnectionId,
        peer_pieces: BitBox<u8, Msb0>,
    ) -> bool {
        self.peer_has_pieces.insert(connection_id, peer_pieces);
        self.is_interesting(connection_id)
    }

    /// Does the peer have any piece that we've yet to complete?
    pub fn is_interesting(&self, connection_id: ConnectionId) -> bool {
        self.peer_has_pieces
            .get(connection_id)
            .is_some_and(|peer_pieces| {
                peer_pieces
                    .domain()
                    .zip(self.completed_pieces.domain())
                    .any(|(has, completed)| has & !completed != 0)
            })
    }

    #[inline]
    pub fn peer_has_piece(&self, connection_id: ConnectionId, index: usize) -> bool {
        self.peer_has_pieces
            .get(connection_id)
            .and_then(|peer_pieces| peer_pieces.get(index))
            .is_some_and(|has_piece| *has_piece)
    }

    /// Record that a peer advertised having `piece_index` (Have message),
    /// returns if the piece is interesting. Creates the peer's bitbox on first call.
    pub fn peer_gained_piece(&mut self, connection_id: ConnectionId, piece_index: usize) -> bool {
        let num_pieces = self.completed_pieces.len();
        let peer_pieces = self
            .peer_has_pieces
            .entry(connection_id)
            .expect("peer must remain in primary map")
            .or_insert_with(|| BitVec::repeat(false, num_pieces).into());
        peer_pieces.set(piece_index, true);
        !self.completed_pieces[piece_index]
    }

    /// Record that the peer no longer has `piece_index`
    pub fn peer_lost_piece(&mut self, connection_id: ConnectionId, piece_index: usize) {
        if let Some(peer_pieces) = self.peer_has_pieces.get_mut(connection_id) {
            peer_pieces.set(piece_index, false);
        }
    }

    /// Forget which pieces the peer has. Doesn't release its requests
    pub fn remove_peer(&mut self, connection_id: ConnectionId) {
        self.peer_has_pieces.remove(connection_id);
    }

    #[inline]
    pub fn completed_all(&self) -> bool {
        self.completed_pieces.all()
    }

    #[inline]
    pub fn completed_none(&self) -> bool {
        self.completed_pieces.not_any()
    }

    #[inline]
    pub fn completed_clone(&self) -> BitBox<u8, Msb0> {
        self.completed_pieces.clone()
    }

    /// Per-piece completion progress (downloaded *and* hash-verified),
    /// built by cloning the completed-piece bitfield directly.
    #[inline]
    pub fn progress(&self) -> TorrentProgress {
        TorrentProgress::new(self.completed_pieces.clone())
    }

    #[inline]
    pub fn has_downloaded(&self, index: usize) -> bool {
        self.received[self.subpiece_range(index)].all()
    }

    #[inline]
    pub fn is_complete(&self, index: usize) -> bool {
        self.completed_pieces[index]
    }

    #[inline]
    pub fn total_completed(&self) -> usize {
        self.completed_pieces.count_ones()
    }

    #[inline]
    pub fn is_in_progress(&self, index: usize) -> bool {
        !self.completed_pieces[index] && !self.free[self.subpiece_range(index)].all()
    }

    pub fn total_in_progress(&self) -> usize {
        (0..self.completed_pieces.len())
            .filter(|index| self.is_in_progress(*index))
            .count()
    }

    #[inline]
    pub fn is_piece_requested(&self, index: usize) -> bool {
        let range = self.subpiece_range(index);
        let num_received = self.received[range.clone()].count_ones();
        self.free[range.clone()].count_ones() + num_received < range.len()
    }

    #[cfg(test)]
    pub fn total_requested(&self) -> usize {
        (0..self.completed_pieces.len())
            .filter(|index| self.is_piece_requested(*index))
            .count()
    }

    #[inline]
    pub fn piece_len(&self, index: i32) -> u32 {
        if index == (self.completed_pieces.len() as i32 - 1) {
            self.last_piece_length
        } else {
            self.piece_length
        }
    }

    #[inline]
    pub fn avg_piece_length(&self) -> u32 {
        self.piece_length
    }
}

#[derive(Debug)]
pub struct DownloadedPiece {
    pub index: usize,
    pub hash_matched: bool,
    pub buffer: Buffer,
    pub downloaders: SmallVec<ConnectionId, 5>,
}

#[derive(Debug)]
pub struct Piece {
    // Contains the piece data, will be sized as like the average piece size
    pub piece_data: Buffer,
    /// Connections that contributed bytes to the piece, used to assign blame
    /// on hash failures.
    pub downloaders: SmallVec<ConnectionId, 5>,
}

impl Piece {
    pub fn new(piece_data: Buffer) -> Self {
        Self {
            piece_data,
            downloaders: Default::default(),
        }
    }

    pub fn on_subpiece(&mut self, conn_id: ConnectionId, begin: i32, data: &[u8]) {
        if !self.downloaders.contains(&conn_id) {
            self.downloaders.push(conn_id);
        }
        let begin = begin as usize;
        self.piece_data.raw_mut_slice()[begin..(begin + data.len())].copy_from_slice(data);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use slotmap::KeyData;

    const PIECE_LENGTH: i64 = SUBPIECE_SIZE as i64 * 4;

    fn conn_id(id: u64) -> ConnectionId {
        // The version (upper bits) must be odd for occupied slots
        ConnectionId::from(KeyData::from_ffi((1 << 32) | id))
    }

    /// Four subpieces per piece
    fn setup(length: i64) -> PieceSelector {
        PieceSelector::new(&Torrent {
            announce: None,
            announce_list: None,
            length,
            files: None,
            name: "test".to_owned(),
            piece_length: PIECE_LENGTH,
            pieces: vec![vec![0; 20]; (length as usize).div_ceil(PIECE_LENGTH as usize)],
            extra_fields: None,
            extra_info_fields: None,
        })
    }

    fn add_peer(selector: &mut PieceSelector, id: u64, pieces: &[usize]) -> ConnectionId {
        for piece in pieces {
            selector.peer_gained_piece(conn_id(id), *piece);
        }
        conn_id(id)
    }

    /// Pretend that enough has been completed to not pick pieces at random
    fn complete_piece(selector: &mut PieceSelector, index: usize) {
        for offset in 0..4 {
            selector.mark_received(index as i32, offset * SUBPIECE_SIZE);
        }
        selector.mark_complete(index);
    }

    /// Request a single subpiece from the best piece the peer has
    fn request_next(selector: &mut PieceSelector, peer: ConnectionId) -> Option<Subpiece> {
        let index = selector.find_piece(peer, &[])?;
        let subpiece = selector.take_free(index, 1).next();
        assert!(subpiece.is_some(), "Piece without free subpieces picked");
        subpiece
    }

    #[track_caller]
    fn assert_consistent(selector: &PieceSelector) {
        assert!((selector.received.clone() & &selector.free).not_any());
        for index in selector.completed_pieces.iter_ones() {
            assert!(selector.has_downloaded(index));
        }
    }

    fn availability(selector: &PieceSelector) -> Vec<usize> {
        (0..selector.completed_pieces.len())
            .map(|index| selector.num_peers_with_piece(index))
            .collect()
    }

    #[test]
    fn last_piece_might_be_shorter() {
        // The last piece consist of one full subpiece and one that is 100 bytes long
        let mut selector = setup(PIECE_LENGTH + SUBPIECE_SIZE as i64 + 100);
        let peer = add_peer(&mut selector, 1, &[0, 1]);
        let mut take = |index| -> Vec<_> {
            let subpieces = selector.take_free(index, 10);
            subpieces.map(|s| (s.index, s.offset, s.size)).collect()
        };
        const SIZE: i32 = SUBPIECE_SIZE;
        assert_eq!(take(1), [(1, 0, SIZE), (1, SIZE, 100)]);
        // Nothing spills over from one piece to another
        let first_piece = [0, 1, 2, 3].map(|i| (0, i * SIZE, SIZE));
        assert_eq!(take(0), first_piece);
        assert_eq!(selector.find_piece(peer, &[]), None);
        selector.mark_received(1, 0);
        assert!(!selector.has_downloaded(1));
        selector.mark_received(1, SUBPIECE_SIZE);
        assert!(selector.has_downloaded(1));
        assert_consistent(&selector);
    }

    #[test]
    fn picks_rarest_piece_first() {
        let mut selector = setup(PIECE_LENGTH * 5);
        complete_piece(&mut selector, 0);
        let peer = add_peer(&mut selector, 1, &[1, 2, 3]);
        add_peer(&mut selector, 2, &[1, 2, 4]);
        let other = add_peer(&mut selector, 3, &[1, 4]);
        assert_eq!(selector.find_piece(peer, &[]), Some(3));
        assert_ne!(selector.find_piece(peer, &[3]), Some(3));
        assert_eq!(selector.find_piece(peer, &[1, 2, 3]), None);

        // Unless a more common one only is missing a part that nobody is downloading
        let mut request = selector.take_free(1, 1).next().unwrap();
        selector.mark_received(1, SUBPIECE_SIZE);
        assert_eq!(selector.find_piece(peer, &[]), Some(3));
        selector.release(&mut request);
        assert_eq!(selector.find_piece(peer, &[]), Some(1));

        // Announcing a piece twice doesn't make it more common
        add_peer(&mut selector, 1, &[3, 3]);
        assert_eq!(availability(&selector), [0, 3, 2, 1, 2]);
        // Peers that disconnect or lose pieces no longer count
        selector.remove_peer(other);
        selector.remove_peer(other);
        selector.peer_lost_piece(peer, 1);
        selector.peer_lost_piece(peer, 1);
        assert_eq!(availability(&selector), [0, 1, 2, 1, 1]);
        assert_consistent(&selector);
    }

    #[test]
    fn helps_out_with_pieces_only_when_there_is_nothing_else() {
        let mut selector = setup(PIECE_LENGTH * 4);
        complete_piece(&mut selector, 0);
        let peer_a = add_peer(&mut selector, 1, &[1]);
        // Piece 1 is the rarest one that B has
        let peer_b = add_peer(&mut selector, 2, &[1, 2]);
        add_peer(&mut selector, 3, &[2]);
        add_peer(&mut selector, 4, &[2]);

        assert_eq!(request_next(&mut selector, peer_a).unwrap().index, 1);
        assert_eq!(selector.find_piece(peer_b, &[]), Some(2));
        assert_eq!(selector.take_free(2, 4).count(), 4);
        // Nothing is requested twice
        for subpiece in 1..4 {
            let shared = request_next(&mut selector, peer_b).unwrap();
            assert_eq!((shared.index, shared.offset), (1, subpiece * SUBPIECE_SIZE));
        }
        assert_eq!(selector.find_piece(peer_b, &[]), None);
        // It has to be done explicitly
        assert!(selector.endgame_subpiece(peer_b, &[]).is_some());
        assert_eq!(selector.endgame_subpiece(peer_b, &[1, 2]), None);
        assert_consistent(&selector);
    }

    #[test]
    fn random_pieces_are_untouched() {
        // Nothing is completed so pieces are picked at random
        let mut selector = setup(PIECE_LENGTH * 3);
        let peer = add_peer(&mut selector, 1, &[0, 1, 2]);
        assert_eq!(selector.take_free(0, 1).count(), 1);
        selector.mark_received(0, SUBPIECE_SIZE);
        selector.mark_received(2, 0);
        for _ in 0..50 {
            assert_eq!(selector.find_piece(peer, &[2]), Some(1));
        }
        // Finishing what's already started is even better
        assert_eq!(selector.find_piece(peer, &[]), Some(2));
    }

    #[test]
    fn take_free_skips_requested_and_received() {
        let mut selector = setup(PIECE_LENGTH * 2);
        let offsets = |subpieces: &[Subpiece]| -> Vec<i32> {
            let subpieces = subpieces.iter();
            subpieces.map(|s| s.offset / SUBPIECE_SIZE).collect()
        };
        assert_eq!(selector.take_free(0, 0).count(), 0);
        let mut requested: Vec<_> = selector.take_free(0, 2).collect();
        assert_eq!(offsets(&requested), [0, 1]);
        selector.mark_received(0, 2 * SUBPIECE_SIZE);
        selector.release(&mut requested[0]);
        assert!(selector.piece_has_free(0));
        // No more than what's left
        let rest: Vec<_> = selector.take_free(0, 10).collect();
        assert_eq!(offsets(&rest), [0, 3]);
        assert!(!selector.piece_has_free(0));
        assert!(!selector.has_downloaded(0));
        assert!(selector.is_in_progress(0));
        // Nothing is requested unless it's consumed
        drop(selector.take_free(1, 4));
        assert!(!selector.is_in_progress(1));
        assert_consistent(&selector);
    }

    #[test]
    fn received_subpieces_are_never_free() {
        let mut selector = setup(PIECE_LENGTH);
        // Received from someone else before the request was given up on
        let mut timed_out = selector.take_free(0, 1).next().unwrap();
        selector.mark_received(0, timed_out.offset);
        selector.release(&mut timed_out);
        assert_consistent(&selector);
        // And the other way around, the data was just late
        let mut late = selector.take_free(0, 1).next().unwrap();
        assert_ne!(late.offset, timed_out.offset);
        selector.release(&mut late);
        selector.mark_received(0, late.offset);
        assert_consistent(&selector);
        assert_eq!(selector.take_free(0, 4).count(), 2);
    }

    #[test]
    fn nothing_is_picked_from_peers_without_pieces() {
        let mut selector = setup(PIECE_LENGTH * 4);
        let unknown = conn_id(1);
        assert_eq!(selector.find_piece(unknown, &[]), None);
        assert_eq!(selector.endgame_subpiece(unknown, &[]), None);
        assert!(!selector.is_interesting(unknown));
        let peer = add_peer(&mut selector, 2, &[2]);
        assert_eq!(selector.find_piece(peer, &[2]), None);
        assert!(!selector.peer_has_piece(peer, 1));
        assert!(!selector.peer_has_piece(peer, usize::MAX));
        assert!(selector.is_interesting(peer));
        complete_piece(&mut selector, 2);
        assert!(!selector.is_interesting(peer));
        assert_eq!(selector.find_piece(peer, &[]), None);
    }

    #[test]
    fn releasing_twice_does_not_affect_others() {
        let mut selector = setup(PIECE_LENGTH);
        let peer_a = add_peer(&mut selector, 1, &[0]);
        let peer_b = add_peer(&mut selector, 2, &[0]);
        let mut timed_out = request_next(&mut selector, peer_a).unwrap();
        selector.release(&mut timed_out);
        assert!(!selector.is_in_progress(0));
        let taken_over = request_next(&mut selector, peer_b).unwrap();
        assert_eq!(taken_over.offset, timed_out.offset);
        selector.release(&mut timed_out);
        assert_eq!(selector.total_requested(), 1);
        assert_consistent(&selector);
    }

    #[test]
    fn resumed_pieces_are_not_requested() {
        let mut selector = setup(PIECE_LENGTH * 2 + 1);
        let mut completed: BitBox<u8, Msb0> = BitVec::repeat(false, 3).into();
        completed.set(0, true);
        completed.set(2, true);
        selector.set_completed_bitfield(completed);
        assert_consistent(&selector);
        let peer = add_peer(&mut selector, 1, &[0, 1, 2]);
        for _ in 0..4 {
            assert_eq!(request_next(&mut selector, peer).unwrap().index, 1);
        }
        assert_eq!(selector.find_piece(peer, &[]), None);
    }

    /// Several peers downloading everything whilst requests time out, hashes don't
    /// match and peers come and go.
    #[test]
    fn bookkeeping_stays_consistent() {
        for seed in 0..10 {
            let mut rng = SmallRng::seed_from_u64(seed);
            let num_pieces = 9;
            let mut selector = setup(PIECE_LENGTH * num_pieces as i64 - SUBPIECE_SIZE as i64 - 7);
            let mut inflight: Vec<(ConnectionId, Subpiece)> = Vec::new();
            for step in 0..3000 {
                let peer = conn_id(rng.random_range(1..5));
                let index = rng.random_range(0..num_pieces);
                match rng.random_range(0..100) {
                    0..40 => {
                        if let Some(index) = selector.find_piece(peer, &[]) {
                            assert!(selector.peer_has_piece(peer, index as usize));
                            let max = rng.random_range(1..6);
                            let subpieces: Vec<_> = selector.take_free(index, max).collect();
                            assert!((1..=max).contains(&subpieces.len()));
                            for subpiece in subpieces {
                                assert!(!selector.has_received(subpiece.index, subpiece.offset));
                                inflight.push((peer, subpiece));
                            }
                        } else if let Some(subpiece) = selector.endgame_subpiece(peer, &[]) {
                            assert!(!selector.has_received(subpiece.index, subpiece.offset));
                            inflight.push((peer, subpiece));
                        }
                    }
                    40..75 if !inflight.is_empty() => {
                        let i = rng.random_range(0..inflight.len());
                        let (_, subpiece) = inflight.swap_remove(i);
                        if !selector.has_received(subpiece.index, subpiece.offset) {
                            selector.mark_received(subpiece.index, subpiece.offset);
                        }
                        let index = subpiece.index as usize;
                        if selector.has_downloaded(index) && !selector.is_complete(index) {
                            if rng.random_bool(0.5) {
                                selector.mark_complete(index);
                            } else {
                                selector.mark_not_received(index);
                            }
                        }
                    }
                    75..85 if !inflight.is_empty() => {
                        let i = rng.random_range(0..inflight.len());
                        selector.release(&mut inflight[i].1);
                    }
                    85..95 => {
                        let is_interesting = selector.peer_gained_piece(peer, index);
                        assert_eq!(is_interesting, !selector.is_complete(index));
                    }
                    95..98 => selector.peer_lost_piece(peer, index),
                    98 => {
                        inflight.retain_mut(|(owner, subpiece)| {
                            if *owner == peer {
                                selector.release(subpiece);
                            }
                            *owner != peer
                        });
                        selector.remove_peer(peer);
                    }
                    _ => {}
                }
                assert_consistent(&selector);
                if step % 1000 == 999 {
                    // Once everything is released nothing may be left behind
                    for (_, mut subpiece) in inflight.drain(..) {
                        selector.release(&mut subpiece);
                    }
                    assert_eq!(selector.total_requested(), 0);
                }
            }
            // The download can always be completed
            let peer = conn_id(9);
            selector.peer_bitfield(peer, BitVec::repeat(true, num_pieces).into());
            while let Some(subpiece) = request_next(&mut selector, peer) {
                selector.mark_received(subpiece.index, subpiece.offset);
            }
            assert!((0..num_pieces).all(|index| selector.has_downloaded(index)));
            assert_consistent(&selector);
        }
    }
}
