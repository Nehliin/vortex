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
        // Rarest first but only help out with pieces other peers are
        // working on if there is nothing else do request
        peer_pieces
            .iter_ones()
            .filter(|index| self.piece_has_free(*index) && !excluded.contains(&(*index as i32)))
            .min_by_key(|index| (self.is_piece_requested(*index), self.num_peers_with_piece(*index)))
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
        }
        // TODO should this be done if deque is empty??
        debug_assert!(!self.holders.contains(&conn_id));
        self.holders.push(conn_id);
        deque
    }

    /// Removes `conn_id` as a holder, returns whether it held the piece
    pub fn release(&mut self, conn_id: ConnectionId) -> bool {
        if let Some(pos) = self.holders.iter().position(|holder| *holder == conn_id) {
            self.holders.swap_remove(pos);
            true
        } else {
            false
        }
    }

    pub fn into_downloaders_and_buffer(self) -> (SmallVec<ConnectionId, 5>, Buffer) {
        (self.downloaders, self.piece_data)
    }

    /// Returns if the subpiece is valid or not
    pub fn on_subpiece(
        &mut self,
        conn_id: ConnectionId,
        index: i32,
        begin: i32,
        data: &[u8],
    ) -> bool {
        // This subpice is part of the currently downloading piece
        debug_assert_eq!(self.index, index);
        let subpiece_index = begin / SUBPIECE_SIZE;
        if self.completed_subpieces[subpiece_index as usize] {
            return true;
        }
        log::trace!("Subpiece index received: {subpiece_index}",);
        let last_subpiece = subpiece_index == self.last_subpiece_index();
        if last_subpiece {
            if data.len() as i32 != self.last_subpiece_length {
                return false;
            }
        } else if data.len() as i32 != SUBPIECE_SIZE {
            return false;
        }
        let begin = begin as usize;
        if !self.downloaders.contains(&conn_id) {
            self.downloaders.push(conn_id);
        }
        self.piece_data.raw_mut_slice()[begin..(begin + data.len())].copy_from_slice(data);
        self.completed_subpieces.set(subpiece_index as usize, true);
        true
    }

    #[inline]
    pub fn last_subpiece_index(&self) -> i32 {
        self.completed_subpieces.len() as i32 - 1
    }

    #[inline]
    pub fn is_complete(&self) -> bool {
        self.completed_subpieces.all()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::buf_pool::BufferPool;
    use slotmap::KeyData;

    fn conn_id(id: u64) -> ConnectionId {
        ConnectionId::from(KeyData::from_ffi(id))
    }

    fn setup_piece(index: i32, piece_len: u32) -> (BufferPool, Piece) {
        let mut pool = BufferPool::new("test_pieces", 1, piece_len as usize);
        let buffer = pool.get_buffer();
        (pool, Piece::new(index, piece_len, buffer))
    }

    fn recycle(pool: &mut BufferPool, piece: Piece) {
        pool.return_buffer(piece.into_downloaders_and_buffer().1);
    }

    #[test]
    fn on_subpiece_rejects_truncated_data() {
        let (mut pool, mut piece) = setup_piece(0, (SUBPIECE_SIZE * 2) as u32);
        // Subpieces that aren't the last one must be exactly SUBPIECE_SIZE long
        assert!(!piece.on_subpiece(conn_id(1), 0, 0, &vec![1; SUBPIECE_SIZE as usize - 1]));
        assert!(!piece.completed_subpieces[0]);
        // Empty responses are truncated as well
        assert!(!piece.on_subpiece(conn_id(1), 0, 0, &[]));
        assert!(!piece.completed_subpieces[0]);
        // A peer whose data was rejected never contributed any bytes, so it must
        // not end up in the blame set
        assert!(piece.downloaders.is_empty());
        assert!(piece.on_subpiece(conn_id(1), 0, 0, &vec![1; SUBPIECE_SIZE as usize]));
        assert!(piece.completed_subpieces[0]);
        assert_eq!(&piece.downloaders[..], &[conn_id(1)]);
        assert!(!piece.is_complete());
        recycle(&mut pool, piece);
    }

    #[test]
    fn on_subpiece_rejects_oversized_data() {
        let (mut pool, mut piece) = setup_piece(0, (SUBPIECE_SIZE * 2) as u32);
        assert!(!piece.on_subpiece(conn_id(1), 0, 0, &vec![1; SUBPIECE_SIZE as usize + 1]));
        assert!(!piece.completed_subpieces[0]);
        assert!(piece.downloaders.is_empty());
        recycle(&mut pool, piece);
    }

    #[test]
    fn on_subpiece_last_subpiece_length_must_match() {
        // The last subpiece of this piece is only 100 bytes long
        let (mut pool, mut piece) = setup_piece(3, SUBPIECE_SIZE as u32 + 100);
        assert_eq!(piece.last_subpiece_index(), 1);
        assert_eq!(piece.last_subpiece_length, 100);
        // A full sized subpiece would overflow the piece
        assert!(!piece.on_subpiece(
            conn_id(1),
            3,
            SUBPIECE_SIZE,
            &vec![1; SUBPIECE_SIZE as usize]
        ));
        assert!(!piece.completed_subpieces[1]);
        // and a truncated one is rejected just like for any other subpiece
        assert!(!piece.on_subpiece(conn_id(1), 3, SUBPIECE_SIZE, &[1; 99]));
        assert!(!piece.completed_subpieces[1]);
        assert!(piece.downloaders.is_empty());
        assert!(piece.on_subpiece(conn_id(1), 3, 0, &vec![1; SUBPIECE_SIZE as usize]));
        assert!(!piece.is_complete());
        assert!(piece.on_subpiece(conn_id(1), 3, SUBPIECE_SIZE, &[1; 100]));
        assert!(piece.is_complete());
        recycle(&mut pool, piece);
    }

    #[test]
    fn on_subpiece_accepts_duplicates() {
        let (mut pool, mut piece) = setup_piece(0, (SUBPIECE_SIZE * 2) as u32);
        assert!(piece.on_subpiece(conn_id(1), 0, 0, &vec![1; SUBPIECE_SIZE as usize]));
        assert!(piece.on_subpiece(conn_id(1), 0, 0, &vec![2; SUBPIECE_SIZE as usize]));
        assert!(piece.completed_subpieces[0]);
        // The first received copy is kept
        assert_eq!(
            &piece.piece_data.raw_slice()[..SUBPIECE_SIZE as usize],
            &vec![1; SUBPIECE_SIZE as usize][..]
        );
        recycle(&mut pool, piece);
    }

    #[test]
    fn downloaders_only_contains_peers_that_contributed_bytes() {
        let (mut pool, mut piece) = setup_piece(0, (SUBPIECE_SIZE * 2) as u32);
        // Peer 1 delivers the first subpiece
        assert!(piece.on_subpiece(conn_id(1), 0, 0, &vec![1; SUBPIECE_SIZE as usize]));
        assert_eq!(&piece.downloaders[..], &[conn_id(1)]);
        // Peer 2 loses the race for the same subpiece. Its copy is dropped, so it
        // must not be credited or blamed for data that never landed in the buffer
        assert!(piece.on_subpiece(conn_id(2), 0, 0, &vec![2; SUBPIECE_SIZE as usize]));
        assert_eq!(&piece.downloaders[..], &[conn_id(1)]);
        // Peer 2 does deliver the second subpiece though
        assert!(piece.on_subpiece(
            conn_id(2),
            0,
            SUBPIECE_SIZE,
            &vec![2; SUBPIECE_SIZE as usize]
        ));
        assert!(piece.is_complete());
        assert_eq!(&piece.downloaders[..], &[conn_id(1), conn_id(2)]);
        recycle(&mut pool, piece);
    }

    #[test]
    fn downloaders_records_each_peer_once() {
        let (mut pool, mut piece) = setup_piece(0, (SUBPIECE_SIZE * 2) as u32);
        assert!(piece.on_subpiece(conn_id(1), 0, 0, &vec![1; SUBPIECE_SIZE as usize]));
        assert!(piece.on_subpiece(
            conn_id(1),
            0,
            SUBPIECE_SIZE,
            &vec![1; SUBPIECE_SIZE as usize]
        ));
        assert!(piece.is_complete());
        assert_eq!(&piece.downloaders[..], &[conn_id(1)]);
        recycle(&mut pool, piece);
    }
}
