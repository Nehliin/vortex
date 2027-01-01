use std::{
    ffi::{CString, OsStr},
    io,
    os::{
        fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
        unix::{
            ffi::OsStrExt,
            fs::{MetadataExt, OpenOptionsExt},
        },
    },
    path::{Path, PathBuf},
    rc::Rc,
};

use lava_torrent::torrent::v1::Torrent;

use crate::{buf_pool::Buffer, connection_manager::ConnectionId};

#[derive(Debug)]
pub struct File {
    file: OwnedFd,
    len: usize,
}

impl File {
    fn create_at(directory: &OwnedFd, name: &OsStr, size: usize) -> io::Result<Self> {
        let name = CString::new(name.as_bytes())
            .map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
        // Resolve only the final component beneath an already opened directory.
        // O_NOFOLLOW rejects symlinks, including ones replaced during opening.
        let fd = unsafe {
            libc::openat(
                directory.as_raw_fd(),
                name.as_ptr(),
                libc::O_CREAT
                    | libc::O_RDWR
                    | libc::O_CLOEXEC
                    | libc::O_NOFOLLOW
                    | libc::O_NONBLOCK,
                0o666,
            )
        };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let file = unsafe { std::fs::File::from_raw_fd(fd) };
        if !file.metadata()?.is_file() {
            return Err(io::Error::from(io::ErrorKind::InvalidInput));
        }

        let current_size = file.metadata()?.size();
        if current_size < size as u64 {
            unsafe {
                let res = libc::fallocate(
                    file.as_raw_fd(),
                    0,
                    current_size as i64,
                    size as i64 - current_size as i64,
                );
                if res != 0 {
                    return Err(io::Error::last_os_error());
                }
            }
        }

        debug_assert_eq!(file.metadata()?.size(), size as _);
        Ok(Self {
            file: file.into(),
            len: size,
        })
    }

    pub fn as_fd(&self) -> RawFd {
        self.file.as_raw_fd()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }
}

// Validate all metadata paths before creating any directories or files. Inspect
// raw components because Path::components normalizes away embedded `.` segments.
fn validate_relative_path(path: &Path, single_component: bool) -> io::Result<()> {
    let bytes = path.as_os_str().as_bytes();
    if bytes.is_empty()
        || bytes.contains(&0)
        || (single_component && bytes.contains(&b'/'))
        || bytes
            .split(|byte| *byte == b'/')
            .any(|part| part.is_empty() || part == b"." || part == b"..")
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid torrent path",
        ));
    }
    Ok(())
}

fn open_directory_at(parent: &OwnedFd, name: &OsStr) -> io::Result<OwnedFd> {
    let name =
        CString::new(name.as_bytes()).map_err(|_| io::Error::from(io::ErrorKind::InvalidInput))?;
    let result = unsafe { libc::mkdirat(parent.as_raw_fd(), name.as_ptr(), 0o777) };
    if result < 0 {
        let err = io::Error::last_os_error();
        if err.kind() != io::ErrorKind::AlreadyExists {
            return Err(err);
        }
    }
    // Keep each parent pinned by its descriptor, so replacing a path component
    // with a symlink cannot redirect subsequent filesystem operations.
    let fd = unsafe {
        libc::openat(
            parent.as_raw_fd(),
            name.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW,
        )
    };
    if fd < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

#[derive(Debug)]
struct TorrentFile {
    // Index of the piece this file starts in
    start_piece: i32,
    // Offset within the start piece
    start_offset: i32,
    // Index of the piece this file ends in. If it hits a piece boundary it will be the next piece
    end_piece: i32,
    // Offset within the end piece
    end_offset: i32,
    // File handle
    file_handle: File,
}

#[derive(Debug, Clone, Copy)]
pub enum DiskOpType {
    Write,
    Read {
        // Connection that triggered the read
        connection_idx: ConnectionId,
        // Offset in the piece we want to read and the total length of the read
        // (across all files). These are only used to propagate the information
        // to the event so the correct data can be returned
        piece_offset: i32,
        length: usize,
    },
}

#[derive(Debug)]
pub struct DiskOp {
    pub fd: RawFd,
    pub piece_idx: i32,
    pub file_offset: usize,
    // Relative to the start of the read/written range, NOT the start of the piece
    pub buffer_offset: usize,
    // write/read length
    pub operation_len: usize,
    pub op_type: DiskOpType,
    pub buffer: Rc<Buffer>,
}

#[derive(Debug)]
pub struct FileStore {
    avg_piece_size: u64,
    files: Vec<TorrentFile>,
}

impl FileStore {
    pub fn new(root: impl AsRef<Path>, torrent_info: &Torrent) -> io::Result<Self> {
        fn new_impl(root: &Path, torrent_info: &Torrent) -> io::Result<FileStore> {
            let mut result = Vec::new();
            let mut start_piece = 0;
            let mut start_offset = 0;

            let piece_length = torrent_info.piece_length as u64;

            // why would you make me do this lava torrent?
            let files = torrent_info.files.clone().unwrap_or_else(|| {
                vec![lava_torrent::torrent::v1::File {
                    length: torrent_info.length,
                    path: PathBuf::from(torrent_info.name.clone()),
                    extra_fields: None,
                }]
            });

            validate_relative_path(Path::new(&torrent_info.name), true)?;
            for file in &files {
                validate_relative_path(&file.path, false)?;
            }

            // The caller-selected root is trusted; every metadata-controlled
            // component below it is opened relative to a directory descriptor.
            std::fs::create_dir_all(root)?;
            let root: OwnedFd = std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(libc::O_DIRECTORY | libc::O_CLOEXEC)
                .open(root)?
                .into();
            let torrent_directory = open_directory_at(&root, OsStr::new(&torrent_info.name))?;

            for torrent_file in files {
                let num_pieces = (torrent_file.length as u64 + start_offset as u64) / piece_length;
                let offset = (torrent_file.length as u64 + start_offset as u64) % piece_length;
                let mut directory = torrent_directory.try_clone()?;
                let mut components = torrent_file.path.iter().peekable();
                while let Some(component) = components.next() {
                    if components.peek().is_some() {
                        directory = open_directory_at(&directory, component)?;
                    } else {
                        break;
                    }
                }
                let file_handle = File::create_at(
                    &directory,
                    torrent_file.path.file_name().expect("validated file path"),
                    torrent_file.length as usize,
                )?;

                let torrent_file = TorrentFile {
                    start_piece,
                    start_offset,
                    end_piece: start_piece + num_pieces as i32,
                    end_offset: offset as i32,
                    file_handle,
                };
                start_piece = torrent_file.end_piece;
                start_offset = torrent_file.end_offset;
                result.push(torrent_file)
            }
            Ok(FileStore {
                files: result,
                avg_piece_size: piece_length,
            })
        }
        new_impl(root.as_ref(), torrent_info)
    }

    /// Queue a read or write of `length` bytes at `piece_offset` inside the piece, one operation
    /// per file that overlaps with the range. The data always starts at the beginning of `buffer`.
    pub fn queue_disk_operation(
        &self,
        index: i32,
        piece_offset: i32,
        length: usize,
        buffer: Buffer,
        op_type: DiskOpType,
        // This is provided here as an argument to make State
        // which contains FileStore Send. That makes the lib easier to
        // use when writing applications
        pending_disk_operations: &mut Vec<DiskOp>,
    ) {
        // The kernel accesses the buffer via a raw pointer
        assert!(length <= buffer.raw_slice().len());
        let files = self
            .files
            .iter()
            .filter(|file| file.start_piece <= index && index <= file.end_piece);
        // Take offset into account when calculating impacted files
        let piece_start = piece_offset as usize;
        let piece_end = piece_start + length;
        let mut piece_cursor = piece_start;
        let buffer = Rc::new(buffer);
        for file in files {
            // Where in the _file_ does the piece start
            let file_index = (index - file.start_piece) as i64;
            // The offset might be negative here if the piece starts before the file
            let file_offset = file_index * self.avg_piece_size as i64 - file.start_offset as i64;
            // Where should the writing/reading start from (taking into account the already r/w parts)
            // NOTE: the r/w head should never be negative since we loop across all files in order
            // that are part of the piece. We should thus have already r/w the relevant parts
            // of the piece from the previous files to ensure we start at minimum on 0
            let current_file_cursor = file_offset + piece_cursor as i64;
            debug_assert!(current_file_cursor >= 0);
            let current_file_cursor = current_file_cursor as usize;
            // if we are past this file, move on to the next
            if current_file_cursor >= file.file_handle.len() {
                continue;
            }
            let max_possible_operation_length =
                (file.file_handle.len() - current_file_cursor).min(piece_end - piece_cursor);
            pending_disk_operations.push(DiskOp {
                fd: file.file_handle.as_fd(),
                piece_idx: index,
                file_offset: current_file_cursor,
                buffer_offset: piece_cursor - piece_start,
                operation_len: max_possible_operation_length,
                op_type,
                buffer: buffer.clone(),
            });
            piece_cursor += max_possible_operation_length;
            // Break early if we've covered the entire range
            if piece_cursor >= piece_end {
                break;
            }
        }
        // Must have covered all data
        debug_assert_eq!(piece_cursor, piece_end);
    }

    /// Synchronously check if a piece exists and has the correct hash.
    /// This is used during initialization to determine which pieces are already complete.
    /// Returns true if the piece data matches the expected hash.
    pub fn check_piece_hash_sync(
        &self,
        piece_index: i32,
        expected_hash: &[u8],
    ) -> io::Result<bool> {
        use sha1::Digest;

        let mut hasher = sha1::Sha1::new();
        let mut total_read = 0;

        let files = self
            .files
            .iter()
            .filter(|file| file.start_piece <= piece_index && piece_index <= file.end_piece);

        for file in files {
            // Where in the _file_ does the piece start
            let file_index = (piece_index - file.start_piece) as i64;
            // The offset might be negative here if the piece starts before the file
            let file_offset = file_index * self.avg_piece_size as i64 - file.start_offset as i64;
            let piece_offset_in_file = file_offset + total_read as i64;

            // we should always have read the files in order so that
            // total read ensures this offset to be greater than 0
            debug_assert!(piece_offset_in_file >= 0);
            let piece_offset_in_file = piece_offset_in_file as u64;

            let to_read = if piece_index == file.end_piece {
                // Either the piece ends within this file, then we should read
                // to that piece offset - how much we've already read
                // (end_offset is the offset relative to the entire piece)
                file.end_offset as usize - total_read
            } else {
                // Or the piece continues past this file (or ends exactly at the end of this file),
                // in that case we read the remainder of the piece up the maximum of the file length
                (self.avg_piece_size as usize - total_read).min(file.file_handle.len())
            };

            // Nothing to read, the file ends at a piece boundary
            if to_read == 0 {
                continue;
            }

            let fd = file.file_handle.as_fd();
            let mut buffer = vec![0u8; to_read];
            let mut bytes_read = 0;

            // pread might not read all bytes in one call, so loop until we get everything
            while bytes_read < to_read {
                let result = unsafe {
                    libc::pread(
                        fd,
                        buffer.as_mut_ptr().add(bytes_read) as *mut libc::c_void,
                        to_read - bytes_read,
                        (piece_offset_in_file + bytes_read as u64) as libc::off_t,
                    )
                };

                if result < 0 {
                    return Err(io::Error::last_os_error());
                } else if result == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "unexpected EOF while reading file",
                    ));
                }

                bytes_read += result as usize;
            }

            hasher.update(&buffer);
            total_read += to_read;
        }

        Ok(hasher.finalize().as_slice() == expected_hash)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use bytes::BufMut;
    use lava_torrent::torrent::v1::TorrentBuilder;
    use rand::RngExt;
    use slotmap::Key;
    use std::os::fd::FromRawFd;

    use super::*;

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(path: &str) -> Self {
            let path = format!("/tmp/{path}");
            std::fs::create_dir_all(&path).unwrap();
            let path: PathBuf = path.into();
            Self {
                path: std::fs::canonicalize(path).unwrap(),
            }
        }

        fn add_file(&self, file_path: &str, data: &[u8]) {
            let file_path = self.path.as_path().join(file_path);
            if let Some(parent) = file_path.parent() {
                std::fs::create_dir_all(parent).unwrap();
            }
            std::fs::write(file_path, data).unwrap();
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            std::fs::remove_dir_all(&self.path).unwrap();
        }
    }

    fn path_test_metadata() -> (TempDir, Torrent) {
        let source = TempDir::new(&format!("vortex_path_source_{}", rand::random::<u64>()));
        source.add_file("payload", &[1; 64]);
        let mut metadata = TorrentBuilder::new(&source.path, 256)
            .set_name("safe".to_owned())
            .build()
            .unwrap();
        metadata.files = Some(vec![lava_torrent::torrent::v1::File {
            length: 64,
            path: "nested/payload".into(),
            extra_fields: None,
        }]);
        (source, metadata)
    }

    #[test]
    fn rejects_invalid_names_before_creating_files() {
        let (_source, mut metadata) = path_test_metadata();
        let root = TempDir::new(&format!("vortex_path_names_{}", rand::random::<u64>()));
        for name in [
            "",
            ".",
            "..",
            "../escape",
            "/tmp/escape",
            "nested/name",
            "bad\0name",
        ] {
            metadata.name = name.to_owned();
            assert_eq!(
                FileStore::new(&root.path, &metadata).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
            assert_eq!(std::fs::read_dir(&root.path).unwrap().count(), 0);
        }
    }

    #[test]
    fn validates_all_file_paths_before_creating_files() {
        let (_source, mut metadata) = path_test_metadata();
        let root = TempDir::new(&format!("vortex_path_files_{}", rand::random::<u64>()));
        for path in [
            "",
            ".",
            "..",
            "../escape",
            "/tmp/escape",
            "nested/../../escape",
            "nested/./payload",
            "bad\0name",
        ] {
            let mut invalid = metadata.files.as_ref().unwrap()[0].clone();
            invalid.path = path.into();
            metadata.files.as_mut().unwrap().truncate(1);
            metadata.files.as_mut().unwrap().push(invalid);
            assert_eq!(
                FileStore::new(&root.path, &metadata).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
            assert_eq!(std::fs::read_dir(&root.path).unwrap().count(), 0);
        }
    }

    #[test]
    fn rejects_symlinks_at_every_metadata_controlled_level() {
        use std::os::unix::fs::symlink;
        let (_source, metadata) = path_test_metadata();
        for level in 0..3 {
            let root = TempDir::new(&format!("vortex_path_links_{}", rand::random::<u64>()));
            let outside = TempDir::new(&format!("vortex_path_outside_{}", rand::random::<u64>()));
            outside.add_file("payload", b"must remain unchanged");
            match level {
                0 => symlink(&outside.path, root.path.join("safe")).unwrap(),
                1 => {
                    std::fs::create_dir(root.path.join("safe")).unwrap();
                    symlink(&outside.path, root.path.join("safe/nested")).unwrap();
                }
                _ => {
                    std::fs::create_dir_all(root.path.join("safe/nested")).unwrap();
                    symlink(
                        outside.path.join("payload"),
                        root.path.join("safe/nested/payload"),
                    )
                    .unwrap();
                }
            }
            assert!(FileStore::new(&root.path, &metadata).is_err());
            assert_eq!(
                std::fs::read(outside.path.join("payload")).unwrap(),
                b"must remain unchanged"
            );
            assert_eq!(std::fs::read_dir(&outside.path).unwrap().count(), 1);
        }
    }

    #[test]
    fn opens_existing_nested_files_under_caller_selected_root() {
        use std::os::unix::fs::symlink;
        let (_source, metadata) = path_test_metadata();
        let root = TempDir::new(&format!("vortex_path_valid_{}", rand::random::<u64>()));
        root.add_file("safe/nested/payload", &[7; 64]);
        let alias = TempDir::new(&format!("vortex_path_alias_{}", rand::random::<u64>()));
        symlink(&root.path, alias.path.join("root")).unwrap();
        let store = FileStore::new(alias.path.join("root"), &metadata).unwrap();
        assert_eq!(store.files.len(), 1);
        assert_eq!(
            std::fs::read(root.path.join("safe/nested/payload")).unwrap(),
            [7; 64]
        );
    }

    fn create_buffer_with_data(data: &[u8]) -> Buffer {
        use crate::buf_pool::BufferPool;
        let mut pool = BufferPool::new("test", 1, data.len());
        let mut buffer = pool.get_buffer();
        buffer.raw_mut_slice()[..data.len()].copy_from_slice(data);
        unsafe { buffer.advance_mut(data.len()) };
        buffer
    }

    fn verified_write(
        file_store: &FileStore,
        piece_index: i32,
        piece_offset: i32,
        data: &[u8],
    ) -> Vec<DiskOp> {
        let mut pending_ops = Vec::new();
        file_store.queue_disk_operation(
            piece_index,
            piece_offset,
            data.len(),
            create_buffer_with_data(data),
            DiskOpType::Write,
            &mut pending_ops,
        );
        verify_disk_operations(file_store, piece_index, data.len(), &pending_ops);
        pending_ops
    }

    fn verified_read(
        file_store: &FileStore,
        piece_index: i32,
        piece_offset: i32,
        length: usize,
    ) -> Vec<DiskOp> {
        let mut pending_ops = Vec::new();
        file_store.queue_disk_operation(
            piece_index,
            piece_offset,
            length,
            create_buffer_with_data(&vec![0; length]),
            DiskOpType::Read {
                connection_idx: ConnectionId::null(),
                piece_offset,
                length,
            },
            &mut pending_ops,
        );
        verify_disk_operations(file_store, piece_index, length, &pending_ops);
        pending_ops
    }

    fn verify_disk_operations(
        file_store: &FileStore,
        piece_index: i32,
        length: usize,
        pending_ops: &[DiskOp],
    ) {
        // Verify basic properties
        assert!(
            !pending_ops.is_empty(),
            "Should create at least one disk operation"
        );

        // Verify total operation length matches the requested length
        let total_op_len: usize = pending_ops.iter().map(|op| op.operation_len).sum();
        assert_eq!(
            total_op_len, length,
            "Total operation length should equal the requested length"
        );

        // Verify buffer offsets are contiguous and cover the entire buffer
        let mut expected_buffer_offset = 0;
        for op in pending_ops {
            assert_eq!(
                op.buffer_offset, expected_buffer_offset,
                "Buffer offsets should be contiguous"
            );
            assert_eq!(
                op.piece_idx, piece_index,
                "All ops should have correct piece index"
            );
            expected_buffer_offset += op.operation_len;
        }

        // Verify file offsets are valid and within bounds
        // Group operations by file descriptor to check contiguity per file
        let mut ops_by_fd: HashMap<RawFd, Vec<&DiskOp>> = HashMap::new();
        for op in pending_ops {
            ops_by_fd.entry(op.fd).or_default().push(op);
        }

        for (fd, ops) in ops_by_fd {
            // Find the corresponding file in file_store
            let file = file_store
                .files
                .iter()
                .find(|f| f.file_handle.as_fd() == fd)
                .expect("DiskOp should reference a valid file");

            // Verify each operation is within file bounds
            for op in &ops {
                assert!(
                    op.file_offset < file.file_handle.len(),
                    "File offset {} should be within file length {}",
                    op.file_offset,
                    file.file_handle.len()
                );
                assert!(
                    op.file_offset + op.operation_len <= file.file_handle.len(),
                    "Operation end ({}) should be within file length {}",
                    op.file_offset + op.operation_len,
                    file.file_handle.len()
                );
            }

            // Verify file offsets within same file are contiguous
            if ops.len() > 1 {
                let mut sorted_ops = ops.clone();
                sorted_ops.sort_by_key(|op| op.file_offset);
                for window in sorted_ops.windows(2) {
                    let (prev, curr) = (window[0], window[1]);
                    assert_eq!(
                        prev.file_offset + prev.operation_len,
                        curr.file_offset,
                        "File offsets should be contiguous within the same file"
                    );
                }
            }
        }
    }

    // Execute disk operations manually for testing. Returns the data that would
    // end up in the buffer for reads.
    fn execute_disk_ops(disk_ops: &[DiskOp]) -> Vec<u8> {
        use std::os::unix::fs::FileExt;
        let mut read_data = Vec::new();
        for op in disk_ops {
            let file = unsafe { std::fs::File::from_raw_fd(op.fd) };
            let buffer_range = op.buffer_offset..op.buffer_offset + op.operation_len;

            match op.op_type {
                DiskOpType::Write => {
                    file.write_all_at(&op.buffer.raw_slice()[buffer_range], op.file_offset as u64)
                        .expect("Write should succeed");
                }
                DiskOpType::Read { length, .. } => {
                    read_data.resize(length, 0);
                    file.read_exact_at(&mut read_data[buffer_range], op.file_offset as u64)
                        .expect("Read should succeed");
                }
            }
            // Don't drop the file - it would close the fd which we don't own
            std::mem::forget(file);
        }
        read_data
    }

    fn assert_files_on_disk(root: &Path, files: &HashMap<String, Vec<u8>>) {
        for (path, expected_data) in files {
            let written_data = std::fs::read(root.join(path)).unwrap();
            assert_eq!(
                written_data.len(),
                expected_data.len(),
                "File {path} has wrong length"
            );
            assert_eq!(
                &written_data, expected_data,
                "File {path} has wrong content"
            );
        }
    }

    fn test_multifile(
        torrent_name: &str,
        piece_len: usize,
        subpiece_size: usize,
        file_data: HashMap<String, Vec<u8>>,
    ) {
        let torrent_tmp_dir = TempDir::new(&format!("{torrent_name}_torrent"));
        let download_tmp_dir = TempDir::new(&format!("{torrent_name}_download_dir"));
        file_data.iter().for_each(|(path, data)| {
            torrent_tmp_dir.add_file(path, data);
        });

        let torrent_info = TorrentBuilder::new(&torrent_tmp_dir.path, piece_len as i64)
            .set_name(torrent_name.to_string())
            .build()
            .unwrap();

        // why would you make me do this lava torrent?
        let files = torrent_info.files.clone().unwrap_or_else(|| {
            vec![lava_torrent::torrent::v1::File {
                length: torrent_info.length,
                path: PathBuf::from(torrent_info.name.clone()),
                extra_fields: None,
            }]
        });

        let all_data: Vec<_> = files
            .iter()
            .flat_map(|file| file_data.get(file.path.to_str().unwrap()).unwrap())
            .copied()
            .collect();
        let download_tmp_dir_path = download_tmp_dir.path.clone();
        let file_store = FileStore::new(&download_tmp_dir_path, &torrent_info).unwrap();

        // Write entire pieces
        for (index, piece) in all_data.chunks(piece_len).enumerate() {
            execute_disk_ops(&verified_write(&file_store, index as i32, 0, piece));
        }
        assert_files_on_disk(&download_tmp_dir.path.join(&torrent_info.name), &file_data);

        // Write one subpiece at a time to an empty directory. In reverse, since
        // they may arrive in any order
        let subpiece_tmp_dir = TempDir::new(&format!("{torrent_name}_subpiece_download_dir"));
        let file_store = FileStore::new(&subpiece_tmp_dir.path, &torrent_info).unwrap();
        let subpieces: Vec<_> = all_data
            .chunks(piece_len)
            .enumerate()
            .flat_map(|(index, piece)| {
                piece
                    .chunks(subpiece_size)
                    .enumerate()
                    .map(move |(i, data)| (index as i32, (i * subpiece_size) as i32, data))
            })
            .collect();
        for (index, offset, data) in subpieces.iter().rev() {
            execute_disk_ops(&verified_write(&file_store, *index, *offset, data));
        }
        assert_files_on_disk(&subpiece_tmp_dir.path.join(&torrent_info.name), &file_data);

        // Read them back, both in full and only the first part of it
        for (index, offset, data) in subpieces {
            for length in [data.len(), data.len().div_ceil(2)] {
                let disk_ops = verified_read(&file_store, index, offset, length);
                assert_eq!(execute_disk_ops(&disk_ops), data[..length]);
            }
        }
    }

    #[test]
    fn basic_multifile_alinged() {
        let files: HashMap<String, Vec<u8>> = (0..10)
            .map(|i| {
                let data = vec![i; 1024];
                (format!("test/file_{i}.txt"), data)
            })
            .collect();
        test_multifile("basic_multifile_alinged", 256, 32, files)
    }

    #[test]
    fn small_multifile_misalinged() {
        let files: HashMap<String, Vec<u8>> = [
            ("f1.txt".to_owned(), vec![1_u8; 64]),
            ("f2.txt".to_owned(), vec![2_u8; 100]),
            ("f3.txt".to_owned(), vec![3_u8; 50]),
            ("f4.txt".to_owned(), vec![4_u8; 20]),
            ("f5.txt".to_owned(), vec![5_u8; 10]),
            ("f6.txt".to_owned(), vec![6_u8; 268]),
        ]
        .into_iter()
        .collect();
        test_multifile("small_multifile_misalinged", 256, 32, files)
    }

    #[test]
    fn small_multifile_misalinged_files_and_subpiece() {
        let files: HashMap<String, Vec<u8>> = [
            ("f1.txt".to_owned(), vec![1_u8; 64]),
            ("f2.txt".to_owned(), vec![2_u8; 100]),
            ("f3.txt".to_owned(), vec![3_u8; 50]),
            ("f4.txt".to_owned(), vec![4_u8; 20]),
            ("f5.txt".to_owned(), vec![5_u8; 10]),
            ("f6.txt".to_owned(), vec![6_u8; 268]),
        ]
        .into_iter()
        .collect();
        test_multifile(
            "small_multifile_misalinged_files_and_subpiece",
            256,
            35,
            files,
        )
    }

    #[test]
    fn multifile_not_multiple_of_piece_size() {
        let files: HashMap<String, Vec<u8>> = [
            ("f1.txt".to_owned(), vec![1_u8; 64]),
            ("f2.txt".to_owned(), vec![2_u8; 256]),
            ("f3.txt".to_owned(), vec![3_u8; 50]),
            ("f4.txt".to_owned(), vec![4_u8; 20]),
            ("f5.txt".to_owned(), vec![5_u8; 10]),
            ("f6.txt".to_owned(), vec![6_u8; 300]),
        ]
        .into_iter()
        .collect();
        test_multifile("multifile_not_multiple_of_piece_size", 256, 32, files)
    }

    #[test]
    fn multifile_misalinged_v2() {
        let files: HashMap<String, Vec<u8>> = [
            ("f1.txt".to_owned(), vec![1_u8; 84]),
            ("f2.txt".to_owned(), vec![2_u8; 114]),
            ("f3.txt".to_owned(), vec![3_u8; 134]),
            ("f4.txt".to_owned(), vec![4_u8; 24]),
        ]
        .into_iter()
        .collect();
        test_multifile("multifile_misalinged_v2", 64, 8, files)
    }

    #[test]
    fn multifile_misalinged_v3() {
        let files: HashMap<String, Vec<u8>> = [
            ("f1.txt".to_owned(), vec![1_u8; 84]),
            ("f2.txt".to_owned(), vec![2_u8; 114]),
            ("f3.txt".to_owned(), vec![3_u8; 134]),
            ("f4.txt".to_owned(), vec![4_u8; 24]),
        ]
        .into_iter()
        .collect();
        test_multifile("multifile_misalinged_v3", 64, 8, files)
    }

    #[test]
    fn multifile_misalinged() {
        let files: HashMap<String, Vec<u8>> = (0..10)
            .map(|i| {
                let data = vec![i; 800];
                (format!("test/file_{i}.txt"), data)
            })
            .collect();
        test_multifile("multifile_misalinged", 256, 64, files);
    }

    #[test]
    fn basic_single_file_aligned() {
        let data: Vec<u8> = (0..)
            .map(|_| rand::rng().random::<u8>())
            .take(1024)
            .collect();
        let files: HashMap<String, Vec<u8>> =
            [("test_single.txt".to_owned(), data)].into_iter().collect();
        test_multifile("basic_single_file_aligned", 256, 8, files);
    }

    #[test]
    fn basic_single_file_aligned_unaligned_subpiece() {
        let data: Vec<u8> = (0..)
            .map(|_| rand::rng().random::<u8>())
            .take(1024)
            .collect();
        let files: HashMap<String, Vec<u8>> =
            [("test_single.txt".to_owned(), data)].into_iter().collect();
        test_multifile(
            "basic_single_file_aligned_unaligned_subpiece",
            256,
            10,
            files,
        );
    }

    #[test]
    fn single_file_misaligned() {
        let data: Vec<u8> = (0..)
            .map(|_| rand::rng().random::<u8>())
            .take(1354)
            .collect();
        let files: HashMap<String, Vec<u8>> =
            [("test_single.txt".to_owned(), data)].into_iter().collect();
        test_multifile("single_file_misaligned", 256, 32, files);
    }

    #[test]
    fn single_file_misaligned_v2() {
        let piece_size = 256;
        let subpiece_size = 32;
        let length = 282;
        let subpieces = length / subpiece_size;
        let mut data: Vec<u8> = (0..subpieces)
            .flat_map(|i| vec![i as u8; subpiece_size])
            .collect();
        data.append(&mut vec![subpieces as u8; length % subpiece_size]);
        assert_eq!(data.len(), length);
        let files: HashMap<String, Vec<u8>> =
            [("test_single.txt".to_owned(), data)].into_iter().collect();
        test_multifile(
            "single_file_misaligned_v2",
            piece_size,
            subpiece_size,
            files,
        );
    }

    #[test]
    fn disk_operations_for_all_valid_piece_indices() {
        // custom root to avoid conflict with concurrently running tests
        let root_dir = TempDir::new("disk_operations_indices");
        let download_tmp_dir = TempDir::new("disk_operations_indices_download");
        let file_name = "test/root/test_single.txt";
        let file_size = 10000;
        root_dir.add_file(file_name, &vec![1; file_size]);
        let piece_len = 256;

        let torrent_info = TorrentBuilder::new(&root_dir.path, piece_len as i64)
            .build()
            .unwrap();

        let file_store = FileStore::new(&download_tmp_dir.path, &torrent_info).unwrap();

        // Test that all valid piece indices work correctly
        let num_pieces = file_size.div_ceil(piece_len);
        for piece_idx in 0..num_pieces as i32 {
            let current_piece_len = if piece_idx == num_pieces as i32 - 1 {
                let remainder = file_size % piece_len;
                if remainder == 0 { piece_len } else { remainder }
            } else {
                piece_len
            };
            let piece_data = vec![1_u8; current_piece_len];

            // Should create valid disk operations
            let disk_ops = verified_write(&file_store, piece_idx, 0, &piece_data);
            assert!(
                !disk_ops.is_empty(),
                "Should create disk operations for valid piece index {}",
                piece_idx
            );
        }
    }
}
