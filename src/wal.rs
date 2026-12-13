//! Write-ahead log (WAL) for crash recovery and state reconstruction.
//!
//! The WAL ensures durability by:
//! - Appending state events before applying them to the database
//! - Supporting sequential reads for replay during recovery
//! - Automatic truncation after successful checkpoints
//! - Thread-safe concurrent writes with sequence numbers

use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::PathBuf;
use std::sync::Arc;
use thiserror::Error;
use tokio::sync::Mutex;

/// Sequence number for idempotent replay so events remain ordered across instances.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct SeqNo {
    pub instance_id: u64,
    pub local_seqno: u64,
}

impl SeqNo {
    pub fn new(instance_id: u64, local_seqno: u64) -> Self {
        Self {
            instance_id,
            local_seqno,
        }
    }

    pub fn to_bytes(self) -> [u8; 16] {
        let mut bytes = [0u8; 16];
        bytes[0..8].copy_from_slice(&self.instance_id.to_le_bytes());
        bytes[8..16].copy_from_slice(&self.local_seqno.to_le_bytes());
        bytes
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self, WalError> {
        if bytes.len() != 16 {
            return Err(WalError::CorruptRecord("Invalid seqno length".to_string()));
        }
        let instance_id = u64::from_le_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]);
        let local_seqno = u64::from_le_bytes([
            bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15],
        ]);
        Ok(Self {
            instance_id,
            local_seqno,
        })
    }
}

#[derive(Error, Debug)]
pub enum WalError {
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Corrupt record: {0}")]
    CorruptRecord(String),

    #[error("Integer conversion error: {0}")]
    TryFromInt(#[from] std::num::TryFromIntError),
}

/// Largest payload a WAL record may carry. Records hold one serialized state
/// event (a few KiB at most); anything larger is a corrupt length field.
pub const MAX_PAYLOAD_LEN: usize = 64 * 1024 * 1024;

/// WAL record format used for persistence.
/// [u32 len][u32 crc32c][u128 seqno][payload] so the reader knows how to validate entries.
pub struct WalRecord {
    pub seqno: SeqNo,
    pub payload: Vec<u8>,
}

impl WalRecord {
    /// Encode the record into bytes.
    pub fn encode(&self) -> Vec<u8> {
        let payload_len = self.payload.len();
        let seqno_bytes = self.seqno.to_bytes();

        // Calculate the CRC of the sequence number and payload without intermediate allocation.
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&seqno_bytes);
        hasher.update(&self.payload);
        let crc = hasher.finalize();

        // Build the record as [len][crc][seqno][payload].
        let mut record = Vec::new();
        record.extend_from_slice(&(payload_len as u32).to_le_bytes());
        record.extend_from_slice(&crc.to_le_bytes());
        record.extend_from_slice(&seqno_bytes);
        record.extend_from_slice(&self.payload);

        record
    }

    /// Decode a record from the reader.
    /// Returns None on torn writes (EOF during record processing).
    pub fn decode<R: Read>(reader: &mut R) -> Result<Option<Self>, WalError> {
        // Read the length.
        let mut len_buf = [0u8; 4];
        match reader.read_exact(&mut len_buf) {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(WalError::Io(e)),
        }
        let payload_len = usize::try_from(u32::from_le_bytes(len_buf))?;

        // Read the CRC.
        let mut crc_buf = [0u8; 4];
        match reader.read_exact(&mut crc_buf) {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(WalError::Io(e)),
        }
        let expected_crc = u32::from_le_bytes(crc_buf);

        // Read the sequence number.
        let mut seqno_buf = [0u8; 16];
        match reader.read_exact(&mut seqno_buf) {
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(e) => return Err(WalError::Io(e)),
        }
        let seqno = SeqNo::from_bytes(&seqno_buf)?;

        // Read the payload. The length comes from disk and is not yet covered by the
        // CRC, so validate it before trusting it: reject anything beyond the largest
        // possible record, and read through `take` so the buffer only grows with the
        // bytes actually present (a garbage length can't force a huge allocation).
        if payload_len > MAX_PAYLOAD_LEN {
            return Err(WalError::CorruptRecord(format!(
                "payload length {} exceeds maximum {}",
                payload_len, MAX_PAYLOAD_LEN
            )));
        }
        let mut payload = Vec::new();
        reader
            .by_ref()
            .take(payload_len as u64)
            .read_to_end(&mut payload)?;
        if payload.len() < payload_len {
            // EOF inside the payload: torn write.
            return Ok(None);
        }

        // Verify the CRC without intermediate allocation.
        let mut hasher = crc32fast::Hasher::new();
        hasher.update(&seqno_buf);
        hasher.update(&payload);
        let actual_crc = hasher.finalize();

        if actual_crc != expected_crc {
            return Err(WalError::CorruptRecord(format!(
                "CRC mismatch: expected {}, got {}",
                expected_crc, actual_crc
            )));
        }

        Ok(Some(WalRecord { seqno, payload }))
    }
}

/// When to checkpoint (truncate) the WAL after durable DB commits (#43).
///
/// Every record in the WAL is redundant once its batch has been committed to redb,
/// so a checkpoint truncates the log to zero. Doing that after *every* commit costs
/// an extra file + directory fsync per batch, so the policy amortises it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalCheckpointPolicy {
    /// Checkpoint after this many committed batches (0 disables the count trigger).
    pub every_n_commits: u64,
    /// Checkpoint as soon as the WAL reaches this many bytes (0 disables the size trigger).
    pub max_bytes: u64,
}

impl WalCheckpointPolicy {
    pub const DEFAULT_EVERY_N_COMMITS: u64 = 64;
    pub const DEFAULT_MAX_BYTES: u64 = 64 * 1024 * 1024;

    pub fn new(every_n_commits: u64, max_bytes: u64) -> Self {
        Self {
            every_n_commits,
            max_bytes,
        }
    }

    /// Should we checkpoint given commits since the last checkpoint and current WAL size?
    pub fn should_checkpoint(&self, commits_since: u64, wal_bytes: u64) -> bool {
        if wal_bytes == 0 {
            return false;
        }
        (self.every_n_commits > 0 && commits_since >= self.every_n_commits)
            || (self.max_bytes > 0 && wal_bytes >= self.max_bytes)
    }
}

impl Default for WalCheckpointPolicy {
    fn default() -> Self {
        Self::new(Self::DEFAULT_EVERY_N_COMMITS, Self::DEFAULT_MAX_BYTES)
    }
}

/// WAL writer with fsync batching.
pub struct WalWriter {
    file: BufWriter<File>,
    path: PathBuf,
    sidecar_path: PathBuf,
    current_offset: u64,
    last_fsync: std::time::Instant,
    fsync_interval_ms: u64,
    policy: WalCheckpointPolicy,
    commits_since_checkpoint: u64,
    checkpoint_count: u64,
}

impl WalWriter {
    pub fn new(data_dir: &std::path::Path, fsync_interval_ms: u64) -> Result<Self, WalError> {
        let path = data_dir.join("wal.log");
        let sidecar_path = data_dir.join("wal.offset");

        // Open or create the WAL file in append mode.
        let file = OpenOptions::new().create(true).append(true).open(&path)?;

        // Capture the current offset.
        let current_offset = file.metadata()?.len();

        Ok(Self {
            file: BufWriter::new(file),
            path,
            sidecar_path,
            current_offset,
            last_fsync: std::time::Instant::now(),
            fsync_interval_ms,
            policy: WalCheckpointPolicy::default(),
            commits_since_checkpoint: 0,
            checkpoint_count: 0,
        })
    }

    /// Replace the checkpoint policy (from `--wal-checkpoint-every` / `--wal-max-bytes`).
    pub fn with_checkpoint_policy(mut self, policy: WalCheckpointPolicy) -> Self {
        self.policy = policy;
        self
    }

    pub fn checkpoint_policy(&self) -> WalCheckpointPolicy {
        self.policy
    }

    /// Current WAL size in bytes (includes buffered, not-yet-fsynced appends).
    pub fn size_bytes(&self) -> u64 {
        self.current_offset
    }

    /// Number of checkpoints (truncate-to-zero) performed by this writer.
    pub fn checkpoint_count(&self) -> u64 {
        self.checkpoint_count
    }

    /// Truncate the whole log. Only call once every appended record is durable elsewhere.
    pub fn checkpoint(&mut self) -> Result<(), WalError> {
        self.truncate(0)?;
        if self.current_offset == 0 {
            self.checkpoint_count += 1;
            self.commits_since_checkpoint = 0;
        }
        Ok(())
    }

    /// Record a durable DB commit and checkpoint if the policy says so.
    /// Returns `Ok(true)` when a checkpoint ran.
    pub fn on_commit(&mut self) -> Result<bool, WalError> {
        self.commits_since_checkpoint += 1;
        if self
            .policy
            .should_checkpoint(self.commits_since_checkpoint, self.current_offset)
        {
            self.checkpoint()?;
            return Ok(self.current_offset == 0);
        }
        Ok(false)
    }

    /// Append a record to the WAL so new events become durable.
    pub fn append(&mut self, record: &WalRecord) -> Result<(), WalError> {
        // Never write a record that replay would reject as corrupt.
        if record.payload.len() > MAX_PAYLOAD_LEN {
            return Err(WalError::CorruptRecord(format!(
                "payload length {} exceeds maximum {}",
                record.payload.len(),
                MAX_PAYLOAD_LEN
            )));
        }
        let encoded = record.encode();
        self.file.write_all(&encoded)?;
        self.current_offset += encoded.len() as u64;

        // Trigger fsync when the interval elapses.
        if self.last_fsync.elapsed().as_millis() as u64 >= self.fsync_interval_ms {
            self.fsync()?;
        }

        Ok(())
    }

    /// Force fsync so buffered data reaches disk immediately.
    pub fn fsync(&mut self) -> Result<(), WalError> {
        self.file.flush()?;
        self.file.get_ref().sync_all()?;
        self.last_fsync = std::time::Instant::now();
        Ok(())
    }

    /// Truncate the WAL to the given offset after a successful commit so replay stops at the latest checkpoint.
    pub fn truncate(&mut self, offset: u64) -> Result<(), WalError> {
        // Flush and sync before truncating.
        self.fsync()?;

        // Check if the WAL file has grown beyond what this writer knows about.
        // If so, skip truncation to avoid clobbering concurrent appends.
        let file = OpenOptions::new().write(true).open(&self.path)?;
        let current_len = file.metadata()?.len();
        if current_len > self.current_offset {
            eprintln!(
                "WAL truncate skipped: file grew from {} to {} bytes (expected {})",
                self.current_offset, current_len, offset
            );
            return Ok(());
        }

        // Write the truncation point to the sidecar.
        let mut sidecar = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&self.sidecar_path)?;
        sidecar.write_all(&offset.to_le_bytes())?;
        sidecar.sync_all()?;

        // Truncate the WAL file.
        file.set_len(offset)?;
        file.sync_all()?;

        // Fsync the parent directory to make file metadata durable.
        // (Windows cannot open a directory as a file; NTFS journals the metadata itself.)
        #[cfg(unix)]
        if let Some(parent) = self.path.parent() {
            let dir = File::open(parent)?;
            dir.sync_all()?;
        }

        // Reopen the file in append mode.
        let new_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        self.file = BufWriter::new(new_file);
        self.current_offset = offset;

        Ok(())
    }

    pub fn get_offset(&self) -> u64 {
        self.current_offset
    }
}

/// WAL reader for replay.
pub struct WalReader {
    path: PathBuf,
}

impl WalReader {
    pub fn new(data_dir: &std::path::Path) -> Self {
        let path = data_dir.join("wal.log");
        Self { path }
    }

    /// Replay all records from the WAL so state can rebuild after a crash.
    pub fn replay<F>(&self, mut callback: F) -> Result<u64, WalError>
    where
        F: FnMut(WalRecord) -> Result<(), WalError>,
    {
        if !self.path.exists() {
            return Ok(0);
        }

        let file = File::open(&self.path)?;
        let mut reader = BufReader::new(file);
        let mut max_seqno = SeqNo::new(0, 0);

        while let Some(record) = WalRecord::decode(&mut reader)? {
            if record.seqno > max_seqno {
                max_seqno = record.seqno;
            }
            callback(record)?;
        }

        Ok(max_seqno.local_seqno)
    }
}

/// Legacy type alias - prefer direct ownership in single-threaded contexts.
/// Only use Arc<Mutex<WalWriter>> when actual shared mutable access is needed.
#[allow(dead_code)]
pub type SharedWalWriter = Arc<Mutex<WalWriter>>;

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn test_seqno_roundtrip() {
        let seqno = SeqNo::new(42, 1337);
        let bytes = seqno.to_bytes();
        let decoded = SeqNo::from_bytes(&bytes).unwrap();
        assert_eq!(seqno, decoded);
    }

    #[test]
    fn test_record_encode_decode() {
        let record = WalRecord {
            seqno: SeqNo::new(1, 100),
            payload: b"hello world".to_vec(),
        };

        let encoded = record.encode();
        let mut cursor = std::io::Cursor::new(encoded);
        let decoded = WalRecord::decode(&mut cursor).unwrap().unwrap();

        assert_eq!(record.seqno, decoded.seqno);
        assert_eq!(record.payload, decoded.payload);
    }

    #[test]
    fn test_decode_rejects_oversized_length_without_allocating() {
        // Corrupt record: a garbage length of u32::MAX followed by a valid-looking
        // header and only a few payload bytes. Decode must report a corrupt record
        // instead of allocating 4 GiB up front.
        let mut bytes = Vec::new();
        bytes.extend_from_slice(&u32::MAX.to_le_bytes());
        bytes.extend_from_slice(&0u32.to_le_bytes());
        bytes.extend_from_slice(&SeqNo::new(1, 1).to_bytes());
        bytes.extend_from_slice(b"short");
        let mut cursor = std::io::Cursor::new(bytes);
        match WalRecord::decode(&mut cursor) {
            Err(WalError::CorruptRecord(msg)) => assert!(msg.contains("length"), "{msg}"),
            other => panic!(
                "expected CorruptRecord, got {:?}",
                other.map(|r| r.is_some())
            ),
        }
    }

    #[test]
    fn test_decode_truncated_payload_is_torn_write() {
        // A length within the cap but beyond the bytes present is a torn write.
        let record = WalRecord {
            seqno: SeqNo::new(1, 7),
            payload: vec![7u8; 100],
        };
        let mut encoded = record.encode();
        encoded.truncate(encoded.len() - 10);
        let mut cursor = std::io::Cursor::new(encoded);
        assert!(WalRecord::decode(&mut cursor).unwrap().is_none());
    }

    #[test]
    fn test_wal_write_and_replay() {
        let dir = TempDir::new().unwrap();
        let mut writer = WalWriter::new(dir.path(), 100).unwrap();

        // Write a few records so the replay test has data to read.
        for i in 0..10 {
            let record = WalRecord {
                seqno: SeqNo::new(1, i),
                payload: format!("record_{}", i).into_bytes(),
            };
            writer.append(&record).unwrap();
        }
        writer.fsync().unwrap();

        // Replay the records to ensure we get back what we wrote.
        let reader = WalReader::new(dir.path());
        let mut count = 0;
        reader
            .replay(|record| {
                assert_eq!(record.payload, format!("record_{}", count).into_bytes());
                count += 1;
                Ok(())
            })
            .unwrap();

        assert_eq!(count, 10);
    }

    #[test]
    fn test_wal_truncate() {
        let dir = TempDir::new().unwrap();
        let mut writer = WalWriter::new(dir.path(), 100).unwrap();

        // Write records to the WAL so we can test truncation.
        for i in 0..5 {
            let record = WalRecord {
                seqno: SeqNo::new(1, i),
                payload: format!("record_{}", i).into_bytes(),
            };
            writer.append(&record).unwrap();
        }
        writer.fsync().unwrap();

        let offset_before_last = writer.get_offset();

        // Write one more record to create a truncation target.
        let record = WalRecord {
            seqno: SeqNo::new(1, 5),
            payload: b"last".to_vec(),
        };
        writer.append(&record).unwrap();
        writer.fsync().unwrap();

        // Truncate to the offset before the last record to simulate checkpointing.
        writer.truncate(offset_before_last).unwrap();

        // Replay should only see the first five records to confirm truncation worked.
        let reader = WalReader::new(dir.path());
        let mut count = 0;
        reader
            .replay(|_| {
                count += 1;
                Ok(())
            })
            .unwrap();

        assert_eq!(count, 5);
    }

    fn append_n(writer: &mut WalWriter, start: u64, n: u64) {
        for i in start..start + n {
            writer
                .append(&WalRecord {
                    seqno: SeqNo::new(1, i),
                    payload: vec![b'x'; 100],
                })
                .unwrap();
        }
        writer.fsync().unwrap();
    }

    #[test]
    fn policy_triggers() {
        let p = WalCheckpointPolicy::new(3, 1000);
        assert!(!p.should_checkpoint(5, 0), "empty WAL never checkpoints");
        assert!(!p.should_checkpoint(2, 10));
        assert!(p.should_checkpoint(3, 10));
        assert!(p.should_checkpoint(1, 1000));
        let off = WalCheckpointPolicy::new(0, 0);
        assert!(!off.should_checkpoint(1_000_000, u64::MAX));
    }

    #[test]
    fn checkpoint_shrinks_file_after_n_commits() {
        let dir = TempDir::new().unwrap();
        let mut writer = WalWriter::new(dir.path(), 100)
            .unwrap()
            .with_checkpoint_policy(WalCheckpointPolicy::new(3, 0));
        let wal_path = dir.path().join("wal.log");

        for batch in 0..2u64 {
            append_n(&mut writer, batch * 10, 10);
            assert!(!writer.on_commit().unwrap());
        }
        let grown = std::fs::metadata(&wal_path).unwrap().len();
        assert!(grown > 0);
        assert_eq!(writer.size_bytes(), grown);

        append_n(&mut writer, 20, 10);
        assert!(writer.on_commit().unwrap(), "3rd commit should checkpoint");
        assert_eq!(std::fs::metadata(&wal_path).unwrap().len(), 0);
        assert_eq!(writer.size_bytes(), 0);
        assert_eq!(writer.checkpoint_count(), 1);

        // Appends after a checkpoint still replay correctly.
        append_n(&mut writer, 30, 2);
        let mut seen = Vec::new();
        WalReader::new(dir.path())
            .replay(|r| {
                seen.push(r.seqno.local_seqno);
                Ok(())
            })
            .unwrap();
        assert_eq!(seen, vec![30, 31]);
    }

    #[test]
    fn checkpoint_on_size_threshold() {
        let dir = TempDir::new().unwrap();
        let mut writer = WalWriter::new(dir.path(), 100)
            .unwrap()
            .with_checkpoint_policy(WalCheckpointPolicy::new(0, 2_000));
        append_n(&mut writer, 0, 5); // ~5 * 124 bytes
        assert!(!writer.on_commit().unwrap());
        append_n(&mut writer, 5, 20); // crosses 2 KB
        assert!(writer.on_commit().unwrap());
        assert_eq!(writer.size_bytes(), 0);
    }
}
