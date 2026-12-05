//! Write-ahead log.
//!
//! File layout: `MAGIC` (8 bytes) then frames:
//!
//! ```text
//! [payload_len: u32 LE][crc32(payload): u32 LE][payload]
//! payload := [n_groups: u32] { [name_len: u16][name][n: u32] { [ts: i64][val: f64 bits] }* }*
//! ```
//!
//! Recovery semantics (the part that usually has bugs):
//! * a *torn tail* (partial last frame, or last frame with bad CRC) is the
//!   expected result of a crash: it is truncated and recovery continues;
//! * corruption *followed by more data* means media damage, not a crash. It
//!   is a hard error unless the operator opts into `allow_truncate`, because
//!   silently dropping valid later frames would be silent data loss.

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

pub const MAGIC: &[u8; 8] = b"VGLWAL01";

/// Fault-injection hook for crash/fail-stop tests (process-global, so only
/// the single-test binary `tests/failstop.rs` uses it). One relaxed atomic
/// load per append/sync; negligible next to a syscall.
pub static FAULT_INJECT: std::sync::atomic::AtomicU8 = std::sync::atomic::AtomicU8::new(0);
pub const FAULT_APPEND: u8 = 1;
pub const FAULT_SYNC: u8 = 2;

fn injected(kind: u8) -> io::Result<()> {
    if FAULT_INJECT.load(std::sync::atomic::Ordering::Relaxed) == kind {
        return Err(io::Error::other("injected WAL fault"));
    }
    Ok(())
}
/// Upper bound on a frame payload; protects replay from absurd allocations.
pub const MAX_FRAME: u32 = 64 * 1024 * 1024;
const HDR: u64 = 8;

pub struct FrameBuilder {
    buf: Vec<u8>,
    groups: u32,
}

impl Default for FrameBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl FrameBuilder {
    pub fn new() -> Self {
        let mut buf = Vec::with_capacity(4096);
        buf.extend_from_slice(&[0u8; 8]); // frame header placeholder
        buf.extend_from_slice(&[0u8; 4]); // n_groups placeholder
        FrameBuilder { buf, groups: 0 }
    }

    pub fn is_empty(&self) -> bool {
        self.groups == 0
    }

    pub fn payload_len(&self) -> usize {
        self.buf.len() - 8
    }

    /// Adds one series' points. `name` must be <= u16::MAX bytes (the engine
    /// validates names to <= 200 bytes long before they get here).
    pub fn add_group(&mut self, name: &str, pts: &[(i64, f64)]) {
        debug_assert!(name.len() <= u16::MAX as usize);
        self.buf.extend_from_slice(&(name.len() as u16).to_le_bytes());
        self.buf.extend_from_slice(name.as_bytes());
        self.buf.extend_from_slice(&(pts.len() as u32).to_le_bytes());
        for &(t, v) in pts {
            self.buf.extend_from_slice(&t.to_le_bytes());
            self.buf.extend_from_slice(&v.to_bits().to_le_bytes());
        }
        self.groups += 1;
    }

    pub fn finish(mut self) -> Vec<u8> {
        self.buf[8..12].copy_from_slice(&self.groups.to_le_bytes());
        let payload_len = (self.buf.len() - 8) as u32;
        let crc = crc32fast::hash(&self.buf[8..]);
        self.buf[0..4].copy_from_slice(&payload_len.to_le_bytes());
        self.buf[4..8].copy_from_slice(&crc.to_le_bytes());
        self.buf
    }
}

#[derive(Debug, Default, Clone)]
pub struct ReplayStats {
    pub frames: u64,
    pub points: u64,
    /// Bytes cut off the tail (torn write or, with `allow_truncate`, corruption).
    pub truncated_bytes: u64,
}

pub struct Wal {
    file: File,
    path: PathBuf,
    len: u64,
}

type ApplyFn<'a> = &'a mut dyn FnMut(&str, &[(i64, f64)]);

fn parse_payload(p: &[u8], apply: ApplyFn<'_>) -> Option<u64> {
    let mut i = 0usize;
    let take = |i: &mut usize, n: usize| -> Option<&[u8]> {
        let s = p.get(*i..i.checked_add(n)?)?;
        *i += n;
        Some(s)
    };
    let groups = u32::from_le_bytes(take(&mut i, 4)?.try_into().ok()?);
    let mut total = 0u64;
    let mut pts: Vec<(i64, f64)> = Vec::new();
    for _ in 0..groups {
        let nl = u16::from_le_bytes(take(&mut i, 2)?.try_into().ok()?) as usize;
        let name = std::str::from_utf8(take(&mut i, nl)?).ok()?;
        let n = u32::from_le_bytes(take(&mut i, 4)?.try_into().ok()?) as usize;
        // each point is 16 bytes; reject counts that cannot fit in the payload
        if n.checked_mul(16)? > p.len().saturating_sub(i) {
            return None;
        }
        pts.clear();
        for _ in 0..n {
            let t = i64::from_le_bytes(take(&mut i, 8)?.try_into().ok()?);
            let b = u64::from_le_bytes(take(&mut i, 8)?.try_into().ok()?);
            pts.push((t, f64::from_bits(b)));
        }
        apply(name, &pts);
        total += n as u64;
    }
    if i != p.len() {
        return None; // trailing junk inside a CRC-valid frame
    }
    Some(total)
}

fn sync_dir(path: &Path) -> io::Result<()> {
    if let Some(dir) = path.parent() {
        let d = if dir.as_os_str().is_empty() { Path::new(".") } else { dir };
        File::open(d)?.sync_all()?;
    }
    Ok(())
}

impl Wal {
    /// Opens (creating if needed) and replays the log through `apply`.
    pub fn open(
        path: &Path,
        allow_truncate: bool,
        mut apply: impl FnMut(&str, &[(i64, f64)]),
    ) -> io::Result<(Wal, ReplayStats)> {
        let existed = path.exists();
        let mut file = OpenOptions::new().read(true).write(true).create(true).truncate(false).open(path)?;
        let file_len = file.metadata()?.len();
        let mut stats = ReplayStats::default();

        if !existed || file_len == 0 {
            file.write_all(MAGIC)?;
            file.sync_all()?;
            sync_dir(path)?;
            return Ok((Wal { file, path: path.to_path_buf(), len: MAGIC.len() as u64 }, stats));
        }

        let mut magic = [0u8; 8];
        if file_len < 8 {
            // crash during creation: header never completed
            file.set_len(0)?;
            file.seek(SeekFrom::Start(0))?;
            file.write_all(MAGIC)?;
            file.sync_all()?;
            stats.truncated_bytes = file_len;
            return Ok((Wal { file, path: path.to_path_buf(), len: 8 }, stats));
        }
        file.seek(SeekFrom::Start(0))?;
        file.read_exact(&mut magic)?;
        if &magic != MAGIC {
            return Err(io::Error::new(io::ErrorKind::InvalidData, "bad WAL magic (wrong file or version)"));
        }

        let mut good: u64 = 8;
        let mut reader = io::BufReader::with_capacity(1 << 20, &file);
        let mut hdr = [0u8; 8];
        let mut payload: Vec<u8> = Vec::new();
        loop {
            // frame header
            let mut got = 0;
            while got < 8 {
                let n = reader.read(&mut hdr[got..])?;
                if n == 0 {
                    break;
                }
                got += n;
            }
            if got == 0 {
                break; // clean end
            }
            if got < 8 {
                break; // torn header at tail
            }
            let len = u32::from_le_bytes(hdr[0..4].try_into().unwrap());
            let crc = u32::from_le_bytes(hdr[4..8].try_into().unwrap());
            let remaining_after_hdr = file_len - good - HDR;
            if len > MAX_FRAME || len as u64 > remaining_after_hdr {
                // either an absurd length (corruption) or a torn payload
                if len <= MAX_FRAME {
                    break; // torn payload at tail
                }
                if !allow_truncate {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("WAL corrupt at offset {good}: frame length {len} exceeds limit"),
                    ));
                }
                break;
            }
            payload.resize(len as usize, 0);
            reader.read_exact(&mut payload)?;
            let is_last = good + HDR + len as u64 == file_len;
            let ok = crc32fast::hash(&payload) == crc;
            let parsed = if ok { parse_payload(&payload, &mut apply) } else { None };
            let pts = match parsed {
                Some(n) => n,
                None => {
                    if is_last || allow_truncate {
                        break; // torn tail (or operator accepted loss)
                    }
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!("WAL corrupt at offset {good} with valid-looking data after it; refusing to drop it (set VIGIL_WAL_RECOVERY=truncate to override)"),
                    ));
                }
            };
            good += HDR + len as u64;
            stats.frames += 1;
            stats.points += pts;
        }
        drop(reader);

        if good < file_len {
            stats.truncated_bytes = file_len - good;
            file.set_len(good)?;
            file.sync_all()?;
        }
        file.seek(SeekFrom::Start(good))?;
        Ok((Wal { file, path: path.to_path_buf(), len: good }, stats))
    }

    pub fn append_frame(&mut self, frame: &[u8]) -> io::Result<()> {
        injected(FAULT_APPEND)?;
        self.file.write_all(frame)?;
        self.len += frame.len() as u64;
        Ok(())
    }

    pub fn sync(&mut self) -> io::Result<()> {
        injected(FAULT_SYNC)?;
        self.file.sync_data()
    }

    pub fn len(&self) -> u64 {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len <= MAGIC.len() as u64
    }

    /// Atomically replaces the log with `frames` (compaction): write a temp
    /// file, fsync it, rename over the original, fsync the directory.
    pub fn rewrite(&mut self, frames: impl Iterator<Item = Vec<u8>>) -> io::Result<()> {
        let tmp = self.path.with_extension("wal.tmp");
        let mut t = OpenOptions::new().write(true).create(true).truncate(true).open(&tmp)?;
        t.write_all(MAGIC)?;
        let mut len = MAGIC.len() as u64;
        for f in frames {
            t.write_all(&f)?;
            len += f.len() as u64;
        }
        t.sync_all()?;
        std::fs::rename(&tmp, &self.path)?;
        sync_dir(&self.path)?;
        let mut f = OpenOptions::new().read(true).write(true).open(&self.path)?;
        f.seek(SeekFrom::End(0))?;
        self.file = f;
        self.len = len;
        Ok(())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tmpdir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("vigil-wal-{}-{}", name, std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn frame(name: &str, pts: &[(i64, f64)]) -> Vec<u8> {
        let mut b = FrameBuilder::new();
        b.add_group(name, pts);
        b.finish()
    }

    type Replayed = (Vec<(String, i64, f64)>, ReplayStats);

    fn collect(path: &Path, allow: bool) -> io::Result<Replayed> {
        let mut out = vec![];
        let (_, s) = Wal::open(path, allow, |n, p| {
            for &(t, v) in p {
                out.push((n.to_string(), t, v));
            }
        })?;
        Ok((out, s))
    }

    #[test]
    fn append_and_replay() {
        let d = tmpdir("basic");
        let p = d.join("a.wal");
        {
            let (mut w, _) = Wal::open(&p, false, |_, _| {}).unwrap();
            w.append_frame(&frame("cpu", &[(1, 1.0), (2, 2.0)])).unwrap();
            w.append_frame(&frame("mem", &[(1, 9.0)])).unwrap();
            w.sync().unwrap();
        }
        let (pts, s) = collect(&p, false).unwrap();
        assert_eq!(pts.len(), 3);
        assert_eq!(s.frames, 2);
        assert_eq!(s.truncated_bytes, 0);
    }

    #[test]
    fn torn_tail_at_every_cut_point_recovers_a_prefix() {
        let d = tmpdir("torn");
        let p = d.join("a.wal");
        let frames: Vec<Vec<u8>> = (0..5).map(|i| frame("s", &[(i * 10, i as f64), (i * 10 + 1, 0.5)])).collect();
        let mut full = MAGIC.to_vec();
        let mut boundaries = vec![full.len()];
        for f in &frames {
            full.extend_from_slice(f);
            boundaries.push(full.len());
        }
        for cut in 0..=full.len() {
            std::fs::write(&p, &full[..cut]).unwrap();
            let (pts, _) = collect(&p, false).unwrap_or_else(|e| panic!("cut {cut}: {e}"));
            // expected: number of whole frames before `cut`
            let whole = boundaries.iter().skip(1).filter(|&&b| b <= cut).count();
            assert_eq!(pts.len(), whole * 2, "cut={cut}");
            // after recovery the file must be reusable for appends
            let (mut w, _) = Wal::open(&p, false, |_, _| {}).unwrap();
            w.append_frame(&frame("s", &[(999, 1.0)])).unwrap();
            drop(w);
            let (pts2, _) = collect(&p, false).unwrap();
            assert_eq!(pts2.len(), whole * 2 + 1, "cut={cut} post-append");
        }
    }

    #[test]
    fn bit_flip_in_last_frame_is_treated_as_torn() {
        let d = tmpdir("flip-last");
        let p = d.join("a.wal");
        let mut full = MAGIC.to_vec();
        full.extend(frame("s", &[(1, 1.0)]));
        let mut last = frame("s", &[(2, 2.0)]);
        let n = last.len();
        last[n - 3] ^= 0xFF;
        full.extend(last);
        std::fs::write(&p, &full).unwrap();
        let (pts, s) = collect(&p, false).unwrap();
        assert_eq!(pts.len(), 1);
        assert!(s.truncated_bytes > 0);
    }

    #[test]
    fn mid_log_corruption_is_a_hard_error_unless_overridden() {
        let d = tmpdir("flip-mid");
        let p = d.join("a.wal");
        let mut full = MAGIC.to_vec();
        let mut f1 = frame("s", &[(1, 1.0)]);
        let n = f1.len();
        f1[n - 2] ^= 0x55; // corrupt the FIRST frame; a valid one follows
        full.extend(f1);
        full.extend(frame("s", &[(2, 2.0)]));
        std::fs::write(&p, &full).unwrap();
        assert!(collect(&p, false).is_err(), "must refuse to silently drop valid later frame");
        let (pts, s) = collect(&p, true).unwrap();
        assert_eq!(pts.len(), 0);
        assert!(s.truncated_bytes > 0);
    }

    #[test]
    fn absurd_length_does_not_allocate() {
        let d = tmpdir("huge");
        let p = d.join("a.wal");
        let mut full = MAGIC.to_vec();
        full.extend_from_slice(&u32::MAX.to_le_bytes());
        full.extend_from_slice(&0u32.to_le_bytes());
        full.extend_from_slice(&[0u8; 64]);
        std::fs::write(&p, &full).unwrap();
        assert!(collect(&p, false).is_err());
        assert!(collect(&p, true).is_ok());
    }

    #[test]
    fn wrong_magic_rejected() {
        let d = tmpdir("magic");
        let p = d.join("a.wal");
        std::fs::write(&p, b"NOTAWAL!rest").unwrap();
        assert!(collect(&p, true).is_err());
    }

    #[test]
    fn rewrite_is_atomic_and_replayable() {
        let d = tmpdir("rewrite");
        let p = d.join("a.wal");
        let (mut w, _) = Wal::open(&p, false, |_, _| {}).unwrap();
        for i in 0..100 {
            w.append_frame(&frame("s", &[(i, i as f64)])).unwrap();
        }
        let before = w.len();
        w.rewrite(std::iter::once(frame("s", &[(98, 98.0), (99, 99.0)]))).unwrap();
        assert!(w.len() < before);
        w.append_frame(&frame("s", &[(100, 100.0)])).unwrap();
        drop(w);
        let (pts, _) = collect(&p, false).unwrap();
        assert_eq!(pts.len(), 3);
        assert!(!p.with_extension("wal.tmp").exists());
    }
}
