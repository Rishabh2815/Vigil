//! Gorilla-style time-series compression (Pelkonen et al., VLDB 2015).
//!
//! * timestamps: delta-of-delta with 4 prefix-coded buckets and a 64-bit
//!   escape, so *any* i64 sequence round-trips (including non-monotonic ones)
//! * values: XOR with the previous value; the previous leading/trailing-zero
//!   window is reused when it still covers the new XOR
//!
//! Round trips are bit-exact for every f64 bit pattern (NaN payloads, -0.0,
//! infinities). Decoding is total: truncated or garbage input yields a short
//! iterator, never a panic.

pub struct BitWriter {
    buf: Vec<u8>,
    cur: u8,
    nbits: u8, // bits used in `cur` (0..8)
}

impl Default for BitWriter {
    fn default() -> Self {
        Self::new()
    }
}

impl BitWriter {
    pub fn new() -> Self {
        BitWriter { buf: Vec::with_capacity(64), cur: 0, nbits: 0 }
    }

    #[inline]
    pub fn write_bit(&mut self, b: bool) {
        self.write_bits(b as u64, 1);
    }

    /// Writes the low `n` bits of `v`, MSB first. `n` must be in 0..=64.
    #[inline]
    pub fn write_bits(&mut self, v: u64, n: u8) {
        debug_assert!(n <= 64);
        let mut n = n;
        let v = if n < 64 { v & ((1u64 << n) - 1) } else { v };
        while n > 0 {
            let free = 8 - self.nbits;
            let take = free.min(n);
            let shift = n - take;
            let bits = ((v >> shift) & ((1u64 << take) - 1)) as u8;
            self.cur |= bits << (free - take);
            self.nbits += take;
            n -= take;
            if self.nbits == 8 {
                self.buf.push(self.cur);
                self.cur = 0;
                self.nbits = 0;
            }
        }
    }

    pub fn len_bytes(&self) -> usize {
        self.buf.len() + (self.nbits > 0) as usize
    }

    /// Snapshot of the stream with the partial byte flushed (zero padded).
    pub fn snapshot(&self) -> Vec<u8> {
        let mut out = self.buf.clone();
        if self.nbits > 0 {
            out.push(self.cur);
        }
        out
    }

    pub fn into_bytes(mut self) -> Vec<u8> {
        if self.nbits > 0 {
            self.buf.push(self.cur);
        }
        self.buf
    }
}

pub struct BitReader<'a> {
    data: &'a [u8],
    pos: usize, // bit position
}

impl<'a> BitReader<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        BitReader { data, pos: 0 }
    }

    #[inline]
    pub fn read_bit(&mut self) -> Option<bool> {
        self.read_bits(1).map(|v| v == 1)
    }

    #[inline]
    pub fn read_bits(&mut self, n: u8) -> Option<u64> {
        debug_assert!(n <= 64);
        if n == 0 {
            return Some(0);
        }
        if self.pos + n as usize > self.data.len() * 8 {
            return None;
        }
        let mut out: u64 = 0;
        let mut need = n;
        while need > 0 {
            let byte = self.data[self.pos / 8];
            let off = (self.pos % 8) as u8;
            let avail = 8 - off;
            let take = avail.min(need);
            let bits = (byte >> (avail - take)) & (((1u16 << take) - 1) as u8);
            out = if take == 64 { bits as u64 } else { (out << take) | bits as u64 };
            self.pos += take as usize;
            need -= take;
        }
        Some(out)
    }
}

#[inline]
fn sign_extend(v: u64, bits: u8) -> i64 {
    let shift = 64 - bits as u32;
    ((v << shift) as i64) >> shift
}

const NO_WINDOW: u8 = 0xFF;

/// Streaming encoder for one chunk.
pub struct Encoder {
    w: BitWriter,
    count: u32,
    prev_ts: i64,
    prev_delta: i64,
    prev_bits: u64,
    lead: u8,
    trail: u8,
}

impl Default for Encoder {
    fn default() -> Self {
        Self::new()
    }
}

impl Encoder {
    pub fn new() -> Self {
        Encoder { w: BitWriter::new(), count: 0, prev_ts: 0, prev_delta: 0, prev_bits: 0, lead: NO_WINDOW, trail: 0 }
    }

    pub fn count(&self) -> u32 {
        self.count
    }
    pub fn len_bytes(&self) -> usize {
        self.w.len_bytes()
    }
    pub fn snapshot(&self) -> Vec<u8> {
        self.w.snapshot()
    }
    pub fn finish(self) -> Vec<u8> {
        self.w.into_bytes()
    }

    pub fn push(&mut self, ts: i64, v: f64) {
        let bits = v.to_bits();
        if self.count == 0 {
            self.w.write_bits(ts as u64, 64);
            self.w.write_bits(bits, 64);
            self.prev_ts = ts;
        } else {
            self.write_ts(ts);
            self.write_val(bits);
        }
        self.count += 1;
        self.prev_bits = bits;
    }

    fn write_ts(&mut self, ts: i64) {
        let delta = ts.wrapping_sub(self.prev_ts);
        let dod = delta.wrapping_sub(self.prev_delta);
        if dod == 0 {
            self.w.write_bit(false);
        } else if (-64..=63).contains(&dod) {
            self.w.write_bits(0b10, 2);
            self.w.write_bits(dod as u64, 7);
        } else if (-256..=255).contains(&dod) {
            self.w.write_bits(0b110, 3);
            self.w.write_bits(dod as u64, 9);
        } else if (-2048..=2047).contains(&dod) {
            self.w.write_bits(0b1110, 4);
            self.w.write_bits(dod as u64, 12);
        } else {
            self.w.write_bits(0b1111, 4);
            self.w.write_bits(dod as u64, 64);
        }
        self.prev_delta = delta;
        self.prev_ts = ts;
    }

    fn write_val(&mut self, bits: u64) {
        let xor = bits ^ self.prev_bits;
        if xor == 0 {
            self.w.write_bit(false);
            return;
        }
        self.w.write_bit(true);
        let lead = (xor.leading_zeros() as u8).min(31);
        let trail = xor.trailing_zeros() as u8;
        if self.lead != NO_WINDOW && lead >= self.lead && trail >= self.trail {
            self.w.write_bit(false);
            let len = 64 - self.lead - self.trail;
            self.w.write_bits(xor >> self.trail, len);
        } else {
            self.w.write_bit(true);
            self.w.write_bits(lead as u64, 5);
            let len = 64 - lead - trail; // 1..=64
            self.w.write_bits((len - 1) as u64, 6);
            self.w.write_bits(xor >> trail, len);
            self.lead = lead;
            self.trail = trail;
        }
    }
}

/// Decoder yielding `(ts, value)`; stops after `count` points or on truncation.
pub struct Decoder<'a> {
    r: BitReader<'a>,
    remaining: u32,
    first: bool,
    prev_ts: i64,
    prev_delta: i64,
    prev_bits: u64,
    lead: u8,
    trail: u8,
    have_window: bool,
}

impl<'a> Decoder<'a> {
    pub fn new(data: &'a [u8], count: u32) -> Self {
        Decoder {
            r: BitReader::new(data),
            remaining: count,
            first: true,
            prev_ts: 0,
            prev_delta: 0,
            prev_bits: 0,
            lead: 0,
            trail: 0,
            have_window: false,
        }
    }

    fn next_point(&mut self) -> Option<(i64, f64)> {
        if self.first {
            let ts = self.r.read_bits(64)? as i64;
            let bits = self.r.read_bits(64)?;
            self.first = false;
            self.prev_ts = ts;
            self.prev_bits = bits;
            return Some((ts, f64::from_bits(bits)));
        }
        let dod: i64 = if !self.r.read_bit()? {
            0
        } else if !self.r.read_bit()? {
            sign_extend(self.r.read_bits(7)?, 7)
        } else if !self.r.read_bit()? {
            sign_extend(self.r.read_bits(9)?, 9)
        } else if !self.r.read_bit()? {
            sign_extend(self.r.read_bits(12)?, 12)
        } else {
            self.r.read_bits(64)? as i64
        };
        let delta = self.prev_delta.wrapping_add(dod);
        let ts = self.prev_ts.wrapping_add(delta);

        let bits = if !self.r.read_bit()? {
            self.prev_bits
        } else {
            if self.r.read_bit()? {
                let lead = self.r.read_bits(5)? as u8;
                let len = self.r.read_bits(6)? as u8 + 1;
                if lead as u16 + len as u16 > 64 {
                    return None; // corrupt
                }
                self.lead = lead;
                self.trail = 64 - lead - len;
                self.have_window = true;
            } else if !self.have_window {
                return None; // corrupt: window reuse before any window
            }
            let len = 64 - self.lead - self.trail;
            let sig = self.r.read_bits(len)?;
            self.prev_bits ^ (sig << self.trail)
        };
        self.prev_ts = ts;
        self.prev_delta = delta;
        self.prev_bits = bits;
        Some((ts, f64::from_bits(bits)))
    }
}

impl Iterator for Decoder<'_> {
    type Item = (i64, f64);
    fn next(&mut self) -> Option<(i64, f64)> {
        if self.remaining == 0 {
            return None;
        }
        self.remaining -= 1;
        let p = self.next_point();
        if p.is_none() {
            self.remaining = 0;
        }
        p
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn roundtrip(pts: &[(i64, f64)]) {
        let mut e = Encoder::new();
        for &(t, v) in pts {
            e.push(t, v);
        }
        let bytes = e.snapshot();
        let got: Vec<_> = Decoder::new(&bytes, pts.len() as u32).collect();
        assert_eq!(got.len(), pts.len());
        for (a, b) in got.iter().zip(pts) {
            assert_eq!(a.0, b.0);
            assert_eq!(a.1.to_bits(), b.1.to_bits());
        }
    }

    #[test]
    fn regular_series_compresses() {
        let pts: Vec<_> = (0..240).map(|i| (1_700_000_000_000 + i * 1000, 42.0)).collect();
        let mut e = Encoder::new();
        for &(t, v) in &pts {
            e.push(t, v);
        }
        // constant value + constant cadence => ~2 bits/point after the header
        assert!(e.len_bytes() < 16 + 240 / 4 + 8, "len={}", e.len_bytes());
        roundtrip(&pts);
    }

    #[test]
    fn edge_values_roundtrip() {
        roundtrip(&[
            (0, 0.0),
            (1, -0.0),
            (2, f64::MAX),
            (3, f64::MIN_POSITIVE),
            (4, f64::INFINITY),
            (5, f64::NAN),
            (i64::MAX, 1.0),
            (i64::MIN, 2.0),
            (0, 3.0),
        ]);
    }

    #[test]
    fn single_and_empty() {
        roundtrip(&[(5, 1.5)]);
        let d: Vec<_> = Decoder::new(&[], 0).collect();
        assert!(d.is_empty());
    }

    #[test]
    fn truncated_input_does_not_panic() {
        let mut e = Encoder::new();
        for i in 0..50 {
            e.push(i * 1000 + (i % 7), (i as f64).sin());
        }
        let bytes = e.snapshot();
        for cut in 0..bytes.len() {
            let got: Vec<_> = Decoder::new(&bytes[..cut], 50).collect();
            assert!(got.len() <= 50);
        }
    }

    #[test]
    fn garbage_input_does_not_panic() {
        let mut rng = crate::rng::Rng::new(7);
        for _ in 0..500 {
            let n = (rng.below(200) + 1) as usize;
            let junk: Vec<u8> = (0..n).map(|_| rng.next_u64() as u8).collect();
            let got: Vec<_> = Decoder::new(&junk, 1000).collect();
            assert!(got.len() <= 1000);
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]

        /// Any sequence of (i64, f64-bit-pattern) must round-trip bit-exactly.
        #[test]
        fn prop_roundtrip_arbitrary(pts in proptest::collection::vec((any::<i64>(), any::<u64>()), 0..400)) {
            let pts: Vec<(i64, f64)> = pts.into_iter().map(|(t, b)| (t, f64::from_bits(b))).collect();
            roundtrip(&pts);
        }

        /// Realistic series (monotonic ms timestamps with jitter, smooth values).
        #[test]
        fn prop_roundtrip_realistic(
            start in 0i64..2_000_000_000_000,
            steps in proptest::collection::vec((900i64..1100, -1000i32..1000), 1..300),
        ) {
            let mut t = start;
            let mut v = 100.0f64;
            let mut pts = Vec::new();
            for (dt, dv) in steps {
                t += dt;
                v += dv as f64 / 100.0;
                pts.push((t, v));
            }
            roundtrip(&pts);
        }

        /// Bit writer/reader agree on arbitrary widths.
        #[test]
        fn prop_bits_roundtrip(items in proptest::collection::vec((any::<u64>(), 1u8..=64), 0..200)) {
            let mut w = BitWriter::new();
            for &(v, n) in &items { w.write_bits(v, n); }
            let bytes = w.into_bytes();
            let mut r = BitReader::new(&bytes);
            for &(v, n) in &items {
                let mask = if n == 64 { u64::MAX } else { (1u64 << n) - 1 };
                prop_assert_eq!(r.read_bits(n), Some(v & mask));
            }
        }
    }
}
