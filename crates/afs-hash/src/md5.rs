//! MD5, of many contents at once where the processor has wide registers.
//!
//! One MD5 cannot be split: every step needs the one before. But the steps of
//! up to 16 different ones fit side by side in one register, which costs about
//! as much as a single one.

use ::md5::block_api::compress;

type State = [u32; 4];
type Block = [u8; 64];

const START: State = [0x6745_2301, 0xefcd_ab89, 0x98ba_dcfe, 0x1032_5476];

/// For ETags and `Content-MD5` only.
#[derive(Clone)]
pub struct Md5 {
    state: State,
    /// What does not fill a block yet.
    rest: Block,
    len: u64,
}

impl Default for Md5 {
    fn default() -> Self {
        Md5 {
            state: START,
            rest: [0; 64],
            len: 0,
        }
    }
}

impl Md5 {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn update(&mut self, data: &[u8]) {
        let blocks = self.take(data);
        compress(&mut self.state, blocks);
    }

    /// Like calling `update` on each, but faster. The best is to have 16 or
    /// more of about the same length.
    pub fn update_many(all: &mut [(&mut Md5, &[u8])]) {
        Self::update_many_with(Level::best(), all);
    }

    fn update_many_with(level: Level, all: &mut [(&mut Md5, &[u8])]) {
        let mut jobs: Vec<Job<'_>> = all
            .iter_mut()
            .map(|(md5, data)| {
                let blocks = md5.take(data);
                Job {
                    state: &mut md5.state,
                    blocks,
                }
            })
            .collect();
        level.run(&mut jobs);
    }

    /// Accounts for `data`, and returns the blocks of it that are still to be
    /// compressed.
    fn take<'a>(&mut self, mut data: &'a [u8]) -> &'a [Block] {
        let filled = (self.len % 64) as usize;
        self.len = self.len.wrapping_add(data.len() as u64);
        if filled > 0 {
            let n = data.len().min(64 - filled);
            self.rest[filled..filled + n].copy_from_slice(&data[..n]);
            data = &data[n..];
            if filled + n < 64 {
                return &[];
            }
            compress(&mut self.state, &[self.rest]);
        }
        let (blocks, rest) = data.as_chunks();
        self.rest[..rest.len()].copy_from_slice(rest);
        blocks
    }

    pub fn finish(mut self) -> [u8; 16] {
        let filled = (self.len % 64) as usize;
        let mut end = [[0; 64]; 2];
        end[0][..filled].copy_from_slice(&self.rest[..filled]);
        end[0][filled] = 0x80;
        let n = if filled < 56 { 1 } else { 2 };
        end[n - 1][56..].copy_from_slice(&self.len.wrapping_mul(8).to_le_bytes());
        compress(&mut self.state, &end[..n]);
        let mut out = [0; 16];
        for (out, word) in out.as_chunks_mut().0.iter_mut().zip(self.state) {
            *out = word.to_le_bytes();
        }
        out
    }
}

struct Job<'a> {
    state: &'a mut State,
    blocks: &'a [Block],
}

/// What the processor can do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Level {
    Scalar,
    #[cfg(target_arch = "x86_64")]
    Avx2,
    #[cfg(target_arch = "x86_64")]
    Avx512,
}

impl Level {
    /// All that work here, the best one last.
    fn all() -> impl Iterator<Item = Level> {
        #[cfg(target_arch = "x86_64")]
        let wide = [
            (is_x86_feature_detected!("avx2"), Level::Avx2),
            (is_x86_feature_detected!("avx512f"), Level::Avx512),
        ];
        #[cfg(not(target_arch = "x86_64"))]
        let wide = [];
        [(true, Level::Scalar)]
            .into_iter()
            .chain(wide)
            .filter_map(|(works, level)| works.then_some(level))
    }

    fn best() -> Level {
        Self::all().last().unwrap_or(Level::Scalar)
    }

    fn run(self, jobs: &mut [Job<'_>]) {
        match self {
            Level::Scalar => {}
            // SAFETY: only levels that work here exist.
            #[cfg(target_arch = "x86_64")]
            Level::Avx2 => run_wide(jobs, 2, |s, d, n| unsafe { x86::avx2(s, d, n) }),
            // SAFETY: as above.
            #[cfg(target_arch = "x86_64")]
            Level::Avx512 => {
                run_wide(jobs, 1, |s, d, n| unsafe { x86::avx512(s, d, n) });
            }
        }
        for job in jobs {
            compress(job.state, job.blocks);
        }
    }
}

/// Works on up to `N` jobs at once, until fewer than `min` are left with
/// something to do: then the usual way is faster. `kernel` gets the states, a pointer for each, and how many
/// blocks it may read from every pointer.
#[cfg(target_arch = "x86_64")]
fn run_wide<const N: usize>(
    jobs: &mut [Job<'_>],
    min: usize,
    kernel: impl Fn(&mut [[u32; N]; 4], &[*const Block; N], usize),
) {
    // The longest first, so that the last ones end together.
    jobs.sort_unstable_by_key(|job| std::cmp::Reverse(job.blocks.len()));
    let mut lanes: Vec<usize> = Vec::with_capacity(N);
    let mut next = 0;
    loop {
        lanes.retain(|&i| !jobs[i].blocks.is_empty());
        while lanes.len() < N && next < jobs.len() && !jobs[next].blocks.is_empty() {
            lanes.push(next);
            next += 1;
        }
        if lanes.len() < min {
            return;
        }
        let n = lanes.iter().map(|&i| jobs[i].blocks.len()).min();
        let n = n.unwrap_or(0);
        // Lanes without a job repeat the first, and their result is not used.
        let job_of = |lane: usize| lanes.get(lane).copied().unwrap_or(lanes[0]);
        let data = std::array::from_fn(|lane| jobs[job_of(lane)].blocks.as_ptr());
        let mut states =
            std::array::from_fn(|word| std::array::from_fn(|lane| jobs[job_of(lane)].state[word]));
        kernel(&mut states, &data, n);
        for (lane, &i) in lanes.iter().enumerate() {
            *jobs[i].state = states.map(|word| word[lane]);
            jobs[i].blocks = &jobs[i].blocks[n..];
        }
    }
}

#[cfg(target_arch = "x86_64")]
mod x86 {
    use std::arch::asm;
    use std::arch::x86_64::*;

    use super::Block;

    #[repr(C, align(32))]
    struct Constants([[u32; 8]; 64]);

    /// The constant of each step, 8 times because AVX2 cannot repeat it.
    static K: Constants = {
        let mut k = [[0; 8]; 64];
        let mut i = 0;
        while i < 64 {
            k[i] = [CONSTANTS[i]; 8];
            i += 1;
        }
        Constants(k)
    };

    #[rustfmt::skip]
    const CONSTANTS: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613, 0xfd469501,
        0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193, 0xa679438e, 0x49b40821,
        0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d, 0x02441453, 0xd8a1e681, 0xe7d3fbc8,
        0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed, 0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a,
        0xfffa3942, 0x8771f681, 0x6d9d6122, 0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70,
        0x289b7ec6, 0xeaa127fa, 0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665,
        0xf4292244, 0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb, 0xeb86d391,
    ];

    /// The 64 steps, written with the macro `$step`. It gets the function to
    /// mix with, the four registers, which word of the block and which constant
    /// to add, and how far to rotate left and right.
    #[rustfmt::skip]
    macro_rules! steps {
        ($step:ident) => {
            concat!(
                steps!($step F 7 25 12 20 17 15 22 10;  0  1  2  3;  0  1  2  3),
                steps!($step F 7 25 12 20 17 15 22 10;  4  5  6  7;  4  5  6  7),
                steps!($step F 7 25 12 20 17 15 22 10;  8  9 10 11;  8  9 10 11),
                steps!($step F 7 25 12 20 17 15 22 10; 12 13 14 15; 12 13 14 15),
                steps!($step G 5 27  9 23 14 18 20 12;  1  6 11  0; 16 17 18 19),
                steps!($step G 5 27  9 23 14 18 20 12;  5 10 15  4; 20 21 22 23),
                steps!($step G 5 27  9 23 14 18 20 12;  9 14  3  8; 24 25 26 27),
                steps!($step G 5 27  9 23 14 18 20 12; 13  2  7 12; 28 29 30 31),
                steps!($step H 4 28 11 21 16 16 23  9;  5  8 11 14; 32 33 34 35),
                steps!($step H 4 28 11 21 16 16 23  9;  1  4  7 10; 36 37 38 39),
                steps!($step H 4 28 11 21 16 16 23  9; 13  0  3  6; 40 41 42 43),
                steps!($step H 4 28 11 21 16 16 23  9;  9 12 15  2; 44 45 46 47),
                steps!($step I 6 26 10 22 15 17 21 11;  0  7 14  5; 48 49 50 51),
                steps!($step I 6 26 10 22 15 17 21 11; 12  3 10  1; 52 53 54 55),
                steps!($step I 6 26 10 22 15 17 21 11;  8 15  6 13; 56 57 58 59),
                steps!($step I 6 26 10 22 15 17 21 11;  4 11  2  9; 60 61 62 63),
            )
        };
        ($step:ident $f:ident $l0:literal $r0:literal $l1:literal $r1:literal
            $l2:literal $r2:literal $l3:literal $r3:literal;
            $w0:literal $w1:literal $w2:literal $w3:literal;
            $k0:literal $k1:literal $k2:literal $k3:literal) => {
            concat!(
                $step!($f "{a}" "{b}" "{c}" "{d}" $w0 $k0 $l0 $r0),
                $step!($f "{d}" "{a}" "{b}" "{c}" $w1 $k1 $l1 $r1),
                $step!($f "{c}" "{d}" "{a}" "{b}" $w2 $k2 $l2 $r2),
                $step!($f "{b}" "{c}" "{d}" "{a}" $w3 $k3 $l3 $r3),
            )
        };
    }

    macro_rules! step512 {
        (F $($rest:literal)*) => { step512!("0xca" $($rest)*) };
        (G $($rest:literal)*) => { step512!("0xe4" $($rest)*) };
        (H $($rest:literal)*) => { step512!("0x96" $($rest)*) };
        (I $($rest:literal)*) => { step512!("0x39" $($rest)*) };
        ($table:literal $a:literal $b:literal $c:literal $d:literal
            $w:literal $k:literal $left:literal $right:literal) => {
            concat!(
                "vpaddd ", $a, ", ", $a, ", [{w} + 64*", $w, "]\n",
                "vmovdqa32 {t}, ", $b, "\n",
                "vpaddd ", $a, ", ", $a, ", dword ptr [{k} + 32*", $k, "]{{1to16}}\n",
                "vpternlogd {t}, ", $c, ", ", $d, ", ", $table, "\n",
                "vpaddd ", $a, ", ", $a, ", {t}\n",
                "vprold ", $a, ", ", $a, ", ", $left, "\n",
                "vpaddd ", $a, ", ", $a, ", ", $b, "\n",
            )
        };
    }

    macro_rules! step256 {
        (F $a:literal $b:literal $c:literal $d:literal $($rest:literal)*) => {
            concat!(
                "vpxor {t}, ", $c, ", ", $d, "\n",
                "vpand {t}, {t}, ", $b, "\n",
                "vpxor {t}, {t}, ", $d, "\n",
                step256!($a $b $($rest)*),
            )
        };
        // Its two halves have no bit in common, so they can be added apart.
        (G $a:literal $b:literal $c:literal $d:literal $($rest:literal)*) => {
            concat!(
                "vpandn {t}, ", $d, ", ", $c, "\n",
                "vpaddd ", $a, ", ", $a, ", {t}\n",
                "vpand {t}, ", $b, ", ", $d, "\n",
                step256!($a $b $($rest)*),
            )
        };
        (H $a:literal $b:literal $c:literal $d:literal $($rest:literal)*) => {
            concat!(
                "vpxor {t}, ", $c, ", ", $d, "\n",
                "vpxor {t}, {t}, ", $b, "\n",
                step256!($a $b $($rest)*),
            )
        };
        (I $a:literal $b:literal $c:literal $d:literal $($rest:literal)*) => {
            concat!(
                "vpxor {t}, ", $d, ", {ones}\n",
                "vpor {t}, {t}, ", $b, "\n",
                "vpxor {t}, {t}, ", $c, "\n",
                step256!($a $b $($rest)*),
            )
        };
        ($a:literal $b:literal $w:literal $k:literal $left:literal $right:literal) => {
            concat!(
                "vpaddd ", $a, ", ", $a, ", [{w} + 32*", $w, "]\n",
                "vpaddd ", $a, ", ", $a, ", [{k} + 32*", $k, "]\n",
                "vpaddd ", $a, ", ", $a, ", {t}\n",
                "vpsrld {t}, ", $a, ", ", $right, "\n",
                "vpslld ", $a, ", ", $a, ", ", $left, "\n",
                "vpor ", $a, ", ", $a, ", {t}\n",
                "vpaddd ", $a, ", ", $a, ", ", $b, "\n",
            )
        };
    }

    /// # Safety
    /// Needs AVX-512F, and `blocks` readable blocks at every pointer.
    #[target_feature(enable = "avx512f")]
    pub unsafe fn avx512(states: &mut [[u32; 16]; 4], data: &[*const Block; 16], blocks: usize) {
        // SAFETY: a row of `states` is as large as a register.
        let load = |row: &[u32; 16]| unsafe { _mm512_loadu_si512(row.as_ptr().cast()) };
        let [mut a, mut b, mut c, mut d] = states.each_ref().map(load);
        for i in 0..blocks {
            // SAFETY: the caller says that there are this many blocks.
            let rows = data.map(|p| unsafe { _mm512_loadu_si512(p.add(i).cast()) });
            let words = transpose16(rows);
            let before = [a, b, c, d];
            // SAFETY: it only reads `words`, which is aligned as its type
            // wants, and 4 bytes at a time of `K`.
            unsafe {
                asm!(
                    steps!(step512),
                    a = inout(zmm_reg) a,
                    b = inout(zmm_reg) b,
                    c = inout(zmm_reg) c,
                    d = inout(zmm_reg) d,
                    t = out(zmm_reg) _,
                    w = in(reg) words.as_ptr(),
                    k = in(reg) &raw const K,
                    options(nostack, readonly, preserves_flags),
                );
            }
            a = _mm512_add_epi32(a, before[0]);
            b = _mm512_add_epi32(b, before[1]);
            c = _mm512_add_epi32(c, before[2]);
            d = _mm512_add_epi32(d, before[3]);
        }
        for (row, v) in states.iter_mut().zip([a, b, c, d]) {
            // SAFETY: as for loading.
            unsafe { _mm512_storeu_si512(row.as_mut_ptr().cast(), v) };
        }
    }

    /// # Safety
    /// Needs AVX2, and `blocks` readable blocks at every pointer.
    #[target_feature(enable = "avx2")]
    pub unsafe fn avx2(states: &mut [[u32; 8]; 4], data: &[*const Block; 8], blocks: usize) {
        // SAFETY: a row of `states` is as large as a register.
        let load = |row: &[u32; 8]| unsafe { _mm256_loadu_si256(row.as_ptr().cast()) };
        let [mut a, mut b, mut c, mut d] = states.each_ref().map(load);
        for i in 0..blocks {
            // SAFETY: the caller says that there are this many blocks, and
            // each one has two halves.
            let half = |h: usize| {
                data.map(|p| unsafe { _mm256_loadu_si256(p.add(i).cast::<__m256i>().add(h)) })
            };
            let words = [transpose8(half(0)), transpose8(half(1))];
            let before = [a, b, c, d];
            // SAFETY: it only reads `words` and `K`, which are both aligned to
            // 32 bytes.
            unsafe {
                asm!(
                    steps!(step256),
                    a = inout(ymm_reg) a,
                    b = inout(ymm_reg) b,
                    c = inout(ymm_reg) c,
                    d = inout(ymm_reg) d,
                    t = out(ymm_reg) _,
                    ones = in(ymm_reg) _mm256_set1_epi32(-1),
                    w = in(reg) words.as_ptr(),
                    k = in(reg) &raw const K,
                    options(nostack, readonly, preserves_flags),
                );
            }
            a = _mm256_add_epi32(a, before[0]);
            b = _mm256_add_epi32(b, before[1]);
            c = _mm256_add_epi32(c, before[2]);
            d = _mm256_add_epi32(d, before[3]);
        }
        for (row, v) in states.iter_mut().zip([a, b, c, d]) {
            // SAFETY: as for loading.
            unsafe { _mm256_storeu_si256(row.as_mut_ptr().cast(), v) };
        }
    }

    /// Turns rows into columns.
    #[target_feature(enable = "avx512f")]
    fn transpose16(r: [__m512i; 16]) -> [__m512i; 16] {
        let mut t = r;
        for i in (0..16).step_by(2) {
            t[i] = _mm512_unpacklo_epi32(r[i], r[i + 1]);
            t[i + 1] = _mm512_unpackhi_epi32(r[i], r[i + 1]);
        }
        // Now `u[4 * i + j]` has column `j` of 4 rows, for every 4th column.
        let mut u = t;
        for i in (0..16).step_by(4) {
            u[i] = _mm512_unpacklo_epi64(t[i], t[i + 2]);
            u[i + 1] = _mm512_unpackhi_epi64(t[i], t[i + 2]);
            u[i + 2] = _mm512_unpacklo_epi64(t[i + 1], t[i + 3]);
            u[i + 3] = _mm512_unpackhi_epi64(t[i + 1], t[i + 3]);
        }
        let mut out = u;
        for j in 0..4 {
            let [a, b, c, d] = [u[j], u[4 + j], u[8 + j], u[12 + j]];
            let even = _mm512_shuffle_i32x4::<0b10_00_10_00>(a, b);
            let odd = _mm512_shuffle_i32x4::<0b11_01_11_01>(a, b);
            let even2 = _mm512_shuffle_i32x4::<0b10_00_10_00>(c, d);
            let odd2 = _mm512_shuffle_i32x4::<0b11_01_11_01>(c, d);
            out[j] = _mm512_shuffle_i32x4::<0b10_00_10_00>(even, even2);
            out[8 + j] = _mm512_shuffle_i32x4::<0b11_01_11_01>(even, even2);
            out[4 + j] = _mm512_shuffle_i32x4::<0b10_00_10_00>(odd, odd2);
            out[12 + j] = _mm512_shuffle_i32x4::<0b11_01_11_01>(odd, odd2);
        }
        out
    }

    /// Turns rows into columns.
    #[target_feature(enable = "avx2")]
    fn transpose8(r: [__m256i; 8]) -> [__m256i; 8] {
        let mut t = r;
        for i in (0..8).step_by(2) {
            t[i] = _mm256_unpacklo_epi32(r[i], r[i + 1]);
            t[i + 1] = _mm256_unpackhi_epi32(r[i], r[i + 1]);
        }
        let mut u = t;
        for i in (0..8).step_by(4) {
            u[i] = _mm256_unpacklo_epi64(t[i], t[i + 2]);
            u[i + 1] = _mm256_unpackhi_epi64(t[i], t[i + 2]);
            u[i + 2] = _mm256_unpacklo_epi64(t[i + 1], t[i + 3]);
            u[i + 3] = _mm256_unpackhi_epi64(t[i + 1], t[i + 3]);
        }
        let mut out = u;
        for j in 0..4 {
            out[j] = _mm256_permute2x128_si256::<0x20>(u[j], u[4 + j]);
            out[4 + j] = _mm256_permute2x128_si256::<0x31>(u[j], u[4 + j]);
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use std::time::Instant;

    use ::md5::Digest;

    use super::*;

    fn library(data: &[u8]) -> [u8; 16] {
        ::md5::Md5::digest(data).into()
    }

    fn content(len: usize) -> Vec<u8> {
        let mut x = 0x9e37_79b9_u32;
        let mut next = || {
            x = x.wrapping_mul(0x0019_660d).wrapping_add(0x3c6e_f35f);
            (x >> 24) as u8
        };
        (0..len).map(|_| next()).collect()
    }

    /// Hashes each content, given in two pieces.
    fn many(level: Level, contents: &[&[u8]], cut: usize) -> Vec<[u8; 16]> {
        let mut md5s = vec![Md5::new(); contents.len()];
        let pieces = |c: &&'_ [u8]| c.len().min(cut);
        for second in [false, true] {
            let mut all: Vec<(&mut Md5, &[u8])> = md5s
                .iter_mut()
                .zip(contents)
                .map(|(m, c)| {
                    (
                        m,
                        if second {
                            &c[pieces(c)..]
                        } else {
                            &c[..pieces(c)]
                        },
                    )
                })
                .collect();
            Md5::update_many_with(level, &mut all);
        }
        md5s.into_iter().map(Md5::finish).collect()
    }

    #[test]
    fn every_length() {
        let data = content(1100);
        for len in 0..=1024 {
            let want = library(&data[..len]);
            for cut in [0, 1, 63, 64, 65, len / 2] {
                let mut md5 = Md5::new();
                md5.update(&data[..cut.min(len)]);
                md5.update(&data[cut.min(len)..len]);
                assert_eq!(md5.finish(), want, "{len} cut at {cut}");
            }
        }
    }

    #[test]
    fn every_length_and_alignment_together() {
        let data = content(2048);
        for level in Level::all() {
            for len in 0..=1024 {
                // Different contents, lengths and alignments side by side.
                let contents: Vec<&[u8]> = (0..20)
                    .map(|i| &data[i * 7..][..(len + i * 13) % 1025])
                    .collect();
                let want: Vec<_> = contents.iter().map(|c| library(c)).collect();
                assert_eq!(many(level, &contents, len / 3), want, "{level:?} {len}");
            }
        }
    }

    #[test]
    fn every_number_of_jobs() {
        let data = content(9000);
        for level in Level::all() {
            for n in 0..=50 {
                let contents: Vec<&[u8]> =
                    (0..n).map(|i| &data[i..][..(i * 1999) % 8000]).collect();
                let want: Vec<_> = contents.iter().map(|c| library(c)).collect();
                assert_eq!(many(level, &contents, 100), want, "{level:?} {n}");
            }
        }
    }

    /// Content that ends where memory ends, and content that starts where it
    /// starts, so that reading too much would crash.
    #[cfg(unix)]
    #[test]
    fn stays_inside() {
        let page = 4096;
        let size = 3 * page;
        // SAFETY: new memory, of which only the middle page is used.
        let middle: &mut [u8] = unsafe {
            let flags = libc::MAP_PRIVATE | libc::MAP_ANONYMOUS;
            let base = libc::mmap(std::ptr::null_mut(), size, libc::PROT_NONE, flags, -1, 0);
            assert_ne!(base, libc::MAP_FAILED);
            let middle = base.cast::<u8>().add(page);
            let access = libc::PROT_READ | libc::PROT_WRITE;
            assert_eq!(libc::mprotect(middle.cast(), page, access), 0);
            std::slice::from_raw_parts_mut(middle, page)
        };
        middle.copy_from_slice(&content(page));
        for level in Level::all() {
            for len in (0..300).chain([4032, 4095, 4096]) {
                for edge in [&middle[..len], &middle[page - len..]] {
                    let want = vec![library(edge); 17];
                    assert_eq!(many(level, &[edge; 17], 0), want, "{level:?} {len}");
                }
            }
        }
    }

    /// Not a check: `cargo test --release -- --ignored --nocapture speed`.
    #[test]
    #[ignore = "a measurement"]
    fn speed() {
        let data = content(256 * 1024 + 64);
        for level in Level::all() {
            for n in [1, 2, 3, 4, 5, 6, 8, 12, 16, 32] {
                let mut md5s = vec![Md5::new(); n];
                let start = Instant::now();
                let mut bytes = 0;
                while start.elapsed().as_millis() < 200 {
                    let mut all: Vec<(&mut Md5, &[u8])> = md5s
                        .iter_mut()
                        .enumerate()
                        .map(|(i, m)| (m, &data[i..][..256 * 1024]))
                        .collect();
                    Md5::update_many_with(level, &mut all);
                    bytes += n * 256 * 1024;
                }
                let speed = bytes as f64 / start.elapsed().as_secs_f64() / 1e9;
                println!("{level:?} x{n}: {speed:.2} GB/s");
            }
        }
    }
}
