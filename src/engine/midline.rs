//! [F] Rolling midline (the default path): seed from the minutes CSV, 60 s instantaneous samples, refresh
//! every `midline_refresh_min` from PROCESS START, `round(median, 2)`, applied when it moves >= 0.1 bps,
//! arming reset on change.
//!
//! Spec: engine-3.md §9 (+ item 14 / 15), engine-1.md C1-3 (the initial refresh does NOT set
//! `_update_evt`), INDEX.md §4 hazard 6; tests.md §2.6.3. Python: engine.py:2059-2169.
//! NOT ported (not used by the default setup): `apply_midline`, `_midline_loop_csv`, `recorded_midline`. The dual-track
//! branch of `_refresh_midline` IS ported (cheap, pinned by test_engine.py:344).
//!
//! SHADOW: the seed reads `PathPlan::midline_seed_csv` = the LIVE `logs/minutes-L-TKN.csv` (read-only).

use super::Engine;
use crate::csvw::parse_csv_line;
use crate::logfmt::names::ENGINE;
use crate::pyfmt::{py_float_parse, py_int_parse, py_round, truthy, PyArg};
use crate::sizing::{py_max, py_min};
use crate::{log_info, log_warning};
use std::collections::VecDeque;
use std::rc::Rc;

/// One seed row value as `csv.DictReader` hands it out.
enum Cell<'a> {
    /// column not in the header -> `KeyError` (row skipped)
    NoColumn,
    /// column in the header but the row is short -> `restval` None -> `int(None)`/`float(None)` = TypeError
    Missing,
    Val(&'a str),
}

/// `median(h)` of `_refresh_midline` (engine.py:2110-2113): sorted values, middle (or mean of the two
/// middle values), `round(m, 2)`. The sort is CPython's own ([`py_sort_order`]): with a NaN in the window
/// the order (and so the median) is CPython's, and it never panics (Rust's std sort may panic on a
/// comparator that is not a total order).
pub(crate) fn median(h: &VecDeque<(f64, f64)>) -> f64 {
    let raw: Vec<f64> = h.iter().map(|(_, p)| *p).collect();
    let vals: Vec<f64> = py_sort_order(&raw).into_iter().map(|i| raw[i]).collect();
    let k = vals.len();
    let m = if k % 2 == 1 { vals[k / 2] } else { 0.5 * (vals[k / 2 - 1] + vals[k / 2]) };
    py_round(m, 2)
}

// ---------------------------------------------------------------------------------------------
// CPython 3.12 `list.sort` (Objects/listobject.c: timsort with powersort merge policy) on float keys.
// Float lists use `unsafe_float_compare`, i.e. a plain `a < b`; with NaN keys that is not a total order,
// and the result is whatever this exact algorithm produces. Ported 1:1 (count_run, binarysort,
// gallop_left/right, merge_lo/hi, merge_at, found_new_run/powerloop, merge_force_collapse).
// ---------------------------------------------------------------------------------------------

const MIN_GALLOP: usize = 7;

struct PyRun {
    base: usize,
    len: usize,
    power: i32,
}

struct PySort {
    /// (key, original index) pairs, sorted in place
    a: Vec<(f64, usize)>,
    pending: Vec<PyRun>,
    min_gallop: usize,
}

#[inline]
fn lt(x: f64, y: f64) -> bool {
    x < y
}

fn merge_compute_minrun(mut n: usize) -> usize {
    let mut r = 0;
    while n >= 64 {
        r |= n & 1;
        n >>= 1;
    }
    n + r
}

fn powerloop(s1: usize, n1: usize, n2: usize, n: usize) -> i32 {
    let mut result = 0;
    let mut a = 2 * s1 + n1;
    let mut b = a + n1 + n2;
    loop {
        result += 1;
        if a >= n {
            a -= n;
            b -= n;
        } else if b >= n {
            break;
        }
        a <<= 1;
        b <<= 1;
    }
    result
}

/// `gallop_left(key, a[base..base+n], hint)`: index k in 0..=n with a[k-1] < key <= a[k].
fn gallop_left(v: &[(f64, usize)], key: f64, base: usize, n: usize, hint: usize) -> usize {
    let a = |i: usize| v[base + i].0;
    let mut lastofs: isize = 0;
    let mut ofs: isize = 1;
    let hint_i = hint as isize;
    if lt(a(hint), key) {
        let maxofs = (n - hint) as isize;
        while ofs < maxofs {
            if lt(a((hint_i + ofs) as usize), key) {
                lastofs = ofs;
                ofs = (ofs << 1) + 1;
            } else {
                break;
            }
        }
        if ofs > maxofs {
            ofs = maxofs;
        }
        lastofs += hint_i;
        ofs += hint_i;
    } else {
        let maxofs = hint_i + 1;
        while ofs < maxofs {
            if lt(a((hint_i - ofs) as usize), key) {
                break;
            }
            lastofs = ofs;
            ofs = (ofs << 1) + 1;
        }
        if ofs > maxofs {
            ofs = maxofs;
        }
        let k = lastofs;
        lastofs = hint_i - ofs;
        ofs = hint_i - k;
    }
    lastofs += 1;
    while lastofs < ofs {
        let m = lastofs + ((ofs - lastofs) >> 1);
        if lt(a(m as usize), key) {
            lastofs = m + 1;
        } else {
            ofs = m;
        }
    }
    ofs as usize
}

/// `gallop_right(key, a[base..base+n], hint)`: index k in 0..=n with a[k-1] <= key < a[k].
fn gallop_right(v: &[(f64, usize)], key: f64, base: usize, n: usize, hint: usize) -> usize {
    let a = |i: usize| v[base + i].0;
    let mut lastofs: isize = 0;
    let mut ofs: isize = 1;
    let hint_i = hint as isize;
    if lt(key, a(hint)) {
        let maxofs = hint_i + 1;
        while ofs < maxofs {
            if lt(key, a((hint_i - ofs) as usize)) {
                lastofs = ofs;
                ofs = (ofs << 1) + 1;
            } else {
                break;
            }
        }
        if ofs > maxofs {
            ofs = maxofs;
        }
        let k = lastofs;
        lastofs = hint_i - ofs;
        ofs = hint_i - k;
    } else {
        let maxofs = (n - hint) as isize;
        while ofs < maxofs {
            if lt(key, a((hint_i + ofs) as usize)) {
                break;
            }
            lastofs = ofs;
            ofs = (ofs << 1) + 1;
        }
        if ofs > maxofs {
            ofs = maxofs;
        }
        lastofs += hint_i;
        ofs += hint_i;
    }
    lastofs += 1;
    while lastofs < ofs {
        let m = lastofs + ((ofs - lastofs) >> 1);
        if lt(key, a(m as usize)) {
            ofs = m;
        } else {
            lastofs = m + 1;
        }
    }
    ofs as usize
}

impl PySort {
    /// `count_run` (3.12): (length, descending).
    fn count_run(&self, lo: usize, hi: usize) -> (usize, bool) {
        let a = &self.a;
        let mut p = lo + 1;
        if p == hi {
            return (1, false);
        }
        let mut n = 2;
        if lt(a[p].0, a[p - 1].0) {
            p += 1;
            while p < hi {
                if lt(a[p].0, a[p - 1].0) {
                    p += 1;
                    n += 1;
                } else {
                    break;
                }
            }
            (n, true)
        } else {
            p += 1;
            while p < hi {
                if lt(a[p].0, a[p - 1].0) {
                    break;
                }
                p += 1;
                n += 1;
            }
            (n, false)
        }
    }

    /// `binarysort(lo, hi, start)`: [lo, start) is sorted; insert [start, hi).
    fn binarysort(&mut self, lo: usize, hi: usize, mut start: usize) {
        if lo == start {
            start += 1;
        }
        while start < hi {
            let pivot = self.a[start];
            let (mut l, mut r) = (lo, start);
            loop {
                let p = l + ((r - l) >> 1);
                if lt(pivot.0, self.a[p].0) {
                    r = p;
                } else {
                    l = p + 1;
                }
                if l >= r {
                    break;
                }
            }
            let mut p = start;
            while p > l {
                self.a[p] = self.a[p - 1];
                p -= 1;
            }
            self.a[l] = pivot;
            start += 1;
        }
    }

    fn merge_lo(&mut self, pa: usize, na0: usize, pb: usize, nb0: usize) {
        let (mut na, mut nb) = (na0, nb0);
        let tmp: Vec<(f64, usize)> = self.a[pa..pa + na].to_vec();
        let mut dest = pa;
        let mut ia = 0usize; // into tmp
        let mut ib = pb; // into self.a
        self.a[dest] = self.a[ib];
        dest += 1;
        ib += 1;
        nb -= 1;
        // label emulation
        enum Exit {
            Succeed,
            CopyB,
        }
        let exit = 'outer: {
            if nb == 0 {
                break 'outer Exit::Succeed;
            }
            if na == 1 {
                break 'outer Exit::CopyB;
            }
            let mut min_gallop = self.min_gallop;
            loop {
                let mut acount = 0usize;
                let mut bcount = 0usize;
                loop {
                    if lt(self.a[ib].0, tmp[ia].0) {
                        self.a[dest] = self.a[ib];
                        dest += 1;
                        ib += 1;
                        bcount += 1;
                        acount = 0;
                        nb -= 1;
                        if nb == 0 {
                            break 'outer Exit::Succeed;
                        }
                        if bcount >= min_gallop {
                            break;
                        }
                    } else {
                        self.a[dest] = tmp[ia];
                        dest += 1;
                        ia += 1;
                        acount += 1;
                        bcount = 0;
                        na -= 1;
                        if na == 1 {
                            break 'outer Exit::CopyB;
                        }
                        if acount >= min_gallop {
                            break;
                        }
                    }
                }
                min_gallop += 1;
                loop {
                    min_gallop -= usize::from(min_gallop > 1);
                    self.min_gallop = min_gallop;
                    let k = gallop_right(&tmp, self.a[ib].0, ia, na, 0);
                    acount = k;
                    if k > 0 {
                        self.a[dest..dest + k].copy_from_slice(&tmp[ia..ia + k]);
                        dest += k;
                        ia += k;
                        na -= k;
                        if na == 1 {
                            break 'outer Exit::CopyB;
                        }
                        if na == 0 {
                            break 'outer Exit::Succeed;
                        }
                    }
                    self.a[dest] = self.a[ib];
                    dest += 1;
                    ib += 1;
                    nb -= 1;
                    if nb == 0 {
                        break 'outer Exit::Succeed;
                    }
                    let k = gallop_left(&self.a, tmp[ia].0, ib, nb, 0);
                    bcount = k;
                    if k > 0 {
                        self.a.copy_within(ib..ib + k, dest);
                        dest += k;
                        ib += k;
                        nb -= k;
                        if nb == 0 {
                            break 'outer Exit::Succeed;
                        }
                    }
                    self.a[dest] = tmp[ia];
                    dest += 1;
                    ia += 1;
                    na -= 1;
                    if na == 1 {
                        break 'outer Exit::CopyB;
                    }
                    if !(acount >= MIN_GALLOP || bcount >= MIN_GALLOP) {
                        break;
                    }
                }
                min_gallop += 1;
                self.min_gallop = min_gallop;
            }
        };
        match exit {
            Exit::Succeed => {
                if na > 0 {
                    self.a[dest..dest + na].copy_from_slice(&tmp[ia..ia + na]);
                }
            }
            Exit::CopyB => {
                // the last element of a belongs at the end of the merge
                self.a.copy_within(ib..ib + nb, dest);
                self.a[dest + nb] = tmp[ia];
            }
        }
    }

    fn merge_hi(&mut self, pa: usize, na0: usize, pb: usize, nb0: usize) {
        let (mut na, mut nb) = (na0, nb0);
        let tmp: Vec<(f64, usize)> = self.a[pb..pb + nb].to_vec();
        let basea = pa;
        let mut dest = pb + nb - 1; // index into self.a
        let mut ib: isize = nb as isize - 1; // index into tmp (current last of b)
        let mut ia: isize = (pa + na - 1) as isize; // index into self.a (current last of a)
        self.a[dest] = self.a[ia as usize];
        dest = dest.wrapping_sub(1);
        ia -= 1;
        na -= 1;
        enum Exit {
            Succeed,
            CopyA,
        }
        let exit = 'outer: {
            if na == 0 {
                break 'outer Exit::Succeed;
            }
            if nb == 1 {
                break 'outer Exit::CopyA;
            }
            let mut min_gallop = self.min_gallop;
            loop {
                let mut acount = 0usize;
                let mut bcount = 0usize;
                loop {
                    if lt(tmp[ib as usize].0, self.a[ia as usize].0) {
                        self.a[dest] = self.a[ia as usize];
                        dest = dest.wrapping_sub(1);
                        ia -= 1;
                        acount += 1;
                        bcount = 0;
                        na -= 1;
                        if na == 0 {
                            break 'outer Exit::Succeed;
                        }
                        if acount >= min_gallop {
                            break;
                        }
                    } else {
                        self.a[dest] = tmp[ib as usize];
                        dest = dest.wrapping_sub(1);
                        ib -= 1;
                        bcount += 1;
                        acount = 0;
                        nb -= 1;
                        if nb == 1 {
                            break 'outer Exit::CopyA;
                        }
                        if bcount >= min_gallop {
                            break;
                        }
                    }
                }
                min_gallop += 1;
                loop {
                    min_gallop -= usize::from(min_gallop > 1);
                    self.min_gallop = min_gallop;
                    let k = gallop_right(&self.a, tmp[ib as usize].0, basea, na, na - 1);
                    let k = na - k;
                    acount = k;
                    if k > 0 {
                        // dest -= k; ssa -= k; memmove(dest+1, ssa+1, k)
                        let d = dest + 1 - k;
                        let s = (ia + 1) as usize - k;
                        self.a.copy_within(s..s + k, d);
                        dest = dest.wrapping_sub(k);
                        ia -= k as isize;
                        na -= k;
                        if na == 0 {
                            break 'outer Exit::Succeed;
                        }
                    }
                    self.a[dest] = tmp[ib as usize];
                    dest = dest.wrapping_sub(1);
                    ib -= 1;
                    nb -= 1;
                    if nb == 1 {
                        break 'outer Exit::CopyA;
                    }
                    let k = gallop_left(&tmp, self.a[ia as usize].0, 0, nb, nb - 1);
                    let k = nb - k;
                    bcount = k;
                    if k > 0 {
                        // dest -= k; ssb -= k; memcpy(dest+1, ssb+1, k)
                        let d = dest + 1 - k;
                        let s = (ib + 1) as usize - k;
                        self.a[d..d + k].copy_from_slice(&tmp[s..s + k]);
                        dest = dest.wrapping_sub(k);
                        ib -= k as isize;
                        nb -= k;
                        if nb == 1 {
                            break 'outer Exit::CopyA;
                        }
                        if nb == 0 {
                            break 'outer Exit::Succeed;
                        }
                    }
                    self.a[dest] = self.a[ia as usize];
                    dest = dest.wrapping_sub(1);
                    ia -= 1;
                    na -= 1;
                    if na == 0 {
                        break 'outer Exit::Succeed;
                    }
                    if !(acount >= MIN_GALLOP || bcount >= MIN_GALLOP) {
                        break;
                    }
                }
                min_gallop += 1;
                self.min_gallop = min_gallop;
            }
        };
        match exit {
            Exit::Succeed => {
                if nb > 0 {
                    // memcpy(dest - (nb-1), baseb, nb)
                    let d = dest.wrapping_sub(nb - 1);
                    self.a[d..d + nb].copy_from_slice(&tmp[0..nb]);
                }
            }
            Exit::CopyA => {
                // memmove(dest+1-na, ssa+1-na, na); dest -= na; ssa -= na; *dest = *ssb
                let d = dest + 1 - na;
                let s = (ia + 1) as usize - na;
                self.a.copy_within(s..s + na, d);
                let dest = dest - na;
                self.a[dest] = tmp[ib as usize];
            }
        }
    }

    fn merge_at(&mut self, i: usize) {
        let (mut pa, mut na) = (self.pending[i].base, self.pending[i].len);
        let (pb, mut nb) = (self.pending[i + 1].base, self.pending[i + 1].len);
        self.pending[i].len = na + nb;
        if i + 3 == self.pending.len() {
            let last = self.pending.pop().expect("run");
            self.pending[i + 1] = last;
        } else {
            self.pending.pop();
        }
        let k = gallop_right(&self.a, self.a[pb].0, pa, na, 0);
        pa += k;
        na -= k;
        if na == 0 {
            return;
        }
        nb = gallop_left(&self.a, self.a[pa + na - 1].0, pb, nb, nb - 1);
        if nb == 0 {
            return;
        }
        if na <= nb {
            self.merge_lo(pa, na, pb, nb);
        } else {
            self.merge_hi(pa, na, pb, nb);
        }
    }

    fn found_new_run(&mut self, n2: usize, listlen: usize) {
        if let Some(last) = self.pending.last() {
            let (s1, n1) = (last.base, last.len);
            let power = powerloop(s1, n1, n2, listlen);
            while self.pending.len() > 1 && self.pending[self.pending.len() - 2].power > power {
                let i = self.pending.len() - 2;
                self.merge_at(i);
            }
            let l = self.pending.len() - 1;
            self.pending[l].power = power;
        }
    }

    fn merge_force_collapse(&mut self) {
        while self.pending.len() > 1 {
            let mut n = self.pending.len() - 2;
            if n > 0 && self.pending[n - 1].len < self.pending[n + 1].len {
                n -= 1;
            }
            self.merge_at(n);
        }
    }
}

/// The permutation CPython 3.12's `sorted(keys)` / `list.sort(key=...)` applies to a list of float keys
/// (stable; `<` is the only comparison, so NaN keys land exactly where CPython puts them).
/// `result[j]` = original index of the j-th element after sorting.
pub fn py_sort_order(keys: &[f64]) -> Vec<usize> {
    let n = keys.len();
    let mut ms = PySort { a: keys.iter().copied().enumerate().map(|(i, k)| (k, i)).collect(), pending: Vec::new(), min_gallop: MIN_GALLOP };
    if n >= 2 {
        let minrun = merge_compute_minrun(n);
        let mut lo = 0usize;
        let mut nremaining = n;
        while nremaining > 0 {
            let (mut run, descending) = ms.count_run(lo, lo + nremaining);
            if descending {
                ms.a[lo..lo + run].reverse();
            }
            if run < minrun {
                let force = if nremaining <= minrun { nremaining } else { minrun };
                ms.binarysort(lo, lo + force, lo + run);
                run = force;
            }
            ms.found_new_run(run, n);
            ms.pending.push(PyRun { base: lo, len: run, power: 0 });
            lo += run;
            nremaining -= run;
        }
        ms.merge_force_collapse();
    }
    ms.a.into_iter().map(|(_, i)| i).collect()
}

/// `repr(bytes)` (CPython `bytes_repr`): single quotes unless the data has `'` and no `"`.
fn repr_bytes(b: &[u8]) -> String {
    let quote = if b.contains(&b'\'') && !b.contains(&b'"') { '"' } else { '\'' };
    let mut s = String::with_capacity(b.len() + 3);
    s.push('b');
    s.push(quote);
    for &c in b {
        match c {
            b'\\' => s.push_str("\\\\"),
            b'\t' => s.push_str("\\t"),
            b'\n' => s.push_str("\\n"),
            b'\r' => s.push_str("\\r"),
            c if c as char == quote => {
                s.push('\\');
                s.push(quote);
            }
            0x20..=0x7e => s.push(c as char),
            c => s.push_str(&format!("\\x{c:02x}")),
        }
    }
    s.push(quote);
    s
}

/// Python's `TextIOWrapper` (UTF-8, `chunk_size` 8192) read line by line until a decode error: returns the
/// text a line reader sees and, on error, the `repr()` of the UnicodeDecodeError raised.
/// Valid input -> `(all text, None)`. Invalid byte at `bad`: the chunk `[k*8192, (k+1)*8192)` holding it
/// fails as a whole (its data = the undecoded tail of the previous chunk + the chunk); the reader saw only
/// the COMPLETE lines decoded before it. Truncated sequence at EOF: the final decode fails
/// (`'unexpected end of data'`) after every complete line.
fn textio_decode(b: Vec<u8>) -> (String, Option<String>) {
    const CHUNK: usize = 8192;
    let e = match std::str::from_utf8(&b) {
        Ok(_) => return (String::from_utf8(b).unwrap_or_default(), None),
        Err(e) => e,
    };
    let bad = e.valid_up_to();
    let (avail, repr) = match e.error_len() {
        None => {
            let r = format!("UnicodeDecodeError('utf-8', {}, 0, {}, 'unexpected end of data')", repr_bytes(&b[bad..]), b.len() - bad);
            (bad, r)
        }
        Some(len) => {
            let lead = b[bad];
            let valid_lead = (0xC2..=0xF4).contains(&lead);
            let reason = if valid_lead { "invalid continuation byte" } else { "invalid start byte" };
            // the decoder notices the error at the offending byte: the lead itself, or the first byte
            // after the valid prefix of a multi-byte sequence (that may be in the NEXT chunk)
            let detect = if valid_lead { bad + len } else { bad };
            let chunk_start = (detect / CHUNK) * CHUNK;
            // decoded so far: up to the last char boundary at or before the chunk start (a sequence cut by
            // the chunk boundary waits in the decoder and starts the failing data)
            let mut d = chunk_start.min(bad);
            while d > 0 && (b[d] & 0xC0) == 0x80 {
                d -= 1;
            }
            let end = (chunk_start + CHUNK).min(b.len());
            let r = format!(
                "UnicodeDecodeError('utf-8', {}, {}, {}, '{}')",
                repr_bytes(&b[d..end]),
                bad - d,
                bad - d + len,
                reason
            );
            (d, r)
        }
    };
    // only complete lines reach the reader (the next readline hits the error)
    let text = std::str::from_utf8(&b[..avail]).unwrap_or_default();
    let cut = text.rfind('\n').map_or(0, |i| i + 1);
    (text[..cut].to_string(), Some(repr))
}

impl Engine {
    /// `_midline_loop()` (engine.py:2147-2169). The first seed+refresh is outside try (a failure kills the
    /// task, quirk 15); periodic failures -> `log.exception("midline refresh failed")`.
    pub async fn midline_loop(self: &Rc<Self>) {
        let (window_h, refresh_min) = {
            let cfg = self.cfg.borrow();
            (cfg.midline_window_h, cfg.midline_refresh_min)
        };
        if window_h <= 0.0 {
            return;
        }
        self.seed_midline_history();
        // PY-QUIRK: engine-1 C1-3 — the initial refresh does not set _update_evt.
        self.refresh_midline(crate::clock::now());
        self.st.borrow_mut().midline_next = crate::clock::now() + refresh_min * 60.0;
        while !self.stop.is_set() {
            self.stop.wait_timeout(60.0).await;
            if self.stop.is_set() {
                break;
            }
            // Python wraps this block in `except Exception: log.exception("midline refresh failed")`;
            // nothing in it can fail in Rust.
            let now = crate::clock::now();
            self.sample_premium(now);
            let due = self.st.borrow().midline_next;
            if now >= due {
                let refresh_min = self.cfg.borrow().midline_refresh_min;
                self.st.borrow_mut().midline_next = now + refresh_min * 60.0;
                self.refresh_midline(now);
                self.update_evt.set();
            } else if self.cfg.borrow().band_k.is_some() {
                self.refresh_band(now);
            }
        }
    }

    /// `_seed_midline_history()` (engine.py:2075-2121): rows with `int(minute_ts) >= now - window`,
    /// `premium_mean_bps`, `sell_edge_mean_bps`, `buy_edge_mean_bps`; bad rows skipped; INFO
    /// `[MIDLINE] seeded %d minutes from %s%s` / WARNING `midline seed from %s failed: %r`.
    /// With `band_k`, rows since `now - (band_window_h + window)` also replay a rolling median of the
    /// minute means over the midline window, and rows of the last `band_window_h` (once the replay holds
    /// >= 60 rows) add `|premium_close_bps - replay median|` (the mean when the close is absent/bad) to
    /// `dev_hist`.
    pub fn seed_midline_history(&self) {
        let (window_h, band) = {
            let cfg = self.cfg.borrow();
            (cfg.midline_window_h, cfg.band_k.map(|_| cfg.band_window_h))
        };
        let path = self.paths.midline_seed_csv.clone();
        if window_h <= 0.0 || path.as_os_str().is_empty() || !path.exists() {
            return;
        }
        let path_s = path.display().to_string();
        let now = crate::clock::now();
        let cutoff = now - window_h * 3600.0;
        let dev_cutoff = match band {
            Some(band_h) => now - (band_h + window_h) * 3600.0,
            None => cutoff,
        };
        let mut replay: VecDeque<(f64, f64)> = VecDeque::new();
        let text = match std::fs::read(&path) {
            Err(e) => {
                let r = match e.raw_os_error() {
                    Some(c) => format!("OSError({}, {})", c, crate::pyfmt::repr_str(&e.to_string())),
                    None => format!("OSError({})", crate::pyfmt::repr_str(&e.to_string())),
                };
                log_warning!(ENGINE, "midline seed from %s failed: %r", path_s.as_str(), PyArg::Repr(r));
                return;
            }
            // A non-UTF-8 byte: Python decodes 8192-byte chunks and seeds every complete line before the
            // failing chunk, then the UnicodeDecodeError ends the seed (WARNING, no `seeded` line).
            Ok(b) => textio_decode(b),
        };
        let (text, decode_err) = text;
        // the FIRST line is the header even when blank (`fieldnames` = `[]`: every row is a KeyError);
        // DictReader skips blank DATA rows
        let mut all = text.lines();
        let header: Vec<String> = match all.next() {
            Some(h) => parse_csv_line(h),
            None => Vec::new(),
        };
        let lines = all.filter(|l| !l.is_empty());
        let col = |name: &str| header.iter().position(|h| h == name);
        let (c_ts, c_p, c_s, c_b) = (col("minute_ts"), col("premium_mean_bps"), col("sell_edge_mean_bps"), col("buy_edge_mean_bps"));
        let c_close = col("premium_close_bps");
        let mut n: i64 = 0;
        for line in lines {
            let row = parse_csv_line(line);
            let cell = |c: Option<usize>| -> Cell<'_> {
                match c {
                    None => Cell::NoColumn,
                    Some(i) => match row.get(i) {
                        None => Cell::Missing,
                        Some(v) => Cell::Val(v.as_str()),
                    },
                }
            };
            // evaluation order of the Python try block: int(ts), float(prem), float(se), float(be)
            let mut vals = [0.0f64; 4];
            let mut skip = false;
            let mut type_err: Option<&str> = None;
            for (k, c) in [c_ts, c_p, c_s, c_b].into_iter().enumerate() {
                match cell(c) {
                    Cell::NoColumn => {
                        skip = true; // KeyError
                        break;
                    }
                    Cell::Missing => {
                        type_err = Some(if k == 0 { "int" } else { "float" });
                        break;
                    }
                    Cell::Val(s) => {
                        let parsed = if k == 0 { py_int_parse(s).map(|i| i as f64) } else { py_float_parse(s) };
                        match parsed {
                            Some(v) => vals[k] = v,
                            None => {
                                skip = true; // ValueError
                                break;
                            }
                        }
                    }
                }
            }
            if let Some(kind) = type_err {
                // `int(None)` / `float(None)` raises TypeError, which escapes to the outer handler
                let r = if kind == "int" {
                    "TypeError(\"int() argument must be a string, a bytes-like object or a real number, not 'NoneType'\")"
                } else {
                    "TypeError(\"float() argument must be a string or a real number, not 'NoneType'\")"
                };
                log_warning!(ENGINE, "midline seed from %s failed: %r", path_s.as_str(), PyArg::Repr(r.to_string()));
                return;
            }
            if skip {
                continue;
            }
            let ts = vals[0];
            if let (true, Some(band_h)) = (ts >= dev_cutoff, band) {
                replay.push_back((ts, vals[1]));
                while replay.front().is_some_and(|x| x.0 < ts - window_h * 3600.0) {
                    replay.pop_front();
                }
                let close = match cell(c_close) {
                    Cell::Missing => {
                        // `float(None)`: TypeError is not caught by `except (KeyError, ValueError)`
                        let r = "TypeError(\"float() argument must be a string or a real number, not 'NoneType'\")";
                        log_warning!(ENGINE, "midline seed from %s failed: %r", path_s.as_str(), PyArg::Repr(r.to_string()));
                        return;
                    }
                    Cell::NoColumn => vals[1],
                    Cell::Val(v) => py_float_parse(v).unwrap_or(vals[1]),
                };
                if replay.len() >= 60 && ts >= now - band_h * 3600.0 {
                    let raw: Vec<f64> = replay.iter().map(|(_, p)| *p).collect();
                    let mid = raw[py_sort_order(&raw)[raw.len() / 2]];
                    self.st.borrow_mut().dev_hist.push_back((ts, (close - mid).abs()));
                }
            }
            if ts >= cutoff {
                let mut st = self.st.borrow_mut();
                st.prem_hist.push_back((ts, vals[1]));
                st.sell_hist.push_back((ts, vals[2]));
                st.buy_hist.push_back((ts, vals[3]));
                n += 1;
            }
        }
        if let Some(r) = decode_err {
            log_warning!(ENGINE, "midline seed from %s failed: %r", path_s.as_str(), PyArg::Repr(r));
            return;
        }
        let n_dev = self.st.borrow().dev_hist.len();
        let extra = if n_dev > 0 { format!(" (+{n_dev} band samples)") } else { String::new() };
        log_info!(ENGINE, "[MIDLINE] seeded %d minutes from %s%s", n, path_s.as_str(), extra);
    }

    /// `_sample_premium(now)` (engine.py:2123-2138): requires both books fresh. With `band_k`, once the
    /// window holds >= 60 samples (`not _midline_cold()`), also `|premium - midline|` into `dev_hist`.
    pub fn sample_premium(&self, now: f64) {
        let (staleness, band_on, window_h, midline) = {
            let cfg = self.cfg.borrow();
            (cfg.staleness_sec, cfg.band_k.is_some(), cfg.midline_window_h, cfg.midline_bps)
        };
        let eb = self.entropy().book();
        let hb = self.hedge().book();
        let (eb, hb) = (eb.borrow(), hb.borrow());
        if !(eb.is_fresh(staleness) && hb.is_fresh(staleness)) {
            return;
        }
        let (em, hm) = (eb.mid(), hb.mid());
        let mut st = self.st.borrow_mut();
        if let (Some(em), Some(hm)) = (truthy(em), truthy(hm)) {
            let prem = (em / hm - 1.0) * 1e4;
            st.prem_hist.push_back((now, prem));
            // `_midline_cold()` of engine.py:2140: window_h > 0 and len(_prem_hist) < 60
            if band_on && !(window_h > 0.0 && st.prem_hist.len() < 60) {
                st.dev_hist.push_back((now, (prem - midline).abs()));
            }
        }
        let (e_bid, e_ask) = (truthy(eb.best_bid()), truthy(eb.best_ask()));
        let (h_bid, h_ask) = (truthy(hb.best_bid()), truthy(hb.best_ask()));
        if let (Some(e_bid), Some(e_ask), Some(h_bid), Some(h_ask)) = (e_bid, e_ask, h_bid, h_ask) {
            st.sell_hist.push_back((now, (e_bid / h_ask - 1.0) * 1e4)); // sell entropy / buy hedge
            st.buy_hist.push_back((now, (h_bid / e_ask - 1.0) * 1e4)); // buy entropy / sell hedge
        }
    }

    /// `_refresh_midline(now)` (engine.py:2106-2145): < 60 samples -> None; INFO
    /// `[MIDLINE] %+.2f -> %+.2f bps (median of %d min, window %gh) band now [%+.2f, %+.2f]`.
    pub fn refresh_midline(&self, now: f64) -> Option<f64> {
        let window_h = self.cfg.borrow().midline_window_h;
        let cutoff = now - window_h * 3600.0;
        let mut st_ref = self.st.borrow_mut();
        let st = &mut *st_ref;
        for h in [&mut st.prem_hist, &mut st.sell_hist, &mut st.buy_hist] {
            while h.front().is_some_and(|x| x.0 < cutoff) {
                h.pop_front();
            }
        }
        if st.prem_hist.len() < 60 {
            return None;
        }
        let n = st.prem_hist.len();
        let med = median(&st.prem_hist);
        let mut cfg = self.cfg.borrow_mut();
        // SHADOW only (DESIGN §12.24): while the live midline is mirrored, the own value is only logged
        // (`[MIDLINE-OWN]`), never applied. LIVE never has a harness.
        if self.mode.is_shadow() && self.own_midline_refresh(&cfg, st, med, n) {
            return Some(med);
        }
        if cfg.dual_track && st.sell_hist.len() >= 60 && st.buy_hist.len() >= 60 {
            // NOT USED BY the default setup (dual_track false)
            let (ms, mb) = (median(&st.sell_hist), median(&st.buy_hist));
            if (ms - cfg.midline_sell_bps).abs() >= 0.1 || (mb - cfg.midline_buy_bps).abs() >= 0.1 {
                log_info!(
                    ENGINE,
                    "[MIDLINE] dual: sell edge %+.2f -> %+.2f (hurdle %+.2f), buy edge %+.2f -> %+.2f (hurdle %+.2f); mid %+.2f (%d min, %gh)",
                    cfg.midline_sell_bps,
                    ms,
                    ms + cfg.upper_bps,
                    cfg.midline_buy_bps,
                    mb,
                    mb + cfg.lower_bps,
                    med,
                    n,
                    cfg.midline_window_h
                );
                cfg.midline_sell_bps = ms;
                cfg.midline_buy_bps = mb;
                st.armed = [None, None];
            }
            cfg.midline_bps = med; // display / csv only
            st.midline_ready = true;
            return Some(med);
        }
        if (med - cfg.midline_bps).abs() >= 0.1 {
            let old = cfg.midline_bps;
            cfg.midline_bps = med;
            st.armed = [None, None]; // re-arm on new band
            self.refresh_band_in(&mut cfg, st, now); // band first: the line below shows the final band
            log_info!(
                ENGINE,
                "[MIDLINE] %+.2f -> %+.2f bps (median of %d min, window %gh) band now [%+.2f, %+.2f]",
                old,
                med,
                n,
                cfg.midline_window_h,
                med - cfg.lower_bps,
                med + cfg.upper_bps
            );
        } else {
            self.refresh_band_in(&mut cfg, st, now);
        }
        st.midline_ready = true;
        Some(med)
    }

    /// `_refresh_band(now)` (engine.py:2186-2222), called every minute from the midline loop.
    pub fn refresh_band(&self, now: f64) {
        let mut cfg = self.cfg.borrow_mut();
        let mut st = self.st.borrow_mut();
        self.refresh_band_in(&mut cfg, &mut st, now);
    }

    /// `thresholds.band_k`: upper = lower = `round(max(floor, min(band_max_bps, band_k x median|dev|)), 2)`
    /// over `band_window_h`. A partial window (< max(60, 0.9 x window minutes)) never moves the band;
    /// skipped while an execution holds a venue lock (retried next minute). A change >= 0.05 bps re-arms
    /// and logs `[BAND] ... -> ...`; otherwise `[BAND] unchanged ...` at most once an hour.
    fn refresh_band_in(&self, cfg: &mut crate::config::Config, st: &mut super::EngineState, now: f64) {
        let Some(band_k) = cfg.band_k else { return };
        if cfg.dual_track {
            return;
        }
        let cutoff = now - cfg.band_window_h * 3600.0;
        while st.dev_hist.front().is_some_and(|x| x.0 < cutoff) {
            st.dev_hist.pop_front();
        }
        if (st.dev_hist.len() as f64) < py_max(60.0, 0.9 * cfg.band_window_h * 60.0) {
            return; // a partial window (after a recorder gap) never moves the band: the fixed band holds
        }
        if self.locks.iter().any(|lk| lk.locked()) {
            return; // retried next minute
        }
        let raw: Vec<f64> = st.dev_hist.iter().map(|(_, d)| *d).collect();
        let med_dev = raw[py_sort_order(&raw)[raw.len() / 2]];
        let n = raw.len();
        let (floor_u, floor_l) = match cfg.band_min_bps {
            Some(min_bps) => (min_bps, min_bps),
            None => st.band_floor,
        };
        let upper = py_round(py_max(floor_u, py_min(cfg.band_max_bps, band_k * med_dev)), 2);
        let lower = py_round(py_max(floor_l, py_min(cfg.band_max_bps, band_k * med_dev)), 2);
        if (upper - cfg.upper_bps).abs() >= 0.05 || (lower - cfg.lower_bps).abs() >= 0.05 {
            log_info!(
                ENGINE,
                "[BAND] %+.2f/%+.2f -> %+.2f/%+.2f bps (%g x median|dev| %.2f over %d min, floor %g/%g, cap %g)",
                cfg.upper_bps,
                cfg.lower_bps,
                upper,
                lower,
                band_k,
                med_dev,
                n,
                floor_u,
                floor_l,
                cfg.band_max_bps
            );
            cfg.upper_bps = upper;
            cfg.lower_bps = lower;
            st.armed = [None, None];
            st.band_log_next = now + 3600.0;
        } else if now >= st.band_log_next {
            // once an hour, so "the band is at the floor" is visible in the log, not inferred
            log_info!(
                ENGINE,
                "[BAND] unchanged %+.2f/%+.2f bps (%g x median|dev| %.2f over %d min, floor %g/%g)",
                cfg.upper_bps,
                cfg.lower_bps,
                band_k,
                med_dev,
                n,
                floor_u,
                floor_l
            );
            st.band_log_next = now + 3600.0;
        }
    }

    /// `_midline_cold()` (engine.py:2101-2104).
    pub fn midline_cold(&self) -> bool {
        self.cfg.borrow().midline_window_h > 0.0 && !self.st.borrow().midline_ready
    }

    /// `premium_bps()` (engine.py:2606-2610): `(e_mid/h_mid - 1)*1e4` or None.
    pub fn premium_bps(&self) -> Option<f64> {
        let em = self.entropy().book().borrow().mid();
        let hm = self.hedge().book().borrow().mid();
        match (truthy(em), truthy(hm)) {
            (Some(em), Some(hm)) => Some((em / hm - 1.0) * 1e4),
            _ => None,
        }
    }
}
