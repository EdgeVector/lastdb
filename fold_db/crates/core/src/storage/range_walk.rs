//! Adaptive range-bisection walks for paged scans.

pub(crate) const MIN_ROWS: usize = 16;

#[derive(Debug, Clone)]
pub(crate) struct RangeWalk {
    todo: Vec<(Vec<u8>, Vec<u8>)>,
    limit: usize,
    asked: usize,
}

impl RangeWalk {
    pub(crate) fn new(start: &[u8], end: &[u8], limit: usize) -> Self {
        let limit = limit.max(1);
        Self {
            todo: (start < end)
                .then(|| (start.to_vec(), end.to_vec()))
                .into_iter()
                .collect(),
            limit,
            asked: limit,
        }
    }

    pub(crate) fn set_limit(&mut self, rows: usize) {
        self.limit = rows.max(1);
        self.asked = self.asked.min(self.limit);
    }

    pub(crate) fn done(&self) -> bool {
        self.todo.is_empty()
    }

    pub(crate) fn request(&self) -> Option<(Vec<u8>, Vec<u8>, usize)> {
        self.todo
            .last()
            .map(|(s, e)| (s.clone(), e.clone(), self.asked))
    }

    pub(crate) fn read_too_big(&mut self) -> bool {
        if self.asked > MIN_ROWS {
            self.asked = MIN_ROWS;
            return true;
        }
        let Some((start, end)) = self.todo.pop() else {
            return false;
        };
        let Some(middle) = midpoint(&start, &end) else {
            self.todo.push((start, end));
            return false;
        };
        self.todo.push((middle.clone(), end));
        self.todo.push((start, middle));
        true
    }

    pub(crate) fn finish_yield(&mut self, rows: usize, resume: Option<&[u8]>) {
        let Some((_, end)) = self.todo.pop() else {
            return;
        };
        if let Some(last) = resume {
            let mut next = last.to_vec();
            next.push(0);
            if next < end {
                self.todo.push((next, end));
            }
            if rows > 0 {
                self.asked = (self.asked * 2).min(self.limit);
            }
        }
    }
}

fn midpoint(low: &[u8], high: &[u8]) -> Option<Vec<u8>> {
    const SCALARS: u32 = 0x10_f800;
    let (Ok(lo), Ok(hi)) = (std::str::from_utf8(low), std::str::from_utf8(high)) else {
        return None;
    };
    if lo >= hi {
        return None;
    }
    let rank = |c: char| {
        let u = c as u32;
        if u < 0xd800 {
            u
        } else {
            u - 0x800
        }
    };
    let unrank = |r: u32| char::from_u32(if r < 0xd800 { r } else { r + 0x800 });
    let lo_r: Vec<u32> = lo.chars().map(rank).collect();
    let hi_r: Vec<u32> = hi.chars().map(rank).collect();
    if hi_r.starts_with(&lo_r) && hi_r[lo_r.len()..].iter().all(|&r| r == 0) {
        let extra = hi_r.len() - lo_r.len();
        if extra < 2 {
            return None;
        }
        let mut middle = lo.to_owned();
        for _ in 0..extra / 2 {
            middle.push('\0');
        }
        return (middle.as_bytes() > low
            && middle.as_bytes() < high
            && !middle.starts_with(disk_format::kv::B64_KEY_PREFIX))
        .then(|| middle.into_bytes());
    }
    let width = lo_r.len().max(hi_r.len()) + 1;
    let (mut sum, mut carry) = (vec![0u32; width + 1], 0u32);
    for at in (0..width).rev() {
        let total = lo_r.get(at).copied().unwrap_or(0) + hi_r.get(at).copied().unwrap_or(0) + carry;
        sum[at + 1] = total % SCALARS;
        carry = total / SCALARS;
    }
    sum[0] = carry;
    let (mut mid_r, mut rem) = (Vec::with_capacity(width), 0u32);
    for (at, digit) in sum.into_iter().enumerate() {
        let val = rem * SCALARS + digit;
        rem = val % 2;
        if at > 0 {
            mid_r.push(val / 2);
        }
    }
    while mid_r.len() > 1 && mid_r.last() == Some(&0) && mid_r[..mid_r.len() - 1] > lo_r[..] {
        mid_r.pop();
    }
    let middle: String = mid_r.into_iter().map(unrank).collect::<Option<_>>()?;
    (middle.as_bytes() > low
        && middle.as_bytes() < high
        && !middle.starts_with(disk_format::kv::B64_KEY_PREFIX))
    .then(|| middle.into_bytes())
}
