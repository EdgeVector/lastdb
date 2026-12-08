//! Equivalence-collapsed key-rotation continuity search and well-founded revoker resolution.

use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};

use lastdb_cloud_api::registry::{
    AppRevocationTargetType, SignedAppKeyRotation, SignedAppRevocation,
};

use super::{
    build_rotation_edges, has_directed_rotation_path, self_revoked_keys, MAX_KEY_ROTATION_HOPS,
};

fn authorized_key_revokers<'a>(
    app_id: &str,
    rotations: &'a [SignedAppKeyRotation],
    revocations: &'a [SignedAppRevocation],
    self_revoked: &HashSet<&'a str>,
) -> HashMap<&'a str, Vec<&'a str>> {
    let edges = build_rotation_edges(app_id, rotations, self_revoked);
    let mut candidates: HashMap<&'a str, Vec<&'a str>> = HashMap::new();
    for rev in revocations {
        if rev.statement.app_id != app_id
            || rev.statement.target.target_type != AppRevocationTargetType::PublisherKey
        {
            continue;
        }
        let target = rev.statement.target.value.as_str();
        let signer = rev.signer_key.as_str();
        if signer == target
            || has_directed_rotation_path(app_id, target, signer, rotations, self_revoked)
        {
            let list = candidates.entry(target).or_default();
            if !list.contains(&signer) {
                list.push(signer);
            }
        }
    }
    let evaluate = |assumed: &HashMap<&'a str, Vec<&'a str>>, keep_exhausted: bool| {
        let search = RevokerSearch {
            app_id,
            edges: &edges,
            rotations,
            self_revoked,
            revokers: assumed,
        };
        let mut active: HashMap<&'a str, Vec<&'a str>> = HashMap::new();
        for (&target, signers) in &candidates {
            let kept: Vec<&'a str> = signers
                .iter()
                .copied()
                .filter(|&s| {
                    s == target
                        || match search.has_path(target, s, false) {
                            PathCheck::Found => true,
                            PathCheck::Exhausted => keep_exhausted,
                            PathCheck::NotFound => false,
                        }
                })
                .collect();
            if !kept.is_empty() {
                active.insert(target, kept);
            }
        }
        active
    };
    let mut lower: HashMap<&'a str, Vec<&'a str>> = HashMap::new();
    let mut upper = candidates.clone();
    loop {
        let next_lower = evaluate(&upper, false);
        let next_upper = evaluate(&next_lower, true);
        if next_lower == lower && next_upper == upper {
            return next_upper;
        }
        lower = next_lower;
        upper = next_upper;
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PathCheck {
    Found,
    NotFound,
    Exhausted,
}

struct RevokerSearch<'a> {
    app_id: &'a str,
    edges: &'a HashMap<&'a str, Vec<&'a str>>,
    rotations: &'a [SignedAppKeyRotation],
    self_revoked: &'a HashSet<&'a str>,
    revokers: &'a HashMap<&'a str, Vec<&'a str>>,
}

impl<'a> RevokerSearch<'a> {
    fn unsatisfied_revokers(&self, key: &str, to: &str) -> Vec<&'a str> {
        self.revokers.get(key).map_or_else(Vec::new, |signers| {
            signers
                .iter()
                .copied()
                .filter(|&s| {
                    s != to
                        && !has_directed_rotation_path(
                            self.app_id,
                            to,
                            s,
                            self.rotations,
                            self.self_revoked,
                        )
                })
                .collect()
        })
    }

    fn cyclic_ancestors<'b>(&self, cur: &str, path: &[&'b str]) -> BTreeSet<&'b str> {
        path.iter()
            .copied()
            .filter(|&w| {
                has_directed_rotation_path(self.app_id, cur, w, self.rotations, self.self_revoked)
            })
            .collect()
    }

    fn has_path<'b>(&'b self, from: &'b str, to: &'b str, check_from_revokers: bool) -> PathCheck
    where
        'a: 'b,
    {
        if self.self_revoked.contains(from)
            || self.self_revoked.contains(to)
            || self.revokers.contains_key(to)
        {
            return PathCheck::NotFound;
        }
        let mut init_pending: BTreeSet<&'b str> = BTreeSet::new();
        if check_from_revokers {
            for s in self.unsatisfied_revokers(from, to) {
                if s == from {
                    return PathCheck::NotFound;
                }
                init_pending.insert(s);
            }
        }
        let start_path = vec![from];
        let mut visited = HashSet::from([(
            from,
            init_pending.clone(),
            self.cyclic_ancestors(from, &start_path),
        )]);
        let mut queue = VecDeque::from([(start_path, init_pending)]);
        let (mut expansions, mut hit_budget) = (0usize, false);
        while let Some((path, pending)) = queue.pop_front() {
            if path.len() > MAX_KEY_ROTATION_HOPS {
                continue;
            }
            if expansions >= 1024 {
                hit_budget = true;
                continue;
            }
            expansions += 1;
            let Some(next_keys) = path.last().and_then(|cur| self.edges.get(cur)) else {
                continue;
            };
            for &next in next_keys {
                if path.contains(&next) {
                    continue;
                }
                let mut next_pending = pending.clone();
                next_pending.remove(next);
                if next == to {
                    if next_pending.is_empty() {
                        return PathCheck::Found;
                    }
                    continue;
                }
                if self.self_revoked.contains(next) {
                    continue;
                }
                let req = self.unsatisfied_revokers(next, to);
                if req.iter().any(|s| *s == next || path.contains(s)) {
                    continue;
                }
                next_pending.extend(req);
                let mut next_path = Vec::with_capacity(path.len() + 1);
                next_path.extend_from_slice(&path);
                next_path.push(next);
                if next_path.len() <= MAX_KEY_ROTATION_HOPS
                    && visited.insert((
                        next,
                        next_pending.clone(),
                        self.cyclic_ancestors(next, &next_path),
                    ))
                {
                    queue.push_back((next_path, next_pending));
                }
            }
        }
        if hit_budget {
            PathCheck::Exhausted
        } else {
            PathCheck::NotFound
        }
    }
}

pub(crate) fn signer_authorized_for_publisher(
    app_id: &str,
    entry_publisher_key: &str,
    signer_key: &str,
    rotations: &[SignedAppKeyRotation],
    revocations: &[SignedAppRevocation],
) -> bool {
    has_unrevoked_rotation_path(
        app_id,
        entry_publisher_key,
        signer_key,
        rotations,
        revocations,
    )
}

/// Return whether a valid, loop-free directed rotation path (up to [`MAX_KEY_ROTATION_HOPS`])
/// connects `from_key` to `to_key` for `app_id`, allowing successor revocations signed along
/// (or downstream of) the path to `to_key` while rejecting self-revoked keys, revoked `to_key`,
/// and forked branches whose key was revoked by a divergent descendant.
#[must_use]
pub fn has_unrevoked_rotation_path(
    app_id: &str,
    from_key: &str,
    to_key: &str,
    rotations: &[SignedAppKeyRotation],
    revocations: &[SignedAppRevocation],
) -> bool {
    let self_revoked = self_revoked_keys(app_id, revocations);
    let revokers = authorized_key_revokers(app_id, rotations, revocations, &self_revoked);
    if revokers.contains_key(to_key) || self_revoked.contains(to_key) {
        return false;
    }
    if from_key == to_key {
        return true;
    }
    let edges = build_rotation_edges(app_id, rotations, &self_revoked);
    let search = RevokerSearch {
        app_id,
        edges: &edges,
        rotations,
        self_revoked: &self_revoked,
        revokers: &revokers,
    };
    search.has_path(from_key, to_key, true) == PathCheck::Found
}
