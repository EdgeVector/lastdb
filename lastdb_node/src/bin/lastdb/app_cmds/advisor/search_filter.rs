//! The query of `lastdb app search`: free text plus tokens that narrow it.
//!
//! `tag:notes`, `category:finance` and `rating:4.5` (a mean rating of at least 4.5) read the
//! signed store document. `works-with:brain`,
//! `reads:brain/Concept` and `publisher:name` read the signed app list. Every token must
//! match; the words that are not tokens are the free text.

use std::collections::BTreeMap;

use app_identity_crypto::ListEntry;
use lastdb_cloud_api::registry::{Dependencies, InterfaceSchemaSet};
use lastdb_cloud_api::registry_store::StoreAppDto;

/// A parsed search query.
#[derive(Default)]
pub(super) struct Query {
    /// Lower-case free text, or `None` when the query has only tokens.
    pub(super) text: Option<String>,
    tags: Vec<String>,
    categories: Vec<String>,
    works_with: Vec<String>,
    reads: Vec<String>,
    publishers: Vec<String>,
    /// The lowest mean rating, in hundredths of a star.
    min_rating: Option<u64>,
}

impl Query {
    pub(super) fn parse(raw: Option<&str>) -> Self {
        let mut query = Self::default();
        let mut words = Vec::new();
        for word in raw.unwrap_or_default().split_whitespace() {
            let lower = word.to_ascii_lowercase();
            let token = lower.split_once(':').filter(|(_, value)| !value.is_empty());
            match token {
                Some(("tag", value)) => query.tags.push(value.to_owned()),
                Some(("category", value)) => query.categories.push(value.to_owned()),
                Some(("works-with", value)) => query.works_with.push(value.to_owned()),
                Some(("reads", value)) => query.reads.push(value.to_owned()),
                Some(("publisher", value)) => query.publishers.push(value.to_owned()),
                Some(("rating", value)) if parse_rating(value).is_some() => {
                    query.min_rating = parse_rating(value);
                }
                _ => words.push(lower),
            }
        }
        if !words.is_empty() {
            query.text = Some(words.join(" "));
        }
        query
    }

    /// Whether a token needs the signed store document.
    pub(super) fn needs_store(&self) -> bool {
        !self.tags.is_empty() || !self.categories.is_empty() || self.min_rating.is_some()
    }

    /// Whether `entry` passes every token. `store` is the app's store row, when it has one.
    pub(super) fn matches_tokens(
        &self,
        entry: &ListEntry,
        store: Option<&StoreAppDto>,
        dependencies: &BTreeMap<&str, Vec<&str>>,
    ) -> bool {
        let tags = store.map_or(&[][..], |row| row.tags.as_slice());
        let category = store.and_then(|row| row.category.as_deref());
        let mean = store
            .and_then(|row| row.stars.as_deref())
            .and_then(star_mean)
            .map(|(mean, _)| mean);
        self.tags.iter().all(|tag| tags.contains(tag))
            && self
                .min_rating
                .is_none_or(|least| mean.is_some_and(|mean| mean >= least))
            && self
                .categories
                .iter()
                .all(|wanted| category == Some(wanted.as_str()))
            && self
                .works_with
                .iter()
                .all(|other| works_with(&entry.app_id, other, dependencies))
            && self.reads.iter().all(|schema| reads(entry, schema))
            && self.publishers.iter().all(|publisher| {
                entry.publisher_account.to_ascii_lowercase() == *publisher
                    || source_owner(&entry.source).is_some_and(|owner| owner == *publisher)
            })
    }
}

/// The mean of five star counts (1 star to 5 stars) in hundredths of a star, and the number
/// of ratings. Nothing when there is no rating.
pub(super) fn star_mean(stars: &[u64]) -> Option<(u64, u64)> {
    let count = stars.iter().fold(0u64, |sum, n| sum.saturating_add(*n));
    if stars.len() != 5 || count == 0 {
        return None;
    }
    let total = stars
        .iter()
        .zip(1u64..)
        .fold(0u64, |sum, (n, value)| sum.saturating_add(n.saturating_mul(value)));
    Some((total.saturating_mul(100) / count, count))
}

/// `4`, `4.5` or `4.25`, with an optional `+`, as hundredths of a star from 1 to 5.
fn parse_rating(value: &str) -> Option<u64> {
    let value = value.strip_suffix('+').unwrap_or(value);
    let (whole, part) = value.split_once('.').unwrap_or((value, ""));
    if part.len() > 2 || !part.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let part = if part.is_empty() {
        0
    } else {
        format!("{part:0<2}").parse::<u64>().ok()?
    };
    let hundredths = whole.parse::<u64>().ok()?.checked_mul(100)?.checked_add(part)?;
    (100..=500).contains(&hundredths).then_some(hundredths)
}

/// App id to the ids of the apps it depends on, for every listed app.
pub(super) fn dependency_map(apps: &[ListEntry]) -> BTreeMap<&str, Vec<&str>> {
    apps.iter()
        .map(|entry| {
            let needs = match &entry.dependencies {
                Some(Dependencies::Ranges(ranges)) => ranges.keys().map(String::as_str).collect(),
                None => Vec::new(),
            };
            (entry.app_id.as_str(), needs)
        })
        .collect()
}

/// Whether `app` depends on `other` or `other` depends on `app`.
fn works_with(app: &str, other: &str, dependencies: &BTreeMap<&str, Vec<&str>>) -> bool {
    let needs = |from: &str, to: &str| dependencies.get(from).is_some_and(|ids| ids.contains(&to));
    app != other && (needs(app, other) || needs(other, app))
}

fn reads(entry: &ListEntry, schema: &str) -> bool {
    match entry.access.as_ref().map(|access| &access.read) {
        None => false,
        Some(InterfaceSchemaSet::All(_)) => true,
        Some(InterfaceSchemaSet::Named(map)) => {
            map.keys().any(|name| name.to_ascii_lowercase() == schema)
        }
    }
}

/// The lower-case owner of an `https://host/owner/repo.git` source URL.
fn source_owner(source: &str) -> Option<String> {
    let path = source.split_once("://")?.1;
    let mut parts = path.split('/');
    parts.next()?;
    parts.next().map(str::to_ascii_lowercase)
}
