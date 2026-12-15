//! The old route paths a node still answers, each mapped onto the current path.
//!
//! A route path carries its contract version: `/app/v<APP_API_VERSION>/...` and
//! `/api/v<API_VERSION>/...` (decision-2026-12-15-route-path-version-equals-contract-version).
//! Apps, SDKs and LastDB builds released before that send the same routes without the version
//! segment. The node answers those paths as aliases of the current ones until move day is over
//! for the primary and the alpha install; then each alias is deleted
//! (`docs/home-format-change.md`). An alias is never a new route and never another version.
//! `scripts/ci/route_versions.py` reads this list: it is the only place an unversioned or
//! older route prefix may appear.

use super::HealthRoute;
use crate::Route as _;

/// One old path prefix the node answers as the current prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RouteAlias {
    /// The old prefix, as released clients send it.
    pub from: &'static str,
    /// The current prefix it stands for.
    pub to: &'static str,
    /// The whole path, not a prefix.
    pub exact: bool,
    /// Who still sends the old prefix.
    pub reason: &'static str,
    /// When the alias is deleted.
    pub retire: &'static str,
}

const AFTER_MOVE_DAY: &str =
    "after the primary and the alpha install have moved homes (docs/home-format-change.md)";

/// Every alias the node serves, in the order the router tries them.
pub const ROUTE_ALIASES: &[RouteAlias] = &[
    RouteAlias {
        from: "/health",
        to: HealthRoute::PATH,
        exact: true,
        reason: "released lastdb builds, their upgrade soak and host health checks read GET /health",
        retire: AFTER_MOVE_DAY,
    },
    RouteAlias {
        from: "/api/",
        to: concat!("/api/v", crate::owner_api_version!(), "/"),
        exact: false,
        reason: "released lastdb CLIs, owner SDK 5.x clients, host tools and the one-time move scripts send /api/<route>",
        retire: AFTER_MOVE_DAY,
    },
    RouteAlias {
        from: "/app/",
        to: concat!("/app/v", crate::app_api_version!(), "/"),
        exact: false,
        reason: "installed apps (People, Brain and the other registry apps) were built with SDK 5.x clients that send /app/<route>",
        retire: AFTER_MOVE_DAY,
    },
];

/// The current path for `path` when `path` is an alias form, or `None`.
#[must_use]
pub fn resolve_alias(path: &str) -> Option<String> {
    ROUTE_ALIASES.iter().find_map(|alias| {
        if alias.exact {
            return (path == alias.from).then(|| alias.to.to_owned());
        }
        let rest = path.strip_prefix(alias.from)?;
        // A path already under a versioned prefix of this family is not an alias form.
        let current = alias.to.strip_prefix(alias.from)?;
        let versioned = rest.starts_with('v')
            && rest[1..]
                .split('/')
                .next()
                .is_some_and(|n| !n.is_empty() && n.bytes().all(|b| b.is_ascii_digit()));
        (!versioned).then(|| format!("{}{current}{rest}", alias.from))
    })
}

/// The alias form of the current path `path`: what a daemon released before versioned route
/// paths serves. `None` when `path` has no alias form.
#[must_use]
pub fn alias_form(path: &str) -> Option<String> {
    ROUTE_ALIASES.iter().find_map(|alias| {
        if alias.exact {
            return (path == alias.to).then(|| alias.from.to_owned());
        }
        path.strip_prefix(alias.to)
            .map(|rest| format!("{}{rest}", alias.from))
    })
}
