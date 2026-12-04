//! Sentry ERROR-layer: opt-in on user devices, always-on on Lambda, private event mapping.

use std::borrow::Cow;
use std::env;
use std::path::Path;
use std::sync::Arc;

use tracing::{Level, Metadata, Subscriber};
use tracing_subscriber::filter::{filter_fn, FilterFn, Filtered};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::registry::LookupSpan;

use crate::fault;
use crate::layers::error::SentryGuard;
use crate::release::{RELEASE_SHA, USER_DEVICE_DSN};
use crate::{FaultSurface, ObsError};

const DSN_ENV: &str = "OBS_SENTRY_DSN";

pub type ErrorLayer<S> = Option<Filtered<FaultLayer, FilterFn, S>>;

/// Tracing layer that sends each event it receives to Sentry as an error event,
/// built only by the private mapping in [`fault::event_from_tracing`].
///
/// Before sentry 0.49 this was `sentry_tracing::SentryLayer` with a custom event
/// mapper. sentry-tracing 0.49 deprecated that layer, and its replacement
/// `ErrorLayer` takes no mapper: it would send Sentry's default conversion of every
/// field. This layer records no spans or breadcrumbs; the per-layer filter passes
/// ERROR events only.
#[derive(Debug, Clone, Copy, Default)]
pub struct FaultLayer;

impl<S: Subscriber + for<'a> LookupSpan<'a>> Layer<S> for FaultLayer {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        sentry::capture_event(fault::event_from_tracing(event));
    }
}

/// Initialize the Sentry client without a tracing layer (CLI / short tools).
///
/// On `FaultSurface::User`, returns a disabled guard with no network client unless
/// `LASTDB_TELEMETRY` opts in. Use [`init_user_sentry_client`] to also check
/// `<home>/telemetry-opt-in`.
pub fn init_sentry_client(surface: FaultSurface) -> Result<SentryGuard, ObsError> {
    init_client_inner(surface, None)
}

/// Initialize the Sentry client for a user-device binary when opted in via
/// `LASTDB_TELEMETRY` or `<home>/telemetry-opt-in`.
pub fn init_user_sentry_client(home: Option<&Path>) -> Result<SentryGuard, ObsError> {
    init_client_inner(FaultSurface::User, home)
}

/// Build the ERROR-only Sentry tracing layer.
///
/// On `FaultSurface::User`, returns `(None, SentryGuard::disabled())` unless
/// `LASTDB_TELEMETRY` opts in. Use [`build_user_error_layer`] to also check
/// `<home>/telemetry-opt-in`.
pub fn build_error_layer<S: Subscriber + for<'a> LookupSpan<'a>>(
    surface: FaultSurface,
) -> Result<(ErrorLayer<S>, SentryGuard), ObsError> {
    build_layer_inner(surface, None)
}

/// Build the ERROR-only Sentry tracing layer for a user-device daemon when opted in
/// via `LASTDB_TELEMETRY` or `<home>/telemetry-opt-in`.
pub fn build_user_error_layer<S: Subscriber + for<'a> LookupSpan<'a>>(
    home: Option<&Path>,
) -> Result<(ErrorLayer<S>, SentryGuard), ObsError> {
    build_layer_inner(FaultSurface::User, home)
}

fn init_client_inner(surface: FaultSurface, home: Option<&Path>) -> Result<SentryGuard, ObsError> {
    fault::remember_surface(surface);
    if matches!(surface, FaultSurface::User) && !crate::user_telemetry_opted_in(home) {
        return Ok(SentryGuard::disabled());
    }
    let (dsn, opts) = prepare_client(surface)?;
    Ok(SentryGuard {
        _client: Some(sentry::init((dsn, opts))),
    })
}

fn build_layer_inner<S: Subscriber + for<'a> LookupSpan<'a>>(
    surface: FaultSurface,
    home: Option<&Path>,
) -> Result<(ErrorLayer<S>, SentryGuard), ObsError> {
    fault::remember_surface(surface);
    if matches!(surface, FaultSurface::User) && !crate::user_telemetry_opted_in(home) {
        return Ok((None, SentryGuard::disabled()));
    }
    let (dsn, opts) = prepare_client(surface)?;
    let client = sentry::init((dsn, opts));
    let filter: FilterFn = filter_fn(|m: &Metadata<'_>| m.is_event() && *m.level() == Level::ERROR);
    let layer = FaultLayer.with_filter(filter);
    Ok((
        Some(layer),
        SentryGuard {
            _client: Some(client),
        },
    ))
}

fn prepare_client(
    surface: FaultSurface,
) -> Result<(sentry::types::Dsn, sentry::ClientOptions), ObsError> {
    let (dsn, environment) = match surface {
        FaultSurface::User => {
            let dsn = parse_dsn(USER_DEVICE_DSN)?;
            (dsn, "user")
        }
        FaultSurface::Lambda { environment } => {
            let dsn = match env::var(DSN_ENV) {
                Ok(raw) if !raw.trim().is_empty() => parse_dsn(raw.trim())?,
                _ => return Err(ObsError::LambdaDsnRequired),
            };
            (dsn, environment)
        }
    };
    fault::remember_surface(surface);
    // sentry 0.49 made ClientOptions #[non_exhaustive]: start from the default and
    // assign each privacy setting. The workspace builds sentry with
    // default-features = false, so the `logs` and `metrics` features that 0.49
    // turns on by default stay off.
    let mut opts = sentry::ClientOptions::default();
    opts.release = Some(Cow::Borrowed(RELEASE_SHA));
    opts.environment = Some(Cow::Borrowed(environment));
    opts.default_integrations = false;
    opts.send_default_pii = false;
    opts.attach_stacktrace = false;
    opts.max_breadcrumbs = 0;
    opts.server_name = None;
    opts.before_send = Some(Arc::new(|ev| Some(fault::finalize(ev))));
    opts.before_breadcrumb = Some(Arc::new(|_| None));
    Ok((dsn, opts))
}

fn parse_dsn(raw: &str) -> Result<sentry::types::Dsn, ObsError> {
    if raw.starts_with("lastsecrets:") {
        return Err(ObsError::InvalidDsn(
            "DSN is a lastsecrets locator, not a Sentry DSN".into(),
        ));
    }
    raw.parse::<sentry::types::Dsn>()
        .map_err(|e| ObsError::InvalidDsn(e.to_string()))
}
