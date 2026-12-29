//! macOS scheduling for local requests. The launch agent permits user-initiated
//! work. Keep the daemon's usual utility priority except for a marked request.

use std::marker::PhantomData;
use std::sync::{Once, OnceLock};

use libc::qos_class_t::{self, QOS_CLASS_UNSPECIFIED, QOS_CLASS_USER_INITIATED, QOS_CLASS_UTILITY};

static MANAGED: OnceLock<bool> = OnceLock::new();

/// Set the baseline before the daemon creates threads, including the runtime's
/// blocking pool. A manual launch keeps its caller's scheduling policy.
pub fn configure_daemon(runtime: &mut tokio::runtime::Builder) {
    if *MANAGED.get_or_init(|| std::env::var("LASTDB_MACOS_INTERACTIVE").as_deref() == Ok("1")) {
        worker_baseline();
        runtime.on_thread_start(worker_baseline);
    }
}

pub(super) fn worker_baseline() {
    if MANAGED.get() == Some(&true) {
        set_class(QOS_CLASS_UTILITY, 0);
    }
}

fn set_class(class: qos_class_t, relative: libc::c_int) -> bool {
    // SAFETY: only the current pthread is affected. The offset is zero or
    // a value returned by pthread_get_qos_class_np for this same thread.
    let code = unsafe { libc::pthread_set_qos_class_self_np(class, relative) };
    if code != 0 {
        static WARN: Once = Once::new();
        WARN.call_once(|| tracing::warn!(?class, code, "could not set thread QoS"));
    }
    code == 0
}

/// The socket worker synchronously runs the route and sends its response on
/// this pthread. The guard cannot be sent to another worker for restoration.
pub(crate) struct Foreground {
    class: qos_class_t,
    relative: libc::c_int,
    _thread: PhantomData<*mut ()>,
}

impl Foreground {
    pub(crate) fn enter() -> Option<Self> {
        let mut class = QOS_CLASS_UNSPECIFIED;
        let mut relative = 0;
        // SAFETY: pthread_self names the current thread and both outputs are
        // distinct and valid for the duration of the call.
        let status = unsafe {
            libc::pthread_get_qos_class_np(libc::pthread_self(), &mut class, &mut relative)
        };
        // An unspecified class cannot be restored through the setter. Leave it
        // alone, along with threads already running at this priority or higher.
        if status != 0
            || matches!(
                class,
                QOS_CLASS_UNSPECIFIED
                    | QOS_CLASS_USER_INITIATED
                    | qos_class_t::QOS_CLASS_USER_INTERACTIVE
            )
            || !set_class(QOS_CLASS_USER_INITIATED, 0)
        {
            return None;
        }
        Some(Self {
            class,
            relative,
            _thread: PhantomData,
        })
    }
}

impl Drop for Foreground {
    fn drop(&mut self) {
        set_class(self.class, self.relative);
    }
}
