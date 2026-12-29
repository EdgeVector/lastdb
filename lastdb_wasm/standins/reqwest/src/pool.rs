//! The threads that carry requests.
//!
//! A request blocks the thread that makes it until the page has the whole answer. Made on
//! one of the node's own workers, it would hold that worker, and the node has two: a device
//! that joins a database would fetch its log one piece after another. So each request runs
//! on a thread kept for that, and the task that asked is woken when the answer is in. The
//! answer is read whole on that thread, because the page keeps it for the thread that asked.

use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex, OnceLock, PoisonError};
use std::task::{Context, Poll, Waker};

use bytes::Bytes;

use crate::error::{Error, Kind};
use crate::host;

/// The most requests under way at once. A thread is started only when all the others are busy.
/// A sync asks about every writer of a database at once, about 0.1 s for each request.
const THREADS: usize = 24;
const STACK: usize = 1 << 20;
const CHUNK: usize = 256 * 1024;

pub(crate) struct Answer {
    pub(crate) head: Vec<u8>,
    pub(crate) body: Vec<u8>,
}
type Outcome = Result<Answer, Error>;

struct Slot {
    outcome: Option<Outcome>,
    waker: Option<Waker>,
}
struct Job {
    head: Vec<u8>,
    body: Bytes,
    slot: Arc<Mutex<Slot>>,
}
struct Pending(Arc<Mutex<Slot>>);

impl Future for Pending {
    type Output = Outcome;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Outcome> {
        let mut slot = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        match slot.outcome.take() {
            Some(outcome) => Poll::Ready(outcome),
            None => {
                slot.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}

struct Pool {
    jobs: Mutex<mpsc::Sender<Job>>,
    waiting: Arc<Mutex<mpsc::Receiver<Job>>>,
    started: AtomicUsize,
    idle: Arc<AtomicUsize>,
}

fn pool() -> &'static Pool {
    static POOL: OnceLock<Pool> = OnceLock::new();
    POOL.get_or_init(|| {
        let (jobs, waiting) = mpsc::channel();
        Pool {
            jobs: Mutex::new(jobs),
            waiting: Arc::new(Mutex::new(waiting)),
            started: AtomicUsize::new(0),
            idle: Arc::new(AtomicUsize::new(0)),
        }
    })
}

/// One request from start to end, on the thread that calls this.
fn whole(head: &[u8], body: &[u8]) -> Outcome {
    let handle = host::open(head, body)?;
    let read = || -> Outcome {
        let head = host::head(handle)?;
        let mut all = Vec::new();
        loop {
            let part = host::read(handle, CHUNK)?;
            if part.is_empty() {
                break;
            }
            all.extend_from_slice(&part);
        }
        Ok(Answer { head, body: all })
    };
    let outcome = read();
    host::close(handle);
    outcome
}

fn work(waiting: &Mutex<mpsc::Receiver<Job>>, idle: &AtomicUsize) {
    loop {
        idle.fetch_add(1, Ordering::SeqCst);
        let job = waiting
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .recv();
        idle.fetch_sub(1, Ordering::SeqCst);
        let Ok(job) = job else { return };
        let outcome = whole(&job.head, &job.body);
        let waker = {
            let mut slot = job.slot.lock().unwrap_or_else(PoisonError::into_inner);
            slot.outcome = Some(outcome);
            slot.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

/// One more thread, while none is free and there is room for one.
fn grow(pool: &Pool) {
    if pool.idle.load(Ordering::SeqCst) > 0 {
        return;
    }
    let had = pool.started.fetch_add(1, Ordering::SeqCst);
    if had >= THREADS {
        pool.started.fetch_sub(1, Ordering::SeqCst);
        return;
    }
    let (waiting, idle) = (pool.waiting.clone(), pool.idle.clone());
    let made = std::thread::Builder::new()
        .name("lastdb-request".into())
        .stack_size(STACK)
        .spawn(move || work(&waiting, &idle));
    if made.is_err() {
        pool.started.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Make the request and give its whole answer. The calling thread is not held.
pub(crate) async fn run(head: Vec<u8>, body: Bytes) -> Outcome {
    let pool = pool();
    grow(pool);
    // No thread could be started: the request runs here, as it did before there were any.
    if pool.started.load(Ordering::SeqCst) == 0 {
        return whole(&head, &body);
    }
    let slot = Arc::new(Mutex::new(Slot {
        outcome: None,
        waker: None,
    }));
    let job = Job {
        head,
        body,
        slot: slot.clone(),
    };
    let sent = pool
        .jobs
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .send(job);
    if sent.is_err() {
        return Err(Error::new(
            Kind::Request,
            "error sending request: no thread took it",
        ));
    }
    Pending(slot).await
}
