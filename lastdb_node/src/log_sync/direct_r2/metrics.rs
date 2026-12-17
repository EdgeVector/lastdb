//! Value-free timings and client operation counts for a single DEV exchange.
use std::cell::RefCell;
use std::future::Future;
use std::time::Instant;

tokio::task_local! {
    static TRACE: RefCell<Trace>;
}

#[derive(Default)]
struct Trace {
    gets: u64,
    puts: u64,
    begins: u64,
    commits: u64,
    stage: Stage,
    samples: Vec<[u128; 4]>,
}

#[derive(Clone, Copy, Default)]
enum Stage {
    #[default]
    FirstPublication,
    Idle,
    Edited(Instant),
    Published(Instant, Instant),
    Found(Instant, Instant, Instant, Instant),
    Invalid,
}

pub(in crate::log_sync) enum Event {
    Get,
    Put,
    Begin,
    Commit,
    Edited,
    Published,
    Found(Instant),
    Applied,
}

pub(in crate::log_sync) fn record(event: Event) {
    let _ = TRACE.try_with(|trace| trace.borrow_mut().observe(event));
}

impl Trace {
    fn observe(&mut self, event: Event) {
        match event {
            Event::Get => self.gets += 1,
            Event::Put => self.puts += 1,
            Event::Begin => self.begins += 1,
            Event::Commit => self.commits += 1,
            other => self.advance(other),
        }
    }

    fn advance(&mut self, event: Event) {
        let now = Instant::now();
        self.stage = match (self.stage, event) {
            // A/1 is an untimed publication through the same OwnerTurn.
            // Count its operations and require it exactly once before B/1.
            (Stage::FirstPublication, Event::Published) => Stage::Idle,
            (Stage::Idle, Event::Edited) if self.samples.len() < 2 => Stage::Edited(now),
            // Only the two forced handoffs have a live edit clock. Recovery
            // also reads bundles, and must never start a timing sample.
            (Stage::Idle, Event::Found(_)) => Stage::Idle,
            (Stage::Edited(edit), Event::Published) => Stage::Published(edit, now),
            (Stage::Published(edit, sent), Event::Found(poll)) if sent <= poll => {
                Stage::Found(edit, sent, poll, now)
            }
            (Stage::Found(edit, sent, poll, found), Event::Applied) => {
                self.samples.push([
                    sent.duration_since(edit).as_micros(),
                    poll.duration_since(sent).as_micros(),
                    found.duration_since(poll).as_micros(),
                    now.duration_since(found).as_micros(),
                ]);
                Stage::Idle
            }
            _ => Stage::Invalid,
        };
    }

    fn summary(&self) -> Result<String, String> {
        let [b1, a2] = self.samples.as_slice() else {
            return Err("missing direct R2 exchange measurements".into());
        };
        if !matches!(self.stage, Stage::Idle) || self.gets == 0 || self.puts == 0 {
            return Err("ambiguous direct R2 exchange measurements".into());
        }
        Ok(format!(
            "client operations GET={} PUT={} begin={} commit={}; forced peer turns in us \
             [edit ack to publication, publication to poll, GET, download to saved cursor] \
             B/1={b1:?} A/2={a2:?}",
            self.gets, self.puts, self.begins, self.commits
        ))
    }
}

/// Measure the DEV proof in one async scope. Counts exclude internal network retries.
///
/// # Errors
/// Propagates proof failure and refuses partial or ambiguous timing evidence.
pub async fn measure_exchange(
    run: std::pin::Pin<Box<dyn Future<Output = Result<u64, String>> + '_>>,
) -> Result<(u64, String), String> {
    TRACE
        .scope(RefCell::new(Trace::default()), async {
            let requests = run.await?;
            let summary = TRACE.with(|trace| trace.borrow().summary())?;
            Ok((requests, summary))
        })
        .await
}
