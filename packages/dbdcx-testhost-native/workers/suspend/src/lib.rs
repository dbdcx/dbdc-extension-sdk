//! Table functions that exercise suspension, yielding and preemption. Each has one work step; settings parametrize
//! them: `pages`, `iterations`.

use std::hint::black_box;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use dbdcx::Error;
use dbdcx::functions::{Context, Description, Function, Metadata, Morsel, Step, Unit};
use dbdcx::worker::http::Request;

/// Metric of cooperative_spin: how often it yielded.
const YIELDS: u32 = 1;

fn describe() -> Result<Description, Error> {
    Ok(Description::default())
}

fn setting(metadata: &Metadata, name: &str) -> Result<u64, Error> {
    let value = metadata
        .setting_i64(name)
        .ok_or_else(|| Error::new(format!("setting {name} is missing")))?;
    u64::try_from(value).map_err(|_| Error::new(format!("setting {name} is negative")))
}

/// A CPU loop of `iterations` steps; returns a checksum.
fn spin(iterations: u64) -> u64 {
    let mut value = 0u64;
    for i in 0..iterations {
        value = black_box(value.wrapping_mul(31).wrapping_add(i));
    }
    value
}

/// Claims pages, fetches each from `http://mock/pages/<n>` and emits the body.
pub struct FetchPages {
    next: AtomicU32,
    pages: u32,
}

impl Function for FetchPages {
    type Local = ();

    fn describe(_: &Metadata) -> Result<Description, Error> {
        describe()
    }

    fn create_shared(metadata: &Metadata) -> Result<Self, Error> {
        let pages = u32::try_from(setting(metadata, "pages")?).map_err(|_| Error::new("too many pages"))?;
        Ok(Self {
            next: AtomicU32::new(0),
            pages,
        })
    }

    fn start(&self) -> Result<Step, Error> {
        Ok(Step::work(1, "fetch")
            .emits()
            .unit(Unit::Items)
            .estimate(self.pages.into()))
    }

    fn create_local(&self, _: u32, _: &Metadata) -> Result<(), Error> {
        Ok(())
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        let page = self.next.fetch_add(1, Ordering::Relaxed);
        if page >= self.pages {
            return Ok(Morsel::Done);
        }
        let response = cx.http(Request::get(format!("http://mock/pages/{page}"))).await?;
        if response.status != 200 {
            return Err(Error::new(format!("page {page}: HTTP {}", response.status)));
        }
        if cx.should_yield() {
            cx.yield_now().await;
        }
        cx.emit(response.body).await?;
        cx.progress(1);
        Ok(Morsel::More)
    }
}

/// One morsel that spins without ever yielding: only preemption interrupts it.
pub struct Spin {
    iterations: u64,
    claimed: AtomicBool,
}

impl Function for Spin {
    type Local = ();

    fn describe(_: &Metadata) -> Result<Description, Error> {
        describe()
    }

    fn create_shared(metadata: &Metadata) -> Result<Self, Error> {
        Ok(Self {
            iterations: setting(metadata, "iterations")?,
            claimed: AtomicBool::new(false),
        })
    }

    fn start(&self) -> Result<Step, Error> {
        Ok(Step::work(1, "spin").emits())
    }

    fn create_local(&self, _: u32, _: &Metadata) -> Result<(), Error> {
        Ok(())
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        let checksum = spin(self.iterations);
        cx.emit(checksum.to_le_bytes().to_vec()).await?;
        Ok(Morsel::More)
    }
}

/// One morsel that spins in chunks and yields whenever the host asks.
pub struct CooperativeSpin {
    iterations: u64,
    claimed: AtomicBool,
}

impl Function for CooperativeSpin {
    type Local = ();

    fn describe(_: &Metadata) -> Result<Description, Error> {
        describe()
    }

    fn create_shared(metadata: &Metadata) -> Result<Self, Error> {
        Ok(Self {
            iterations: setting(metadata, "iterations")?,
            claimed: AtomicBool::new(false),
        })
    }

    fn start(&self) -> Result<Step, Error> {
        Ok(Step::work(1, "cooperative spin").emits())
    }

    fn create_local(&self, _: u32, _: &Metadata) -> Result<(), Error> {
        Ok(())
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        const CHUNK: u64 = 10_000;
        let mut checksum = 0u64;
        let mut done = 0;
        while done < self.iterations {
            let chunk = CHUNK.min(self.iterations - done);
            checksum = checksum.wrapping_add(spin(chunk));
            done += chunk;
            if cx.should_yield() {
                cx.add_metric(YIELDS, 1);
                cx.yield_now().await;
            }
        }
        cx.emit(checksum.to_le_bytes().to_vec()).await?;
        Ok(Morsel::More)
    }
}

/// A lock in the shared heap, held by lock_spin and taken by lock_touch.
static LOCK: Mutex<u64> = Mutex::new(0);

/// One morsel that spins while it holds LOCK.
pub struct LockSpin {
    iterations: u64,
    claimed: AtomicBool,
}

impl Function for LockSpin {
    type Local = ();

    fn describe(_: &Metadata) -> Result<Description, Error> {
        describe()
    }

    fn create_shared(metadata: &Metadata) -> Result<Self, Error> {
        Ok(Self {
            iterations: setting(metadata, "iterations")?,
            claimed: AtomicBool::new(false),
        })
    }

    fn start(&self) -> Result<Step, Error> {
        Ok(Step::work(1, "lock spin").emits())
    }

    fn create_local(&self, _: u32, _: &Metadata) -> Result<(), Error> {
        Ok(())
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        let value = {
            let mut guard = LOCK.lock().map_err(|_| Error::new("poisoned"))?;
            *guard = guard.wrapping_add(spin(self.iterations));
            *guard
        };
        cx.emit(value.to_le_bytes().to_vec()).await?;
        Ok(Morsel::More)
    }
}

/// One morsel that takes LOCK briefly.
pub struct LockTouch {
    claimed: AtomicBool,
}

impl Function for LockTouch {
    type Local = ();

    fn describe(_: &Metadata) -> Result<Description, Error> {
        describe()
    }

    fn create_shared(_: &Metadata) -> Result<Self, Error> {
        Ok(Self {
            claimed: AtomicBool::new(false),
        })
    }

    fn start(&self) -> Result<Step, Error> {
        Ok(Step::work(1, "lock touch").emits())
    }

    fn create_local(&self, _: u32, _: &Metadata) -> Result<(), Error> {
        Ok(())
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        let value = *LOCK.lock().map_err(|_| Error::new("poisoned"))?;
        cx.emit(value.to_le_bytes().to_vec()).await?;
        Ok(Morsel::More)
    }
}

dbdcx::export! {
    table "fetch_pages" => FetchPages,
    table "spin" => Spin,
    table "cooperative_spin" => CooperativeSpin,
    table "lock_spin" => LockSpin,
    table "lock_touch" => LockTouch,
}
