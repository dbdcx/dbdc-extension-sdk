//! Table functions that exercise suspension, yielding, parallelism and preemption. Each has one work step; settings
//! parametrize them.
//!
//! None of them depends on timing: every function waits for a condition that the host establishes (a response, a
//! yield request, a partner morsel), so a correct host makes it finish and a broken one makes it hang, which the test
//! timeout reports.

use std::hint::spin_loop;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use dbdcx::Error;
use dbdcx::functions::{Context, Description, Function, Metadata, Morsel, Step, Unit};
use dbdcx::worker::http::Request;

/// Metric of wait_for_yield_request: how often it yielded.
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

/// Spins until the host sets this instance's yield flag.
fn spin_until_yield_requested(cx: &Context) {
    while !cx.should_yield() {
        spin_loop();
    }
}

/// Claims pages, fetches each from `http://mock/pages/<n>` and emits the body. Setting: `pages`.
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
        cx.emit(response.body).await?;
        cx.progress(1);
        Ok(Morsel::More)
    }
}

/// One morsel per local; each waits until all `parties` morsels arrived. They only meet if they run at the same time
/// on different instances. Setting: `parties`.
pub struct Rendezvous {
    parties: u32,
    arrived: AtomicU32,
}

impl Function for Rendezvous {
    /// Whether this local's morsel met the others
    type Local = bool;

    fn describe(_: &Metadata) -> Result<Description, Error> {
        describe()
    }

    fn create_shared(metadata: &Metadata) -> Result<Self, Error> {
        let parties = u32::try_from(setting(metadata, "parties")?).map_err(|_| Error::new("too many parties"))?;
        Ok(Self {
            parties,
            arrived: AtomicU32::new(0),
        })
    }

    fn start(&self) -> Result<Step, Error> {
        Ok(Step::work(1, "rendezvous").emits())
    }

    fn create_local(&self, _: u32, _: &Metadata) -> Result<bool, Error> {
        Ok(false)
    }

    async fn work(&self, met: &mut bool, cx: &mut Context) -> Result<Morsel, Error> {
        if *met {
            return Ok(Morsel::Done);
        }
        self.arrived.fetch_add(1, Ordering::SeqCst);
        while self.arrived.load(Ordering::SeqCst) < self.parties {
            spin_loop();
        }
        *met = true;
        cx.emit(b"met".to_vec()).await?;
        Ok(Morsel::More)
    }
}

/// One morsel that spins until the host asks it to yield, yields once and emits `yielded`.
pub struct WaitForYieldRequest {
    claimed: AtomicBool,
}

impl Function for WaitForYieldRequest {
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
        Ok(Step::work(1, "wait for a yield request").emits())
    }

    fn create_local(&self, _: u32, _: &Metadata) -> Result<(), Error> {
        Ok(())
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        spin_until_yield_requested(cx);
        cx.add_metric(YIELDS, 1);
        cx.yield_now().await;
        cx.emit(b"yielded".to_vec()).await?;
        Ok(Morsel::More)
    }
}

/// One morsel that ignores cooperation: it spins until the host sets its yield flag, without ever suspending, then
/// emits `released`. Only preemption lets anything else run on its thread meanwhile.
pub struct SpinUntilFlag {
    claimed: AtomicBool,
}

impl Function for SpinUntilFlag {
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
        Ok(Step::work(1, "spin until the flag").emits())
    }

    fn create_local(&self, _: u32, _: &Metadata) -> Result<(), Error> {
        Ok(())
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        spin_until_yield_requested(cx);
        cx.emit(b"released".to_vec()).await?;
        Ok(Morsel::More)
    }
}

/// A lock in the shared heap, held by lock_hold and taken by lock_touch.
static LOCK: Mutex<u64> = Mutex::new(0);
/// 1 while lock_hold holds LOCK; the host reads it at the address that lock_hold emits first.
static HELD: AtomicU32 = AtomicU32::new(0);

/// One morsel that first emits the address of HELD (4 bytes, little-endian), then takes LOCK, sets HELD and keeps the
/// lock until the host sets its yield flag, without suspending; then it emits the value it left in LOCK.
pub struct LockHold {
    claimed: AtomicBool,
}

impl Function for LockHold {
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
        Ok(Step::work(1, "lock hold").emits())
    }

    fn create_local(&self, _: u32, _: &Metadata) -> Result<(), Error> {
        Ok(())
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        let held = &HELD as *const AtomicU32 as usize as u32;
        cx.emit(held.to_le_bytes().to_vec()).await?;
        let value = {
            let mut guard = LOCK.lock().map_err(|_| Error::new("poisoned"))?;
            *guard += 1;
            HELD.store(1, Ordering::SeqCst);
            spin_until_yield_requested(cx);
            HELD.store(0, Ordering::SeqCst);
            *guard
        };
        cx.emit(value.to_le_bytes().to_vec()).await?;
        Ok(Morsel::More)
    }
}

/// One morsel that takes LOCK briefly and emits its value.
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
    table "rendezvous" => Rendezvous,
    table "wait_for_yield_request" => WaitForYieldRequest,
    table "spin_until_flag" => SpinUntilFlag,
    table "lock_hold" => LockHold,
    table "lock_touch" => LockTouch,
}
