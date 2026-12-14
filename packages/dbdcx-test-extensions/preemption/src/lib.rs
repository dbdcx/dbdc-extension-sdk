//! Functions that do not cooperate: they spin and hold locks until the host wants its thread back, without suspending.

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use dbdcx::Error;
use dbdcx::functions::{
    BoxedWorkStep, Context, Description, Function, HostContext, Metadata, Morsel, StepOptions, WorkStep,
};
use dbdcx_test_extension_common::{no_columns, spin_until_yield_requested};

/// One morsel that ignores cooperation: it spins until the host wants its thread back, without ever suspending, then
/// emits `released`. Only preemption lets anything else run on its thread meanwhile.
#[derive(Default)]
pub struct SpinUntilFlag {
    claimed: AtomicBool,
}

impl Function for SpinUntilFlag {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_executor(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self::default())
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok(Some(self.boxed()))
    }
}

impl WorkStep for SpinUntilFlag {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new("spin until the flag")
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
/// lock until the host wants its thread back, without suspending; then it emits the value it left in LOCK.
#[derive(Default)]
pub struct LockHold {
    claimed: AtomicBool,
}

impl Function for LockHold {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_executor(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self::default())
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok(Some(self.boxed()))
    }
}

impl WorkStep for LockHold {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new("lock hold")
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
#[derive(Default)]
pub struct LockTouch {
    claimed: AtomicBool,
}

impl Function for LockTouch {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_executor(_: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self::default())
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok(Some(self.boxed()))
    }
}

impl WorkStep for LockTouch {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new("lock touch")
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
    table "spin_until_flag" => SpinUntilFlag,
    table "lock_hold" => LockHold,
    table "lock_touch" => LockTouch,
}
