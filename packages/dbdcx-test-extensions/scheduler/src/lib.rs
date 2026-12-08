//! Functions whose morsels wait on HTTP, for each other and for a yield request.
//!
//! None of them depends on timing: every function waits for a condition that the host establishes (a response, a
//! yield request, a partner morsel), so a correct host makes it finish and a broken one makes it hang, which the test
//! timeout reports.

use std::hint::spin_loop;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

use dbdcx::Error;
use dbdcx::functions::{
    BoxedWorkStep, Context, Description, Function, HostContext, LocalStepSetup, Metadata, Morsel, StepOptions, Unit,
    WorkStep,
};
use dbdcx_test_extension_common::{fetch_page, no_columns, setting, spin_until_yield_requested};
use futures::stream::{self, TryStreamExt};

/// Metric of wait_for_yield_request: how often it yielded.
const YIELDS: u32 = 1;

/// Claims pages, fetches each from `http://mock/pages/<n>` and emits the body. Setting: `pages`.
pub struct FetchPages {
    next: AtomicU32,
    pages: u32,
}

impl Function for FetchPages {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_executor(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        let pages = u32::try_from(setting(metadata, "pages")?).map_err(|_| Error::new("too many pages"))?;
        Ok(Self {
            next: AtomicU32::new(0),
            pages,
        })
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok(Some(self.boxed()))
    }
}

impl WorkStep for FetchPages {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new("fetch").unit(Unit::Items).estimate(self.pages.into())
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        let page = self.next.fetch_add(1, Ordering::Relaxed);
        if page >= self.pages {
            return Ok(Morsel::Done);
        }
        cx.emit(fetch_page(cx, page).await?.into_bytes()).await?;
        cx.progress(1);
        Ok(Morsel::More)
    }
}

/// Like `fetch_pages`, but one morsel fetches every page, `ahead` at the same time, and emits each when it is there.
/// Settings: `pages`, `ahead`.
pub struct PrefetchPages {
    pages: u32,
    ahead: usize,
    claimed: AtomicBool,
}

impl Function for PrefetchPages {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_executor(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        Ok(Self {
            pages: u32::try_from(setting(metadata, "pages")?).map_err(|_| Error::new("too many pages"))?,
            ahead: usize::try_from(setting(metadata, "ahead")?).map_err(|_| Error::new("too many requests"))?,
            claimed: AtomicBool::new(false),
        })
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok(Some(self.boxed()))
    }
}

impl WorkStep for PrefetchPages {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new("prefetch")
            .unit(Unit::Items)
            .estimate(self.pages.into())
    }

    async fn work(&self, _: &mut (), cx: &mut Context) -> Result<Morsel, Error> {
        if self.claimed.swap(true, Ordering::Relaxed) {
            return Ok(Morsel::Done);
        }
        let host = cx.host();
        let requests = stream::iter((0..self.pages).map(|page| Ok(fetch_page(&host, page))));
        let mut pages = requests.try_buffer_unordered(self.ahead);
        while let Some(page) = pages.try_next().await? {
            cx.emit(page.into_bytes()).await?;
            cx.progress(1);
        }
        Ok(Morsel::More)
    }
}

/// One morsel per local; each waits until all `parties` morsels of the step arrived. They only meet if they run at the
/// same time on different instances. Setting: `parties`.
pub struct Rendezvous {
    /// The morsels that arrived, shared by the locals
    arrived: AtomicU32,
    parties: u32,
}

impl Function for Rendezvous {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn prepare_executor(metadata: &Metadata, _: &HostContext) -> Result<Self, Error> {
        let parties = u32::try_from(setting(metadata, "parties")?).map_err(|_| Error::new("too many parties"))?;
        Ok(Self {
            arrived: AtomicU32::new(0),
            parties,
        })
    }

    async fn begin_work(self, _: &HostContext) -> Result<Option<BoxedWorkStep>, Error> {
        Ok(Some(self.boxed()))
    }
}

impl WorkStep for Rendezvous {
    /// Whether this local's morsel met the others
    type LocalState = bool;

    fn options(&self) -> StepOptions {
        StepOptions::new("rendezvous")
    }

    async fn prepare_local_state(&self, _: &LocalStepSetup, _: &HostContext) -> Result<bool, Error> {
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
#[derive(Default)]
pub struct WaitForYieldRequest {
    claimed: AtomicBool,
}

impl Function for WaitForYieldRequest {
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

impl WorkStep for WaitForYieldRequest {
    type LocalState = ();

    fn options(&self) -> StepOptions {
        StepOptions::new("wait for a yield request")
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

dbdcx::export! {
    table "fetch_pages" => FetchPages,
    table "prefetch_pages" => PrefetchPages,
    table "rendezvous" => Rendezvous,
    table "wait_for_yield_request" => WaitForYieldRequest,
}
