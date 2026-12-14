//! A function that does not cooperate.

use dbdcx::Error;
use dbdcx::functions::{Context, Description, Function, HostContext, Metadata};
use dbdcx_test_extension_common::{no_columns, spin_until_yield_requested};

/// Ignores cooperation: it spins until the host wants its thread back, without ever suspending, then emits `released`.
/// Only preemption lets anything else run on its thread meanwhile.
pub struct SpinUntilFlag;

impl Function for SpinUntilFlag {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        no_columns()
    }

    async fn run(_: &Metadata, cx: &mut Context) -> Result<(), Error> {
        spin_until_yield_requested(cx);
        cx.emit(b"released".to_vec()).await
    }
}

dbdcx::export! {
    table "spin_until_flag" => SpinUntilFlag,
}
