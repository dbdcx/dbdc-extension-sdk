//! The test server waits for both requests before sending either response.

use dbdcx::Error;
use dbdcx::functions::{Description, Function, HostContext, Metadata, Scheduler, Task};
use dbdcx::runtime::http::Request;
use dbdcx_test_extension_common::{emit_state, text_column};

struct FetchPair;

impl Function for FetchPair {
    async fn describe_call(_: &Metadata, _: &HostContext) -> Result<Description, Error> {
        text_column()
    }

    async fn run(metadata: &Metadata, scheduler: &mut Scheduler) -> Result<(), Error> {
        let origin = metadata.string_argument(0)?;
        let (first, second) = futures::future::try_join(
            scheduler.http(Request::get(format!("{origin}/first"))),
            scheduler.http(Request::get(format!("{origin}/second"))),
        )
        .await?;
        if first.status != 200 || second.status != 200 {
            return Err(Error::new("expected two successful requests"));
        }
        let mut text = first.body;
        text.extend(second.body);
        scheduler
            .schedule_task(Task::new(emit_state).produces_output().constant_state(text))
            .await?;
        Ok(())
    }
}

dbdcx::export! {
    table "fetch_pair" => FetchPair,
}
