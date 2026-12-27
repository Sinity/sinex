//! Only a producer credential has an installed consumer catalog or a
//! registered write family. A host access level supplies neither.
use super::*;
use crate::ingress::{Producer, replay, write_access};
use sinex_protocol::{ReplayScopePage, ReplayScopeQuery, SnapshotQuery, SnapshotReply};

fn producer(context: &RequestContext) -> Result<&Producer> {
    context
        .caller()
        .identity::<Producer>()
        .ok_or_else(|| Error::refused("an authenticated producer is required"))
}

pub(super) struct ReplayScope;
impl Operation for ReplayScope {
    type Request = ReplayScopeQuery;
    type Response = ReplayScopePage;

    fn execute(
        &self,
        request: ReplayScopeQuery,
        context: RequestContext,
    ) -> OperationFuture<'_, SurfaceAnswer<ReplayScopePage>> {
        Box::pin(async move {
            let metadata = context.clone();
            reads::answered(
                "replay_scope",
                &context,
                &context.request().arguments,
                async move {
                    let producer = producer(&metadata)?;
                    let write =
                        write_access::write(&producer.requests.read_grants, &producer.name)?;
                    let mut conn = producer.requests.reads.acquire().await?;
                    let page =
                        replay::select_page(&mut conn, &producer.name, &write.family, &request)
                            .await?;
                    Ok((page, None))
                },
            )
            .await
        })
    }
}

pub(super) struct Snapshot;
impl Operation for Snapshot {
    type Request = SnapshotQuery;
    type Response = SnapshotReply;

    fn execute(
        &self,
        request: SnapshotQuery,
        context: RequestContext,
    ) -> OperationFuture<'_, SurfaceAnswer<SnapshotReply>> {
        Box::pin(async move {
            let metadata = context.clone();
            reads::answered(
                "snapshot",
                &context,
                &context.request().arguments,
                async move {
                    let producer = producer(&metadata)?;
                    let page = producer
                        .requests
                        .snapshot(&producer.name, request.cursor)
                        .await;
                    Ok((page, None))
                },
            )
            .await
        })
    }
}
