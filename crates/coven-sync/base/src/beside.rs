use futures_util::{Stream, StreamExt};
use std::future::Future;

/// Run `work` while the requests in flight go on, adding each reply that
/// comes in to `replies`, in the order `in_flight` returns them. It returns
/// as `work` ends and leaves the requests still in flight in `in_flight`.
pub async fn beside<T, S: Stream + Unpin>(
    work: impl Future<Output = T>,
    in_flight: &mut S,
    replies: &mut impl Extend<S::Item>,
) -> T {
    tokio::pin!(work);
    loop {
        tokio::select! {
            done = &mut work => return done,
            Some(reply) = in_flight.next() => replies.extend([reply]),
        }
    }
}
