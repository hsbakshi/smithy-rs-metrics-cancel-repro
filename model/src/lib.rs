//! Standalone reproduction of the smithy-rs response-metrics cancellation bug.
//!
//! Two futures in `aws-smithy-http-server-metrics` populate response-side
//! metrics only inside `Poll::Ready(Ok)` and have no `PinnedDrop`:
//!
//!   1. `DefaultMetricsFuture` (`plugin.rs`) — used by `DefaultMetricsPlugin`.
//!      Loses every field of `DefaultResponseMetrics` on cancel:
//!      `http_status_code`, `success`, `client_error`, `server_error`,
//!      `operation_time`.
//!
//!   2. `MetricsLayerServiceFuture` (`service.rs`) — used by `MetricsLayer`.
//!      Loses every user-defined response metric on cancel.
//!
//! When an outer `tower::timeout::TimeoutLayer` cancels the inner future, the
//! response-population step never runs. This crate models both futures plus a
//! sink, then provides matching `Fixed*` versions that add `PinnedDrop`.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use pin_project_lite::pin_project;

/// Stand-in for `metrique::timers::OwnedTimerGuard`.
/// `stop(self) -> Duration` consumes the guard. The bare `Drop` does nothing,
/// matching the real type's behavior.
pub struct OwnedTimerGuard {
    started: Instant,
}

impl OwnedTimerGuard {
    pub fn start() -> Self {
        Self { started: Instant::now() }
    }
    pub fn stop(self) -> Duration {
        self.started.elapsed()
    }
}

/// Models the smithy-rs `DefaultResponseMetrics` shape — every field that is
/// lost on cancellation, plus a `cancelled` flag the fix would add.
#[derive(Debug, Clone, Default)]
pub struct Record {
    pub http_status_code: Option<String>,
    pub success: Option<bool>,
    pub client_error: Option<bool>,
    pub server_error: Option<bool>,
    pub operation_time: Option<Duration>,
    pub cancelled: bool,
}

/// Mirrors `get_default_response_metrics` in `plugin.rs:208–239`.
fn populate_from_response(status: u16, operation_time: Option<Duration>) -> Record {
    Record {
        http_status_code: Some(status.to_string()),
        success: Some((200..300).contains(&status)),
        client_error: Some((400..500).contains(&status)),
        server_error: Some((500..600).contains(&status)),
        operation_time,
        cancelled: false,
    }
}

#[derive(Default, Clone)]
pub struct Sink {
    inner: Arc<Mutex<Vec<Record>>>,
}

impl Sink {
    pub fn new() -> Self { Self::default() }
    pub fn push(&self, r: Record) { self.inner.lock().unwrap().push(r); }
    pub fn records(&self) -> Vec<Record> { self.inner.lock().unwrap().clone() }
}

// ===========================================================================
// MODEL 1 — DefaultMetricsFuture (plugin.rs::WithMetrics)
//
// Inner future returns Result<u16, E> where the u16 stands in for an HTTP
// response status code. The Ok arm populates http_status_code / success /
// client_error / server_error / operation_time. On cancellation the entire
// record is lost (or in the WithMetrics shape, emitted with all None — we
// model the simpler "no record at all" case here; the test suite is what
// asserts which fields go missing).
// ===========================================================================

pin_project! {
    pub struct BuggyDefaultMetricsFuture<F> {
        #[pin]
        inner: F,
        sink: Sink,
        operation_timer_guard: Option<OwnedTimerGuard>,
    }
}

impl<F> BuggyDefaultMetricsFuture<F> {
    pub fn new(inner: F, sink: Sink) -> Self {
        Self {
            inner,
            sink,
            operation_timer_guard: Some(OwnedTimerGuard::start()),
        }
    }
}

impl<F, E> Future for BuggyDefaultMetricsFuture<F>
where
    F: Future<Output = Result<u16, E>>,
{
    type Output = Result<u16, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        match this.inner.poll(cx) {
            Poll::Ready(Ok(status)) => {
                let operation_time = this.operation_timer_guard.take().map(|g| g.stop());
                this.sink.push(populate_from_response(status, operation_time));
                Poll::Ready(Ok(status))
            }
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)), // record never written
            Poll::Pending => Poll::Pending,             // and dropped: same
        }
    }
}

pin_project! {
    pub struct FixedDefaultMetricsFuture<F> {
        #[pin]
        inner: F,
        sink: Sink,
        operation_timer_guard: Option<OwnedTimerGuard>,
    }

    impl<F> PinnedDrop for FixedDefaultMetricsFuture<F> {
        fn drop(this: Pin<&mut Self>) {
            let this = this.project();
            if let Some(guard) = this.operation_timer_guard.take() {
                let operation_time = Some(guard.stop());
                // No response → no status; the cancelled flag is what
                // dashboards use to classify these.
                this.sink.push(Record {
                    operation_time,
                    cancelled: true,
                    ..Record::default()
                });
            }
        }
    }
}

impl<F> FixedDefaultMetricsFuture<F> {
    pub fn new(inner: F, sink: Sink) -> Self {
        Self {
            inner,
            sink,
            operation_timer_guard: Some(OwnedTimerGuard::start()),
        }
    }
}

impl<F, E> Future for FixedDefaultMetricsFuture<F>
where
    F: Future<Output = Result<u16, E>>,
{
    type Output = Result<u16, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        match this.inner.poll(cx) {
            Poll::Ready(Ok(status)) => {
                let operation_time = this.operation_timer_guard.take().map(|g| g.stop());
                this.sink.push(populate_from_response(status, operation_time));
                Poll::Ready(Ok(status))
            }
            Poll::Ready(Err(e)) => {
                // Complementary improvement: distinguish inner error from
                // outer cancellation. PinnedDrop still covers the cancel case.
                let operation_time = this.operation_timer_guard.take().map(|g| g.stop());
                this.sink.push(Record {
                    operation_time,
                    cancelled: false,
                    server_error: Some(true),
                    ..Record::default()
                });
                Poll::Ready(Err(e))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

// ===========================================================================
// MODEL 2 — MetricsLayerServiceFuture (service.rs)
//
// User-extensible: a `response_metrics` callback receives the response and
// the metrics record on Ok. The callback is the *only* path that ever runs.
// On cancel/error the record is emitted with whatever the callback wrote
// before — i.e. nothing. Same fix shape: PinnedDrop with a "cancelled" path.
// ===========================================================================

pub type ResponseCallback = Box<dyn FnMut(u16, &mut Record) + Send>;

pin_project! {
    pub struct BuggyMetricsLayerFuture<F> {
        #[pin]
        inner: F,
        sink: Sink,
        record: Record,
        on_response: ResponseCallback,
    }
}

impl<F> BuggyMetricsLayerFuture<F> {
    pub fn new(inner: F, sink: Sink, on_response: ResponseCallback) -> Self {
        Self {
            inner,
            sink,
            record: Record::default(),
            on_response,
        }
    }
}

impl<F, E> Future for BuggyMetricsLayerFuture<F>
where
    F: Future<Output = Result<u16, E>>,
{
    type Output = Result<u16, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        match this.inner.poll(cx) {
            Poll::Ready(Ok(status)) => {
                (this.on_response)(status, this.record);
                this.sink.push(this.record.clone());
                Poll::Ready(Ok(status))
            }
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)), // callback never runs
            Poll::Pending => Poll::Pending,
        }
    }
}

pin_project! {
    pub struct FixedMetricsLayerFuture<F> {
        #[pin]
        inner: F,
        sink: Sink,
        record: Record,
        on_response: ResponseCallback,
        emitted: bool,
    }

    impl<F> PinnedDrop for FixedMetricsLayerFuture<F> {
        fn drop(this: Pin<&mut Self>) {
            let this = this.project();
            if !*this.emitted {
                this.record.cancelled = true;
                this.sink.push(this.record.clone());
            }
        }
    }
}

impl<F> FixedMetricsLayerFuture<F> {
    pub fn new(inner: F, sink: Sink, on_response: ResponseCallback) -> Self {
        Self {
            inner,
            sink,
            record: Record::default(),
            on_response,
            emitted: false,
        }
    }
}

impl<F, E> Future for FixedMetricsLayerFuture<F>
where
    F: Future<Output = Result<u16, E>>,
{
    type Output = Result<u16, E>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.project();
        match this.inner.poll(cx) {
            Poll::Ready(Ok(status)) => {
                (this.on_response)(status, this.record);
                this.sink.push(this.record.clone());
                *this.emitted = true;
                Poll::Ready(Ok(status))
            }
            Poll::Ready(Err(e)) => {
                this.record.server_error = Some(true);
                this.sink.push(this.record.clone());
                *this.emitted = true;
                Poll::Ready(Err(e))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}
