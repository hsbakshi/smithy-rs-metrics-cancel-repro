//! Reproduction tests for the smithy-rs response-metrics cancellation bug.
//!
//! Two futures in `aws-smithy-http-server-metrics` have the same shape and
//! the same bug:
//!
//!   1. `DefaultMetricsFuture` (`plugin.rs`) — `DefaultMetricsPlugin`.
//!   2. `MetricsLayerServiceFuture` (`service.rs`) — user `MetricsLayer`.
//!
//! Both populate response-side metrics only inside `Poll::Ready(Ok)` and
//! neither has a `PinnedDrop`. We model both, then show the buggy versions
//! lose data on cancel and the `Fixed*` versions (with `PinnedDrop`) recover.
//!
//! Two paths are exercised:
//!  1. Manual `poll` + drop — isolates the future state machine.
//!  2. `tower::timeout::TimeoutLayer` over a slow service — the realistic
//!     stack a Smithy Rust server would use.

use std::future::{pending, Future};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::task::noop_waker;
use smithy_rs_metrics_cancel_model::{
    BuggyDefaultMetricsFuture, BuggyMetricsLayerFuture, FixedDefaultMetricsFuture,
    FixedMetricsLayerFuture, ResponseCallback, Sink,
};

// ============================================================================
// 1. Direct cancellation via drop-while-Pending (DefaultMetricsFuture model)
// ============================================================================

#[test]
fn buggy_default_loses_all_response_metrics_on_cancel() {
    let sink = Sink::new();
    // Inner future that never resolves — like a slow handler under TimeoutLayer.
    let inner = pending::<Result<u16, ()>>();
    let mut fut = Box::pin(BuggyDefaultMetricsFuture::new(inner, sink.clone()));

    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);
    assert!(fut.as_mut().poll(&mut cx).is_pending());

    drop(fut); // outer layer cancels — what TimeoutLayer does.

    assert!(
        sink.records().is_empty(),
        "BUG: response record emitted somehow? got {:?}",
        sink.records()
    );
    // What's lost on cancel: http_status_code, success, client_error,
    // server_error, operation_time. All five.
}

#[test]
fn fixed_default_records_on_cancel_with_cancelled_flag() {
    let sink = Sink::new();
    let inner = pending::<Result<u16, ()>>();
    let mut fut = Box::pin(FixedDefaultMetricsFuture::new(inner, sink.clone()));

    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);
    assert!(fut.as_mut().poll(&mut cx).is_pending());

    drop(fut);

    let records = sink.records();
    assert_eq!(records.len(), 1, "expected one record on cancel");
    let r = &records[0];
    assert!(r.cancelled, "record should be marked cancelled");
    assert!(
        r.operation_time.is_some(),
        "operation_time should still reflect time-to-cancel"
    );
    // Status fields are None — there was no response. Dashboards key on
    // `cancelled` instead.
    assert!(r.http_status_code.is_none());
}

// ============================================================================
// 2. Direct cancellation (MetricsLayerServiceFuture model)
// ============================================================================

fn echo_callback() -> ResponseCallback {
    Box::new(|status, rec| {
        rec.http_status_code = Some(status.to_string());
        rec.success = Some((200..300).contains(&status));
        rec.server_error = Some((500..600).contains(&status));
    })
}

#[test]
fn buggy_metrics_layer_loses_user_response_metrics_on_cancel() {
    let sink = Sink::new();
    let inner = pending::<Result<u16, ()>>();
    let mut fut = Box::pin(BuggyMetricsLayerFuture::new(
        inner,
        sink.clone(),
        echo_callback(),
    ));

    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);
    assert!(fut.as_mut().poll(&mut cx).is_pending());

    drop(fut);

    assert!(
        sink.records().is_empty(),
        "BUG: MetricsLayer callback never ran, no record on cancel — got {:?}",
        sink.records()
    );
}

#[test]
fn fixed_metrics_layer_records_on_cancel() {
    let sink = Sink::new();
    let inner = pending::<Result<u16, ()>>();
    let mut fut = Box::pin(FixedMetricsLayerFuture::new(
        inner,
        sink.clone(),
        echo_callback(),
    ));

    let waker = noop_waker();
    let mut cx = Context::from_waker(&waker);
    assert!(fut.as_mut().poll(&mut cx).is_pending());

    drop(fut);

    let records = sink.records();
    assert_eq!(records.len(), 1);
    assert!(records[0].cancelled);
}

// ============================================================================
// 3. Realistic stack: TimeoutLayer over a slow service
// ============================================================================
//
// Mirrors the configuration in the bug report:
//
//     .layer(tower::timeout::TimeoutLayer::new(Duration::from_millis(...)))
//     .http_plugin(DefaultMetricsPlugin)
//
// The metrics future is the *inner* future. TimeoutLayer races it against a
// sleep and drops it on timeout — the bug's exact trigger.

use tower::{Service, ServiceBuilder, ServiceExt};

#[derive(Clone)]
struct SlowDefaultService {
    sink: Sink,
    delay: Duration,
    buggy: bool,
}

impl Service<()> for SlowDefaultService {
    type Response = u16;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<u16, std::convert::Infallible>> + Send>>;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _req: ()) -> Self::Future {
        let delay = self.delay;
        let sink = self.sink.clone();
        let inner = async move {
            tokio::time::sleep(delay).await;
            Ok(200u16)
        };
        if self.buggy {
            Box::pin(BuggyDefaultMetricsFuture::new(inner, sink))
        } else {
            Box::pin(FixedDefaultMetricsFuture::new(inner, sink))
        }
    }
}

#[tokio::test]
async fn buggy_default_loses_metrics_under_timeout_layer() {
    let sink = Sink::new();
    let inner = SlowDefaultService {
        sink: sink.clone(),
        delay: Duration::from_millis(200),
        buggy: true,
    };
    let mut svc = ServiceBuilder::new()
        .layer(tower::timeout::TimeoutLayer::new(Duration::from_millis(20)))
        .service(inner);

    let res = svc.ready().await.unwrap().call(()).await;
    assert!(res.is_err(), "expected timeout error");

    tokio::time::sleep(Duration::from_millis(10)).await;

    assert!(
        sink.records().is_empty(),
        "BUG: timeout-cancelled requests should be invisible in the buggy version, got {:?}",
        sink.records()
    );
}

#[tokio::test]
async fn fixed_default_records_metrics_under_timeout_layer() {
    let sink = Sink::new();
    let inner = SlowDefaultService {
        sink: sink.clone(),
        delay: Duration::from_millis(200),
        buggy: false,
    };
    let mut svc = ServiceBuilder::new()
        .layer(tower::timeout::TimeoutLayer::new(Duration::from_millis(20)))
        .service(inner);

    let res = svc.ready().await.unwrap().call(()).await;
    assert!(res.is_err(), "expected timeout error");

    tokio::time::sleep(Duration::from_millis(10)).await;

    let records = sink.records();
    assert_eq!(records.len(), 1, "expected one record on timeout");
    assert!(records[0].cancelled);
    let ot = records[0].operation_time.expect("operation_time present");
    assert!(
        ot >= Duration::from_millis(15) && ot < Duration::from_millis(200),
        "operation_time should reflect time-to-cancel, got {:?}",
        ot
    );
}

// ============================================================================
// 4. Happy-path regression: both versions record once, no double-emit
// ============================================================================

#[tokio::test]
async fn buggy_default_records_on_success() {
    let sink = Sink::new();
    let fut = BuggyDefaultMetricsFuture::new(async { Ok::<u16, ()>(200) }, sink.clone());
    fut.await.unwrap();
    let records = sink.records();
    assert_eq!(records.len(), 1);
    assert!(!records[0].cancelled);
    assert_eq!(records[0].http_status_code.as_deref(), Some("200"));
    assert_eq!(records[0].success, Some(true));
    assert!(records[0].operation_time.is_some());
}

#[tokio::test]
async fn fixed_default_records_once_on_success_no_double_emit() {
    let sink = Sink::new();
    let fut = FixedDefaultMetricsFuture::new(async { Ok::<u16, ()>(200) }, sink.clone());
    fut.await.unwrap();
    let records = sink.records();
    assert_eq!(
        records.len(),
        1,
        "PinnedDrop must no-op when the success arm already consumed the guard"
    );
    assert!(!records[0].cancelled);
    assert_eq!(records[0].http_status_code.as_deref(), Some("200"));
}

#[tokio::test]
async fn fixed_metrics_layer_records_once_on_success_no_double_emit() {
    let sink = Sink::new();
    let fut = FixedMetricsLayerFuture::new(
        async { Ok::<u16, ()>(200) },
        sink.clone(),
        echo_callback(),
    );
    fut.await.unwrap();
    let records = sink.records();
    assert_eq!(records.len(), 1);
    assert!(!records[0].cancelled);
}
