//! End-to-end reproduction using the real `aws-smithy-http-server-metrics`
//! crate (`MetricsLayer`).
//!
//! Bug: `MetricsLayerServiceFuture::poll`
//! (`rust-runtime/aws-smithy-http-server-metrics/src/service.rs:55–68`) only
//! invokes the user-supplied `response_metrics` callback in the
//! `Poll::Ready(Ok)` arm. There is no `PinnedDrop`, so when an outer
//! `tower::timeout::TimeoutLayer` drops the future while `Pending`, the
//! callback never runs and any user-defined response metric fields are lost.
//!
//! Strategy: instead of asserting on metrique sink contents (fragile and
//! requires test plumbing), we count callback invocations directly. The bug
//! is "callback didn't run on cancel", and a counter proves that crisply.
//!
//!     [TimeoutLayer] -> [MetricsLayer] -> [SlowService]
//!
//! Asserts that under timeout cancellation the response_metrics callback
//! never runs, exactly matching the upstream code path.

use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use aws_smithy_http_server_065::body::{boxed, BoxBody};
use aws_smithy_http_server_metrics::layer::builder::DefaultMetricsBuildExt;
use aws_smithy_http_server_metrics::MetricsLayer;
use http_02::{Request, Response, StatusCode};
use http_body_04::Empty;
use hyper_014::Body;
use metrique::test_util::test_entry_sink;
use tower::{Service, ServiceBuilder, ServiceExt};

// MetricsLayer's user-extensible `build()` is only implemented for the
// built-in `DefaultMetrics` entry (the rest requires `#[smithy_metrics]`
// codegen). That's enough — the bug we're proving is in the
// MetricsLayerServiceFuture state machine, which is generic over Entry.
// The `response_metrics` callback runs (or doesn't) on `DefaultMetrics`
// just as it would on a user-defined entry. We count callback invocations.
use aws_smithy_http_server_metrics::default::DefaultMetrics;

#[derive(Clone)]
struct SlowService {
    delay: Duration,
}

impl Service<Request<Body>> for SlowService {
    type Response = Response<BoxBody>;
    type Error = Infallible;
    type Future = std::pin::Pin<
        Box<
            dyn std::future::Future<Output = Result<Self::Response, Infallible>>
                + Send
                + 'static,
        >,
    >;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _req: Request<Body>) -> Self::Future {
        let delay = self.delay;
        Box::pin(async move {
            tokio::time::sleep(delay).await;
            Ok(Response::builder()
                .status(StatusCode::OK)
                .body(boxed(Empty::new()))
                .unwrap())
        })
    }
}

/// Counter shared with the response_metrics closure.
#[derive(Clone, Default)]
struct CallbackCounter(Arc<AtomicUsize>);

impl CallbackCounter {
    fn count(&self) -> usize {
        self.0.load(Ordering::Relaxed)
    }
}

#[tokio::test]
async fn buggy_metrics_layer_callback_does_not_run_on_cancel() {
    let sink = test_entry_sink().sink;
    let counter = CallbackCounter::default();

    let init_sink = sink.clone();
    let cb_counter = counter.clone();

    let layer = MetricsLayer::builder()
        .init_metrics(move |_req: &mut Request<Body>| {
            DefaultMetrics::default().append_on_drop(init_sink.clone())
        })
        .response_metrics(move |_res: &mut Response<BoxBody>, _m: &mut DefaultMetrics| {
            cb_counter.0.fetch_add(1, Ordering::Relaxed);
        })
        .build();

    let mut svc = ServiceBuilder::new()
        .layer(tower::timeout::TimeoutLayer::new(Duration::from_millis(20)))
        .layer(layer)
        .service(SlowService { delay: Duration::from_millis(200) });

    let req = Request::builder().uri("/").body(Body::empty()).unwrap();
    let res = svc.ready().await.unwrap().call(req).await;
    assert!(res.is_err(), "expected timeout error");

    // Give any drop-side work a moment.
    tokio::time::sleep(Duration::from_millis(20)).await;

    assert_eq!(
        counter.count(),
        0,
        "BUG: response_metrics callback should NEVER run when MetricsLayerServiceFuture \
         is cancelled by an outer TimeoutLayer. Got {} invocations.",
        counter.count()
    );
}

#[tokio::test]
async fn happy_path_metrics_layer_callback_runs() {
    let sink = test_entry_sink().sink;
    let counter = CallbackCounter::default();

    let init_sink = sink.clone();
    let cb_counter = counter.clone();

    let layer = MetricsLayer::builder()
        .init_metrics(move |_req: &mut Request<Body>| {
            DefaultMetrics::default().append_on_drop(init_sink.clone())
        })
        .response_metrics(move |_res: &mut Response<BoxBody>, _m: &mut DefaultMetrics| {
            cb_counter.0.fetch_add(1, Ordering::Relaxed);
        })
        .build();

    let mut svc = ServiceBuilder::new()
        .layer(tower::timeout::TimeoutLayer::new(Duration::from_millis(500)))
        .layer(layer)
        .service(SlowService { delay: Duration::from_millis(5) });

    let req = Request::builder().uri("/").body(Body::empty()).unwrap();
    let res = svc.ready().await.unwrap().call(req).await;
    assert!(res.is_ok(), "expected success");

    assert_eq!(
        counter.count(),
        1,
        "response_metrics callback should run exactly once on success"
    );
}
