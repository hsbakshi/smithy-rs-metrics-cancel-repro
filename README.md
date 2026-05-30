# smithy-rs response-metrics cancellation bug — reproduction

Standalone reproduction for a bug in [`aws-smithy-http-server-metrics`](https://github.com/smithy-lang/smithy-rs/tree/main/rust-runtime/aws-smithy-http-server-metrics): response-side metrics are silently dropped when the response future is cancelled (e.g. by an outer `tower::timeout::TimeoutLayer`).

Verified against `smithy-lang/smithy-rs@adfb2103` (main as of 2026-05-29) and the published crate `aws-smithy-http-server-metrics@0.1.2`.

## TL;DR

Two futures in the crate populate response metrics only inside `Poll::Ready(Ok)` and have no `PinnedDrop`:

1. `DefaultMetricsFuture` — used by `DefaultMetricsPlugin`. On cancel, all five `DefaultResponseMetrics` fields are lost: `http_status_code`, `success`, `client_error`, `server_error`, `operation_time`.
2. `MetricsLayerServiceFuture` — used by `MetricsLayer`. On cancel, the user-supplied `response_metrics` callback never runs.

Symptom: under load with timeouts, only successful requests show up in metrics. SLO dashboards and 5xx-rate alarms underreport. p50/p99/p999 look artificially good.

`outstanding_requests` is **not** affected (it uses an RAII `ServiceCounterGuard` with a real `Drop`).

## Workspace layout

```
.
├── model/        — minimal model of the bug (no smithy-rs deps)
└── real-crate/   — end-to-end test against the published crate
```

### `model/` — minimal model

Faithful copies of the upstream `poll()` shapes for both affected futures, plus `Fixed*` versions with `PinnedDrop`. No smithy-rs / metrique deps. Fast feedback (<1s build).

| Test | Asserts |
|---|---|
| `buggy_default_loses_all_response_metrics_on_cancel` | Manual `poll`+drop on the `DefaultMetricsFuture` model loses the record |
| `buggy_metrics_layer_loses_user_response_metrics_on_cancel` | Same for the `MetricsLayer` model |
| `buggy_default_loses_metrics_under_timeout_layer` | Real `tower::timeout::TimeoutLayer` triggers the bug end-to-end |
| `fixed_default_records_on_cancel_with_cancelled_flag` | `PinnedDrop` recovers the record on cancel |
| `fixed_metrics_layer_records_on_cancel` | Same for the `MetricsLayer` fix |
| `fixed_default_records_metrics_under_timeout_layer` | `PinnedDrop` recovers under realistic stack — `operation_time` reflects time-to-cancel |
| `buggy_default_records_on_success` | Buggy version still works on the happy path |
| `fixed_default_records_once_on_success_no_double_emit` | `take()` in success arm prevents `PinnedDrop` from double-recording |
| `fixed_metrics_layer_records_once_on_success_no_double_emit` | Same for `MetricsLayer` fix |

### `real-crate/` — end-to-end against the published crate

Builds against `aws-smithy-http-server-metrics@0.1.2` (with the `aws-smithy-http-server-065` feature so HTTP types are user-constructible) and exercises `MetricsLayer` directly. Counts callback invocations under a real `tower::timeout::TimeoutLayer`.

| Test | Asserts |
|---|---|
| `buggy_metrics_layer_callback_does_not_run_on_cancel` | Under `TimeoutLayer`, the user's `response_metrics` callback runs **0 times** on cancel |
| `happy_path_metrics_layer_callback_runs` | Same stack, fast request: callback runs exactly once |

This is the authoritative demonstration — no model, no proxies, just the published crate.

## Run

```
cargo test
```

Expected: 11 tests pass (9 in `model`, 2 in `real-crate`).

## Affected upstream sites

- `rust-runtime/aws-smithy-http-server-metrics/src/plugin.rs:62–124` — `Future` impl for `DefaultMetricsFuture`
- `rust-runtime/aws-smithy-http-server-metrics/src/service.rs:47–68` — `Future` impl for `MetricsLayerServiceFuture`

## Proposed fix

Add a `PinnedDrop` to both futures. When the success arm already consumed the in-flight state via `take()` / a flag, `PinnedDrop` is a no-op. Otherwise it records with `cancelled: true`. A complementary improvement is to also record from the `Poll::Ready(Err)` arm so inner errors are distinguishable from outer cancellations — but `PinnedDrop` is what covers the dominant `TimeoutLayer` case, since `TimeoutLayer` drops the inner future while `Pending` rather than surfacing an `Err`. The `model/` crate's `Fixed*` types and tests show this works without double-emit on the happy path.
