//! The cache metrics, `yadgar_<ns>_cache_*`, through the `metrics` 0.25
//! facade. Every name is built from the namespace, so each series belongs to
//! one module, and every label value is one of a fixed set: no key, key part
//! or payload ever reaches a label.

use std::time::Duration;

/// The result of one key's lookup, as the `result` label spells it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LookupResult {
    Hit,
    Miss,
    Stale,
    Error,
    Skipped,
}

impl LookupResult {
    fn label(self) -> &'static str {
        match self {
            Self::Hit => "hit",
            Self::Miss => "miss",
            Self::Stale => "stale",
            Self::Error => "error",
            Self::Skipped => "skipped",
        }
    }
}

/// The result of one entry's write, as the `result` label spells it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteResult {
    Ok,
    Error,
    TooLarge,
    Skipped,
}

impl WriteResult {
    fn label(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Error => "error",
            Self::TooLarge => "too_large",
            Self::Skipped => "skipped",
        }
    }
}

/// The operation a `call_seconds` sample times: one sample per Valkey
/// command sent. An `MGET` is `get` (with or without the epoch key), a
/// pipelined write is `put`, the `SET NX GET` that mints a missing epoch is
/// `epoch`, and the `SET` of a bump is `bump`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Op {
    Get,
    Put,
    Epoch,
    Bump,
}

impl Op {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Get => "get",
            Self::Put => "put",
            Self::Epoch => "epoch",
            Self::Bump => "bump",
        }
    }
}

/// The metric names of one namespace, built once per `Cache`.
#[derive(Debug)]
pub(crate) struct Metrics {
    lookups: String,
    writes: String,
    call_seconds: String,
    connected: String,
    epoch_bumps: String,
    epoch_bump_failures: String,
}

impl Metrics {
    pub(crate) fn new(ns: &str) -> Self {
        let name = |suffix: &str| format!("yadgar_{ns}_cache_{suffix}");
        Self {
            lookups: name("lookups_total"),
            writes: name("writes_total"),
            call_seconds: name("call_seconds"),
            connected: name("connected"),
            epoch_bumps: name("epoch_bumps_total"),
            epoch_bump_failures: name("epoch_bump_failures_total"),
        }
    }

    pub(crate) fn lookups(&self, result: LookupResult, count: usize) {
        if count > 0 {
            metrics::counter!(self.lookups.clone(), "result" => result.label())
                .increment(count as u64);
        }
    }

    pub(crate) fn writes(&self, result: WriteResult, count: usize) {
        if count > 0 {
            metrics::counter!(self.writes.clone(), "result" => result.label())
                .increment(count as u64);
        }
    }

    pub(crate) fn call(&self, op: Op, took: Duration) {
        metrics::histogram!(self.call_seconds.clone(), "op" => op.label())
            .record(took.as_secs_f64());
    }

    /// 1 after a reply, 0 after a response timeout, a lost connection or a
    /// failed dial. Set only for the connection that saw it.
    pub(crate) fn connected(&self, up: bool) {
        metrics::gauge!(self.connected.clone()).set(if up { 1.0 } else { 0.0 });
    }

    /// One bump: a success counts `epoch_bumps_total`, a failure
    /// `epoch_bump_failures_total`.
    pub(crate) fn bump(&self, ok: bool) {
        let name = if ok {
            &self.epoch_bumps
        } else {
            &self.epoch_bump_failures
        };
        metrics::counter!(name.clone()).increment(1);
    }
}
