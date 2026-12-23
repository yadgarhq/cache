# yadgar-cache

The D19 cache library: keys, budgets, epochs and metrics over the shared
Valkey (D17, D19, D21).

Every yadgar module that caches a value uses this crate. It gives each module
one key builder, one value envelope, one budget and one set of cache metrics,
so that no module writes its own cache code (D19).

The plan is
[`plans/the-cache-library.md`](https://github.com/yadgarhq/docs/blob/main/plans/the-cache-library.md)
in `yadgarhq/docs`. Decisions are recorded in `yadgarhq/docs`.

## What a release holds today

Names and the key builder, the entry envelope, the configuration parse, and
the plaintext client (stage C2): `Cache::get_many` (one `MGET`, bounded by
`min(<P>_CACHE_TIMEOUT_MS, the caller's bound)`), `Cache::put_many` (one
pipelined `SET ... PX <ttl>` on a spawned task), `Cache::disabled`,
`Cache::from_env`, and the `yadgar_<ns>_cache_*` metrics. A fault is a miss
or a dropped write, never an error to the caller. TLS, the client leaf and
the password checks arrive in C3, epochs in C4; until C3 a hop with
`VALKEY_TLS_ENABLED="1"` refuses the boot. The estate Valkey requires TLS, so
no consumer pins a release before C3.

## The size cap is on the payload

`<P>_CACHE_MAX_ENTRY_BYTES` caps the payload the consumer passes, not the
stored value. A payload of exactly `MAX_ENTRY_BYTES` bytes is written; one
byte more is not written and counts `writes_total{result="too_large"}`. The
stored value is the payload plus the envelope header: 2 bytes more for a
plain entry, 18 bytes more for an entry written at an epoch (C4).

## Use

Consumers pin a release tag:

```toml
yadgar-cache = { git = "https://github.com/yadgarhq/cache.git", tag = "vX.Y.Z" }
```
