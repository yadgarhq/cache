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
the client (stages C2 and C3): `Cache::get_many` (one `MGET`, bounded by
`min(<P>_CACHE_TIMEOUT_MS, the caller's bound)`), `Cache::put_many` (one
pipelined `SET ... PX <ttl>` on a spawned task), `Cache::disabled`,
`Cache::from_env`, and the `yadgar_<ns>_cache_*` metrics. A fault is a miss
or a dropped write, never an error to the caller. Epochs arrive in C4.

## The Valkey hop

The hop contract is gateway's, with the same variable names (ADR-0845,
ADR-0852). With `VALKEY_TLS_ENABLED="1"` the client dials
`rediss://<host of YADGAR_VALKEY_ADDR>:6380`, trusts only
`VALKEY_TLS_CA_FILE`, presents the `VALKEY_TLS_CLIENT_CERT_FILE` /
`VALKEY_TLS_CLIENT_KEY_FILE` leaf, and never falls back to cleartext. A CA
file with no PEM certificate, an unreadable file, a client pair that is not
both-or-neither, a client key that does not belong to the client
certificate, or `VALKEY_TLS_DOMAIN` refuses the boot by name. A handshake
failure at run time is a fault (`CacheFault::Tls`): a miss, never an error.
AUTH comes from `YADGAR_VALKEY_PASSWORD_FILE`, never from the URL.

The files are read once, at boot. Add every path of
`ValkeyConfig::watched_files()` (CA, client certificate, client key,
password) to the consumer's ADR-0523 watch set: a renewed leaf reaches the
client through that restart. `yadgar_cache::tls::check` and
`yadgar_cache::tls::certificates` expose the material checks over plain
paths, for gateway (plan stage C5).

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
