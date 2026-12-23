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
or a dropped write, never an error to the caller. Epochs (stage C4) are
described below.

## Epochs

An epoch (`Epoch::new("vocab")`) is the Valkey key `yc1:<ns>:epoch:<name>`.
Its value is a random 16-byte token, never a counter (ADR-1800, ADR-1811).

- `Cache::get_many_at_epoch` sends one `MGET` of the epoch key and every
  entry key. An entry is `Hit` only when it was written at the current
  token, and `Stale` when it was written at another token. A plain entry is
  `Miss`. The call returns the token it read.
- An absent epoch (never made, evicted under `allkeys-lru`, or lost in a
  Valkey restart) makes every key `Miss`. The same call then sends
  `SET <epoch key> <fresh token> NX GET`. Racing replicas all get the token
  that won. A fresh token matches no entry ever written, so an eviction
  never makes an old entry valid again.
- An epoch that cannot be confirmed (a fault, or a stored value that is not
  exactly 16 bytes) makes every key `Error` and returns no token. A read
  never overwrites such a value.
- If the epoch is absent and the mint fails, every key is `Miss` (the
  entries are absent) and no token is returned. The metrics count these
  keys as `result="error"`, not `miss`.
- The `connected` gauge drops to 0 only for a fault on the hop. A stored
  value that is not a token, or a failing random source, warns and leaves
  the gauge as it was.
- `Cache::put_many_at(token, entries)` writes each entry with the token.
  Pass the token of the read made before you read the source. If a bump
  came in between, the entries land and read as `Stale`.
- `Cache::bump_epoch` sends `SET <epoch key> <fresh token>` with no TTL. It
  waits for the reply, bounded by `<P>_CACHE_TIMEOUT_MS`. `Err` is for
  counting only. After a failed bump, old entries stay valid for at most the
  TTL plus the timeout.

A plain `get_many` never serves an epoch entry, and `get_many_at_epoch`
never serves a plain entry.

Metrics: `lookups_total{result="stale"}`, `epoch_bumps_total` and
`epoch_bump_failures_total`. `call_seconds` takes one sample per Valkey
command: an `MGET` is `op="get"` (with or without the epoch key), the mint
is `op="epoch"`, and the bump is `op="bump"`.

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
