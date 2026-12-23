# yadgar-cache

The D19 cache library: keys, budgets, epochs and metrics over the shared
Valkey (D17, D19, D21).

Every yadgar module that caches a value uses this crate. It gives each module
one key builder, one value envelope, one budget and one set of cache metrics,
so that no module writes its own cache code (D19).

This repository holds only its scaffold today. The plan is
[`plans/the-cache-library.md`](https://github.com/yadgarhq/docs/blob/main/plans/the-cache-library.md)
in `yadgarhq/docs`. Decisions are recorded in `yadgarhq/docs`.

Consumers pin a release tag:

```toml
yadgar-cache = { git = "https://github.com/yadgarhq/cache.git", tag = "vX.Y.Z" }
```
