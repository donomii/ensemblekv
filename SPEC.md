# EnsembleKV Specification

EnsembleKV provides a common key-value storage interface (`KvLike`) across single-store engines, external database shims, and sharded or tiered storage managers.

## Public Interface (`KvLike`)

Every store and manager implements `KvLike`:

- `Get(key []byte) ([]byte, error)`: Returns a copy of the latest live value for `key`, or a non-nil error if `key` is absent or deleted. Empty byte slices (`[]byte{}`) are valid values distinct from missing keys.
- `Put(key, val []byte) error`: Writes or overwrites `key` with `val`.
- `Exists(key []byte) bool`: Returns `true` when `key` is currently live (including when its value is empty), and `false` otherwise.
- `Delete(key []byte) error`: Removes `key` (or records a tombstone in append-only/LSM stores).
- `Size() int64`: Reports store occupancy (entry count or byte size depending on backend).
- `Flush() error`: Synchronizes buffered or mapped writes to durable storage.
- `Close() error`: Flushes pending state, stops background workers, and closes underlying file or database handles. Subsequent operations on a closed store fail cleanly.
- `Keys() [][]byte`: Returns a snapshot of live logical keys.
- `MapFunc(f func(key, val []byte) error) (map[string]bool, error)`: Snapshots live keys and invokes `f` without holding internal store locks so callbacks may read or mutate the store without deadlocking. Stops early and returns the callback error if `f` fails.
- `MapPrefixFunc(prefix []byte, f func(key, val []byte) error) (map[string]bool, error)`: Applies `f` to live keys whose raw bytes start with `prefix` (matched literally, without wildcard expansion).
- `KeyHistory(key []byte) ([][]byte, error)`: Returns historical values retained for `key` (newest or chronological per backend).
- `DumpIndex() error`: Writes diagnostic index details to standard output.

## Storage Backends

### `ExtentKeyValStore` (`extentkv.go`)
- **Files** (inside store directory):
  - `keys.dat`, `values.dat`: Append-only raw key and value bytes.
  - `keys.index`, `values.index`: Big-endian `int64` cumulative end offsets seeded with an initial `0` entry (8 bytes). Negative offsets mark tombstones; the final index entry is the non-negative EOF offset.
- **Recovery**: On open, truncates all four files together to the longest common prefix of monotonic `(key, value)` records within actual data file lengths and restores non-negative EOF markers. Empty keys are rejected because `0` cannot carry a negative sign.

### `SingleFileLSM` (`singlefilekv.go`)
- **Layout** (single file):
  - `0..4095`: 4 KiB header (`magic = "LSMF"`, `version = 1`, `walOffset`, `sstableOffset`, `indexOffset`, `numSSTables`, CRC32).
  - `walOffset..sstableOffset`: Reserved WAL region of CRC32-checked entries (`checksum(8) + keyLen(8) + valLen(8) + flags(4) + key + value`, `valLen = -1` for tombstones). Payload and a zeroed next-header sentinel are synced before the entry header.
  - `sstableOffset..indexOffset`: Immutable sorted SSTable extents.
  - `indexOffset..EOF`: SSTable metadata table (`offset`, `size`, `numEntries`, `checksum`, `minKey`, `maxKey`).
- **Recovery & Enumeration**: Replays valid WAL entries on open while retaining `walSize` until `flushMemTable` publishes a new SSTable index and header, then zeroes the WAL start. `Keys()` scans SSTables newest-first and overlays `memTable`.

### `MmapSingleKV` (`mmapsingle.go`)
- Append-only `data.log` mapped `MAP_SHARED` with 16-byte record headers (`timestamp(8) + keyLen(4) + valLen(4)`, `0xFFFFFFFF` for tombstones).
- `Flush()` synchronously flushes `data[:offset]` via `MS_SYNC` and syncs the file descriptor.

### `JsonKV` (`jsonkv.go`)
- Persists `store.json` atomically via a synced temporary file and `os.Rename`, preserving existing file permissions.
- Stores sorted `[{"key": "<base64>", "value": "<base64>"}]` entries so arbitrary binary keys round-trip without UTF-8 replacement; legacy JSON object maps remain readable on load.

### `MegaPool` (`megapoolkv.go`), `BoltDbShim` (`shims.go`), `SQLiteKV` (`sqlite.go`), `nuDbShim` (`shims.go`), `PudgeShim` (`shims.go`), `S3Shim` (`shims.go`)
- External/pool adapters implementing `KvLike`. `BoltDbShim` copies values inside `View` transactions and propagates transaction errors. `SQLiteKV` matches prefixes as literal bytes without SQL `LIKE` wildcards. `nuDbShim` reports `nudb.ErrKeyExists` on duplicate-key writes.

## Composite Managers

### `Linelsm` (`linelsm.go`)
- 4-tier LSM manager storing user data under `"d:<key>"` and tombstones under `"t:<key>"`, with active store IDs persisted atomically in `metadata.json`.
- Lookups, `Keys()`, and `MapFunc()` resolve tiers newest-first and strip internal prefixes. Tier merges remove superseded opposite markers in the destination tier.

### `TreeLSM` (`treelsm.go`) & `StarLSM` (`starlsm.go`)
- Hash-partitioned recursive managers that split into 16 hex child stores (`substore_<hex>` in `TreeLSM`, `<hex>` in `StarLSM`) once size thresholds are exceeded.
- Once split (`isReadOnly = true`), lookups, deletes, and `Keys()` route authoritatively to child stores without falling back to stale pre-split ancestor copies.

### `EnsembleKv` (`ensemble.go`)
- Hash-shards keys across `N` independent substores under `<directory>/<generation>/<0..N-1>` with metadata in `metadata.json` and per-shard mutex serialization (`runInSubstore` / `runInSubstoreWithErr`).
- `ConcurrentCompact()` compacts one shard at a time into `<shard>.compacting` while foreground `Put`/`Delete` operations dual-write and mark touched keys under the shard lock so concurrent updates and deletions are never overwritten or resurrected by background copying. Validated replacements swap via `<shard>.old` with automatic rollback on error and startup recovery on reopen.

## CLI & Website Distribution (`tool/`, `website/`, `release-website.xsh`, `test-website.xsh`)

- `ensemblekv-tool` (`./tool`): Standalone CLI opening `ensemble`, `tree`, `star`, `line`, `extent`, `bolt`, `sqlite`, or `json` stores (`-dir`, `-type`, `-base`) to write values (`-key` / `-keyhex`, `-value` / `-value-file`) or inspect and dump retained revisions (`KeyHistory`, `-output`).
- `release-website.xsh`: Exports `HEAD` source (`ensemblekv-v0.2.0-source.tar.gz`) and builds static `CGO_ENABLED=0` `ensemblekv-tool` release archives under `website/` for macOS Universal 2 (`arm64` + `amd64`, ad-hoc codesigned), Linux `amd64`, and Linux `arm64`.
- `website/index.html` & `website/install.sh`: Static datasheet and POSIX `/bin/sh` SHA-256-verifying installer published at `https://ensemblekv.graubl.com/` (and `https://graubl.com/ensemblekv/`).
- `test-website.xsh`: Verifies both prebuilt and `ENSEMBLEKV_FROM_SOURCE=1` installation paths of `website/install.sh` and tests multi-revision write + `KeyHistory` extraction with the installed `ensemblekv-tool` binary.
