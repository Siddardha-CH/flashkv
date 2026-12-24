# FlashKV

[![CI](https://github.com/sidhvik17/flashkv/actions/workflows/ci.yml/badge.svg)](https://github.com/sidhvik17/flashkv/actions/workflows/ci.yml)

**An embedded, persistent key-value storage engine built from first principles in pure Java — zero dependencies.**

FlashKV is a from-scratch implementation of the **Log-Structured Merge-tree (LSM-tree)** — the storage architecture that powers RocksDB, LevelDB, Apache Cassandra, ScyllaDB, HBase, and InfluxDB. Every data structure inside is hand-rolled: no `TreeMap`, no `LinkedHashMap`, no libraries. Just the algorithms, implemented carefully, tested, and benchmarked.

```
writes       :  ~40,000 ops/s   p50 9.1 µs    p99 56.8 µs
random reads :  ~44,000 ops/s   p50 18.4 µs   p99 75.4 µs
read misses  : ~200,000 ops/s   (bloom filters reject absent keys without touching disk)
```
*(100,000 ops, 100-byte values, WAL flushed to the OS on every write, single thread, consumer laptop)*

---

## The real-world problem

Databases face a fundamental tension: **disks are fast at sequential writes and slow at random writes**. A B-tree (classic SQL storage) updates pages in place — random I/O on every insert. Write-heavy workloads (event logs, message queues, IoT telemetry, session stores, metrics) crumble under that.

The LSM-tree resolves the tension by **never modifying data in place**:

1. Writes go to an append-only log (sequential) and a sorted in-memory buffer.
2. The buffer periodically flushes to disk as an immutable sorted file.
3. A background merge process compacts files, discarding overwritten and deleted data.

Every write the engine ever performs is sequential. That is why Cassandra can ingest millions of events per second, and it is exactly what FlashKV implements end to end.

## Architecture

```
                     WRITE PATH                                READ PATH
                     ──────────                                ─────────
 put(k,v) ──► ① Write-Ahead Log (CRC32 records)       get(k) ──► ① LRU cache ── hit? return
                     │  (crash recovery)                            │ miss
                     ▼                                              ▼
              ② Skip-list memtable  ◄───────────────────── ② memtable lookup
                     │  (sorted, O(log n))                          │ miss
                     │ full?                                        ▼
                     ▼                                     ③ SSTables, newest → oldest:
              ③ flush: immutable SSTable                        bloom filter  ── "definitely absent"? skip file
                 [data | sparse index | bloom | footer]          sparse index ── binary search
                     │ ≥ 4 tables?                               block scan   ── ≤ 16 entries
                     ▼
              ④ compaction: k-way heap merge
                 (newest wins, tombstones dropped)
```

**Deletes** write a *tombstone* — a marker that shadows older versions of the key across every layer until compaction physically removes both.

## Data structures & algorithms implemented from scratch

| Component | Structure / algorithm | Complexity | Why it exists |
|---|---|---|---|
| Memtable | **Skip list** (probabilistic, 16 levels, P=0.5) | O(log n) insert/lookup, sorted iteration for free | Writes buffer in sorted order so a flush is a single sequential stream |
| Per-table membership | **Bloom filter** (Murmur3 + Kirsch-Mitzenmacher double hashing, 10 bits/key, k=7) | O(k), <1% false positives, zero false negatives | A read skips entire files without any I/O — the 5× speedup on misses in the benchmark |
| Hashing | **MurmurHash3 (x86_32)** | O(len) | Uniform bit distribution for the bloom filter |
| SSTable lookup | **Sparse index + binary search** | O(log n/16) + ≤16-entry scan | Index one key per block: tiny memory footprint, near-direct disk access |
| Compaction & scans | **K-way merge with min-heap** | O(N log k) | Merges k sorted runs; recency ordering makes newest version win and lets tombstones shadow older data |
| Read cache | **Hand-rolled LRU** (HashMap + intrusive doubly linked list, sentinels) | O(1) get/put/evict | Hot keys never touch the memtable or disk |
| Durability | **Write-ahead log** with CRC32-framed records | O(1) append | Crash mid-write? Replay restores every record before the torn one and stops there |
| Range scans | **Merge iterators** across all layers | O(result · log k) | One sorted, deduplicated view over memtable + every SSTable |

## Crash safety (tested, not claimed)

- Every mutation hits the WAL **before** the memtable; the test suite simulates a crash (handles dropped, no flush) and verifies puts *and* deletes survive reopen via WAL replay.
- WAL records are CRC32-framed; a torn write at the tail is detected and skipped — verified by a test that appends a garbage half-record.
- SSTables are fsync'd before the WAL covering them is discarded; the ordering is what makes the handoff safe.
- A LevelDB-style `LOCK` file (OS-level exclusive lock) prevents two engine instances from corrupting one directory.

Known limits:

- The WAL is handed to the operating system on every write but not fsync'd. A killed process keeps its writes; a power cut can lose the latest ones.
- Open crash-recovery bugs are listed under the [bug label](https://github.com/sidhvik17/flashkv/issues?q=is%3Aissue+is%3Aopen+label%3Abug). Do not store data here that you cannot lose.

## SSTable file format

```
┌────────────────────────────────────────────┐
│ data block:   [keyLen][key][valLen][val]…  │  valLen == -1 → tombstone
│ index block:  every 16th key + offset      │
│ bloom block:  serialized filter            │
│ footer:       indexOffset · bloomOffset ·  │
│               entryCount · magic           │
└────────────────────────────────────────────┘
```

A reader loads only the sparse index (every 16th key) and the bloom filter into memory; data stays on disk until a lookup proves it is needed.

## Build & run

Requires JDK 21+. No dependencies, no build tool needed:

```bash
# compile
javac -d out $(find src -name '*.java')

# compile in Windows PowerShell
javac -d out (Get-ChildItem src -Recurse -Filter *.java).FullName

# run the test suite (skip list, bloom filter, LRU, WAL, SSTable, engine + crash recovery + locking, REPL)
java -cp out com.sidhvik.flashkv.test.TestRunner

# run the benchmark
java -cp out com.sidhvik.flashkv.bench.Benchmark 100000

# print command-line usage without opening a store
java -cp out com.sidhvik.flashkv.cli.FlashKV --help

# interactive REPL
java -cp out com.sidhvik.flashkv.cli.FlashKV mydata
> put user:1 Sidhvik
> get user:1
Sidhvik
> scan a z
> stats
```

Maven users: `mvn package` produces a runnable jar. It does not run the tests; use the command above.

## Engine configuration

`LSMEngine.open(dir)` uses the defaults below. To change them, pass an `LSMEngine.Config` to `LSMEngine.open(dir, config)`. A null config or any setting below 1 causes `open` to throw `IllegalArgumentException` before creating the store directory.

| Setting | Default | Unit | Larger values | Smaller values |
|---|---:|---|---|---|
| `memtableFlushBytes` | 1,048,576 (1 MiB) | bytes | Buffer more data in memory and flush less often | Use less memory and flush more often |
| `compactionThreshold` | 4 | SSTables | Merge less often, leaving more tables for reads to check | Merge more often. At 1, every flush compacts the store to at most one table |
| `cacheCapacity` | 10,000 | entries | Keep more keys in memory and reduce cache misses | Use less memory and evict entries sooner |

For large byte counts, use a `long` literal. For example, `4L << 30` gives 4 GiB, while `4 << 30` overflows to zero before assignment.

## Design decisions & trade-offs

- **Durability vs. throughput** — the WAL is flushed to the OS on every write, without fsync or batching. Surviving a power cut needs an fsync per write, and group commit to pay for it.
- **Size-tiered, full compaction** — merging *all* tables at once is when dropping tombstones is provably safe (no older layer can resurrect a deleted key). Leveled compaction (RocksDB-style) trades this simplicity for lower space amplification.
- **Coarse-grained locking** — one lock on the engine. Correct and simple; the production path is sharded memtables + immutable-memtable handoff + background compaction threads.
- **Sparse index granularity (16)** — classic space/time knob: 16× less index memory for ≤16 extra entry reads per lookup.

## Roadmap

- Group-commit WAL batching (amortize the flush)
- Background compaction thread + immutable memtable handoff
- Leveled compaction with overlapping-range selection
- Snapshots / MVCC via sequence-number versioning
- Block compression (LZ4) and block-level CRC
- TCP server speaking a Redis-like protocol

## Project layout

```
src/main/java/com/sidhvik/flashkv/
  core/        Entry, SearchResult, KVStore API
  memtable/    SkipListMemtable
  filter/      BloomFilter, MurmurHash3
  cache/       LRUCache
  wal/         WriteAheadLog
  sstable/     SSTableWriter, SSTableReader
  compaction/  MergedIterator (k-way heap merge), Compactor
  engine/      LSMEngine — ties every layer together
  cli/         interactive REPL
  bench/       throughput/latency benchmark
src/test/java/ zero-dependency test suite
```

## Contributing

New contributors are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) has the setup and the rules, and the [open issues](https://github.com/sidhvik17/flashkv/issues) are marked by level.

## License

[MIT](LICENSE)
