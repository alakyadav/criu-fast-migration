# Fast Live Container Migration in CRIU (`criu-fast-migration`)

This repository contains experimental C implementations (2020–2021) exploring **inline compression, hashless set-associative deduplication, VCDIFF delta encoding, and multi-socket parallel page streaming** inside [CRIU](https://criu.org/) (`criu dump` / `criu pre-dump` / `criu page-server`) to accelerate diskless (`tmpfs`-backed) live container migration.

All experimental branches are built on top of unmodified upstream CRIU (`criu-dev` @ `90bc4590`, July 2020, post-`v3.14`). Upstream CRIU's original README is preserved in [`README.criu.md`](./README.criu.md), and all modifications remain under CRIU's [GPLv2 license](./COPYING).

---

## Motivation

In diskless live container migration (`runc checkpoint --page-server` streaming directly into a destination `tmpfs` mount across iterative `pre-dump` rounds and a final stop-and-copy checkpoint), migration latency and container downtime are bottlenecked by two factors:

1. **Zero-copy `splice()` rigidity:** Vanilla CRIU splices seized pages directly from the parasite's kernel `page_pipe` into a single TCP socket, preventing inline compression, deduplication, or delta encoding in userspace.
2. **Single-thread / single-socket saturation:** A single TCP connection and serial `page-server` receive loop leave multi-core CPUs and high-bandwidth NICs underutilized, or stall behind single-core compression overhead.

This work decouples pagemap metadata delivery from page payload streaming and systematically evaluates four inline data-reduction designs culminating in a **multi-threaded, multi-socket out-of-order transport and reassembly protocol**.

---

## Branch Guide & Diffs vs. Upstream CRIU

Each milestone lives on its own clean branch directly off [`criu-dev`](https://github.com/alakyadav/criu-fast-migration/tree/criu-dev) (`90bc4590`), so every diff view below shows strictly the feature changes:

| Branch | Date | Diff Size | Summary | Inspect |
| :--- | :---: | :---: | :--- | :---: |
| [`criu-tags`](https://github.com/alakyadav/criu-fast-migration/tree/criu-tags) | Mar 2021 | `+39 / -2` (6 files) | Fine-grained `pr_info` phase timing markers across pagemap generation, `page_pipe` draining, `shmem`, and `page-xfer`. | [Diff](https://github.com/alakyadav/criu-fast-migration/compare/criu-dev...criu-tags) |
| [`page-skip`](https://github.com/alakyadav/criu-fast-migration/tree/page-skip) | Mar 2021 | `+1,149 / -36` (9 files) | Userspace `page_pipe` extraction, split metadata (`PS_IOV_COMP`) / payload (`PS_PIPE_SZ`) framing, and streaming `zlib` (`deflate`/`inflate`) across `pre-dump` & `dump`. | [Diff](https://github.com/alakyadav/criu-fast-migration/compare/criu-dev...page-skip) |
| [`lz4_tcp_buf`](https://github.com/alakyadav/criu-fast-migration/tree/lz4_tcp_buf) | Jan 2021 | `+1,094 / -38` (10 files) | Replaces `zlib` with fast `LZ4F` frame streaming and tunes `page-server` `SO_RCVBUF` to `6 MiB` to eliminate receiver window stalls during `tmpfs` flushes. | [Diff](https://github.com/alakyadav/criu-fast-migration/compare/criu-dev...lz4_tcp_buf) |
| [`lz4_comp`](https://github.com/alakyadav/criu-fast-migration/tree/lz4_comp) | Mar 2021 | `+1,210 / -40` (12 files) | Single-stream `LZ4F` (`256 KiB` linked blocks, autoflush) live page transfer across `pre-dump` and `dump` with compression ratio accounting. | [Diff](https://github.com/alakyadav/criu-fast-migration/compare/criu-dev...lz4_comp) |
| [`dedup`](https://github.com/alakyadav/criu-fast-migration/tree/dedup) | Apr 2021 | `+1,254 / -71` (12 files) | Hashless 2-way set-associative sub-page deduplication (`256` sets, `100 B` chunks) using strided byte pre-filtering, signed saturating eviction counters, and deterministic lockstep sender/receiver caches. | [Diff](https://github.com/alakyadav/criu-fast-migration/compare/criu-dev...dedup) |
| [`dedup_async`](https://github.com/alakyadav/criu-fast-migration/tree/dedup_async) | May 2021 | `+1,487 / -89` (14 files) | Dual-socket (`control` + `data`) asynchronous producer-consumer deduplication pipeline over contiguous `MAP_FIXED_NOREPLACE` virtual memory buffers. | [Diff](https://github.com/alakyadav/criu-fast-migration/compare/criu-dev...dedup_async) |
| [`lz4_mult`](https://github.com/alakyadav/criu-fast-migration/tree/lz4_mult) | Jun 2021 | `+1,719 / -128` (14 files) | **Multi-threaded, multi-socket `LZ4F` engine:** 1 control socket + 4 worker TCP streams compressing `4 MiB` super-blocks in parallel with a 1,000-slot sliding-window reorder buffer on `page-server`. | [Diff](https://github.com/alakyadav/criu-fast-migration/compare/criu-dev...lz4_mult) |
| [`delta_mult`](https://github.com/alakyadav/criu-fast-migration/tree/delta_mult) | Jun 2021 | `+3,225 / -129` (16 files) | **Multi-threaded, multi-socket `xdelta3` engine:** Pairs the 4-socket sliding-window reorder transport with `4 KiB` VCDIFF delta encoding (`XD3_NOCOMPRESS`) and per-thread lockstep reference page caches. | [Diff](https://github.com/alakyadav/criu-fast-migration/compare/criu-dev...delta_mult) |

---

## Architecture Highlights

### 1. Multi-Socket Out-of-Order Streaming & Reassembly (`lz4_mult` & `delta_mult`)

```mermaid
sequenceDiagram
    participant Main as "Dump Producer (criu/mem.c)"
    participant Enc as "4 Worker Threads (tid 0..3)"
    participant Recv as "4 Receiver Threads (ports 8889..8892)"
    participant Win as "Sliding Reorder Window (output_bufs[1000])"
    participant Disk as "Sequential Writer (data_thread_write)"

    Note over Main,Disk: Control socket (port 8888) exchanges cache_info & sends PS_IOV_COMP pagemap upfront
    Main->>Enc: Drain page_pipe -> push [seq_no, len, payload] to stack_ready
    par Lock-Free Per-Thread TCP Data Streams
        Enc->>Recv: Encode chunk + send() on threads_sockets[tid]
    end
    Recv->>Win: Decode chunk & place at seq_idx(seq_no) within [min_seq, max_seq]
    Win->>Disk: Drain contiguous valid==1 slots in strict seq_no order to pages-%d.img
```

- **Separated Control & Data Planes:** During `PS_IOV_OPEN2` on the primary control port (`8888`), the dump side negotiates `struct cache_info` (`idx_len`, `bound`, `page_len`, `n_threads`) and sends pagemap descriptors (`PS_IOV_COMP`). Four dedicated TCP connections (`8889`–`8892`) carry encoded chunks without socket lock contention.
- **Bounded Producer-Consumer Queues:** On the source node (`criu/mem.c` / `criu/cr-dump.c`), the producer reads seized pages from `page_pipe` into `input_bufs`, assigns a 32-bit monotonic `seq_no`, and dispatches work across `n_threads` encoder pthreads via `stack_ready` / `stack_done` and POSIX semaphores (`s_prod`, `s_cons`).
- **Sliding-Window Reorder Buffer:** Because chunks arrive out of order across the 4 independent TCP streams, `page-server` (`criu/page-xfer.c`) decodes incoming blocks into a `1,000`-slot ring buffer (`output_bufs`) bounded by `[min_seq, max_seq]`, while a dedicated writer thread (`data_thread_write`) flushes contiguous ready blocks sequentially into `pages-%d.img`.

### 2. Per-Stream Lockstep Reference Caches for Parallel Delta Encoding (`delta_mult`)
Global shared reference caches introduce cross-thread locking and subtle ordering races when network packets reorder across sockets. `delta_mult` avoids both:
- Each encoder thread `tid` owns a private direct-mapped `4 KiB` reference page cache (`del_caches[tid]`, indexed by the page's leading `idx_len` bytes) and transmits **exclusively** to receiver thread `tid` over FIFO TCP connection `tid`.
- Consequently, `del_caches[tid]` on the sender and `del_caches[tid]` on the receiver observe the exact same per-thread page subsequence in FIFO order — requiring **zero cross-thread cache locks** and **zero dictionary sync packets** — while decoded `4 KiB` pages are reordered globally by `seq_no` in `output_bufs`.
- Every `bound = 15` delta encodes against a cached slot (`xd3_encode_memory` / `xd3_decode_memory`), the encoder refreshes the base page by sending a raw `4 KiB` page (`count = 0`), bounding delta drift as memory mutates.

### 3. Hashless Set-Associative Deduplication (`dedup` & `dedup_async`)
- Avoids SHA-1/MD5 CPU bottlenecks by indexing a `256`-set, `2`-way cache directly via prefix bytes and filtering candidates with strided single-byte comparisons (`compare_partial`) prior to `memcmp`.
- Uses **signed saturating counters (`[-5, +5]`)** on each cache way so one-off scan traffic ages lines gradually rather than immediately evicting hot repeating patterns.
- Maintains identical deterministic eviction state on dump and `page-server`, emitting 4-byte `[0x00, way, set]` tokens on hits and byte-stuffed literals (`[0x00, 0xFF]`) when raw chunks begin with `0x00`.

---

## Primary Modified Files

Across the experimental branches, changes are concentrated in:
- `criu/mem.c` & `criu/cr-dump.c` — `page_pipe` extraction, producer loop, encoder worker threads (`delta_thread`), and iterative `pre-dump` integration.
- `criu/page-xfer.c` & `criu/include/page-xfer.h` — Extended `page-server` wire protocol (`PS_IOV_COMP`, `PS_PIPE_SZ`, `PS_END_COMP`), multi-port server/client setup, receiver worker pool (`data_thread_recv`), and sliding-window writer (`data_thread_write`).
- `criu/crtools.c` & `criu/include/mem.h` — Tunable compression, cache geometry, and thread-pool parameters.
- `criu/util.c` — Port-offset TCP client helper and socket receive buffer tuning.

---

## License

Like upstream CRIU, this code is licensed under the **GNU General Public License v2.0** (see [`COPYING`](./COPYING)). `xdelta3` headers (`criu/include/xdelta3.h`, on `delta_mult`) are Copyright (C) Joshua MacDonald under the Apache License 2.0.
