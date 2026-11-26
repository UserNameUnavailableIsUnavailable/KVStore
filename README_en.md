# KVStore

**English** | [中文](README.md)

## Basic server rewrite

The default build now contains only the new `nbkv` server. Legacy replication,
runtime configuration commands, storage policies, and examples remain in the
repository but are not built. The historical descriptions below do not apply to
this server.

```sh
export VCPKG_ROOT=/path/to/vcpkg
cmake --preset Default
cmake --build build --config Debug
ctest --test-dir build -C Debug --output-on-failure
./build/applications/Debug/server --config configs/server.conf
redis-cli -p 6666 SET key value
redis-cli -p 6666 GET key
redis-cli -p 6666 DEL key
```

Linux, C++20, pkg-config, NBIO, CLI11, spdlog, CRCpp, jemalloc and (for tests)
GoogleTest are required. The existing vcpkg manifest supplies the library
dependencies. The server executable links jemalloc by default; `LD_PRELOAD` is
not needed.

### Services

- [Server](include/server/server.hpp) owns the services; each service holds a
  `Server&`. All operations run on one NBIO event-loop thread.
- [StoreService](include/server/store.hpp) stores binary-safe string keys/values
  on one of two policies. A record is one allocation: a header followed by the
  key and value bytes, and the hash buckets chain records directly, so a lookup
  is two dependent memory accesses and the key comparison and value read share
  the line the bucket brought in. `CONFIG SET MAXMEMORY-POLICY` picks the policy:
  `noeviction` (the default) keeps no order, adds no links to a record, is
  unlimited and ignores `MAX_ENTRIES`; `allkeys-lru` appends two order links to
  each record, `GET` and `SET` refresh recency, and a nonzero `MAX_ENTRIES`
  evicts the least recently used key when a new key arrives at capacity
  (`MAX_ENTRIES 0` tracks recency without evicting). Iteration is least recently
  used first under `allkeys-lru` and unordered under `noeviction`.
- [Session](include/server/session.hpp) owns each accepted connection and RESP
  decoder. NBIO coroutine APIs handle partial reads/writes and buffered pipelined requests.
- [ExecuteService](include/server/execute.hpp) accepts nonempty arrays of non-null
  strings, validates ASCII case-insensitive `SET key value`, `GET key`, and
  `DEL key [key ...]`, and coordinates storage and backup. It borrows decoded
  arguments during execution; keys and values retain their original bytes. Other commands,
  inline commands, TTL and SET options are intentionally not implemented.
- [BackupService](include/server/backup.hpp) loads at startup, logs mutations,
  and saves snapshots. AOF appends use NBIO asynchronous explicit-offset writes;
  metadata publication, syncs, and snapshots currently block the loop.
- [Configuration](Documentation/CONFIG.md) is a file of Redis-style commands.
  Settings are applied first; startup SET/GET/DEL commands run after recovery and
  before clients are served. Only the config-file path is accepted on the command line.

Commands are parsed by [CommandParser](include/resp/command_parser.hpp) straight
out of the session's 16 KiB receive buffer: a command is one nonempty array of
non-null bulk strings, and its words are views into that buffer, so receiving and
executing a command copies and allocates nothing. A parse reports complete with
the command's length, incomplete (the bytes so far are parsed again once more
arrive), or invalid; the parser holds no state between calls, which is what lets
the session move a partial command to the front of its buffer. A command that
does not fit the buffer closes the connection with
`ERR request exceeds byte limit`; `CONFIG SET MAX_REQUEST_BYTES` can only lower
that limit. `resp::Decoder`, which keeps a cursor across calls and builds a full
RESP object, is used where messages are not commands: AOF replay and snapshots.
Replies use simple strings/errors, bulk strings (including null), or integers.
The encoder also accepts a caller-owned writable span, returning the bytes written
or zero if it is too small; an undersized buffer may contain a partial encoding.
Invalid objects still throw, and the destination must not overlap object data.

Each session executes buffered requests in order and encodes replies directly into
its output buffer. A per-session coroutine asynchronously flushes the buffer, while
the session may continue processing into a second buffer. The producer waits when
that buffer reaches the **64 KiB soft limit**; a complete reply may exceed it.
Short sends are completed before later buffered replies, preserving reply order.
The flusher can send pending replies while the session awaits more input. Normal
command errors do not stop subsequent commands. AOF commands await their individual
writes, while a resident coroutine coalesces metadata publication.
Other sessions may run during a flush; a pipeline is not a transaction.
Send errors or zero-progress sends log a warning and stop only that session, without
throwing a send-error exception or retrying the failed flush. `Session::Send` returns
`false` on these failures and `true` once the whole reply has been sent.

### Persistence

AOF is disabled unless the file contains `CONFIG SET APPENDONLY YES`. It contains
raw RESP write commands, without a header or footer. A separate metadata file
inserts `.metadata` before the AOF extension: `append.aof` uses `append.metadata.aof`.
Its 16 bytes are an eight-byte big-endian Redis CRC64 followed by an eight-byte
big-endian committed size. `CONFIG SET AOF_CHECKSUM NO` stores zero for the CRC
and skips checksum verification. No checksum-mode flag is stored.

Each command awaits its explicit-offset `FileStreamService::Write` before
updating memory and replying, but **does not wait for durability**. A resident
coroutine publishes the latest completed size/checksum in a later scheduler batch,
at most once per batch, and sleeps when clean. It syncs the AOF, writes and syncs
the reusable `.spare` metadata file, atomically exchanges the two metadata names
with `renameat2(RENAME_EXCHANGE)`, and syncs their directory. No mmap is used.
These publication operations currently block the scheduler thread.
Publication can coalesce completed writes; serialized workloads may still sync
once per write. A synchronous acknowledgement option is not implemented.
When AOF is disabled, write commands do not construct AOF records.

LRU eviction is logged as an explicit `DEL` before the corresponding `SET`.
Replay uses an unlimited temporary store, applies the current cap only at the
end if LRU is enabled, and logs any resulting extra evictions. Surviving keys are preserved
across restarts; read-only LRU touches themselves are not persisted.
An existing AOF is authoritative. Otherwise, startup reads the RDB and seeds
a newly enabled AOF from it. Invalid files never partially replace the store.
The AOF is exclusively locked against a second cooperating writer.
Recovery validates and replays only the active metadata's committed prefix,
then truncates any uncommitted tail. An initialization marker makes interrupted
RDB-to-AOF seeding recoverable. Legacy `NBKVAOF1` files are rejected without
modification. See [the AOF protocol](pitfalls/aof.md) for the exact publication
and recovery rules.

Until the installed NBIO package contains the explicit-offset API, configure
with `-DNBIO_SOURCE_DIR=/path/to/NBIO` to build against that checkout.

Snapshots retain the previous Redis-compatible `REDIS0006` format and Redis
CRC64 trailer. Saving syncs a temporary file, renames it, and syncs the directory.
The loader supports the previous writer's raw string records and metadata;
other Redis RDB versions/encodings and live TTL records are rejected, not
silently converted. Redis's own `redis-check-rdb` is exercised when installed.

RDB defaults to `dump.rdb`; `CONFIG SET DBFILENAME ""` disables it. Automatic
saves require both the interval and changed-command threshold in
`CONFIG SET SAVE 60 100`. Interval `0` disables automatic saves. SIGINT/SIGTERM stop
accepting, cancel sessions, flush pending AOF metadata on a healthy shutdown,
and save a final RDB if enabled. Shutdown signals
are polled once per second, independently of NBIO's signal-wait implementation.

A crash can lose **acknowledged commands** newer than the published prefix;
there is no fixed time bound on that window. Unacknowledged writes may also
survive. Without checksums, validly framed payload corruption can be undetectable.
Append failures prevent the failed command's mutation and attempt an error reply.
Deferred publication failures may occur after mutation and acknowledgement; they
stop the server without saving a final RDB. An exchange followed by a failed
directory sync leaves an uncertain old-or-new publication, both valid prefixes.
There is no AOF compaction yet.

The server binds to `127.0.0.1` by default. It has no authentication or TLS;
do not expose it to an untrusted network.

## Historical implementation (not built)

A RESP-compatible key/value server written in C++20: clients speak TCP and RESP, nodes
speak RDMA to each other, data lives in a snapshot (RDB) and an append-only log (AOF), and
writes reach the replicas as they happen.

## Storage API

`Store::set(key, value)` inserts or updates an owned value and returns whether
the write was accepted. `Store::erase(key)` deletes a live key and returns
whether one was removed; deletion is no longer expressed by passing `nullopt`
to `set`. Empty values remain valid stored values.

`LRUStore` with `HashMap` accepts borrowed string views for SET and lookup.
`get_ref(key)` returns a pointer to the stored value, or `nullptr` for a missing
or expired key. Do not retain it across store mutations or coroutine suspension;
use `get(key)` when an owned copy is needed. The TCP fast path encodes borrowed
GET values into its output buffer before suspending, and keeps owning commands
for transactions, AOF writes, and writes with attached replicas.

## Build requirements

### System and toolchain

- **Operating system**: Linux (kernel version >= 5.2. 6.0 and higher are recommended for full io_uring features). The server, replication and the io_uring backend
  all sit behind `#if defined(__linux__)`; on other platforms only part of `NBIO`
  compiles.
- **CMake ≥ 3.20** (declared at the top of `CMakeLists.txt`; 4.2.3 on the development
  machine).
- **A C++20 compiler**: the code uses coroutines, ranges, designated initializers and
  concepts (Clang 21.1.8 on the development machine; GCC 11+ / Clang 14+ have what it
  needs).
- **Ninja** (optional — any CMake generator will do; 1.13.2 here).

### Linux development packages (required before configure)

RDMA libraries are resolved from the system via `pkg-config`
(not from vcpkg). Install the development packages first:

```bash
sudo apt-get update
sudo apt-get install -y rdma-core libibverbs-dev librdmacm-dev pkg-config
```

### vcpkg and third-party libraries

The project uses vcpkg in **manifest mode**: the dependencies are in `vcpkg.json`, the
installed tree is pinned to `vcpkg_installed/` inside the repository, and the triplet is
`x64-linux`. All a build needs is `VCPKG_ROOT` pointing at a local vcpkg — the top-level
`CMakeLists.txt` sets `CMAKE_TOOLCHAIN_FILE` from it, and CMake installs and builds
everything below by itself.

| Dependency | Used for |
| --- | --- |
| `cli11` | Command line parsing (`Server`, `Client`) |
| `spdlog` | Logging |
| `gtest` | Unit tests (`BUILD_TESTING`) |
| `benchmark` | Benchmarks (Google Benchmark) |
| `crcpp` | The CRC-64 that a snapshot file is validated against |
| `nlohmann-json` | JSON |
| `jemalloc` | Process allocator linked by default in the current server |

Linux system libraries resolved via `pkg-config` (must be installed before build):

| System package family | Used for |
| --- | --- |
| `librdmacm` + `libibverbs` (`librdmacm-dev`, `libibverbs-dev`) | RDMA replication and the wire tests |

The NBIO vcpkg port supplies its io_uring dependency. The `repld` write-log daemon
(its own `repld/` directory) additionally needs BPF-capable clang, libbpf
development files, and runtime BPF attachment privileges.

### RDMA hardware (only replication needs it)

Replication and the `RDMA*` tests need an RDMA device, real or in software (`siw`'s
`siw0`, address `192.168.0.201`, on the development machine). Without one the server still
runs stand-alone, and the **four RDMA wire tests skip by design**: they take the device's
address from `KVSTORE_RDMA_ADDRESS`, because that address cannot be derived portably.

## Building

### Project layout

- `include/`: headers for the reusable application dependencies.
- `source/`: dependency implementations, module build definitions, and tests.
- `applications/`: application entry points/facades and executable targets.
  `server.cpp` configures and launches the server implementation in `source/server/`.
- `repld/`: the standalone write-log capture daemon (uprobe program, capture,
  backlog, follower transport) built as its own `repld` executable.

The `server` executable is written to `build/applications/<config>/server` for
multi-configuration generators, or `build/applications/server` for single-configuration
generators. The launch scripts use the multi-configuration Release path.

On Linux, build the C++ write-log uprobe daemon with:

```bash
cmake --build build --config Release --target repld
./build/applications/Release/repld --help
```

`repld` probes the master's deliberate logical write-log function
and serves command-sequence-indexed SET/DEL records over TCP. This is a draft and
opt-in through the server's `--replication-daemon IPv4:port`; RDMA still supplies
full snapshots, and omitting that option retains legacy RDMA incremental sync.
Its listener and follower streams use NBIO coroutines, with
the master's `--multiplexer epoll|io_uring` selecting the daemon backend.
The master starts its sibling `repld` automatically (`--repld PATH` overrides it);
`--repld-manual` instead prints the `sudo repld ...` command and waits for it to be
started by hand, for hosts where only the daemon has BPF privileges.
and shares a mmap-backed `ReplicationInfo`. The master increments the replica
count before snapshots and cancels failed handoffs; `repld` inherits each count
without incrementing and decrements on follower detach. With AOF off, a zero
count skips write-log encoding. Unexpected daemon death stops the master explicitly.
The tuple hook and live-store fork share a non-suspending boundary. Replicas
buffer TCP commands while receiving the RDMA dump, acknowledge `FULLSYNCED`,
then replay that backlog. Failed repld admission rejects synchronization;
there is no implicit `INCREMENTAL` fallback.
Live BPF loading is not verified in the restricted development environment.
See the [write-log uprobe guide](docs/replication-uprobe.md)
for setup, recovery behavior, supported operations, and validation limits.

The historical broader journal proposal is retained in
[Ordered-effect replication with eBPF-assisted delivery](docs/replication-design.md).
It does not describe current replication guarantees.

```bash
export VCPKG_ROOT=/path/to/vcpkg     # required: the top-level CMakeLists reads it
cmake -S . -B build -G Ninja         # the first configure installs and builds the deps
cmake --build build                  # or one target: --target server
```

The `build/` in the repository is a Debug tree; add `-DCMAKE_BUILD_TYPE=Release` before
measuring anything.

Targets worth knowing:

| Target | What it is |
| --- | --- |
| `server` | The server facade in `applications/server.cpp` |
| `kvstore_memory` | Static library containing the memory pool and buffer implementations; linked transitively by the server and RESP targets |
| `NBIOTesting`, `ServerTesting` | The test executables |
| `Echo`, `Sleep`, `Grace`, `SystemSignalSvc`, `ScopedSystemSignalService`, `Condition` | NBIO examples |
| `RdmaEcho`, `RdmaAsyncEcho` | RDMA examples |
| `Tutorial_RdmaServer`, `Tutorial_RdmaClient` | The raw verbs example in `Tutorial/RDMA` |
| `RdmaFileBenchmark` | RDMA link throughput at the NBIO layer, needs `-DKVSTORE_BUILD_BENCHMARKS=ON` |

## Testing

```bash
ctest --test-dir build --output-on-failure     # everything; the four RDMA tests skip

export KVSTORE_RDMA_ADDRESS=192.168.0.201      # with a device, so they really run
ctest --test-dir build --output-on-failure
```

`KVSTORE_LOG_LEVEL=debug|info|warn` sets the log level; at `debug` the transfer logs every
packet and every credit.

## Running

```bash
# stand-alone
./build/applications/Release/server --port 8080

# a master and a replica on one machine
./build/applications/Release/server \
    --port 8080 --replication-port 8081 --replication-ip 192.168.0.201 --rdma-device siw0
./build/applications/Release/server --port 8082 --rdma-device siw0

# point the replica at the master with a RESP-compatible client
redis-cli -p 8082 SLAVEOF 192.168.0.201 8081
```

A server can also be driven entirely by a startup command file, in which every line is a
command — anything a connection may send, a file may say:

```bash
./build/applications/Release/server -c configs/master.conf
```

`configs/master.conf` (serves clients, and replicas on the RDMA device):

```
config port 8080
config replication_address 192.168.0.201 8081
config rdma_device siw0
config appendonly yes
```

`Application/replica.conf` (a replica serving clients, before it is told which master):

```
config port 8082
config rdma_device siw0
```

## Benchmarking

`benchmark/` contains benchmark scripts and results.

| Benchmark | Script | Results |
| --- | --- | --- |
| Throughput under `redis-benchmark`: multiplexer comparison, pipeline depth (against Redis), AOF, periodic backup | `benchmark/pipeline.sh` and friends | [`benchmark/RSP.md`](benchmark/RSP.md) |
| Memory: RSS and reuse across repeated insert/remove cycles, against no pooling, custom pooling and jemalloc | `benchmark/memory.py` | [`benchmark/memory.md`](benchmark/memory.md) |

## Documentation

- `Documentation/REPLICATION.md` — RDMA full and incremental synchronization
- `Documentation/CONFIG.md` — the startup command file and its startup settings
- `Documentation/RDMA.md`, `NBIO/Core/RDMA.md` — the RDMA backend and runtime
- `Documentation/PSYNC.md` — the server-to-server protocol; `Documentation/SLAVEOF.md` —
  the command a client sends to start it
- `DESIGN.md`, `PITFALLS.md` — design decisions and the traps hit on the way
