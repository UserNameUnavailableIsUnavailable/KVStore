# Startup command file

The server takes a single required configuration-file path:

```sh
./build/applications/Debug/server --config configs/server.conf
# -c is also accepted
```

Individual settings are not command-line options. The file contains one
case-insensitive command per line:

```text
CONFIG SET PORT 6666
CONFIG SET MAXMEMORY-POLICY allkeys-lru
CONFIG SET MAX_ENTRIES 10000
CONFIG SET APPENDONLY YES
CONFIG SET APPENDFILENAME "data/append.aof"
CONFIG SET AOF_CHECKSUM YES
CONFIG SET DBFILENAME "data/dump.rdb"
CONFIG SET SAVE 60 100
SET greeting "hello world"
```

An empty file uses the defaults below. Blank lines and lines whose first
non-whitespace character is `#` are ignored. Arguments are separated by
whitespace; double quotes group text, including an empty argument, and a
backslash inside quotes escapes the next character. A backslash outside quotes
is literal. `#` after a command is an argument, not a trailing comment.
Unterminated quotes and escapes are errors. Paths are relative to the process
working directory, not the config file.

## Settings

`CONFIG SET name value` and the short form `CONFIG name value` are accepted in
the file. The last occurrence of a setting wins. These settings are startup-only;
`CONFIG` is not yet a network command in the basic server.

| Setting | Default | Meaning |
| --- | --- | --- |
| `BIND` | `127.0.0.1` | IPv4 or IPv6 listen address |
| `PORT` | `6666` | TCP port from 0 to 65535; 0 selects a free port |
| `MAXMEMORY-POLICY` | `noeviction` | `noeviction` or `allkeys-lru`; see below |
| `MAX_ENTRIES` | `0` | Maximum entries under `allkeys-lru`; 0 is unlimited |
| `MAX_REQUEST_BYTES` | `67108864` | Maximum request size; must be positive, and a command can never exceed the 16 KiB receive buffer |
| `APPENDONLY` | `NO` | `YES` enables the AOF |
| `APPENDFILENAME` (`AOF_FILE`) | `appendonly.aof` | AOF path when enabled; must not be empty |
| `AOF_CHECKSUM` | `YES` | Store and verify the committed prefix's CRC64 in separate AOF metadata |
| `DBFILENAME` (`RDB_FILE`) | `dump.rdb` | RDB path; `""` disables snapshots |
| `SAVE` | `60 100` | Save after both the interval in seconds and changed-command threshold are reached |
| `MULTIPLEXER` | `epoll` | `epoll` or `io_uring` |

`SAVE` accepts either two arguments (`CONFIG SET SAVE 60 100`) or one quoted
pair (`CONFIG SET SAVE "60 100"`). An interval of `0` or an empty value
(`CONFIG SET SAVE ""`) disables automatic snapshots. Setting an AOF filename does
not enable AOF; set `APPENDONLY YES` as well. Enabling checksums on an unchecked,
nonempty AOF generally requires migration; disabling checksums skips verification.
There is no persisted checksum-mode flag.

AOF acknowledgement waits for asynchronous write completion, not `fsync`.
A resident coroutine publishes metadata in later scheduler batches using two
reusable files and `renameat2(RENAME_EXCHANGE)`. A crash can lose acknowledged
commands newer than the published prefix. No synchronous acknowledgement option
exists yet. See [the AOF protocol](../pitfalls/aof.md).

`MAXMEMORY-POLICY` selects the store the server runs on. Under `noeviction`
(the default) the store keeps no order at all: every record is a single
allocation of its header, key and value, and `MAX_ENTRIES` is ignored even when
nonzero, so the store is unlimited. Under `allkeys-lru` each record also carries
the two links of an order list; GET and SET refresh recency, and a nonzero
`MAX_ENTRIES` evicts the least recently used key when a new key arrives at
capacity. With `allkeys-lru` and `MAX_ENTRIES 0`, recency is tracked but nothing
is evicted. Iteration order is least-recently-used first under `allkeys-lru` and
unordered under `noeviction`.

## Startup commands

The complete file is parsed and validated before the server loads persistence.
All `CONFIG` settings are applied first, even if they appear after another
command. The server then restores its AOF or RDB and executes the remaining
`SET`, `GET`, and `DEL` commands in file order before serving clients. Replies
are discarded. Startup writes use the same execution and AOF path as network
writes and therefore run again on every restart.

An unreadable file, invalid setting, malformed command, or unsupported command
stops startup. Errors in a command name the file and line. Validation happens
before any startup commands write to the AOF, although a later disk failure can
still leave earlier successful writes in it.

Legacy replication commands and settings are not implemented in the basic
server. The old replication launch scripts and `master.conf`/`slave.conf` are
not compatible with this build; use [server.conf](../configs/server.conf).
