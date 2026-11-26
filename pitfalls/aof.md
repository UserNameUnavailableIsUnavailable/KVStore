# AOF format

- `aof.dat`: raw RESP write commands, without a header or checksum footer.
- `aof.metadata.dat`: the published committed prefix.
- `aof.metadata.dat.spare`: the reusable inactive metadata file.

AOF metadata:

```
CHECKSUM <8 bytes, big endian, Redis CRC64 of the committed prefix>
SIZE     <8 bytes, big endian, committed byte length>
```

These are two binary integers (16 bytes total), not literal field names.
There is no START field. With `AOF_CHECKSUM NO`, CHECKSUM is zero and recovery
skips checksum verification. There is no checksum-mode flag in the file.

## Writes and deferred publication

```cpp
co_await aof.Write(command, completed_size);
// After the complete write succeeds, advance the shared size and CRC.
// The command can now update memory and reply; metadata may still lag.
```

Command execution is serialized across AOF write suspension so offsets, store
mutations, eviction records, and the shared size/checksum remain ordered.
The size and checksum always describe the same contiguous completed prefix.

A resident coroutine is notified when that pair changes. It runs in a later
scheduler batch, at most once per batch, and parks when clean. Multiple completed
writes can share a publication; serial workloads may still publish once per write.
There is no timer or fixed wall-clock loss bound.

The flusher snapshots the pair and:

1. `fsync`s the AOF.
2. Writes all 16 metadata bytes to the spare file and fixes its length.
3. `fsync`s the spare.
4. Exchanges active and spare names with `renameat2(RENAME_EXCHANGE)`.
5. Swaps the open descriptor roles and `fsync`s the directory.

Both metadata files exist before exchange; no temporary file is allocated for
each publication. The filesystem must support atomic exchange; an unsupported
exchange is an error, not a fallback to two non-atomic renames. No mmap is used.
The metadata writes and syncs are currently blocking on the scheduler thread.

Acknowledgement is **not a durability barrier**. A crash may lose acknowledged
commands whose prefix has not been published, or may preserve an unacknowledged
command. A synchronous acknowledgement option is not implemented.

Any append or publication failure stops further command execution. A failure
after exchange but before directory sync leaves publication uncertain, so neither
metadata file is reused afterwards. A healthy shutdown flushes pending metadata.

## Recovery and initialization

Only the active metadata name is authoritative; never choose the spare merely
because it has a larger size. Validate the size against the AOF, verify the
optional checksum, and replay precisely that prefix. An uncommitted tail is
truncated before reopening the asynchronous file stream.

With checksums disabled, RESP framing is still validated but arbitrary payload
corruption is not detected. Enabling checksums on an unchecked nonempty AOF
generally requires migration; disabling them skips the stored checksum.

A newly enabled AOF is seeded from the RDB. An `.initializing` marker protects
interrupted seeding; the seed is published before removing that marker.
Legacy `NBKVAOF1` header/footer files are rejected without modification.