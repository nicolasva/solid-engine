# Partitions of a data directory

A key always goes to the same shard, and nothing can change that today: a shard that receives too much work keeps it. A later version will be able to move part of the keys of one shard to another. The unit that will move is the **partition**.

**This version moves nothing.** It only prepares a data directory, when you ask for it. Without the command of this page, it writes the same files as 1.3.0, byte for byte, and each version opens the directories of the other.

> **There is no way back.** Once a directory is divided into partitions, 1.3.0 and every older version refuse it. The only return is a copy made before, and what happened after the copy is lost.

## What a partition is

`partition = hash(channel, partition key) mod (256 × number of shards)`, with the hash that already chooses the shard. A job without a key uses its identifier. The partition belongs to the shard `partition mod number of shards`, which is the shard that the key already had.

All the jobs of one channel and one key are in the same partition, which is never split: a single key that is too heavy for a shard stays too heavy.

## Divide a directory

1. Run this version on the directory first, as long as you need to be sure that you will not go back.
2. Stop the server in order: SIGTERM, then exit code 0 ([DURABILITY.md](DURABILITY.md#stopping-the-server)). The command refuses a directory in use.
3. Look, without changing anything. Give the command with the same system account and the same `SOLID_ENGINE_*` variables as the server: it reads every shard as a start would do, and the files that it writes must be readable by the server.

   ```sh
   solid-engine-server --config solid-engine.toml --activate-partitions
   ```

   ```text
   data can be divided into 1024 partitions. Nothing has been changed.
   This cannot be undone: solid-engine 1.3.0 and older will refuse the directory, and the only way back is a copy made before.
   Leave the engine stopped, copy the whole directory, then add: --copy <directory of the copy>
   shard 0: 124 job(s) and 0 trace(s) have no partition; they stay in this shard until they end.
   ```

4. Copy the whole directory (`cp -R data /backup/data`), then run `sync`: the command reads the copy but does not force it to the disk, and a power cut would lose what is still in memory. **Test this copy**: start the older version on a second copy of it, on a machine that no producer and no worker can reach, and check that the jobs are there. Do not start any server on the first copy.
5. Divide the directory. The command compares the copy with it, byte for byte, and refuses if anything differs or is missing:

   ```sh
   solid-engine-server --config solid-engine.toml --activate-partitions --copy /backup/data
   ```

   ```text
   data is now divided into 1024 partitions. Keep /backup/data: solid-engine 1.3.0 and older can only read this copy.
   ```

6. Start the server. Its first line is `data: 1024 partitions`.
7. Keep the copy for as long as you may need to go back.

No start of the server divides a directory, and none finishes a command that was interrupted.

## What changes

| | |
|---|---|
| `ROUTES` | New file of 24 bytes: number of shards and of partitions. It never changes in this version |
| `META` | One more line: `requires=routes-1` |
| Existing journal and snapshots | Nothing: no job is converted or moved |
| New records and snapshots | Each job is written with its partition: 4 more bytes |
| Incarnation | Every start gives the same incarnation to all the shards |
| 1.3.0 and older | Refused before anything is read: `META mismatch (… requires=routes-1 …)`. They change nothing in the directory |
| Protocol and SDKs | Nothing |
| `SOLID_ENGINE_SPSC`, `SOLID_ENGINE_REACTOR_DIRECT`, `SOLID_ENGINE_WAL_CAPACITY_BYTES` | The server refuses to start with them: a later move of a partition would not cover these experimental modes |

As before, the number of shards of a directory cannot change. The `memory` mode has no directory, so nothing to divide.

## Jobs created before the division

The journal never contained their key, so their partition is not known. They are served like the others, and a push with the identifier of one of them is still a duplicate. But **as long as one of them remains in a shard, no partition will be able to leave this shard**. Each start says how many remain, traces of finished jobs included:

```text
shard 0: 124 job(s) and 0 trace(s) older than the activation, for 60 s at least
```

The trace of a finished job stays for `jobs.completed_retention_ms` (1 minute by default), the one of a dead job for `jobs.dead_retention_ms` (7 days). A job scheduled in one month stays one month, then its retention. If you expect to need the moves one day, divide the directory early.

## Interrupted command, refused start

A signal or a power cut during the command leaves one of two states, never a third one:

- **not divided**: every version opens the directory. If no server has written in it since, give the same command again with the same copy; otherwise make a new copy. The next start says `the activation of the partitions did not finish, the directory is used without them`;
- **divided**: the command answers `data is already divided into 1024 partitions.`

When `META` requires `ROUTES` and this file is missing, damaged or written for another number of shards, the start is refused. Nothing rebuilds the file. Take it from any copy of the same directory made after the division.

| Answer of the command | Meaning |
|---|---|
| `durability = memory: there is no directory to activate` | Nothing to do in this mode |
| `one shard: its partitions could never move` | A directory of one shard cannot be divided |
| `data directory is locked by another process` | The server is running: stop it |
| `no engine has used it`, `no engine has completed a start in it` | New or unfinished directory: start the server once, stop it, try again |
| `… is not a copy of …: <file>: missing`, `different content`, `only in the copy`, `same file, not a copy` | The copy is old, incomplete, or shares its files with the directory (links). Make a new one |
| `ROUTES already exists with another content` | Unknown file: it is kept, nothing is changed |

## Going back to the copy

1. Stop the server for good, then every worker and every producer.
2. Move the divided directory away, and put a copy of the copy in its place.
3. Follow the rules of the restored backups, from rule 4 ([DURABILITY.md](DURABILITY.md#copies-clones-and-restored-backups)): the old reservations and tokens must not become valid again, the jobs pushed after the copy are missing, and the jobs finished after it will be executed again.
4. Start the older version.
