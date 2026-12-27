# Partitions of a data directory

A key always goes to the same shard: a shard that receives too much work keeps it. To move part of its keys to another shard, the data directory must first be divided into **partitions**, the unit that moves.

**The server has no command that moves a partition yet**, so dividing a directory brings nothing by itself today. The server divides a directory, when you ask for it, and it opens a directory whose partitions have moved ([Moves](#moves)). Without the command of this page, it writes the same files as 1.3.0, byte for byte, and each version opens the directories of the other.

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

4. Copy the whole directory: `cp -R data /backup/data`, where `/backup` exists, on another disk if you can, and `/backup/data` does not exist yet. **Test this copy** ([Backup and restore](#backup-and-restore)).
5. Check the copy, still without changing anything. The command compares it with the directory, byte for byte, and refuses if anything differs or is missing:

   ```sh
   solid-engine-server --config solid-engine.toml --activate-partitions --copy /backup/data
   ```

   ```text
   data can be divided into 1024 partitions, and /backup/data is a complete copy of it. Nothing has been changed.
   This cannot be undone: solid-engine 1.3.0 and older will refuse the directory, and the only way back is this copy.
   To divide the directory, add: --confirm-irreversible data
   ```

6. Divide the directory. The confirmation repeats `storage.data_dir` exactly as the configuration writes it: nobody divides a directory without having written its name. The copy is compared again, then forced to the disk, and only then does the directory change:

   ```sh
   solid-engine-server --config solid-engine.toml --activate-partitions --copy /backup/data --confirm-irreversible data
   ```

   ```text
   data is now divided into 1024 partitions. Keep /backup/data: solid-engine 1.3.0 and older can only read this copy.
   ```

7. Start the server. Its first line is `data: 1024 partitions`.
8. Keep the copy for as long as you may need to go back.

Each of these commands reads every shard as a start does, and the last two also read the copy: on a large directory, plan this time in the interruption of the service.

Nothing else divides a directory: no start of the server, no request of the protocol. No start finishes a command that was interrupted.

## What changes

| | |
|---|---|
| `ROUTES` | New file of 24 bytes: number of shards and of partitions. It only grows when partitions [move](#moves) |
| `META` | One more line: `requires=routes-1` |
| Existing journal and snapshots | Nothing: no job is converted or moved |
| New records and snapshots | Each job is written with its partition: 4 more bytes |
| Incarnation | Every start gives the same incarnation to all the shards |
| 1.3.0 and older | Refused before anything is read: `META mismatch (… requires=routes-1 …)`. They change nothing in the directory |
| Protocol and SDKs | Nothing |
| `SOLID_ENGINE_SPSC`, `SOLID_ENGINE_REACTOR_DIRECT`, `SOLID_ENGINE_WAL_CAPACITY_BYTES` | The server refuses to start with them: a later move of a partition would not cover these experimental modes |

As before, the number of shards of a directory cannot change. The `memory` mode has no directory, so nothing to divide.

## Jobs created before the division

The journal never contained their key, so their partition is not known. They are served like the others, and a push with the identifier of one of them is still a duplicate. But **as long as one of them remains in a shard, no partition can leave this shard**. Each start says how many remain, traces of finished jobs included:

```text
shard 0: 124 job(s) and 0 trace(s) older than the activation, for 60 s at least
```

The trace of a finished job stays for `jobs.completed_retention_ms` (1 minute by default), the one of a dead job for `jobs.dead_retention_ms` (7 days). A job scheduled in one month stays one month, then its retention. If you expect to need the moves one day, divide the directory early.

## Moves

A group of partitions goes from one shard to another **between two lives of the engine**, before any request. Today, only a program that uses the crates can do it, with `solid_engine_storage::migration::migrate`, on a directory that no server uses.

Every job of the group arrives with its identifier, its key, its payload, its state, its attempts, its dates and its last token. So do the traces of the finished jobs: a push sent again is still a duplicate. The pushes that follow go to the new shard. The reservations end with the life that gave them, as at every restart.

| Step | File | Owner of the partitions after a stop at this step |
|---|---|---|
| `INTENT`: source, target and partitions | `ROUTES` | the source: this move never takes place |
| copy of the jobs and of the traces | journal of the target | the source: this copy is ignored |
| **`COMMIT`** | `ROUTES` | **the target** |
| `ACTIVATE`: the target takes the copy | journal of the target | the target |
| `RELEASE`: the source removes the partitions | journal of the source | the target |
| `DONE` | `ROUTES` | the target |

Each step is forced to the disk before the next one, in `balanced` too. A stop of any kind therefore leaves the whole group in one shard, never in two and never in none. Before it opens a shard, the next start adds the steps that a stop has left out after a `COMMIT`:

```text
shard 2: a stop has interrupted a migration, Activate { migration: 7 } is added
```

A move is refused, and nothing is written, when:

- the source still has jobs or traces from before the division;
- the group has more than 100,000 jobs and traces, or more than 64 MiB: move fewer partitions at once;
- the target has no room for them (`limits.max_jobs_per_shard`), or already has one of their identifiers: the same `job_id` was pushed with two keys;
- one of the tokens is above the incarnation of the target: a start of the server makes them equal again.

`ROUTES` keeps every move: 75 bytes, and 4 more for each partition. Each start reads them all and writes this file again: about 25 ms more after 10,000 moves of 32 partitions, 160 ms after 100,000, with files in memory.

**One answer differs.** In a shard that has given partitions, a reservation of a previous life gets `StaleReservation` when its job is unknown there, because this job may be in another shard. If the job was finished and its trace has expired, the answer was `NotFound` before. Both mean the same for a worker: this reservation is over.

## Interrupted command, refused start

A signal or a power cut during the command leaves one of two states, never a third one:

- **not divided**: every version opens the directory. If no server has written in it since, give the same command again with the same copy; otherwise make a new copy. The next start says `the activation of the partitions did not finish, the directory is used without them`;
- **divided**: the command answers `data is already divided into 1024 partitions.`

When `META` requires `ROUTES` and this file is missing, damaged or written for another number of shards, the start is refused. Nothing rebuilds the file. As long as no partition has moved, take it from any copy of the same directory made after the division. After a move, `ROUTES` and the shards must have the same age: restore all the files of one copy.

| Start refused after a move | Meaning |
|---|---|
| `shard … does not hold the partitions that ROUTES gives to it: these files are not of the same age`, `migration … is unknown to ROUTES`, `migration … never took place in ROUTES` | `ROUTES` and this shard come from two copies: restore all the files of one copy |
| `shard …: storage corruption: wal-…` | A doubtful end of a journal, as after any power cut: the procedure of [DURABILITY.md](DURABILITY.md#torn-or-doubtful-wal-tail-decision-q-c10) applies. If the copy of a move was being written there, this move never takes place |

| Answer of the command | Meaning |
|---|---|
| `durability = memory: there is no directory to activate` | Nothing to do in this mode |
| `one shard: its partitions could never move` | A directory of one shard cannot be divided |
| `data directory is locked by another process` | The server is running: stop it |
| `no engine has used it`, `no engine has completed a start in it` | New or unfinished directory: start the server once, stop it, try again |
| `… is not a copy of …: <file>: missing`, `different content`, `only in the copy`, `same file, not a copy` | The copy is old, incomplete, or shares its files with the directory (links). Make a new one |
| `… cannot be forced to the disk` | The file system of the copy refuses to synchronize it. Nothing is changed: put the copy elsewhere |
| `--confirm-irreversible …: the data directory of this configuration is …` | The confirmation names another directory. Nothing is changed: check the configuration file |
| `ROUTES already exists with another content` | Unknown file: it is kept, nothing is changed |

## Backup and restore

The general rules are in [DURABILITY.md](DURABILITY.md#copies-clones-and-restored-backups): one lineage of data, one active server. This page adds what the division changes.

### Make and test the copy before the division

1. The server is stopped, with the exit code 0. A copy made while it runs is not a backup.
2. Copy the whole directory, not a list of files.
3. Make a second copy of this copy, on a machine that no producer and no worker can reach, and start the version that you would go back to on it. Check that the jobs are there, then delete this second copy. Never start a server on the copy itself: it would change, and the command would refuse it.
4. Give the copy to the command (`--copy`), which proves that nothing is missing. After the division, move it to a safe place: a copy on the same disk does not survive this disk.

### Go back to the version before

What happened after the copy is lost: the jobs pushed since are missing, and the jobs finished since will be executed again.

1. Stop the server for good, then every worker and every producer.
2. Move the divided directory away, without deleting it, and put a copy of the copy in its place.
3. Follow the rules of the restored backups, from rule 4: the old reservations and tokens must not become valid again.
4. Start the older version.

### Back up and restore a divided directory

Nothing special to do: server stopped or atomic snapshot of the volume, and the whole directory. `ROUTES` and `META` belong together, with the shards of the same copy: a backup that forgets `ROUTES` is refused at the start, and files of two copies must never be mixed. After a move between these two copies, such a mix is refused too.

To restore, follow the rules of the restored backups. For rule 4, the highest incarnation in the log of the lost server counts for all the shards. Only a version that knows the partitions opens the restored directory.

| | Copy made before the division | Backup made after the division |
|---|---|---|
| Opened by 1.3.0 and older | Yes | No |
| Opened by this version | Yes, without partitions | Yes, with its partitions |
| Can be divided | Again, with a new copy | Already divided |
