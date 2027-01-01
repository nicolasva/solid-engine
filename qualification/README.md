# Qualification campaigns

Long tests that a normal `cargo test` does not run: crashes, power cuts, concurrent stress, compatibility with the previous
release, fuzzing, sanitizers, performance. They drive **released executables** from the outside, on temporary directories, and
judge every answer against the documented contracts.

`.github/workflows/qualification.yml` runs all of them, except the performance decision, on native Linux and on macOS: at every push
on a `qualification/**` branch, every Monday, and by hand.

## Run a campaign

```sh
cargo build --release --locked --workspace --bins --examples
cd qualification
cargo build --release --locked
./build_previous.sh v1.3.0 /tmp/previous      # the release to compare with
```

Every driver prints its failures and a last line with the number of runs. It exits with an error if a run failed, or if none
ran. `--out FILE` keeps one line per run, `-j N` limits the runs at the same time, `--work DIR` moves the temporary directory.
A run is determined by its seed, which is printed. The workflow takes other seeds at each run, and keeps with its results a
description of the machine (`machine.txt`).

| Campaign | Command | What it shows |
|---|---|---|
| Crashes under load | `./crash.py load --previous /tmp/previous` | no answered effect lost after SIGKILL in `strict`, no job invented or executed under two valid reservations, in every configuration, also when the directory passes from one release to the other |
| Crashes during recovery | `./crash.py recovery --previous /tmp/previous` | an interrupted recovery loses nothing and converges |
| Stops by a signal | `./crash.py stop --previous /tmp/previous` | SIGTERM and SIGKILL under a heavy load of pushes: every acknowledged job is found again in `strict` and, after an orderly stop, in `balanced`; the output gives what `balanced` lost after SIGKILL |
| Power cuts (Linux, `strace`) | `./powercut.py`, `./powercut.py --controls` | every write not covered by a synchronization can disappear; the controls remove one synchronization at a time and must be detected |
| Inherited tail (Linux) | `./inherited_tail.py` | the records of the previous life are synchronized before the first answer |
| Power cut on ext4 (Linux, root) | `./ext4_power_cut.sh <server> <e2e>` | the same on a real file system, cut from its device |
| Stress | `./stress.py` | exact account of every job, saturated queues, slow readers, expirations, heartbeats, rotations; with 1,024 keys, the first reservations of a key follow its pushes; no leak of descriptors or threads |
| Stress, controls | `./stress.py --controls` | the client plays one defect of an engine at a time (job lost, delivered again after its acknowledgement, reserved out of order or by two workers, repeated token, altered payload, heartbeat without effect): each one must be seen |
| Copies of a directory | `target/release/e2e shared --servers <server> --dir <directory>` | exclusive use of the data directory; demonstrates the collisions after a clone or a restore, and that the documented restore procedure prevents them |
| Compatibility | `./compat.py --previous /tmp/previous` | same bytes for the same operations; each release reads the directories of the other; same verdict on damaged files, except a last record cut between two pages, which 1.2.1 refuses |
| Long tests | `./long_tests.py list`, `long`, `full-disk` | the ignored tests of the repository, and the engine on a full disk; `list` fails if an ignored test is not in the tables |
| Fuzzing (nightly, `cargo-fuzz`) | `./fuzz.sh <target>` | more than 30 minutes per target of `fuzz/`, from valid files |
| Miri (nightly) | `./miri.sh` | undefined behaviour, data races and leaks in the queues and in the per-shard table |
| Sanitizers (nightly, Linux) | `./sanitizer.sh thread`, `./sanitizer.sh address` | data races, invalid accesses and leaks in the tests of the queues, of the storage and of the server |
| Performance | `./perf.py run --previous /tmp/previous --out runs.tsv`, then `./perf.py report runs.tsv` | throughput within −5 % and p99 within +10 % of the previous release |
| Instructions (Linux, `valgrind`) | `./instructions.py --previous /tmp/previous` | what each operation costs in the program itself, within +10 % of the previous release; the count does not depend on the load of the machine |
| Limits (Linux) | `./limits.py --work <directory on the disk>` | in `memory`, `balanced` and `strict`, whether the disk, the processor of a shard or the whole machine limits the throughput |
| Outbox in PostgreSQL | `./outbox_perf.py --bin <programs of PostgreSQL>` | costs of a source (`crates/solid-engine-outbox`): backlog, delay, contention with an application, many delivered rows, cleaning, partitions by day. Measures without a limit; fails if a row is missing or received twice. The server needs the option `outbox-postgres`; workflow `outbox-performance.yml`, by hand |
| Outbox for hours | `./outbox_soak.py --bin <programs of PostgreSQL> --hours 8 [--days 31]` | constant load, while the server deletes the old rows, or while an operator drops old days: each job once, and neither the table, the memory, the files nor the delay grow |
| Outbox, end of the old rows | `./outbox_retention.py --bin <programs of PostgreSQL>` | days of 2 to 92, dropped and added while an application commits; deletion by the server; both; a transaction that reads for a long time. Delays of the transactions and of the jobs, without a limit; fails if a job is missing or received twice, if a day that must stay can be dropped, or if a day that is over cannot. A commit that waits for a slow disk allows 4 more calls, which are counted |
| Outbox, power and network | `OUTBOX_MACHINES=$PWD/outbox_machines.sh cargo test -p solid-engine-server --features outbox-postgres --test outbox_postgres -- --include-ignored every_row_is_accounted_for_whatever_stops` | Linux, `sudo`: the database and the engine have an ext4 disk each and an encrypted connection. Their disks keep what they had received, together or not, and the network loses everything, the answers or some packets. `OUTBOX_SEED`, `OUTBOX_LIVES`; `OUTBOX_KEEP=<directory>` keeps the files of every journal that the engine refuses, and everything after a failure |
| Outbox in a SQLite file | `./outbox_sqlite_perf.py` | the same costs, and the transactions of the application beside the server. The server needs the option `outbox-sqlite` |
| Outbox in MariaDB | `./outbox_mariadb_perf.py [--binary-log]` | the same costs as in PostgreSQL. It needs PyMySQL and the programs of MariaDB, and the server needs the option `outbox-mariadb` |
| Outbox in MariaDB, power and network | `OUTBOX_MARIADB=/usr OUTBOX_MACHINES=$PWD/outbox_machines.sh cargo test -p solid-engine-server --features outbox-mariadb --test outbox_mariadb -- --include-ignored every_row_is_accounted_for_whatever_stops` | Linux, `sudo`: the same as with PostgreSQL. `OUTBOX_BINARY_LOG=1` gives a binary log to the database |
| Outbox in a SQLite file, power cuts | `OUTBOX_MACHINES=$PWD/outbox_machines.sh cargo test -p solid-engine-server --features outbox-sqlite --test outbox_sqlite -- every_row_is_accounted_for_whatever_stops` | Linux, `sudo`: the file and the engine have an ext4 disk each, and both lose what was not synchronized. `OUTBOX_STRACE=1` instead kills the server at chosen calls to the system |

## Directories divided into partitions

An engine that nobody has asked to divide a directory must behave as before: the campaigns above show it. The next ones run on directories
divided by the command of [PARTITIONS.md](../docs/PARTITIONS.md).

| Campaign | Command | What it shows |
|---|---|---|
| Kills of the command | `./crash.py activation --previous /tmp/previous` | the command is killed at a random instant, 40 times per run, always from the same directory: every directory it leaves is opened by the new server with every job, and by the previous release as long as it is not divided; the same copy serves for the next attempt |
| Crashes and stops | `./crash.py load --activated --previous /tmp/previous`, then `recovery` and `stop` | the same as above. `load` divides the directory between two kills, `recovery` after half of the jobs, `stop` before the load. After every start, all the shards have the same incarnation, and the jobs without a partition are exactly those that existed before the division |
| Power cuts (Linux, `strace`) | `./powercut.py --activated`, and with `--controls` | the command is one more life of the server; the copy, the only way back, must be on the disk before the directory changes; the command is also killed at each synchronization of the directory; six barriers are removed one at a time, three of the copy and three of the division |
| Kills during the moves | `./crash.py load --moves`, `./crash.py recovery --moves` | the directory is divided before its first job. Between two lives of the server, a program moves groups of partitions from shard to shard; it is killed at any moment two times out of three, and so are some of the starts that follow it. `recovery` moves up to all the jobs of a shard at once, out of 60,000. The same checks as above: no answered effect lost in `strict`, no job there twice, no lower token for a job, every reservation of a previous life refused |
| Repeated moves | `target/release/e2e many-moves --servers <server> --dir <directory>` | 10,000 moves in the same directory, by slices, with lives of the server between them: every job stays as the first life has left it, then is delivered once; the output gives the size of the files and what the starts cost |
| Power cuts during the moves (Linux, `strace`) | `./powercut.py --moves`, and with `--controls` | the program that moves the partitions is one more life, and it is also killed at each of the six synchronizations of a migration; the next start ends what it left, and can be cut too; eight barriers are removed one at a time |
| Stress | `./stress.py --activated` | the same account of every job |
| Refusal and copy | `./compat.py --previous /tmp/previous one-way` | part of the compatibility campaign: the previous release refuses a divided directory and changes nothing in it, also when it comes from a backup; the new version finds every job of this backup; the previous release opens the copy made before the division, with every job |
| Performance | `./perf.py run --activated --previous /tmp/previous --out divided.tsv` | cost of the partitions: the previous release on an ordinary directory, the new one on a divided one |

One shard cannot be divided, the mode `memory` has no directory, and the direct reactors and the SPSC lane refuse a divided one: these cases are left out.

The server has no command that moves partitions yet. The campaigns use `target/release/migrate`, which calls the same code on a directory that no
server uses.

## Reading the results

**Starts refused after a signal.** A signal can cut the record that the server is writing. The server removes it at its next start; 1.2.1 refuses
to start, and so does every version when macOS leaves a last page that holds only zeros (`docs/DURABILITY.md`, decision Q-C10). For these two
cases only, the crash campaigns do what the documentation asks the operator to do. All the checks follow. `records_cut` counts these repairs,
and the last line of the campaign gives their number. Any other refused start is a failure.

**A clock that goes back.** The end of a reservation is a date of the wall clock, and the host of a virtual machine can set this clock back: up
to 38 ms, twelve times in 15 minutes, in a container of Docker Desktop on a loaded computer. A reservation that the server has just seen expire
is then still valid for the client that reads the clock after it. So `crash.py load` and `stress.py` compare the wall clock with the monotonic
one every millisecond, and accept an end of reservation before its date only by as much as the clock has gone back. `clock_back_ms` gives this
duration: with 0, the check was exact.

The sanitizers and Miri use the toolchain named by `NIGHTLY` (default `nightly`).

## Performance needs an isolated machine

A shared computer cannot settle a difference of a few percent. `perf.py report` then answers *not conclusive*, **which is not a pass**.
To decide:

1. a physical machine or a dedicated host, Linux, at least 8 cores, with its own SSD; no other program, no other user;
2. fixed frequency: `cpupower frequency-set -g performance`, turbo disabled, on mains power;
3. `--work` on the SSD to measure, with at least 20 GB free (a full SSD has irregular `fsync` times);
4. `./perf.py run --previous /tmp/previous --out runs.tsv --blocks 12` (the command can be interrupted and repeated);
5. `./perf.py report runs.tsv`. The last line gives the CPU used by other programs: it must be close to 0;
6. for the results that are still not conclusive, more blocks: `--first 12 --blocks 12 --only '<scenario>'`, same file. When the p99 of the
   pushes varies as much between two runs of the same release, the window holds too few snapshots: `--seconds 10 --blocks 150`, in another
   file. Longer windows do not replace the number of blocks. The workflow measures these long series when it is started by hand.

Without such a machine, `--work /dev/shm/perf` (files in memory) removes the irregular disk from the durable modes: what is left is the
cost of the software, for the same writes and the same synchronizations. It completes the measurement on a disk and does not replace it.

The "noise" column compares the previous release with itself. No conclusion can be finer than that column.

## Limits

- `strace` slows the server down: the power cut campaign has fewer operations per second than a real load.
- A kill of the process keeps the page cache, apart from the write in progress. Only the power cut campaigns judge the synchronizations.
- The byte comparison uses a virtual clock and one thread: concurrent interleavings are covered by the crash campaigns.
- No campaign covers a disk that lies about synchronization. Two active copies of the same directory are outside the contract
  (`docs/DURABILITY.md`, "Copies, clones and restored backups").
