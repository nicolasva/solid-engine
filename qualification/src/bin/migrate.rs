//! Moves partitions between the shards of a divided directory that no engine uses: the next start finds them in their new shards. The server has
//! no command for it yet. The journals and the snapshots follow the same environment variables as the ones of the server.
//!
//!   migrate --config FILE [--moves N] [--largest N] [--seed N]
//!
//! Each move takes at most `--largest` partitions of a random shard. One line for the opening of the shards, then one for each move, written at
//! once: a campaign that kills this program knows how far it went.
use solid_engine_core::config::Config;
use solid_engine_core::now_ms;
use solid_engine_core::partition::Partition;
use solid_engine_core::shard::Shard;
use solid_engine_qualification::{Args, Rng};
use solid_engine_storage::channels::{ChannelRegistry, DEFAULT_QUOTA};
use solid_engine_storage::migration::{finish, migrate, MigrationError};
use solid_engine_storage::{open_data_dir, recover_shard_durable_in, ExactValidator, Wal};
use std::path::PathBuf;
use std::sync::Arc;

fn run(a: &Args) -> Result<(), String> {
    let text = std::fs::read_to_string(a.required("config")).map_err(|e| e.to_string())?;
    let cfg = Arc::new(Config::from_toml(&text)?);
    let data = PathBuf::from(cfg.storage.data_dir.as_deref().ok_or("no data directory")?);
    let shards = cfg.engine.shards;
    let (lock, routes) = open_data_dir(&data, shards).map_err(|e| e.to_string())?;
    let mut routes = routes.ok_or("the directory is not divided into partitions")?;
    let registry = ChannelRegistry::open(&lock, &data, shards, DEFAULT_QUOTA);
    let registry = registry.map_err(|e| e.to_string())?;
    let validator: ExactValidator = Arc::new(move |c| registry.is_published(c));
    finish(&mut routes, &cfg, &validator)?;
    let open = |id: usize| {
        let (auth, dir) = (lock.authority(), data.join(format!("shard-{id}")));
        let (cfg, validator) = (cfg.clone(), validator.clone());
        recover_shard_durable_in(&auth, Some(&routes), &dir, id as u16, cfg, validator)
            .map_err(|e| format!("shard {id}: {e}"))
    };
    let mut opened = (0..shards)
        .map(open)
        .collect::<Result<Vec<(Shard, Wal)>, _>>()?;
    println!("open");

    let mut r = Rng(a.num("seed", 1));
    for _ in 0..a.num("moves", 1) {
        let source = r.below(shards as u64) as usize;
        let target = (source + 1 + r.below(shards as u64 - 1) as usize) % shards;
        let owners = routes.table().owners();
        let all = (0..owners.partitions().count()).filter_map(|n| owners.partitions().get(n));
        let mut group: Vec<Partition> = all.filter(|p| owners.of(*p) == source).collect();
        let wanted = 1 + r.below(a.num("largest", 64)) as usize;
        while group.len() > wanted {
            group.swap_remove(r.below(group.len() as u64) as usize);
        }
        group.sort_unstable();
        let [a, b] = opened.get_disjoint_mut([source, target]).unwrap();
        let (a, b) = ((&mut a.0, &mut a.1), (&mut b.0, &mut b.1));
        match migrate(&mut routes, a, b, &group, now_ms()) {
            Ok(n) => {
                let count = group.len();
                println!("migration {n}: {count} partitions, shard {source} to shard {target}");
            }
            // Nothing has changed: older jobs, or no partition left, in this shard.
            Err(MigrationError::Refused(why)) => println!("refused: {why}"),
            Err(e) => return Err(e.to_string()),
        }
    }
    Ok(())
}

fn main() {
    if let Err(e) = run(&Args(std::env::args().skip(1).collect())) {
        eprintln!("migrate failed to start: {e}");
        std::process::exit(1);
    }
}
