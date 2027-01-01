//! Power cuts: the disk of a directory comes back with what it had received.
use super::*;
use crate::random::Random;
use std::io::Write;

/// The database and the engine on disks of their own, if there is a program for it: qualification/outbox_machines.sh.
pub struct Machines<'a, S: Source> {
    site: &'a S,
    program: String,
    disks: &'static [&'static str],
    /// Directory of the files that an investigation needs, with OUTBOX_KEEP: those of every refusal, and everything after a failure.
    kept: Option<PathBuf>,
}

/// Ends of journals that were cut.
#[derive(Debug, Default)]
pub struct Repairs {
    damaged_by_the_campaign: usize,
    damaged_by_a_power_cut: usize,
}

impl<'a, S: Source> Machines<'a, S> {
    /// `disks`: the directories of the site that get a disk each. Nobody uses them.
    pub fn install(site: &'a S, disks: &'static [&'static str]) -> Option<Self> {
        let machines = Self {
            site,
            program: std::env::var("OUTBOX_MACHINES").ok()?,
            disks,
            kept: std::env::var_os("OUTBOX_KEEP").map(PathBuf::from),
        };
        machines.run("install", &site.dir().display().to_string(), disks);
        Some(machines)
    }

    pub fn run(&self, action: &str, place: &str, more: &[&str]) {
        let mut program = Command::new(&self.program);
        let done = program.args([action, place]).args(more).status().unwrap();
        assert!(done.success(), "{action} {more:?}");
    }

    /// These disks only have what they had received. Nobody uses them.
    pub fn cut(&self, disks: &[&str]) {
        self.run("cut", &self.site.dir().display().to_string(), disks);
    }

    /// Copies these directories in the one of OUTBOX_KEEP, with what was seen.
    pub fn keep(&self, name: &str, directories: &[&str], seen: &str) {
        let Some(kept) = &self.kept else { return };
        let to = kept.join(name);
        std::fs::create_dir_all(&to).unwrap();
        std::fs::write(to.join("seen.txt"), seen).unwrap();
        for directory in directories {
            copy(&self.site.data(directory), &to.join(directory));
        }
    }

    /// Its disk was writing records that nobody had confirmed, sometimes: the engine refuses such an end of a journal, and does not repair it. This
    /// is what docs/DURABILITY.md tells the operator to do.
    pub fn repair(&self, random: &mut Random, repairs: &mut Repairs) {
        let segments = |shard: &str| {
            let dir = self.site.data(ENGINE).join(shard);
            let files = std::fs::read_dir(dir).unwrap().map(|f| f.unwrap().path());
            let is_segment = |f: &PathBuf| f.extension().is_some_and(|e| e == "log");
            let mut segments: Vec<PathBuf> = files.filter(is_segment).collect();
            segments.sort();
            segments
        };
        let open = |file: &PathBuf| std::fs::OpenOptions::new().append(true).open(file).unwrap();
        let damaged = random.one_in(3).then(|| {
            // The file system has kept the size of the file, not its content.
            let shard = random.pick(&["shard-0", "shard-1"]).unwrap();
            let last = segments(shard).pop().unwrap();
            let length = last.metadata().unwrap().len();
            let zeros = vec![0; 100 + random.below(9000)];
            open(&last).write_all(&zeros).unwrap();
            (shard, length)
        });
        let mut cut = 0;
        while let Err(why) = self.site.stopped(ENGINE).jobs(&[]) {
            // shard 1: storage corruption: wal-00000000000000000001.log: checksum mismatch at offset 312584
            let parts: Vec<&str> = why.split(": ").collect();
            let [shard, "storage corruption", segment, damage] = parts[..] else {
                panic!("{why}");
            };
            let shard = shard.replace(' ', "-");
            let offset = damage.split_once("at offset ").expect(&why).1;
            let offset: u64 = offset.split(' ').next().unwrap().parse().unwrap();
            let last = segments(&shard).pop().unwrap();
            assert!(last.ends_with(segment), "not the last one: {why}");
            if damaged.is_some_and(|(name, length)| name == shard && offset >= length) {
                repairs.damaged_by_the_campaign += 1;
            } else {
                repairs.damaged_by_a_power_cut += 1;
                let name = format!("refusal-{}", repairs.damaged_by_a_power_cut);
                self.keep(&name, &[ENGINE], &why);
            }
            open(&last).set_len(offset).unwrap();
            cut += 1;
            assert!(cut <= 2, "{why}");
        }
    }
}

impl<S: Source> Drop for Machines<'_, S> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.keep("failure", self.disks, "see the output of the test");
        }
        self.run("remove", &self.site.dir().display().to_string(), self.disks);
    }
}
