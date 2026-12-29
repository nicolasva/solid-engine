//! Relays of the sources that the configuration describes (see `solid_engine_outbox::relay`): one thread and one connection for each of them.
//!
//! A relay is a sequence of sessions. The next one starts after a pause that grows as long as nothing works. Whatever happens to a source, the other
//! ones and the direct channels go on.

use crate::Engine;
use futures_util::future::{select, FutureExt};
use solid_engine_core::channel_ref::ChannelRef;
use solid_engine_core::partition::Partition;
use solid_engine_core::shard::Shard;
use solid_engine_core::{now_ms, EngineError, ErrorCode, Result as EngineResult};
use solid_engine_outbox::postgres::{Address, Session};
use solid_engine_outbox::reconcile::GIVEN_UP;
use solid_engine_outbox::relay::{serve, Done, End, Host, Orders};
use solid_engine_outbox::settings::Settings;
use solid_engine_storage::outbox::{random, Attached, Directory, Obstacle, Phase, State};
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::future::Future;
use std::ops::ControlFlow;
use std::panic::AssertUnwindSafe;
use std::pin::pin;
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;
use tokio::time::{sleep, timeout};

/// Pause before another session, which doubles from the first value to the last one.
const SHORTEST: Duration = Duration::from_millis(100);
const LONGEST: Duration = Duration::from_secs(10);
/// Longest wait for the answer of a shard.
const ANSWER: Duration = Duration::from_secs(30);

/// Threads of the relays, and what stops them.
#[derive(Default)]
pub(crate) struct Relays(Vec<(oneshot::Sender<()>, JoinHandle<()>)>);

impl Relays {
    /// One relay for each of these settings. `sources`: identities of their sources, in the same order.
    pub(crate) fn start(
        engine: &Arc<Engine>,
        settings: Vec<(Settings, Address)>,
        sources: &[u128],
    ) -> std::io::Result<Self> {
        let mut relays = Self::default();
        for ((settings, address), source) in settings.into_iter().zip(sources) {
            let mut attached = engine.sources().iter();
            let attached = attached.find(|a| a.file().state().source == *source);
            let attached = attached.expect("a source that the engine serves").clone();
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .max_blocking_threads(1)
                .build()?;
            let (stop, stopped) = oneshot::channel();
            let engine = engine.clone();
            let thread = std::thread::Builder::new().name(format!("outbox-{}", settings.name));
            let thread = thread.spawn(move || {
                let shards = Shards {
                    engine: &engine,
                    attached: &attached,
                    name: &settings.name,
                    born: Instant::now(),
                    warning: RefCell::default(),
                    failed: RefCell::default(),
                    said: RefCell::default(),
                };
                runtime.block_on(async {
                    let sessions = pin!(shards.sessions(&settings, &address));
                    // A relay can stop at any wait, like a process that dies.
                    select(stopped, sessions).await;
                });
                // Nor does a name that the system still looks for hold the stop back.
                runtime.shutdown_background();
            })?;
            relays.0.push((stop, thread));
        }
        Ok(relays)
    }

    /// Stops them all, then waits for their end. The engine has not stopped yet.
    pub(crate) fn stop(self) {
        let (stops, threads): (Vec<_>, Vec<_>) = self.0.into_iter().unzip();
        drop(stops);
        for thread in threads {
            // Its panic has already been printed.
            let _ = thread.join();
        }
    }
}

/// Identities of the sources that these settings describe. Their channels say which ones they are: a database may not answer yet.
pub(crate) fn find(
    settings: &[(Settings, Address)],
    directory: &Directory,
) -> Result<Vec<u128>, String> {
    let find = |(settings, _): &(Settings, Address)| {
        let (name, channels) = (&settings.name, settings.channels());
        let mut attached = directory.states().filter(|s| s.phase != Phase::Released);
        let found = attached.find(|s| s.channels.iter().any(|c| channels.contains(c)));
        let Some(state) = found else {
            return Err(format!(
                "the source {name} is not attached to this engine, see --outbox {name} --attach"
            ));
        };
        let mut own = state.channels.clone();
        own.sort_unstable();
        if own != channels {
            return Err(format!(
                "the source {name} was attached with other channels: they only change between a release and an attachment"
            ));
        }
        Ok(state.source)
    };
    settings.iter().map(find).collect()
}

/// What a relay needs from its engine.
struct Shards<'a> {
    engine: &'a Engine,
    attached: &'a Attached,
    name: &'a str,
    born: Instant,
    /// What the owner of the database should change, for the next opening.
    warning: RefCell<Option<String>>,
    /// Failed shards. They stay so until the next start.
    failed: RefCell<BTreeSet<usize>>,
    /// Last line about this source.
    said: RefCell<String>,
}

impl Shards<'_> {
    async fn sessions(&self, settings: &Settings, address: &Address) {
        let mut pause = SHORTEST;
        loop {
            let began = Instant::now();
            let session = AssertUnwindSafe(self.session(settings, address));
            match session.catch_unwind().await {
                Ok(ControlFlow::Continue(why)) => self.say(format!("{why}. Trying again")),
                Ok(ControlFlow::Break(why)) => return self.say(why),
                Err(_) => self.say("its relay has failed. Trying again".into()),
            }
            if began.elapsed() >= LONGEST {
                pause = SHORTEST;
            }
            sleep(pause).await;
            pause = LONGEST.min(pause * 2);
        }
    }

    /// Says why it is over, and whether another one can do better.
    async fn session(&self, settings: &Settings, address: &Address) -> ControlFlow<String, String> {
        const RECONCILE: &str = "It requires a reconciliation, and none of its jobs starts before";
        match self.attached.obstacle() {
            Ok(None) => {}
            Ok(Some(Obstacle::Copy)) => {
                let why =
                    "outbox/COPY is there: the directory is a copy, or its backup is not over";
                return ControlFlow::Continue(why.into());
            }
            Ok(Some(Obstacle::Reconciliation)) => return ControlFlow::Break(RECONCILE.into()),
            Ok(Some(Obstacle::Phase(Phase::GivenUp))) => {
                return ControlFlow::Break(GIVEN_UP.into());
            }
            Ok(Some(Obstacle::Phase(_))) => {
                let why = "a command was interrupted: stop the server and give it again";
                return ControlFlow::Break(why.into());
            }
            Err(e) => return ControlFlow::Continue(e.to_string()),
        }
        let mut database = match Session::open(address, &settings.schema, Duration::ZERO).await {
            Ok(session) => session,
            Err(why) => return ControlFlow::Continue(why),
        };
        match database.warning().await {
            Ok(warning) => *self.warning.borrow_mut() = warning,
            Err(why) => return ControlFlow::Continue(why),
        }
        match serve(self, &mut database, &self.attached.source, settings).await {
            End::Retry(why) => ControlFlow::Continue(why),
            End::Reconcile(why) => ControlFlow::Break(format!("{why}. {RECONCILE}")),
        }
    }

    /// Prints what changes, and nothing twice.
    fn say(&self, what: String) {
        let mut said = self.said.borrow_mut();
        if *said != what {
            eprintln!("source {}: {what}", self.name);
            *said = what;
        }
    }
}

impl Host for Shards<'_> {
    fn date(&self) -> u64 {
        now_ms()
    }

    fn clock(&self) -> u64 {
        self.born.elapsed().as_millis() as u64
    }

    fn random(&self) -> Result<u128, String> {
        random().map_err(|e| e.to_string())
    }

    fn shards(&self) -> usize {
        self.engine.config().engine.shards
    }

    fn place(&self, channel: ChannelRef, key: &[u8], id: u128) -> (usize, Option<Partition>) {
        self.engine.place(channel, key, id)
    }

    fn max_payload(&self) -> usize {
        self.engine.config().limits.max_payload_bytes
    }

    fn state(&self) -> State {
        self.attached.file().state().clone()
    }

    fn write(&self, change: impl FnOnce(&mut State)) -> Result<(), String> {
        let written = self.attached.file().write(self.engine.synced(), change);
        written.map_err(|e| e.to_string())
    }

    fn ask(&self, shard: usize, orders: Orders) -> impl Future<Output = EngineResult<Done>> {
        let (answer, wait) = oneshot::channel();
        let source = self.attached.source.clone();
        let work = move |shard: &mut Shard, now| orders.run(shard, &source, now);
        // The relay may not wait for it any more.
        let done = |done| drop(answer.send(done));
        self.engine.on_shard(shard, work, done);
        let wait = timeout(ANSWER, wait);
        async move {
            // Without an answer, nobody knows what the shard has done.
            let lost = || EngineError::new(ErrorCode::Internal, "no answer");
            wait.await
                .map_or_else(|_| Err(lost()), |a| a.unwrap_or_else(|_| Err(lost())))
        }
    }

    fn pause(&self, ms: u64) -> impl Future<Output = ()> {
        sleep(Duration::from_millis(ms))
    }

    fn open(&self) {
        self.engine.open_source(&self.attached.source);
        let warning = self.warning.borrow();
        let warning = warning.iter().map(|w| format!(". {w}"));
        self.say(format!("open{}", warning.collect::<String>()));
    }

    fn uncleaned(&self, why: &str) {
        self.say(format!("its old rows stay for the moment: {why}"));
    }

    fn failed(&self, shard: usize, why: &EngineError) {
        if self.failed.borrow_mut().insert(shard) {
            self.say(format!(
                "shard {shard}: {why}. Its rows wait until the server restarts"
            ));
        }
    }
}
