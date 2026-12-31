//! The loop that runs a whole cluster, and everything that goes wrong in it, in one thread.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::ops::AddAssign;
use std::time::Duration;

use aegis_env::{Event, Fatal, NodeId, Outbox, Process, Rng, Time, hash64};

use crate::clock::Clock;
use crate::disk::{SimDisk, Stop};
use crate::faults::Faults;
use crate::network::{Cut, Fate, Network, random_cut};
use crate::trace::{Trace, Tracing};

/// A cluster of programs in a simulated world.
///
/// It is a queue of future events, ordered by time. Each step takes the earliest one, moves
/// the clock to its time, lets it happen, and queues whatever follows from it. Nothing ever
/// waits, and all decisions come from one random number generator. So the seed of that
/// generator determines the whole run.
///
/// There are two kinds of programs. *Servers* have a disk, and they can crash and restart.
/// *Clients* never crash, so they can remember what they were told. The network treats both
/// alike.
pub struct Simulation<P> {
    now: Time,
    /// The number makes events at the same time happen in the order in which they were queued.
    queue: BTreeMap<(Time, u64), Action>,
    queued: u64,
    machines: Vec<Machine<P>>,
    network: Network,
    faults: Faults,
    /// Decides about attacks. Programs, disks and the network have generators of their own,
    /// so that a change in one of them does not change the luck of all others.
    rng: Rng,
    machine_rng: Rng,
    trace: Trace,
    stats: Stats,
    cuts: u64,
}

/// What a server gets when it starts, for the first time or again.
#[derive(Debug)]
pub struct Boot {
    /// Its own number.
    pub id: NodeId,
    /// Its disk, with whatever is left from before.
    pub disk: SimDisk,
    /// Its source of random numbers, different after each start.
    pub rng: Rng,
}

type Start<P> = Box<dyn FnMut(Boot) -> Result<P, Fatal>>;

struct Machine<P> {
    /// `None` while the machine is down.
    program: Option<P>,
    /// Starts the program again. Clients do not have this.
    start: Option<Start<P>>,
    disk: SimDisk,
    /// The number of disk operations that are in the trace.
    traced_operations: u64,
    /// The number of syncs that had failed when the program started.
    failed_syncs: u64,
    clock: Clock,
    rng: Rng,
    /// The place in the queue of the event that wakes the program.
    wake: Option<(Time, u64)>,
    /// For each sender, the number of the newest message that has arrived.
    newest: BTreeMap<NodeId, u64>,
}

#[derive(Debug)]
enum Action {
    Wake(NodeId),
    Deliver {
        number: u64,
        from: NodeId,
        to: NodeId,
        bytes: Vec<u8>,
    },
    Restart(NodeId),
    Attack(Attack),
    Heal(u64),
}

#[derive(Clone, Copy, Debug)]
enum Attack {
    Partition,
    Stop(Stop),
    SyncFailure,
    ClockJump,
}

/// Counts what happened. A test that claims to survive faults should check that there were
/// enough of them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[allow(missing_docs, reason = "the names say it all")]
pub struct Stats {
    pub events: u64,
    pub messages: u64,
    pub messages_lost: u64,
    pub messages_blocked: u64,
    pub messages_duplicated: u64,
    /// Messages that arrived after one that was sent later on the same link.
    pub messages_overtaken: u64,
    pub messages_to_dead_machines: u64,
    pub partitions: u64,
    pub power_failures: u64,
    pub kills: u64,
    /// How often several servers were stopped at once.
    pub outages: u64,
    /// Power failures and kills in the middle of a disk operation.
    pub stops_while_writing: u64,
    /// The same while a program was still recovering from the previous stop.
    pub stops_while_starting: u64,
    pub stops_after_failed_sync: u64,
    pub restarts: u64,
    pub clock_jumps: u64,
    /// The largest number of servers that were down at the same time.
    pub most_down: u64,
}

impl Stats {
    fn count(&mut self, how: Stop) {
        match how {
            Stop::PowerFailure => self.power_failures += 1,
            Stop::Kill => self.kills += 1,
        }
    }
}

impl AddAssign<&Self> for Stats {
    fn add_assign(&mut self, other: &Self) {
        self.events += other.events;
        self.messages += other.messages;
        self.messages_lost += other.messages_lost;
        self.messages_blocked += other.messages_blocked;
        self.messages_duplicated += other.messages_duplicated;
        self.messages_overtaken += other.messages_overtaken;
        self.messages_to_dead_machines += other.messages_to_dead_machines;
        self.partitions += other.partitions;
        self.power_failures += other.power_failures;
        self.outages += other.outages;
        self.kills += other.kills;
        self.stops_while_writing += other.stops_while_writing;
        self.stops_while_starting += other.stops_while_starting;
        self.stops_after_failed_sync += other.stops_after_failed_sync;
        self.restarts += other.restarts;
        self.clock_jumps += other.clock_jumps;
        self.most_down = self.most_down.max(other.most_down);
    }
}

impl<P: Process> Simulation<P> {
    /// Creates a world without machines. The generator decides everything that happens in it.
    #[must_use]
    pub fn new(mut rng: Rng, faults: Faults, tracing: Tracing) -> Self {
        let mut simulation = Self {
            now: Time::default(),
            queue: BTreeMap::new(),
            queued: 0,
            machines: Vec::new(),
            network: Network::new(rng.fork()),
            machine_rng: rng.fork(),
            rng,
            trace: Trace::new(tracing),
            stats: Stats::default(),
            cuts: 0,
            faults,
        };
        simulation.trace.event(
            simulation.now,
            format_args!("the world begins with {:?}", simulation.faults),
        );
        for attack in [
            Attack::Partition,
            Attack::Stop(Stop::PowerFailure),
            Attack::Stop(Stop::Kill),
            Attack::SyncFailure,
            Attack::ClockJump,
        ] {
            simulation.plan_attack(attack);
        }
        simulation
    }

    /// Adds a machine with a disk and starts its program. The function is called again after
    /// each crash.
    pub fn add_server(&mut self, start: impl FnMut(Boot) -> Result<P, Fatal> + 'static) -> NodeId {
        let id = self.add_machine(None, Some(Box::new(start)));
        self.start(id);
        id
    }

    /// Adds a machine that never crashes.
    pub fn add_client(&mut self, program: P) -> NodeId {
        let id = self.add_machine(Some(program), None);
        self.plan_wake(id);
        id
    }

    fn add_machine(&mut self, program: Option<P>, start: Option<Start<P>>) -> NodeId {
        let id = NodeId(self.machines.len() as u32);
        let mut rng = self.machine_rng.fork();
        self.machines.push(Machine {
            program,
            start,
            disk: SimDisk::new(rng.fork()),
            traced_operations: 0,
            failed_syncs: 0,
            clock: random_clock(self.now, &mut rng, &self.faults),
            rng,
            wake: None,
            newest: BTreeMap::new(),
        });
        id
    }

    /// The true time, which the programs do not know.
    #[must_use]
    pub fn now(&self) -> Time {
        self.now
    }

    /// The program on a machine, or `None` while it is down.
    #[must_use]
    pub fn program(&self, id: NodeId) -> Option<&P> {
        self.machines[id.0 as usize].program.as_ref()
    }

    /// The disk of a machine, to plan a fault at a certain moment.
    #[must_use]
    pub fn disk(&self, id: NodeId) -> &SimDisk {
        &self.machines[id.0 as usize].disk
    }

    /// Everything that has happened so far, in detail.
    #[must_use]
    pub fn trace(&self) -> &Trace {
        &self.trace
    }

    /// Everything that has happened so far, in numbers.
    #[must_use]
    pub fn stats(&self) -> &Stats {
        &self.stats
    }

    /// Lets the next event happen. Returns `false` if there is none.
    pub fn step(&mut self) -> bool {
        let Some(((time, _), action)) = self.queue.pop_first() else {
            return false;
        };
        self.now = time;
        self.stats.events += 1;
        match action {
            Action::Wake(id) => {
                self.trace.event(self.now, format_args!("{id} wakes up"));
                self.machine(id).wake = None;
                self.run(id, Event::Wake);
            }
            Action::Deliver {
                number,
                from,
                to,
                bytes,
            } => self.deliver(number, from, to, &bytes),
            Action::Restart(id) => {
                self.trace.event(self.now, format_args!("{id} restarts"));
                self.stats.restarts += 1;
                self.start(id);
            }
            Action::Attack(attack) => {
                self.attack(attack);
                self.plan_attack(attack);
            }
            Action::Heal(cut) => {
                self.trace
                    .event(self.now, format_args!("split {cut} heals"));
                self.network.heal(cut);
            }
        }
        true
    }

    /// Runs for this much simulated time, and calls the function after every event. That is
    /// the place to check rules that must hold at any time.
    pub fn run_for(&mut self, duration: Duration, mut after_each: impl FnMut(&Self)) {
        let end = self.now + duration;
        while self
            .queue
            .first_key_value()
            .is_some_and(|((time, _), _)| *time <= end)
        {
            self.step();
            after_each(self);
        }
        self.now = end;
    }

    /// Ends all faults. The network heals, and machines that are down will restart soon.
    ///
    /// Safety has to hold at all times, but progress can only be expected from here on.
    pub fn calm(&mut self) {
        self.trace.event(self.now, format_args!("all faults end"));
        self.faults = Faults::NONE;
        self.network.heal_all();
        self.queue
            .retain(|_, action| !matches!(action, Action::Attack(_) | Action::Heal(_)));
        for machine in &self.machines {
            machine.disk.cancel_faults();
        }
    }

    /// Turns a machine off without warning. It restarts by itself after a while.
    pub fn power_failure(&mut self, id: NodeId) {
        self.stop(id, Stop::PowerFailure);
    }

    /// Kills the program on a machine, while the machine keeps running. The program restarts
    /// by itself after a while.
    pub fn kill(&mut self, id: NodeId) {
        self.stop(id, Stop::Kill);
    }

    fn stop(&mut self, id: NodeId, how: Stop) {
        self.trace
            .event(self.now, format_args!("{id} stops: {how:?}"));
        self.stats.count(how);
        self.disk(id).stop(how);
        self.go_down(id);
    }

    /// Cuts links for a while. In each pair, the first machine cannot reach the second one.
    pub fn cut(&mut self, links: impl IntoIterator<Item = (NodeId, NodeId)>, duration: Duration) {
        self.cuts += 1;
        let links: Cut = links.into_iter().collect();
        let mut text = String::new();
        for (from, to) in &links {
            let _ = write!(text, " {from}->{to}");
        }
        let number = self.cuts;
        self.trace
            .event(self.now, format_args!("split {number} cuts{text}"));
        self.stats.partitions += 1;
        self.network.cut(number, links);
        self.queue(duration, Action::Heal(number));
    }

    fn machine(&mut self, id: NodeId) -> &mut Machine<P> {
        &mut self.machines[id.0 as usize]
    }

    fn queue(&mut self, after: Duration, action: Action) -> (Time, u64) {
        self.queued += 1;
        let place = (self.now + after, self.queued);
        self.queue.insert(place, action);
        place
    }

    fn deliver(&mut self, number: u64, from: NodeId, to: NodeId, bytes: &[u8]) {
        let what = format_args!("message {number} from {from} arrives at {to}");
        self.trace.event(self.now, what);
        let machine = self.machine(to);
        if machine.program.is_none() {
            self.stats.messages_to_dead_machines += 1;
            return;
        }
        let newest = machine.newest.entry(from).or_default();
        let overtaken = number < *newest;
        *newest = number.max(*newest);
        self.stats.messages_overtaken += u64::from(overtaken);
        self.run(to, Event::Message { from, bytes });
    }

    /// Lets a program react to an event, and does what it asks for.
    fn run(&mut self, id: NodeId, event: Event<'_>) {
        let now = self.now;
        let mut out = if self.trace.wants_notes() {
            Outbox::with_notes()
        } else {
            Outbox::default()
        };
        let machine = self.machine(id);
        let Some(program) = &mut machine.program else {
            return;
        };
        let result = program.handle(machine.clock.read(now), event, &mut out);
        let (mut messages, notes) = out.into_parts();
        for note in notes {
            self.trace.note(&note);
        }
        let stopped = self.has_stopped(id, result.err());
        if stopped {
            // Nobody knows how far it got. Messages may have left before the failure.
            let sent = self.rng.below(messages.len() as u64 + 1);
            messages.truncate(sent as usize);
        }
        for (to, bytes) in messages {
            self.send(id, to, bytes);
        }
        if stopped {
            self.go_down(id);
        } else {
            self.plan_wake(id);
        }
    }

    fn send(&mut self, from: NodeId, to: NodeId, bytes: Vec<u8>) {
        let exists = (to.0 as usize) < self.machines.len();
        assert!(exists, "{from} sends to {to}, which does not exist");
        self.stats.messages += 1;
        let number = self.stats.messages;
        let fate = self.network.send(from, to, &self.faults);
        self.trace.effect(format_args!(
            "message {number} from {from} to {to}, {} bytes {:016x}: {fate:?}",
            bytes.len(),
            hash64(&bytes),
        ));
        match fate {
            Fate::Blocked => self.stats.messages_blocked += 1,
            Fate::Lost => self.stats.messages_lost += 1,
            Fate::Arrives { after, again } => {
                if let Some(again) = again {
                    self.stats.messages_duplicated += 1;
                    let bytes = bytes.clone();
                    self.queue(
                        again,
                        Action::Deliver {
                            number,
                            from,
                            to,
                            bytes,
                        },
                    );
                }
                self.queue(
                    after,
                    Action::Deliver {
                        number,
                        from,
                        to,
                        bytes,
                    },
                );
            }
        }
    }

    /// Finds out whether a program is still running after it has done something.
    fn has_stopped(&mut self, id: NodeId, error: Option<Fatal>) -> bool {
        let machine = &mut self.machines[id.0 as usize];
        let operations = machine.disk.operations();
        if operations != machine.traced_operations {
            machine.traced_operations = operations;
            self.trace.effect(format_args!(
                "disk of {id} after operation {operations}: {:016x}",
                machine.disk.digest()
            ));
        }
        if let Some(how) = machine.disk.stopped() {
            self.stats.count(how);
            self.stats.stops_while_writing += 1;
            self.trace
                .effect(format_args!("{id} stops while writing: {how:?}"));
            return true;
        }
        let Some(error) = error else {
            return false;
        };
        // A program must not give up for no reason.
        assert!(
            machine.disk.failed_syncs() > machine.failed_syncs,
            "{id} stopped at {} although its disk works: {error}",
            self.now
        );
        self.stats.stops_after_failed_sync += 1;
        self.trace.effect(format_args!("{id} stops: {error}"));
        true
    }

    fn go_down(&mut self, id: NodeId) {
        let machine = &mut self.machines[id.0 as usize];
        assert!(
            machine.start.is_some(),
            "{id} is a client, which cannot crash"
        );
        machine.program = None;
        machine.disk.kill();
        if let Some(wake) = machine.wake.take() {
            self.queue.remove(&wake);
        }
        let waiting = |action: &Action| matches!(action, Action::Restart(other) if *other == id);
        if !self.queue.values().any(waiting) {
            let longest = if self.rng.chance(1, 2) { 50 } else { 3_000 };
            let delay = Duration::from_millis(self.rng.below(longest));
            self.queue(delay, Action::Restart(id));
        }
        self.stats.most_down = self.stats.most_down.max(self.down() as u64);
    }

    /// The number of servers that are down.
    fn down(&self) -> usize {
        self.machines.iter().filter(|m| m.program.is_none()).count()
    }

    fn start(&mut self, id: NodeId) {
        let clock = random_clock(self.now, &mut self.rng, &self.faults);
        let machine = &mut self.machines[id.0 as usize];
        machine.disk.restart();
        // Starting is just as dangerous as anything else.
        for (average, how) in [
            (self.faults.power_failures, Stop::PowerFailure),
            (self.faults.kills, Stop::Kill),
        ] {
            if average.is_some() && self.rng.chance(1, 10) {
                let operation = machine.disk.operations() + self.rng.below(10);
                machine.disk.stop_at(operation, how);
            }
        }
        machine.clock = clock;
        machine.failed_syncs = machine.disk.failed_syncs();
        let boot = Boot {
            id,
            disk: machine.disk.clone(),
            rng: machine.rng.fork(),
        };
        let Some(start) = &mut machine.start else {
            return;
        };
        let error = match start(boot) {
            Ok(program) => {
                machine.program = Some(program);
                None
            }
            Err(error) => Some(error),
        };
        if self.has_stopped(id, error) {
            self.stats.stops_while_starting += 1;
            self.go_down(id);
        } else {
            self.plan_wake(id);
        }
    }

    /// Makes sure that the program is woken when it wants to be.
    fn plan_wake(&mut self, id: NodeId) {
        let now = self.now;
        let machine = self.machine(id);
        let wanted = machine.program.as_ref().and_then(P::wake_at);
        // A time that has passed means "as soon as possible", which is after the events that
        // happen right now.
        let wanted = wanted.map(|local| {
            machine
                .clock
                .when(local)
                .max(now + Duration::from_micros(1))
        });
        let planned = machine.wake;
        if wanted == planned.map(|(time, _)| time) {
            return;
        }
        if let Some(planned) = planned {
            self.queue.remove(&planned);
        }
        let place = wanted.map(|time| self.queue(time.since(now), Action::Wake(id)));
        self.machine(id).wake = place;
    }

    fn plan_attack(&mut self, attack: Attack) {
        let average = match attack {
            Attack::Partition => self.faults.partitions,
            Attack::Stop(Stop::PowerFailure) => self.faults.power_failures,
            Attack::Stop(Stop::Kill) => self.faults.kills,
            Attack::SyncFailure => self.faults.sync_failures,
            Attack::ClockJump => self.faults.clock_jumps,
        };
        if let Some(average) = average {
            let after = self.rng.below(2 * average.as_micros() as u64 + 1);
            self.queue(Duration::from_micros(after), Action::Attack(attack));
        }
    }

    fn attack(&mut self, attack: Attack) {
        match attack {
            Attack::Partition => {
                let all: Vec<NodeId> = (0..self.machines.len() as u32).map(NodeId).collect();
                if !all.is_empty() {
                    let cut = random_cut(&mut self.rng, &all);
                    let duration = Duration::from_millis(self.rng.range(10..2_000));
                    self.cut(cut, duration);
                }
            }
            Attack::Stop(how) => {
                // Sometimes it hits everybody at once. This is when it matters most what is
                // on the disks.
                let most = if self.rng.chance(1, 4) {
                    self.machines.len()
                } else {
                    1
                };
                // Often, wait until the program is in the middle of something.
                let operations = [None, Some(2), Some(10)][self.rng.below(3) as usize];
                for i in 0..most {
                    let Some(id) = self.victim() else {
                        break;
                    };
                    self.stats.outages += u64::from(i == 1);
                    if let Some(soon) = operations {
                        let operation = self.disk(id).operations() + self.rng.below(soon);
                        let what = format_args!("{id} will stop in operation {operation}: {how:?}");
                        self.trace.event(self.now, what);
                        self.disk(id).stop_at(operation, how);
                    } else {
                        self.stop(id, how);
                    }
                }
            }
            Attack::SyncFailure => {
                if let Some(id) = self.victim() {
                    let what = format_args!("the next sync of {id} will fail");
                    self.trace.event(self.now, what);
                    self.disk(id).fail_sync_at(0);
                }
            }
            Attack::ClockJump => {
                let id = NodeId(self.rng.below(self.machines.len().max(1) as u64) as u32);
                if (id.0 as usize) < self.machines.len() {
                    let distance = Duration::from_micros(self.rng.below(10_000_000));
                    let what = format_args!("the clock of {id} jumps by {distance:?}");
                    self.trace.event(self.now, what);
                    self.stats.clock_jumps += 1;
                    let now = self.now;
                    self.machine(id).clock.jump(now, distance);
                    self.plan_wake(id);
                }
            }
        }
    }

    /// Picks a running server, unless enough of them are down already or will be soon.
    fn victim(&mut self) -> Option<NodeId> {
        let servers = || {
            self.machines
                .iter()
                .zip(0..)
                .filter(|(m, _)| m.start.is_some())
        };
        let safe = |machine: &Machine<P>| machine.program.is_some() && machine.disk.is_safe();
        let candidates: Vec<u32> = servers().filter(|(m, _)| safe(m)).map(|(_, i)| i).collect();
        if candidates.is_empty() || servers().count() - candidates.len() >= self.faults.max_down {
            return None;
        }
        let chosen = self.rng.below(candidates.len() as u64) as usize;
        Some(NodeId(candidates[chosen]))
    }
}

/// Every start sets the clock to a random time, so that nobody can rely on it.
fn random_clock(now: Time, rng: &mut Rng, faults: &Faults) -> Clock {
    let local = Time::from_micros(rng.below(1_000_000_000_000));
    let drift = faults.clock_drift.min(999);
    Clock::new(now, local, rng.range(1_000 - drift..1_001 + drift))
}

#[cfg(test)]
mod tests {
    use aegis_env::{Disk, DiskFile};

    use super::*;

    const A: NodeId = NodeId(0);
    const B: NodeId = NodeId(1);

    /// Wakes up at regular intervals, and says hello to the other machine each time.
    struct Ticker {
        disk: Option<SimDisk>,
        interval: Duration,
        next: Time,
        ticks: Vec<Time>,
        heard: usize,
        fail: bool,
    }

    impl Ticker {
        fn new(disk: Option<SimDisk>, interval: Duration) -> Self {
            Self {
                disk,
                interval,
                next: Time::default(),
                ticks: Vec::new(),
                heard: 0,
                fail: false,
            }
        }
    }

    impl Process for Ticker {
        fn handle(&mut self, now: Time, event: Event<'_>, out: &mut Outbox) -> Result<(), Fatal> {
            if let Event::Message { bytes, .. } = event {
                assert_eq!(bytes, b"hello");
                self.heard += 1;
                return Ok(());
            }
            assert!(now >= self.next, "woken too early");
            self.ticks.push(now);
            self.next = now + self.interval;
            out.send(B, b"hello".to_vec());
            if let Some(disk) = &self.disk {
                disk.create(&format!("{}", self.ticks.len()))?.sync()?;
            }
            if self.fail {
                return Err(Fatal::new("for no reason"));
            }
            Ok(())
        }

        fn wake_at(&self) -> Option<Time> {
            Some(self.next)
        }
    }

    fn world(faults: Faults) -> Simulation<Ticker> {
        Simulation::new(Rng::from_seed(1), faults, Tracing::Keep)
    }

    /// Adds a server that ticks every 10 ms, and creates a file each time.
    fn add_ticker(simulation: &mut Simulation<Ticker>) -> NodeId {
        simulation.add_server(|boot| {
            for file in boot.disk.list()? {
                boot.disk.remove(&file)?;
            }
            Ok(Ticker::new(Some(boot.disk), Duration::from_millis(10)))
        })
    }

    #[test]
    fn waiting_takes_no_time() {
        let mut simulation = world(Faults::NONE);
        let day = Duration::from_secs(24 * 60 * 60);
        let id = simulation.add_client(Ticker::new(None, day));
        simulation.add_client(Ticker::new(None, day));
        simulation.run_for(100 * day, |_| ());
        // The first tick comes at once, and the clocks are exact.
        let ticks = &simulation.program(id).unwrap().ticks;
        assert_eq!(ticks.len(), 100);
        assert!(ticks.windows(2).all(|pair| pair[1].since(pair[0]) == day));
        assert_eq!(
            simulation.stats().events,
            400,
            "each tick is sent and received"
        );
        assert_eq!(simulation.now().since(Time::default()), 100 * day);
    }

    #[test]
    fn a_clock_may_run_at_the_wrong_speed() {
        let mut fast = 0;
        let mut starts = std::collections::BTreeSet::new();
        for seed in 0..100 {
            let faults = Faults {
                clock_drift: 200,
                ..Faults::NONE
            };
            let mut simulation = Simulation::new(Rng::from_seed(seed), faults, Tracing::Hash);
            let id = simulation.add_client(Ticker::new(None, Duration::from_millis(1)));
            simulation.add_client(Ticker::new(None, Duration::from_secs(1)));
            simulation.run_for(Duration::from_secs(1), |_| ());
            let ticks = &simulation.program(id).unwrap().ticks;
            assert!((800..=1_201).contains(&ticks.len()), "{}", ticks.len());
            fast += u32::from(ticks.len() > 1_001);
            starts.insert(ticks[0]);
        }
        assert!((30..70).contains(&fast), "{fast} of 100 clocks are fast");
        assert_eq!(starts.len(), 100, "clocks must not start at the same time");
    }

    #[test]
    fn a_program_is_woken_at_once_if_its_clock_jumps_past_the_time() {
        let faults = Faults {
            clock_jumps: Some(Duration::from_millis(100)),
            ..Faults::NONE
        };
        let mut simulation = world(faults);
        let id = simulation.add_client(Ticker::new(None, Duration::from_secs(1)));
        simulation.add_client(Ticker::new(None, Duration::from_secs(1)));
        simulation.run_for(Duration::from_secs(10), |_| ());
        // Half of the jumps hit this machine, and most of them are longer than a second.
        let (ticks, jumps) = (
            simulation.program(id).unwrap().ticks.len() as u64,
            simulation.stats().clock_jumps,
        );
        assert!(
            jumps > 50 && ticks > jumps / 3,
            "{ticks} ticks, {jumps} jumps"
        );
    }

    #[test]
    fn a_machine_that_stops_forgets_what_was_not_on_its_disk_and_comes_back() {
        for (how, stopped) in [(Stop::PowerFailure, "crash"), (Stop::Kill, "kill")] {
            let mut simulation = world(Faults::NONE);
            let id = add_ticker(&mut simulation);
            add_ticker(&mut simulation);
            simulation.run_for(Duration::from_secs(1), |_| ());
            assert!(simulation.program(id).unwrap().ticks.len() > 90);
            match how {
                Stop::PowerFailure => simulation.power_failure(id),
                Stop::Kill => simulation.kill(id),
            }
            assert!(simulation.program(id).is_none());
            let files = simulation.disk(id).list();
            assert!(files.is_err(), "nothing works after a {stopped}");
            while simulation.program(id).is_none() {
                assert!(simulation.step());
            }
            assert!(simulation.program(id).unwrap().ticks.is_empty());
            let stats = simulation.stats();
            assert_eq!((stats.power_failures + stats.kills, stats.restarts), (1, 1));
            simulation.run_for(Duration::from_secs(1), |_| ());
            assert!(simulation.program(id).unwrap().ticks.len() > 90);
        }
    }

    #[test]
    fn a_cut_stops_messages_in_one_direction_until_it_heals() {
        let mut simulation = world(Faults::NONE);
        for _ in 0..2 {
            simulation.add_client(Ticker::new(None, Duration::from_millis(10)));
        }
        let heard = |simulation: &Simulation<Ticker>| simulation.program(B).unwrap().heard;
        simulation.cut([(A, B)], Duration::from_secs(1));
        simulation.run_for(Duration::from_secs(1), |_| ());
        // B also sends to itself.
        assert!((95..=101).contains(&heard(&simulation)));
        simulation.run_for(Duration::from_secs(1), |_| ());
        assert!((290..=303).contains(&heard(&simulation)));
        assert!(simulation.stats().messages_blocked >= 100);
    }

    #[test]
    #[should_panic(expected = "n0 sends to n1, which does not exist")]
    fn a_message_to_a_machine_that_does_not_exist_is_a_mistake() {
        let mut simulation = world(Faults::NONE);
        simulation.add_client(Ticker::new(None, Duration::from_secs(1)));
        simulation.step();
    }

    #[test]
    #[should_panic(expected = "although its disk works: for no reason")]
    fn a_program_that_gives_up_for_no_reason_is_a_failure() {
        let mut simulation = world(Faults::NONE);
        let mut ticker = Ticker::new(None, Duration::from_millis(10));
        ticker.fail = true;
        simulation.add_client(ticker);
        simulation.run_for(Duration::from_secs(1), |_| ());
    }

    #[test]
    fn attacks_leave_enough_servers_alone_and_stop_when_told_to() {
        let often = Some(Duration::from_millis(20));
        let faults = Faults {
            power_failures: often,
            kills: often,
            sync_failures: often,
            partitions: often,
            max_down: 2,
            ..Faults::NONE
        };
        let mut simulation = world(faults);
        for _ in 0..5 {
            add_ticker(&mut simulation);
        }
        let mut most_down = 0;
        simulation.run_for(Duration::from_secs(60), |simulation| {
            most_down = most_down.max(simulation.down());
        });
        let stats = simulation.stats().clone();
        assert_eq!((stats.most_down, most_down), (2, 2));
        let stops = [
            stats.power_failures,
            stats.kills,
            stats.stops_after_failed_sync,
        ];
        assert!(stops.iter().all(|&count| count > 20), "{stats:?}");
        assert!(stats.messages_blocked > 1_000, "{stats:?}");

        simulation.calm();
        simulation.run_for(Duration::from_secs(5), |_| ());
        assert_eq!(simulation.down(), 0);
        let after = simulation.stats();
        assert!(after.messages > stats.messages);
        assert_eq!(after.messages_blocked, stats.messages_blocked);
        assert_eq!(after.power_failures, stats.power_failures);
        assert_eq!(after.kills, stats.kills);
    }
}
