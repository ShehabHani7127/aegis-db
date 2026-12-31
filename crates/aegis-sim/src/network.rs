//! A network that does everything a real one does, and rather more often.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use aegis_env::{NodeId, Rng};

use crate::faults::Faults;

/// A set of directed links: the first machine cannot reach the second one.
pub(crate) type Cut = BTreeSet<(NodeId, NodeId)>;

/// Decides what happens to each message.
#[derive(Debug)]
pub(crate) struct Network {
    rng: Rng,
    /// The splits in effect, each with a number by which it can be healed.
    cuts: BTreeMap<u64, Cut>,
}

/// What becomes of a message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fate {
    /// The link is cut.
    Blocked,
    Lost,
    Arrives {
        after: Duration,
        /// The delay of the second copy, if there is one.
        again: Option<Duration>,
    },
}

impl Network {
    pub(crate) fn new(rng: Rng) -> Self {
        Self {
            rng,
            cuts: BTreeMap::new(),
        }
    }

    pub(crate) fn send(&mut self, from: NodeId, to: NodeId, faults: &Faults) -> Fate {
        // Draw all numbers first. This way a cut does not change the fate of later messages,
        // which makes it easier to see its effect when comparing two traces.
        let lost = self.rng.chance(faults.loss, 1_000);
        let twice = self.rng.chance(faults.duplicates, 1_000);
        let (after, again) = (self.delay(faults), self.delay(faults));
        if self.cuts.values().any(|cut| cut.contains(&(from, to))) {
            Fate::Blocked
        } else if lost {
            Fate::Lost
        } else {
            Fate::Arrives {
                after,
                again: twice.then_some(again),
            }
        }
    }

    fn delay(&mut self, faults: &Faults) -> Duration {
        let slowest = if self.rng.chance(faults.stragglers, 1_000) {
            2_000_000
        } else {
            5_000
        };
        Duration::from_micros(self.rng.range(100..slowest))
    }

    pub(crate) fn cut(&mut self, number: u64, cut: Cut) {
        self.cuts.insert(number, cut);
    }

    pub(crate) fn heal(&mut self, number: u64) {
        self.cuts.remove(&number);
    }

    pub(crate) fn heal_all(&mut self) {
        self.cuts.clear();
    }
}

/// Makes up a way to split the machines.
pub(crate) fn random_cut(rng: &mut Rng, machines: &[NodeId]) -> Cut {
    let links = || {
        let to = move |from| machines.iter().map(move |&to| (from, to));
        machines
            .iter()
            .copied()
            .flat_map(to)
            .filter(|(from, to)| from != to)
    };
    // Some links in no particular pattern. Machines may then disagree on who is reachable,
    // which is harder to deal with than a clean split.
    if rng.chance(1, 3) {
        return links().filter(|_| rng.chance(1, 3)).collect();
    }
    // Two groups. One of them is often a single machine.
    let alone = rng
        .chance(1, 2)
        .then(|| rng.below(machines.len() as u64) as usize);
    let sides: BTreeMap<NodeId, bool> = machines
        .iter()
        .enumerate()
        .map(|(i, &machine)| (machine, alone.map_or_else(|| rng.chance(1, 2), |a| a == i)))
        .collect();
    // In one direction only, or in both.
    let (out, back) = [(true, true), (true, false), (false, true)][rng.below(3) as usize];
    links()
        .filter(|(from, to)| match (sides[from], sides[to]) {
            (true, false) => out,
            (false, true) => back,
            _ => false,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: NodeId = NodeId(0);
    const B: NodeId = NodeId(1);

    #[test]
    fn faults_are_as_frequent_as_requested() {
        let mut network = Network::new(Rng::from_seed(1));
        let faults = Faults {
            loss: 100,
            duplicates: 200,
            stragglers: 50,
            ..Faults::NONE
        };
        let (mut lost, mut twice, mut slow) = (0, 0, 0);
        for _ in 0..100_000 {
            match network.send(A, B, &faults) {
                Fate::Blocked => panic!("no link was cut"),
                Fate::Lost => lost += 1,
                Fate::Arrives { after, again } => {
                    twice += u32::from(again.is_some());
                    slow += u32::from(after > Duration::from_millis(5));
                }
            }
        }
        assert!((9_000..11_000).contains(&lost), "{lost}");
        assert!((17_000..19_000).contains(&twice), "{twice}");
        assert!((4_000..5_000).contains(&slow), "{slow}");
    }

    #[test]
    fn a_cut_works_in_one_direction_until_it_heals() {
        let mut network = Network::new(Rng::from_seed(1));
        let blocked = |network: &mut Network, from, to| {
            network.send(from, to, &Faults::NONE) == Fate::Blocked
        };
        network.cut(1, Cut::from([(A, B)]));
        network.cut(2, Cut::from([(A, B)]));
        assert!(blocked(&mut network, A, B) && !blocked(&mut network, B, A));
        network.heal(1);
        assert!(blocked(&mut network, A, B), "the second cut is still there");
        network.heal(2);
        assert!(!blocked(&mut network, A, B));
    }

    #[test]
    fn all_kinds_of_splits_occur() {
        let machines: Vec<NodeId> = (0..5).map(NodeId).collect();
        let (mut one_way, mut both_ways, mut isolated, mut messy) = (0, 0, 0, 0);
        for seed in 0..1_000 {
            let cut = random_cut(&mut Rng::from_seed(seed), &machines);
            assert!(cut.iter().all(|(from, to)| from != to));
            // In a clean split in one direction, some machines cannot reach the others, and
            // nobody is on both sides.
            let from: BTreeSet<NodeId> = cut.iter().map(|&(from, _)| from).collect();
            let to: BTreeSet<NodeId> = cut.iter().map(|&(_, to)| to).collect();
            let symmetric = cut.iter().all(|&(from, to)| cut.contains(&(to, from)));
            if cut.is_empty() {
                // All machines were on the same side.
            } else if symmetric {
                both_ways += 1;
                isolated += u32::from(cut.len() == 8);
            } else if from.is_disjoint(&to) && cut.len() == from.len() * to.len() {
                one_way += 1;
            } else {
                messy += 1;
            }
        }
        for count in [one_way, both_ways, isolated, messy] {
            assert!(count > 80, "{one_way} {both_ways} {isolated} {messy}");
        }
    }
}
