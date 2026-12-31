//! Checks that transactions ran as if one after the other. `DESIGN.md` section 9.5.

use std::collections::BTreeMap;

/// A committed transaction, as its client saw it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Transaction {
    /// When the client began it and when it learned the outcome. Any unit will do, as long
    /// as later events have larger numbers.
    pub started: u64,
    /// See [`started`](Self::started).
    pub ended: u64,
    /// The position in the serial order that the database claims.
    pub timestamp: u64,
    /// What it did, in order.
    pub operations: Vec<Operation>,
}

/// One step of a transaction, with the result that the client received.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Operation {
    /// A read of a single key.
    Get {
        /// The key.
        key: Vec<u8>,
        /// The value, if there was one.
        found: Option<Vec<u8>>,
    },
    /// A read of all keys in a range.
    Scan {
        /// The start of the range.
        start: Vec<u8>,
        /// The end of the range, which is not part of it. `None` means no upper limit.
        end: Option<Vec<u8>>,
        /// The scan stopped after this many keys.
        limit: usize,
        /// The keys and values, in order.
        found: Vec<(Vec<u8>, Vec<u8>)>,
    },
    /// A write, or a delete if the value is `None`.
    Write {
        /// The key.
        key: Vec<u8>,
        /// The new value.
        value: Option<Vec<u8>>,
    },
}

/// Checks that the transactions are strictly serializable in the order of their timestamps.
///
/// It replays them against a plain map that starts out empty. Every read must match, and a
/// transaction that ended before another one started must come first.
///
/// If this returns `Ok`, that order is a legal one, so the answer does not depend on
/// trusting the timestamps. The error describes the first violation.
pub fn check_serial_order(history: &[Transaction]) -> Result<(), String> {
    let mut order: Vec<_> = history.iter().collect();
    order.sort_by_key(|transaction| transaction.timestamp);
    for pair in order.windows(2) {
        if pair[0].timestamp == pair[1].timestamp {
            return Err(format!(
                "two transactions have timestamp {}",
                pair[0].timestamp
            ));
        }
    }

    let mut map = BTreeMap::new();
    for transaction in &order {
        for operation in &transaction.operations {
            if let Some(expected) = replay(operation, &mut map) {
                return Err(format!(
                    "the transaction at {} saw {operation:?}, but expected {expected}",
                    transaction.timestamp
                ));
            }
        }
    }

    // From the last to the first, with the earliest end among those that come later.
    let mut earliest_end = u64::MAX;
    for transaction in order.iter().rev() {
        if earliest_end < transaction.started {
            return Err(format!(
                "the transaction at {} started after a later one had ended",
                transaction.timestamp
            ));
        }
        earliest_end = earliest_end.min(transaction.ended);
    }
    Ok(())
}

/// Applies an operation. If it is a read with a wrong result, returns the right one.
fn replay(operation: &Operation, map: &mut BTreeMap<Vec<u8>, Vec<u8>>) -> Option<String> {
    match operation {
        Operation::Get { key, found } => {
            let expected = map.get(key);
            (expected != found.as_ref()).then(|| format!("{expected:?}"))
        }
        Operation::Scan {
            start,
            end,
            limit,
            found,
        } => {
            let in_range = |key: &Vec<u8>| key >= start && end.as_ref().is_none_or(|end| key < end);
            let keys = map.iter().filter(|(key, _)| in_range(key)).take(*limit);
            let expected: Vec<_> = keys.map(|(k, v)| (k.clone(), v.clone())).collect();
            (expected != *found).then(|| format!("{expected:?}"))
        }
        Operation::Write { key, value } => {
            match value {
                Some(value) => map.insert(key.clone(), value.clone()),
                None => map.remove(key),
            };
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn get(key: &str, found: &str) -> Operation {
        Operation::Get {
            key: key.into(),
            found: (!found.is_empty()).then(|| found.into()),
        }
    }

    fn put(key: &str, value: &str) -> Operation {
        Operation::Write {
            key: key.into(),
            value: Some(value.into()),
        }
    }

    fn scan(start: &str, end: &str, limit: usize, found: &[(&str, &str)]) -> Operation {
        let found = found.iter().map(|&(k, v)| (k.into(), v.into()));
        Operation::Scan {
            start: start.into(),
            end: Some(end.into()),
            limit,
            found: found.collect(),
        }
    }

    fn transaction(
        started: u64,
        ended: u64,
        timestamp: u64,
        operations: &[Operation],
    ) -> Transaction {
        Transaction {
            started,
            ended,
            timestamp,
            operations: operations.to_vec(),
        }
    }

    #[test]
    fn a_legal_history_passes_in_any_order_of_the_list() {
        let delete = Operation::Write {
            key: "a".into(),
            value: None,
        };
        let mut history = vec![
            transaction(0, 1, 1, &[get("a", ""), put("a", "1"), get("a", "1")]),
            transaction(2, 9, 2, &[scan("a", "c", 9, &[("a", "1")]), put("b", "2")]),
            // Overlaps with the previous one, but claims a later position.
            transaction(3, 5, 3, &[get("b", "2"), delete]),
            transaction(6, 7, 4, &[scan("a", "c", 9, &[("b", "2")])]),
            transaction(6, 7, 5, &[put("c", "3"), scan("a", "d", 1, &[("b", "2")])]),
        ];
        assert_eq!(check_serial_order(&history), Ok(()));
        history.reverse();
        assert_eq!(check_serial_order(&history), Ok(()));
    }

    #[track_caller]
    fn assert_rejected(history: &[Transaction], reason: &str) {
        let error = check_serial_order(history).unwrap_err();
        assert!(error.contains(reason), "{error}");
    }

    #[test]
    fn a_lost_update_is_rejected() {
        let history = [
            transaction(0, 4, 1, &[get("n", ""), put("n", "1")]),
            transaction(1, 5, 2, &[get("n", ""), put("n", "1")]),
        ];
        assert_rejected(&history, "expected Some");
    }

    #[test]
    fn write_skew_is_rejected() {
        let both = scan("a", "z", 9, &[("alice", "on"), ("bob", "on")]);
        let history = [
            transaction(0, 1, 1, &[put("alice", "on"), put("bob", "on")]),
            transaction(2, 5, 4, &[both.clone(), put("alice", "off")]),
            transaction(3, 6, 5, &[both, put("bob", "off")]),
        ];
        assert_rejected(&history, "the transaction at 5 saw");
    }

    #[test]
    fn an_order_that_contradicts_real_time_is_rejected() {
        // The second one began after the first had been acknowledged, and missed it.
        let history = [
            transaction(0, 1, 2, &[put("a", "1")]),
            transaction(2, 3, 1, &[get("a", "")]),
        ];
        assert_rejected(&history, "had ended");
        let concurrent = [
            transaction(0, 3, 2, &[put("a", "1")]),
            transaction(2, 3, 1, &[get("a", "")]),
        ];
        assert_eq!(check_serial_order(&concurrent), Ok(()));
    }

    #[test]
    fn a_timestamp_can_be_used_only_once() {
        let history = [transaction(0, 1, 1, &[]), transaction(0, 1, 1, &[])];
        assert_rejected(&history, "two transactions");
    }
}
