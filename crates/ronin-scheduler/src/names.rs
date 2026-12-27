//! Allocation names and indexes.
//!
//! The docs only say a name is "derived from the job name, task group name,
//! and allocation index"; ronin uses `<job>.<group>[<index>]` (plan Q13).
//! `NOMAD_ALLOC_INDEX` runs from 0 to count − 1, so new allocations take the
//! lowest free index and scale-down stops the highest ones (plan Q14).

use std::collections::BTreeSet;

/// The name of allocation `index` of `group` in job `job_id`.
#[must_use]
pub fn alloc_name(job_id: &str, group: &str, index: usize) -> String {
    format!("{job_id}.{group}[{index}]")
}

/// The index in an allocation name, if it has one.
#[must_use]
pub fn alloc_index(name: &str) -> Option<usize> {
    let rest = name.strip_suffix(']')?;
    let (_, digits) = rest.rsplit_once('[')?;
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// The indexes in use in a group.
#[derive(Debug, Clone, Default)]
pub struct Indexes {
    used: BTreeSet<usize>,
    /// Every index below it is in use; none is ever given back.
    next: usize,
}

impl Indexes {
    /// The indexes of `names`; names without an index are skipped.
    pub fn of<'a>(names: impl Iterator<Item = &'a str>) -> Self {
        Self {
            used: names.filter_map(alloc_index).collect(),
            next: 0,
        }
    }

    /// The lowest index not in use, which is then marked used.
    pub fn claim(&mut self) -> usize {
        while !self.used.insert(self.next) {
            self.next += 1;
        }
        self.next
    }

    /// The `n` highest indexes in use, highest first.
    #[must_use]
    pub fn highest(&self, n: usize) -> Vec<usize> {
        self.used.iter().rev().take(n).copied().collect()
    }
}
