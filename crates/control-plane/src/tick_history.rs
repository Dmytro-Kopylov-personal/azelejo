use std::collections::VecDeque;
use azulejos_core::simulation::TickEpochRecord;

const CAPACITY: usize = 500;

/// Ring buffer of the last N epoch records.
pub struct TickHistory {
    records: VecDeque<TickEpochRecord>,
}

impl TickHistory {
    pub fn new() -> Self {
        Self { records: VecDeque::with_capacity(CAPACITY) }
    }

    pub fn push(&mut self, record: TickEpochRecord) {
        if self.records.len() >= CAPACITY {
            self.records.pop_front();
        }
        self.records.push_back(record);
    }

    pub fn get_epoch(&self, epoch: u64) -> Option<&TickEpochRecord> {
        self.records.iter().find(|r| r.epoch == epoch)
    }

    pub fn range(&self, from: u64, to: u64) -> Vec<&TickEpochRecord> {
        self.records.iter().filter(|r| r.epoch >= from && r.epoch <= to).collect()
    }

    pub fn all(&self) -> Vec<&TickEpochRecord> {
        self.records.iter().collect()
    }

    pub fn latest(&self, limit: usize) -> Vec<&TickEpochRecord> {
        let skip = self.records.len().saturating_sub(limit);
        self.records.iter().skip(skip).collect()
    }
}

impl Default for TickHistory {
    fn default() -> Self { Self::new() }
}
