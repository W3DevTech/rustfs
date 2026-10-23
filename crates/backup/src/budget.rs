// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Daily upload budget: a sliding 24 hour byte window plus an explicit pause.
//!
//! Drive caps uploads per principal per day and does not document whether the window is rolling or
//! fixed, so the budget stays below the cap and, when Drive refuses anyway, pauses uploads until the
//! oldest reservation has left the window (the whole window when this process knows no older one).

use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::{Duration, Instant};

const WINDOW: Duration = Duration::from_secs(24 * 60 * 60);
/// A refused upload never pauses for less than this, even when the oldest reservation is about to expire.
const MIN_REFUSAL_PAUSE: Duration = Duration::from_secs(60);

#[derive(Default)]
struct State {
    /// Reservations still inside the window, oldest first.
    entries: VecDeque<(Instant, u64)>,
    paused_until: Option<Instant>,
}

pub struct DailyBudget {
    limit: u64,
    state: Mutex<State>,
}

impl DailyBudget {
    pub fn new(limit: u64) -> Self {
        Self {
            limit,
            state: Mutex::new(State::default()),
        }
    }

    /// Reserve `bytes` for an upload about to start, or return how long to wait.
    ///
    /// An upload larger than the whole limit is admitted when the window is empty, so one big object
    /// cannot block the backup forever.
    pub fn try_reserve(&self, bytes: u64) -> Result<(), Duration> {
        self.try_reserve_at(Instant::now(), bytes)
    }

    pub fn try_reserve_at(&self, now: Instant, bytes: u64) -> Result<(), Duration> {
        let mut state = self.lock();
        if let Some(until) = state.paused_until {
            if until > now {
                return Err(until - now);
            }
            state.paused_until = None;
        }
        while state
            .entries
            .front()
            .is_some_and(|(at, _)| now.saturating_duration_since(*at) >= WINDOW)
        {
            state.entries.pop_front();
        }
        let used: u64 = state.entries.iter().fold(0u64, |sum, (_, n)| sum.saturating_add(*n));
        if used == 0 || used.saturating_add(bytes) <= self.limit {
            state.entries.push_back((now, bytes));
            return Ok(());
        }
        let wait = state
            .entries
            .front()
            .map_or(Duration::from_secs(60), |(at, _)| (*at + WINDOW).saturating_duration_since(now));
        Err(wait.max(Duration::from_secs(1)))
    }

    /// Drive refused an upload with a daily-limit error: stop admitting uploads until the window rolls,
    /// that is until the oldest reservation (which includes the refused upload) expires. Returns the wait.
    pub fn pause_until_window_rolls(&self) -> Duration {
        self.pause_until_window_rolls_at(Instant::now())
    }

    pub fn pause_until_window_rolls_at(&self, now: Instant) -> Duration {
        let mut state = self.lock();
        let rolls_at = state.entries.front().map_or(now + WINDOW, |(at, _)| *at + WINDOW);
        let until = rolls_at.max(now + MIN_REFUSAL_PAUSE);
        // Never shorten a pause that is already in force.
        let until = state.paused_until.map_or(until, |current| current.max(until));
        state.paused_until = Some(until);
        until.saturating_duration_since(now)
    }

    /// Bytes still admitted in the current window. Zero while a refused upload holds a pause.
    pub fn remaining(&self) -> u64 {
        self.remaining_at(Instant::now())
    }

    pub fn remaining_at(&self, now: Instant) -> u64 {
        let state = self.lock();
        if state.paused_until.is_some_and(|until| until > now) {
            return 0;
        }
        let used: u64 = state
            .entries
            .iter()
            .filter(|(at, _)| now.saturating_duration_since(*at) < WINDOW)
            .fold(0u64, |sum, (_, n)| sum.saturating_add(*n));
        self.limit.saturating_sub(used)
    }

    pub fn limit(&self) -> u64 {
        self.limit
    }

    /// Stop admitting uploads until `until`.
    pub fn pause_until(&self, until: Instant) {
        self.lock().paused_until = Some(until);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        // The state is plain data; a panicked holder cannot leave it inconsistent.
        self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reservations_are_admitted_until_the_limit() {
        let budget = DailyBudget::new(100);
        let now = Instant::now();
        assert!(budget.try_reserve_at(now, 60).is_ok());
        assert!(budget.try_reserve_at(now, 40).is_ok());
        let wait = budget.try_reserve_at(now, 1).expect_err("over the limit");
        assert!(wait <= WINDOW && wait >= Duration::from_secs(1));
    }

    #[test]
    fn the_window_rolls_oldest_first() {
        let budget = DailyBudget::new(100);
        let start = Instant::now();
        assert!(budget.try_reserve_at(start, 100).is_ok());
        assert!(budget.try_reserve_at(start + Duration::from_secs(3600), 10).is_err());
        let wait = budget
            .try_reserve_at(start + Duration::from_secs(3600), 10)
            .expect_err("still inside the window");
        assert_eq!(wait, WINDOW - Duration::from_secs(3600));
        assert!(budget.try_reserve_at(start + WINDOW, 100).is_ok(), "the window rolled");
    }

    #[test]
    fn an_object_larger_than_the_limit_runs_alone() {
        let budget = DailyBudget::new(10);
        let now = Instant::now();
        assert!(budget.try_reserve_at(now, 1_000).is_ok());
        assert!(budget.try_reserve_at(now, 1).is_err());
    }

    #[test]
    fn a_refusal_pauses_until_the_oldest_reservation_leaves_the_window() {
        let budget = DailyBudget::new(u64::MAX);
        let start = Instant::now();
        assert!(budget.try_reserve_at(start, 5).is_ok());
        let later = start + Duration::from_secs(3600);
        assert!(budget.try_reserve_at(later, 5).is_ok());

        let wait = budget.pause_until_window_rolls_at(later);

        assert_eq!(wait, WINDOW - Duration::from_secs(3600));
        assert_eq!(budget.try_reserve_at(later, 1), Err(wait));
        assert!(budget.try_reserve_at(start + WINDOW + Duration::from_secs(1), 1).is_ok());
    }

    #[test]
    fn a_refusal_right_after_a_restart_pauses_for_the_whole_window() {
        let budget = DailyBudget::new(u64::MAX);
        let now = Instant::now();
        assert!(budget.try_reserve_at(now, 5).is_ok(), "the refused upload's own reservation");
        assert_eq!(budget.pause_until_window_rolls_at(now), WINDOW);
    }

    #[test]
    fn a_refusal_pause_has_a_floor_and_never_shortens_an_existing_pause() {
        let budget = DailyBudget::new(u64::MAX);
        let start = Instant::now();
        assert!(budget.try_reserve_at(start, 5).is_ok());
        let nearly_rolled = start + WINDOW - Duration::from_secs(1);
        assert_eq!(budget.pause_until_window_rolls_at(nearly_rolled), MIN_REFUSAL_PAUSE);

        budget.pause_until(nearly_rolled + Duration::from_secs(7200));
        assert_eq!(budget.pause_until_window_rolls_at(nearly_rolled), Duration::from_secs(7200));
    }

    #[test]
    fn a_pause_blocks_until_it_expires() {
        let budget = DailyBudget::new(u64::MAX);
        let now = Instant::now();
        budget.pause_until(now + Duration::from_secs(30));
        assert_eq!(budget.try_reserve_at(now, 1), Err(Duration::from_secs(30)));
        assert!(budget.try_reserve_at(now + Duration::from_secs(31), 1).is_ok());
    }

    #[test]
    fn remaining_bytes_follow_the_window_and_drop_to_zero_while_refused() {
        let budget = DailyBudget::new(100);
        let start = Instant::now();
        assert_eq!(budget.remaining_at(start), 100);
        assert!(budget.try_reserve_at(start, 70).is_ok());
        assert_eq!(budget.remaining_at(start), 30);
        assert_eq!(budget.remaining_at(start + WINDOW), 100, "the reservation left the window");

        budget.pause_until(start + Duration::from_secs(60));
        assert_eq!(budget.remaining_at(start), 0);
        assert_eq!(budget.remaining_at(start + Duration::from_secs(61)), 30);

        let unlimited = DailyBudget::new(10);
        assert!(unlimited.try_reserve_at(start, 1_000).is_ok());
        assert_eq!(unlimited.remaining_at(start), 0, "an oversized upload leaves nothing, never underflows");
    }
}
