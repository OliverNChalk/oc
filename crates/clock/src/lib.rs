// Derived from Firedancer at commit 63597192: src/util/clock/fd_clock.{h,c}
// and src/disco/fd_clock_tile.h. Copyright 2022 Firedancer Contributors.
// Licensed under Apache-2.0; see LICENSE-APACHE.
// Changed: ported to Rust for one thread, integer conversion, fixed epoch,
// panic on a bad clock.

#![cfg(target_arch = "x86_64")]

//! Unix nanosecond clock on the x86-64 timestamp counter (TSC).
//!
//! Single-thread port of Firedancer's `fd_clock` (Apache-2.0).
//!
//! [`Clock::now`] scales one TSC read with values the thread owns.
//! [`Clock::housekeep`] corrects those values against the system clock once
//! per epoch. The clock never steps back: when it leads the system clock it
//! runs slower until the lead is gone.
//!
//! Pin the thread to one core. The clock does not detect a move to a core
//! whose TSC has a different offset.

use std::arch::x86_64::{__cpuid, _rdtsc};
use std::cmp::max;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Target time between recalibrations.
const EPOCH_NS: u64 = 10_000_000;
/// Weight of the newest epoch in the tick rate estimate.
const RATE_ALPHA: f64 = 0.25;
/// System clock reads in one joint read.
const JOINT_READS: usize = 3;
/// Fraction bits of [`Clock::mult`].
const SHIFT: u32 = 32;

pub struct Clock {
    /// TSC at the epoch start.
    tsc0: u64,
    /// System clock at the epoch start.
    wall0: u64,
    /// Clock value at the epoch start; never less than `wall0`.
    base: u64,
    /// Estimate of the TSC rate.
    ticks_per_ns: f64,
    /// Rate of this clock in the epoch: nanoseconds per tick, with [`SHIFT`]
    /// fraction bits.
    mult: u64,
    /// Clock value at which the epoch ends.
    recal_at: u64,
}

impl Clock {
    /// Creates a clock. Blocks for one epoch to measure the TSC rate.
    ///
    /// # Panics
    ///
    /// - If the CPU has no invariant TSC.
    /// - If the TSC or the system clock did not go forward.
    /// - If the system clock stepped by 1 ms or more during the measurement.
    #[must_use]
    pub fn new() -> Self {
        assert!(
            __cpuid(0x8000_0000).eax >= 0x8000_0007 && __cpuid(0x8000_0007).edx & (1 << 8) != 0,
            "CPU has no invariant TSC"
        );

        let start = Instant::now();
        let (tsc0, wall0) = Self::joint_read();
        std::thread::sleep(Duration::from_nanos(EPOCH_NS));
        let (tsc1, wall1) = Self::joint_read();
        let elapsed = start.elapsed().as_nanos() as u64;
        assert!(
            tsc1 > tsc0 && wall1 > wall0,
            "clock did not go forward; tsc0={tsc0} tsc1={tsc1} wall0={wall0} wall1={wall1}"
        );
        // The monotonic clock does not step, so it shows a system clock step.
        assert!(
            elapsed.abs_diff(wall1 - wall0) < 1_000_000,
            "system clock stepped; elapsed={elapsed} wall0={wall0} wall1={wall1}"
        );
        let ticks_per_ns = (tsc1 - tsc0) as f64 / (wall1 - wall0) as f64;

        Self {
            tsc0: tsc1,
            wall0: wall1,
            base: wall1,
            ticks_per_ns,
            mult: ((1u64 << SHIFT) as f64 / ticks_per_ns) as u64,
            recal_at: wall1 + EPOCH_NS,
        }
    }

    /// Returns the nanoseconds since the Unix epoch.
    ///
    /// # Panics
    ///
    /// - If the TSC is behind its value at the epoch start.
    #[inline]
    #[must_use]
    pub fn now(&self) -> u64 {
        self.at(Self::tsc())
    }

    /// Recalibrates against the system clock if the epoch is at its end.
    ///
    /// # Note
    ///
    /// Call this from the thread's loop, between hot paths. It costs one TSC
    /// read until the epoch ends.
    ///
    /// A system clock step too small to panic counts as a rate change. The
    /// clock then needs tens of epochs to agree with the system clock again.
    ///
    /// # Panics
    ///
    /// - If the TSC or the system clock did not go forward in the epoch.
    /// - If the system clock stepped forward by one epoch or more, or back by
    ///   half an epoch or more.
    /// - If the TSC rate in the epoch differs from the estimate by a factor of
    ///   2 or more.
    pub fn housekeep(&mut self) {
        if self.now() < self.recal_at {
            return;
        }

        let (tsc1, wall1) = Self::joint_read();
        self.recal(tsc1, wall1);
    }

    /// Starts a new epoch at a joint read of the TSC and the system clock.
    fn recal(&mut self, tsc1: u64, wall1: u64) {
        assert!(
            tsc1 > self.tsc0 && wall1 > self.wall0,
            "clock did not go forward; tsc0={} tsc1={tsc1} wall0={} wall1={wall1}",
            self.tsc0,
            self.wall0,
        );
        let observed = (tsc1 - self.tsc0) as f64 / (wall1 - self.wall0) as f64;
        assert!(
            0.5 * self.ticks_per_ns < observed && observed < 2.0 * self.ticks_per_ns,
            "system clock stepped or TSC rate changed; expected={} observed={observed}",
            self.ticks_per_ns,
        );

        // Average the observed rate into the estimate.
        let ticks_per_ns = self.ticks_per_ns + RATE_ALPHA * (observed - self.ticks_per_ns);
        // Step forward to the system clock, but never back.
        let base = max(wall1, self.at(tsc1));
        // Run slower to lose the lead on the system clock in one epoch.
        let lead = (base - wall1) as f64 / EPOCH_NS as f64;

        *self = Self {
            tsc0: tsc1,
            wall0: wall1,
            base,
            ticks_per_ns,
            mult: ((1u64 << SHIFT) as f64 / (ticks_per_ns + ticks_per_ns * lead)) as u64,
            recal_at: base + EPOCH_NS,
        };
    }

    /// Converts a TSC value of this epoch to nanoseconds since the Unix epoch.
    #[inline]
    fn at(&self, tsc: u64) -> u64 {
        assert!(tsc >= self.tsc0, "TSC went back; tsc0={} tsc={tsc}", self.tsc0);

        self.base + ((u128::from(tsc - self.tsc0) * u128::from(self.mult)) >> SHIFT) as u64
    }

    /// Reads the TSC and the system clock as one point in time.
    fn joint_read() -> (u64, u64) {
        let mut ticks = [0; JOINT_READS + 1];
        let mut walls = [0; JOINT_READS];
        for (tick, wall) in ticks.iter_mut().zip(&mut walls) {
            *tick = Self::tsc();
            *wall = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos() as u64;
        }
        ticks[JOINT_READS] = Self::tsc();
        assert!(ticks.is_sorted(), "TSC went back; ticks={ticks:?}");
        assert!(walls.is_sorted(), "system clock went back; walls={walls:?}");

        // Keep the system clock read with the fewest ticks around it.
        let best = (0..JOINT_READS)
            .min_by_key(|idx| ticks[idx + 1] - ticks[*idx])
            .unwrap();

        (ticks[best] + (ticks[best + 1] - ticks[best]).div_ceil(2), walls[best])
    }

    /// Reads the TSC.
    #[inline]
    fn tsc() -> u64 {
        unsafe { _rdtsc() }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A clock at 4 ticks per nanosecond that agrees with the system clock.
    fn clock() -> Clock {
        Clock {
            tsc0: 1_000,
            wall0: 5_000_000_000,
            base: 5_000_000_000,
            ticks_per_ns: 4.0,
            mult: 1 << (SHIFT - 2),
            recal_at: 5_000_000_000 + EPOCH_NS,
        }
    }

    #[test]
    fn at_scales_ticks() {
        let clock = clock();

        assert_eq!(clock.at(1_000), 5_000_000_000);
        assert_eq!(clock.at(1_000 + 4_000), 5_000_001_000);
    }

    #[test]
    #[should_panic(expected = "TSC went back")]
    fn at_tsc_behind() {
        let clock = clock();

        let _ = clock.at(1_000 - 100);
    }

    #[test]
    fn recal_in_sync() {
        let mut clock = clock();

        clock.recal(1_000 + 4 * EPOCH_NS, 5_000_000_000 + EPOCH_NS);

        assert_eq!(clock.base, 5_000_000_000 + EPOCH_NS);
        assert_eq!(clock.recal_at, 5_000_000_000 + 2 * EPOCH_NS);
        assert_eq!(clock.at(clock.tsc0 + 4_000), clock.base + 1_000);
    }

    #[test]
    fn recal_behind_steps_forward() {
        let mut clock = clock();

        // The system clock is 500ns ahead of the clock.
        let wall1 = 5_000_000_000 + EPOCH_NS + 500;
        clock.recal(1_000 + 4 * EPOCH_NS, wall1);

        assert_eq!(clock.base, wall1);
        assert!(clock.ticks_per_ns < 4.0);
        assert_eq!(clock.mult, ((1u64 << SHIFT) as f64 / clock.ticks_per_ns) as u64);
    }

    #[test]
    fn recal_ahead_slows() {
        let mut clock = clock();

        // The clock is 500ns ahead of the system clock.
        let tsc1 = 1_000 + 4 * EPOCH_NS;
        let wall1 = 5_000_000_000 + EPOCH_NS - 500;
        clock.recal(tsc1, wall1);

        // No step back.
        assert_eq!(clock.base, wall1 + 500);
        assert!(clock.mult < ((1u64 << SHIFT) as f64 / clock.ticks_per_ns) as u64);

        // One epoch later at the true rate most of the lead is gone.
        let lead = clock.at(tsc1 + 4 * EPOCH_NS).abs_diff(wall1 + EPOCH_NS);
        assert!(lead < 200, "lead={lead}");
    }

    #[test]
    #[should_panic(expected = "clock did not go forward")]
    fn recal_system_clock_step_back() {
        let mut clock = clock();

        clock.recal(1_000 + 4 * EPOCH_NS, 5_000_000_000 - 1);
    }

    #[test]
    #[should_panic(expected = "system clock stepped or TSC rate changed")]
    fn recal_system_clock_step_forward() {
        let mut clock = clock();

        // The system clock shows 3 epochs for the ticks of 1 epoch.
        clock.recal(1_000 + 4 * EPOCH_NS, 5_000_000_000 + 3 * EPOCH_NS);
    }
}
