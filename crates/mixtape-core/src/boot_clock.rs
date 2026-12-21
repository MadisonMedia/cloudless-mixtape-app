//! The clock Sendspin's time sync runs on.
//!
//! A phone sleeps during a pause while the connection stays up, and Android's monotonic clock
//! (behind `Instant`, sendspin-rs's default there) stands still meanwhile. Each sleep then
//! shifts the measured offset to the server by its whole length, and the time filter needs
//! minutes to get over it: playback after a pause starts off by up to seconds. The boot
//! clock counts through sleep, so the offset stays what it was.

use sendspin::Clock;

#[cfg(any(target_os = "android", target_os = "linux"))]
mod imp {
    fn read(id: libc::clockid_t) -> i64 {
        let mut ts = libc::timespec { tv_sec: 0, tv_nsec: 0 };
        // SAFETY: a valid timespec; both clocks exist on every kernel Android runs on.
        let result = unsafe { libc::clock_gettime(id, &mut ts) };
        assert_eq!(result, 0, "clock_gettime({id}) failed");
        #[allow(clippy::unnecessary_cast)] // 32-bit targets
        let micros = ts.tv_sec as i64 * 1_000_000 + ts.tv_nsec as i64 / 1_000;
        micros
    }

    pub fn now_micros() -> i64 {
        read(libc::CLOCK_BOOTTIME)
    }

    pub fn slept_micros() -> i64 {
        read(libc::CLOCK_BOOTTIME) - read(libc::CLOCK_MONOTONIC)
    }
}

#[cfg(not(any(target_os = "android", target_os = "linux")))]
mod imp {
    use std::sync::OnceLock;
    use std::time::Instant;

    pub fn now_micros() -> i64 {
        static EPOCH: OnceLock<Instant> = OnceLock::new();
        EPOCH.get_or_init(Instant::now).elapsed().as_micros() as i64
    }

    pub fn slept_micros() -> i64 {
        0
    }
}

/// Microseconds since boot, sleep included.
pub struct BootClock;

impl Clock for BootClock {
    fn now_micros(&self) -> i64 {
        imp::now_micros()
    }
}

/// How long the device has slept since boot, in microseconds.
pub fn slept_micros() -> i64 {
    imp::slept_micros()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[test]
    fn converts_to_instants_and_back() {
        let clock = BootClock;
        let due = Instant::now() + Duration::from_secs(30);
        let micros = clock.instant_to_micros(due);
        let back = clock.micros_to_instant(micros).expect("in range");
        let off = back.max(due) - back.min(due);
        assert!(off < Duration::from_millis(5), "off by {off:?}");
    }

    #[test]
    fn sleep_is_never_negative() {
        assert!(slept_micros() >= -1_000);
    }
}
