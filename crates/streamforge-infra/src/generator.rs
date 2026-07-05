//! A deterministic synthetic event generator (no RNG dependency), mirroring a
//! fleet of devices emitting telemetry across a millisecond timeline.

use streamforge_types::{RawEvent, StreamId};

/// Parameters for the synthetic stream.
#[derive(Debug, Clone, Copy)]
pub struct GeneratorPlan {
    /// Number of events to emit.
    pub events: usize,
    /// Number of distinct device keys to cycle through.
    pub devices: usize,
    /// Milliseconds between consecutive events.
    pub interval_ms: i64,
    /// Payload size in bytes.
    pub payload_bytes: usize,
}

impl Default for GeneratorPlan {
    fn default() -> Self {
        Self {
            events: 5_000,
            devices: 16,
            interval_ms: 10,
            payload_bytes: 128,
        }
    }
}

/// A cheap deterministic hash for reproducible-but-varied values.
fn mix(seed: u64) -> u64 {
    let mut x = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

/// Generates a reproducible batch of telemetry events on the
/// `fleet.telemetry` stream.
///
/// # Panics
/// Never — all generated values are within domain bounds.
#[must_use]
pub fn generate(plan: GeneratorPlan) -> Vec<RawEvent> {
    let stream = StreamId::parse("fleet.telemetry").expect("valid stream name");
    let devices = plan.devices.max(1);
    let payload_len = plan.payload_bytes.max(1);
    (0..plan.events)
        .map(|i| {
            let ts = i as i64 * plan.interval_ms.max(1);
            let device = (mix(i as u64) as usize) % devices;
            let key = format!("device-{device:03}");
            let seed = mix(i as u64 ^ 0xABCD);
            let payload: Vec<u8> = (0..payload_len)
                .map(|b| ((seed >> (b % 56)) & 0xFF) as u8)
                .collect();
            RawEvent::new(stream.clone(), ts, key, payload).expect("within bounds")
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generates_requested_count_deterministically() {
        let plan = GeneratorPlan {
            events: 100,
            devices: 4,
            interval_ms: 5,
            payload_bytes: 8,
        };
        let a = generate(plan);
        let b = generate(plan);
        assert_eq!(a.len(), 100);
        assert_eq!(a, b);
        assert_eq!(a[1].timestamp, 5);
    }
}
