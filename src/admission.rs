//! Per-tenant token bucket admission control.

use std::sync::Mutex;
use std::time::Instant;

use crate::tenant::TenantId;

struct Bucket {
    rate: f64,
    burst: f64,
    tokens: f64,
    last: Option<Instant>,
}

/// One token bucket per tenant. Each bucket has its own lock.
pub struct Admission {
    buckets: Vec<Mutex<Bucket>>,
}

impl Admission {
    /// `limits` holds `(records_per_second, burst)` per tenant, in tenant order.
    pub fn new(limits: &[(u32, u32)]) -> Self {
        let buckets = limits
            .iter()
            .map(|&(rate, burst)| {
                Mutex::new(Bucket {
                    rate: f64::from(rate),
                    burst: f64::from(burst),
                    tokens: f64::from(burst),
                    last: None,
                })
            })
            .collect();
        Self { buckets }
    }

    /// Takes `records` from the tenant bucket. Returns `false` when over quota.
    /// A request larger than `burst` is admitted only when the bucket is full.
    /// It then empties the bucket.
    pub fn try_acquire(&self, tenant: TenantId, records: u32, now: Instant) -> bool {
        let Some(cell) = self.buckets.get(tenant.index()) else {
            return false;
        };
        let mut b = cell.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(last) = b.last {
            let elapsed = now.saturating_duration_since(last).as_secs_f64();
            b.tokens = (b.tokens + elapsed * b.rate).min(b.burst);
        }
        b.last = Some(now);
        let need = f64::from(records);
        if need > b.burst {
            if b.tokens >= b.burst {
                b.tokens = 0.0;
                return true;
            }
            return false;
        }
        if b.tokens >= need {
            b.tokens -= need;
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn bucket_refills_over_time() {
        let a = Admission::new(&[(10, 20)]);
        let t0 = Instant::now();
        let id = TenantId(0);
        assert!(a.try_acquire(id, 20, t0));
        assert!(!a.try_acquire(id, 1, t0));
        assert!(a.try_acquire(id, 10, t0 + Duration::from_secs(1)));
        assert!(!a.try_acquire(id, 1, t0 + Duration::from_secs(1)));
        // Oversized request: refused until full, then empties the bucket.
        assert!(!a.try_acquire(id, 100, t0 + Duration::from_secs(1)));
        assert!(a.try_acquire(id, 100, t0 + Duration::from_secs(10)));
        assert!(!a.try_acquire(id, 1, t0 + Duration::from_secs(10)));
    }

    #[test]
    fn one_tenant_over_quota_does_not_affect_another() {
        let a = Admission::new(&[(1, 5), (1, 5)]);
        let t0 = Instant::now();
        assert!(a.try_acquire(TenantId(0), 5, t0));
        assert!(!a.try_acquire(TenantId(0), 1, t0));
        assert!(a.try_acquire(TenantId(1), 5, t0));
    }

    #[test]
    fn batch_larger_than_burst_is_admitted_only_when_the_bucket_is_full() {
        let a = Admission::new(&[(5, 10)]);
        let t0 = Instant::now();
        let id = TenantId(0);
        assert!(a.try_acquire(id, 25, t0));
        // After 1 s the bucket holds 5 of 10 tokens: not full.
        assert!(!a.try_acquire(id, 25, t0 + Duration::from_secs(1)));
        // 1 s more reaches 10 tokens: full again.
        assert!(a.try_acquire(id, 25, t0 + Duration::from_secs(2)));
        assert!(!a.try_acquire(id, 1, t0 + Duration::from_secs(2)));
    }

    #[test]
    fn long_idle_tenant_can_take_at_most_burst_records() {
        let a = Admission::new(&[(10, 20)]);
        let t0 = Instant::now();
        let id = TenantId(0);
        assert!(a.try_acquire(id, 1, t0));
        // One hour of refill at 10 records per second would give 36000 tokens.
        let later = t0 + Duration::from_secs(3600);
        for _ in 0..20 {
            assert!(a.try_acquire(id, 1, later));
        }
        assert!(!a.try_acquire(id, 1, later), "more than burst after idle");
    }
}
