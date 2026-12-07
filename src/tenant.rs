//! Tenant token resolution.

use subtle::ConstantTimeEq;

/// Index of a tenant in the configured list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TenantId(pub u32);

impl TenantId {
    pub fn index(self) -> usize {
        self.0 as usize
    }
}

#[cfg(test)]
thread_local! {
    /// Number of token comparisons on this thread. Only tests read it.
    static COMPARISONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Compares one stored token with `token` in constant time.
fn token_matches(stored: &[u8], token: &[u8]) -> bool {
    #[cfg(test)]
    COMPARISONS.with(|c| c.set(c.get() + 1));
    bool::from(stored.ct_eq(token))
}

/// Tenant names and tokens, in configuration order.
pub struct Tenants {
    entries: Vec<(String, Vec<u8>)>,
}

impl Tenants {
    pub fn new(pairs: Vec<(String, String)>) -> Self {
        let entries = pairs
            .into_iter()
            .map(|(name, token)| (name, token.into_bytes()))
            .collect();
        Self { entries }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Compares `token` with every stored token. Does not return early.
    pub fn resolve(&self, token: &[u8]) -> Option<TenantId> {
        let mut found = None;
        for (i, (_, stored)) in self.entries.iter().enumerate() {
            if token_matches(stored, token) {
                found = Some(TenantId(i as u32));
            }
        }
        found
    }

    /// Returns the tenant name. Panics if `id` did not come from this list.
    pub fn name(&self, id: TenantId) -> &str {
        &self.entries[id.index()].0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_token_resolves_to_none() {
        let t = Tenants::new(vec![
            ("a".into(), "tok-a".into()),
            ("b".into(), "tok-b".into()),
        ]);
        assert_eq!(t.resolve(b"nope"), None);
        let id = t.resolve(b"tok-b").unwrap();
        assert_eq!(t.name(id), "b");
    }

    #[test]
    fn resolve_compares_every_token_even_when_the_first_one_matches() {
        let t = Tenants::new(vec![
            ("a".into(), "tok-a".into()),
            ("b".into(), "tok-b".into()),
            ("c".into(), "tok-c".into()),
        ]);
        COMPARISONS.with(|c| c.set(0));
        assert_eq!(t.resolve(b"tok-a"), Some(TenantId(0)));
        assert_eq!(COMPARISONS.with(std::cell::Cell::get), t.len());
    }
}
