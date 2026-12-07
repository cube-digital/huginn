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
            if bool::from(stored.as_slice().ct_eq(token)) {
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
}
