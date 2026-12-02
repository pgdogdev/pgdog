use super::*;

#[derive(Clone, Debug, Default)]
/// Database configuration.
pub(crate) struct PoolConfig {
    /// Database address.
    pub(crate) address: Address,
    /// Pool settings.
    pub(crate) config: Config,
}
