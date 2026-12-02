use super::*;

#[derive(Debug)]
pub(crate) struct ClusterShardConfig {
    pub(crate) primary: Option<PoolConfig>,
    pub(crate) replicas: Vec<PoolConfig>,
}

impl ClusterShardConfig {
    pub(crate) fn pooler_mode(&self) -> PoolerMode {
        // One of these will exist.

        if let Some(ref primary) = self.primary {
            return primary.config.pooler_mode;
        }

        self.replicas
            .first()
            .map(|replica| replica.config.pooler_mode)
            .unwrap_or_default()
    }
}
