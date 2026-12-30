use super::*;

pub(crate) struct LbArgs<'a> {
    pub name: &'a SharedStr,
    pub shard: usize,
    pub primary: &'a Option<Pool>,
    pub addrs: &'a [PoolConfig],
    pub lb_config: LoadBalancerConfig,
    // TODO: migrate parameters below to the lb_config
    pub lb_strategy: LoadBalancingStrategy,
    pub rw_split: ReadWriteSplit,
    pub oids: Arc<Oids>,
}
