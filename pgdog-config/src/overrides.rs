use clap::Args;

#[derive(Debug, Clone, Default, Args)]
pub struct Overrides {
    /// Size of the connection pool.
    #[arg(short = 'p', long = "pool-size", value_name = "POOL_SIZE")]
    pub default_pool_size: Option<usize>,

    /// Minimum number of idle connections to maintain open.
    #[arg(short, long)]
    pub min_pool_size: Option<usize>,

    /// Run the pooler in session mode.
    #[arg(short, long)]
    pub session_mode: Option<bool>,

    #[arg(long)]
    pub port: Option<u16>,
}
