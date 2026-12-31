use clap::Args;

#[derive(Debug, Clone, Default, Args)]
pub struct Overrides {
    /// Size of the connection pool.
    #[arg(long = "pool_size")]
    pub default_pool_size: Option<usize>,

    /// Minimum number of idle connections to maintain open.
    #[arg(long)]
    pub min_pool_size: Option<usize>,

    /// Run the pooler in session mode.
    #[arg(long)]
    pub session_mode: Option<bool>,

    #[arg(long)]
    pub port: Option<u16>,
}
