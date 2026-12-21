#[derive(Debug)]
struct MetricNotFound;

impl std::fmt::Display for MetricNotFound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "MetricNotFound")
    }
}

impl std::error::Error for MetricNotFound {
    fn description(&self) -> &str {
        "not found"
    }
}

pub async fn get_stat(name: &str) -> std::result::Result<i64, Box<dyn std::error::Error>> {
    let metrics = reqwest::get("http://127.0.0.1:9090/metrics").await.unwrap();

    for line in metrics.text().await.unwrap().split("\n") {
        if line.starts_with(name)
            && let Some(val) = line.split(" ").last()
        {
            return Ok(val.parse()?);
        }
    }

    Err(MetricNotFound.into())
}

/// Sum every series of `name` whose labels contain all of `labels`, e.g. `user="pgdog"`.
pub async fn sum_stat(name: &str, labels: &[&str]) -> u64 {
    let metrics = reqwest::get("http://127.0.0.1:9090/metrics")
        .await
        .expect("metrics endpoint is up")
        .text()
        .await
        .expect("metrics body is text");

    metrics
        .lines()
        .filter(|line| line.starts_with(&format!("{name}{{")))
        .filter(|line| labels.iter().all(|label| line.contains(label)))
        .filter_map(|line| line.split(' ').next_back()?.parse::<u64>().ok())
        .sum()
}
