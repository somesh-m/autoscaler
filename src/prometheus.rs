//! Database-independent Prometheus HTTP transport for float samples.
use std::{collections::BTreeMap, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use reqwest::{Client, Url};
use serde::Deserialize;

pub const DEFAULT_URL: &str = "http://localhost:9090";

#[derive(Clone)]
pub struct Prometheus {
    client: Client,
    base: Url,
}

#[derive(Debug, Deserialize)]
struct Response {
    status: String,
    data: Option<Data>,
    error: Option<String>,
    #[serde(default)]
    warnings: Vec<String>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "resultType", content = "result", rename_all = "lowercase")]
enum Data {
    Vector(Vec<Instant>),
    Matrix(Vec<Series>),
}

pub type Labels = BTreeMap<String, String>;

#[derive(Clone, Debug)]
pub struct Sample {
    pub timestamp: f64,
    pub value: f64,
}

impl<'de> Deserialize<'de> for Sample {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        let (timestamp, text) = <(f64, String)>::deserialize(d)?;
        let value = text.parse::<f64>().map_err(Error::custom)?;
        if !timestamp.is_finite() || !value.is_finite() {
            return Err(Error::custom("non-finite Prometheus sample"));
        }
        Ok(Self { timestamp, value })
    }
}

#[derive(Debug, Deserialize)]
pub struct Instant {
    pub metric: Labels,
    pub value: Sample,
}

#[derive(Clone, Debug, Deserialize)]
pub struct Series {
    pub metric: Labels,
    pub values: Vec<Sample>,
}

impl Prometheus {
    pub fn from_env() -> Result<Self> {
        match std::env::var("PROMETHEUS_URL") {
            Ok(url) => Self::new(&url),
            Err(std::env::VarError::NotPresent) => Self::new(DEFAULT_URL),
            Err(err) => Err(err.into()),
        }
    }

    pub fn new(address: &str) -> Result<Self> {
        Self::with_timeout(address, Duration::from_secs(8))
    }

    fn with_timeout(address: &str, timeout: Duration) -> Result<Self> {
        let base = Url::parse(&format!("{}/", address.trim_end_matches('/')))
            .context("invalid PROMETHEUS_URL")?;
        ensure!(
            matches!(base.scheme(), "http" | "https")
                && base.has_host()
                && base.username().is_empty()
                && base.password().is_none()
                && base.query().is_none()
                && base.fragment().is_none(),
            "PROMETHEUS_URL must be an HTTP(S) base URL without credentials, query or fragment"
        );
        let client = Client::builder()
            .timeout(timeout)
            .connect_timeout(Duration::from_secs(3))
            .redirect(reqwest::redirect::Policy::none())
            .build()?;
        Ok(Self { client, base })
    }

    async fn request(
        &self,
        endpoint: &str,
        query: &str,
        params: &[(&str, String)],
    ) -> Result<Data> {
        ensure!(!query.trim().is_empty(), "empty Prometheus query");
        let response = self
            .client
            .get(self.base.join(endpoint)?)
            .query(&[("query", query)])
            .query(params)
            .send()
            .await
            .map_err(reqwest::Error::without_url)
            .with_context(|| format!("Prometheus {endpoint} request failed"))?;
        let status = response.status();
        ensure!(
            status.is_success(),
            "Prometheus {endpoint} returned HTTP {status}"
        );
        let body: Response = response
            .json()
            .await
            .map_err(reqwest::Error::without_url)
            .context("invalid Prometheus response")?;
        ensure!(
            body.status == "success",
            "Prometheus error: {}",
            body.error.as_deref().unwrap_or("no details")
        );
        ensure!(
            body.warnings.is_empty(),
            "Prometheus returned potentially partial results: {:?}",
            body.warnings
        );
        let data = body.data.context("missing Prometheus response data")?;
        if let Data::Matrix(series) = &data {
            for row in series {
                ensure!(
                    !row.values.is_empty()
                        && row
                            .values
                            .windows(2)
                            .all(|w| w[0].timestamp < w[1].timestamp),
                    "empty or unordered Prometheus series"
                );
            }
        }
        Ok(data)
    }

    pub async fn query(&self, query: &str) -> Result<Vec<Instant>> {
        match self.request("api/v1/query", query, &[]).await? {
            Data::Vector(v) => Ok(v),
            _ => bail!("expected Prometheus instant vector"),
        }
    }

    /// Evaluate a range selector at one instant. These are actual scrape
    /// timestamps, unlike the evaluation steps returned by query_range.
    pub async fn query_samples(&self, query: &str) -> Result<Vec<Series>> {
        match self.request("api/v1/query", query, &[]).await? {
            Data::Matrix(v) => Ok(v),
            _ => bail!("expected Prometheus range vector"),
        }
    }

    /// Unix seconds for both endpoints. Step is expressed in seconds.
    pub async fn query_range(
        &self,
        query: &str,
        start: i64,
        end: i64,
        step: u32,
    ) -> Result<Vec<Series>> {
        ensure!(
            start <= end && step > 0,
            "invalid Prometheus time range or step"
        );
        let params = [
            ("start", start.to_string()),
            ("end", end.to_string()),
            ("step", step.to_string()),
        ];
        match self.request("api/v1/query_range", query, &params).await? {
            Data::Matrix(v) => Ok(v),
            _ => bail!("expected Prometheus matrix"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
    };

    async fn server(status: u16, body: &'static str) -> (Prometheus, tokio::task::JoinHandle<Url>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/prom/", listener.local_addr().unwrap());
        let handle = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = BufReader::new(stream);
            let mut request = String::new();
            socket.read_line(&mut request).await.unwrap();
            let path = request.split_whitespace().nth(1).unwrap();
            let url = Url::parse(&format!("http://localhost{path}")).unwrap();
            let mut line = String::new();
            while socket.read_line(&mut line).await.unwrap() > 0 && line != "\r\n" {
                line.clear();
            }
            let response = format!(
                "HTTP/1.1 {status} Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            socket.write_all(response.as_bytes()).await.unwrap();
            url
        });
        (Prometheus::new(&url).unwrap(), handle)
    }

    #[tokio::test]
    async fn instant_query_preserves_labels_and_encodes_promql() {
        let (client,request)=server(200,r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"pod":"a"},"value":[12.25,"1.2e3"]}]}}"#).await;
        let query = r#"up{job="a&b"} + 1"#;
        let rows = client.query(query).await.unwrap();
        assert_eq!(rows[0].metric["pod"], "a");
        assert_eq!(rows[0].value.timestamp, 12.25);
        assert_eq!(rows[0].value.value, 1200.);
        let url = request.await.unwrap();
        assert_eq!(url.path(), "/prom/api/v1/query");
        assert_eq!(url.query_pairs().next().unwrap().1, query);
    }

    #[tokio::test]
    async fn range_and_raw_queries_use_distinct_endpoints() {
        let body = r#"{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[[10,"1"],[15,"0"]]}]}}"#;
        let (client, request) = server(200, body).await;
        let rows = client.query_range("up", 10, 15, 5).await.unwrap();
        assert_eq!(rows[0].values[1].value, 0.);
        let url = request.await.unwrap();
        assert_eq!(url.path(), "/prom/api/v1/query_range");
        assert_eq!(url.query(), Some("query=up&start=10&end=15&step=5"));
        assert!(client.query_range("up", 0, 1, 0).await.is_err());
        assert!(client.query_range("up", 15, 10, 1).await.is_err());
        let (client, request) = server(200, body).await;
        assert_eq!(
            client.query_samples("up[60s]").await.unwrap()[0]
                .values
                .len(),
            2
        );
        assert_eq!(request.await.unwrap().path(), "/prom/api/v1/query");
    }

    #[tokio::test]
    async fn rejects_http_api_partial_and_invalid_responses() {
        for (status, body) in [
            (503, "unavailable"),
            (200, "not json"),
            (200, r#"{"status":"error","error":"bad query"}"#),
            (200, r#"{"status":"success"}"#),
            (
                200,
                r#"{"status":"success","data":{"resultType":"matrix","result":[]}}"#,
            ),
            (
                200,
                r#"{"status":"success","warnings":["partial data"],"data":{"resultType":"vector","result":[]}}"#,
            ),
            (
                200,
                r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[12,"NaN"]}]}}"#,
            ),
            (
                200,
                r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[12]}]}}"#,
            ),
        ] {
            let (client, request) = server(status, body).await;
            assert!(client.query("up").await.is_err());
            request.await.unwrap();
        }
    }

    #[tokio::test]
    async fn handles_timeout_and_connection_refusal() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let client = Prometheus::with_timeout(&url, Duration::from_millis(100)).unwrap();
        let error = client.query("up").await.unwrap_err();
        assert!(error.downcast_ref::<reqwest::Error>().unwrap().is_timeout());
        drop(listener);
        assert!(client.query("up").await.is_err());
    }
}

#[cfg(test)]
#[tokio::test]
#[ignore = "requires a reachable PROMETHEUS_URL"]
async fn live_prometheus_query_endpoints() -> Result<()> {
    let client = Prometheus::from_env()?;
    let now = chrono::Utc::now().timestamp();
    let instant = client.query("vector(1)").await?;
    ensure!(
        instant.len() == 1 && instant[0].value.value == 1.,
        "unexpected instant vector"
    );
    let range = client.query_range("vector(1)", now - 30, now, 10).await?;
    ensure!(
        range.len() == 1
            && range[0].values.len() == 4
            && range[0].values.iter().all(|point| point.value == 1.),
        "unexpected range results"
    );
    Ok(())
}
