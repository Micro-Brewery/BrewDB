//! Instrument the SDK transport without changing its proxy, TLS, timeout or
//! retry settings. A connector belongs to one storage profile.
use object_store::{
    ClientOptions,
    client::{
        HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService,
        ReqwestConnector,
    },
};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

#[derive(Debug, Default, Clone)]
pub(crate) struct HttpMetrics {
    attempts: Arc<AtomicU64>,
}
impl HttpMetrics {
    pub(crate) fn attempts(&self) -> u64 {
        self.attempts.load(Ordering::Relaxed)
    }
}
impl HttpConnector for HttpMetrics {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(Transport {
            client: ReqwestConnector::default().connect(options)?,
            metrics: self.clone(),
        }))
    }
}
#[derive(Debug)]
struct Transport {
    client: HttpClient,
    metrics: HttpMetrics,
}
#[async_trait::async_trait]
impl HttpService for Transport {
    async fn call(&self, request: HttpRequest) -> Result<HttpResponse, HttpError> {
        self.metrics.attempts.fetch_add(1, Ordering::Relaxed);
        self.client.execute(request).await
    }
}
