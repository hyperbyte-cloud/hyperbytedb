//! A node that is still copying the cluster's rows answers `/health` with 200,
//! so that it can be admitted, but gets no client traffic until it is done.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use axum::Router;
use axum::routing::{any, get};
use hyperbytedb_proxy::backend::{Backend, Health};
use hyperbytedb_proxy::config::ProxyConfig;
use hyperbytedb_proxy::pool::BackendPool;
use hyperbytedb_proxy::proxy::{ProxyState, handle};

fn config() -> ProxyConfig {
    ProxyConfig {
        listen_addr: "127.0.0.1:0".into(),
        admin_listen_addr: "127.0.0.1:0".into(),
        backend_service: "127.0.0.1".into(),
        backend_port: 0,
        discovery_interval: Duration::from_secs(3600),
        health_interval: Duration::from_millis(20),
        health_path: "/health".into(),
        health_timeout: Duration::from_millis(500),
        request_timeout: Duration::from_secs(5),
        hold_timeout: Duration::from_secs(5),
        max_retries: 3,
        shutdown_grace: Duration::from_secs(1),
        self_ip: None,
        http2_prior_knowledge: false,
    }
}

/// A node that names itself in every answer, and the flag for its copy.
async fn node(name: &'static str, copying: bool) -> (Arc<Backend>, Arc<AtomicBool>) {
    let copying = Arc::new(AtomicBool::new(copying));
    let flag = Arc::clone(&copying);
    let app = Router::new()
        .route("/write", any(move || async move { name }))
        .route("/query", any(move || async move { name }))
        .route(
            "/health",
            get(move || async move {
                format!(
                    r#"{{"status":"pass","message":"m","state":"active","rows_copy_pending":{}}}"#,
                    flag.load(Ordering::SeqCst)
                )
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let backend = Arc::new(Backend::new("127.0.0.1".parse().unwrap(), port));
    (backend, copying)
}

async fn wait_for(backend: &Backend, health: Health) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while backend.health() != health {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{:?}, expected {health:?}", backend.health()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copying_backend_gets_no_traffic_until_its_copy_is_done() {
    let (full, _) = node("full", false).await;
    let (joiner, copying) = node("joiner", true).await;
    let pool = BackendPool::new(config()).unwrap();
    pool.set_backends_for_test(vec![Arc::clone(&full), Arc::clone(&joiner)])
        .await;
    tokio::spawn(Arc::clone(&pool).run_health());
    wait_for(&full, Health::Active).await;
    wait_for(&joiner, Health::Copying).await;

    let proxy = Router::new()
        .route("/write", any(handle))
        .route("/query", any(handle))
        .with_state(ProxyState::new(Arc::clone(&pool)).unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, proxy).await.unwrap() });

    let client = reqwest::Client::new();
    for path in ["query", "write"].repeat(5) {
        let resp = client.post(format!("{url}/{path}")).send().await.unwrap();
        assert_eq!(resp.text().await.unwrap(), "full", "/{path}");
    }

    copying.store(false, Ordering::SeqCst);
    wait_for(&joiner, Health::Active).await;
    let mut answered = std::collections::BTreeSet::new();
    for _ in 0..4 {
        let resp = client.post(format!("{url}/query")).send().await.unwrap();
        answered.insert(resp.text().await.unwrap());
    }
    assert!(
        answered.contains("joiner"),
        "back in rotation: {answered:?}"
    );
}
