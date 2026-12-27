#[path = "../src/main.rs"]
#[allow(dead_code)]
mod posts;

use tower::ServiceBuilder;
use vercel_runtime::{Error, axum::VercelLayer};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let app = posts::vercel_app().await.map_err(std::io::Error::other)?;
    let service = ServiceBuilder::new().layer(VercelLayer::new()).service(app);

    vercel_runtime::run(service).await
}
