mod db;
mod error;
mod handlers;
mod models;
mod routes;
mod state;

use db::{connect_database, initialize_database};
use routes::build_app;

pub async fn vercel_app() -> Result<axum::Router, String> {
    let database = connect_database().await?;
    initialize_database(&database).await?;
    Ok(build_app(database))
}
