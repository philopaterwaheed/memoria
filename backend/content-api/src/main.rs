mod db;
mod error;
mod handlers;
mod models;
mod routes;
mod state;

use db::{connect_database, initialize_database};
use routes::build_app;

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();

    let database = connect_database()
        .await
        .expect("Could not connect to Turso/libSQL");
    initialize_database(&database)
        .await
        .expect("Could not initialize the posts table");

    let app = build_app(database);
    let port = std::env::var("PORT").unwrap_or_else(|_| "3000".to_string());
    let address = format!("0.0.0.0:{port}");

    let listener = tokio::net::TcpListener::bind(&address)
        .await
        .expect("Could not bind HTTP listener");

    axum::serve(listener, app)
        .await
        .expect("HTTP server stopped unexpectedly");
}
