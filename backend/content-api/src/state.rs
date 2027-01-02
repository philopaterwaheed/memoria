use libsql::Database;
use std::sync::Arc;

#[derive(Clone)]
pub struct AppState {
    pub database: Arc<Database>,
    pub ingest_api_key: Option<String>,
}
