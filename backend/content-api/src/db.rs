use super::error::ApiError;
use axum::http::StatusCode;
use libsql::{Builder, Database, Value};
use std::env;

pub async fn connect_database() -> Result<Database, String> {
    let url = env::var("TURSO_DATABASE_URL")
        .or_else(|_| env::var("LIBSQL_URL"))
        .ok()
        .filter(|url| !url.is_empty())
        .or_else(|| {
            if env::var_os("VERCEL").is_some() {
                None
            } else {
                Some("file:/tmp/post-creation.db".to_string())
            }
        })
        .ok_or_else(|| "Set TURSO_DATABASE_URL to a persistent database URL".to_string())?;

    if url.starts_with("libsql://") || url.starts_with("https://") {
        let token = env::var("TURSO_AUTH_TOKEN")
            .or_else(|_| env::var("LIBSQL_AUTH_TOKEN"))
            .unwrap_or_default();
        Builder::new_remote(url, token)
            .build()
            .await
            .map_err(|error| error.to_string())
    } else {
        Builder::new_local(url.trim_start_matches("file:").to_string())
            .build()
            .await
            .map_err(|error| error.to_string())
    }
}

pub async fn initialize_database(database: &Database) -> Result<(), String> {
    let connection = database.connect().map_err(|error| error.to_string())?;
    connection
        .execute_batch(
            "CREATE TABLE IF NOT EXISTS posts (
                id TEXT PRIMARY KEY NOT NULL,
                title TEXT NOT NULL,
                category TEXT,
                topics TEXT,
                description TEXT,
                body TEXT NOT NULL,
                thumbnail_url TEXT,
                thumbnail_license TEXT,
                thumbnail_license_url TEXT,
                thumbnail_attribution TEXT,
                source_name TEXT,
                source_url TEXT,
                license TEXT,
                license_url TEXT,
                attribution TEXT,
                commercial_use_allowed INTEGER NOT NULL DEFAULT 0,
                attribution_required INTEGER NOT NULL DEFAULT 0,
                share_alike_required INTEGER NOT NULL DEFAULT 0,
                status TEXT,
                created_at TEXT,
                upvotes INTEGER NOT NULL DEFAULT 0,
                downvotes INTEGER NOT NULL DEFAULT 0,
                inserted_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_posts_created_at ON posts(created_at DESC);
            CREATE INDEX IF NOT EXISTS idx_posts_category ON posts(category);
            CREATE TABLE IF NOT EXISTS users (
                user_id TEXT PRIMARY KEY NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS user_preferences (
                user_id TEXT PRIMARY KEY NOT NULL,
                categories TEXT NOT NULL DEFAULT '[]',
                topics TEXT NOT NULL DEFAULT '[]',
                updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS post_votes (
                post_id TEXT NOT NULL,
                user_id TEXT NOT NULL,
                vote INTEGER NOT NULL CHECK (vote IN (-1, 1)),
                PRIMARY KEY (post_id, user_id)
            );
            CREATE TABLE IF NOT EXISTS post_comments (
                id TEXT PRIMARY KEY NOT NULL,
                post_id TEXT NOT NULL,
                user_id TEXT NOT NULL,
                body TEXT NOT NULL,
                created_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_post_comments_post_created
                ON post_comments(post_id, created_at);
            CREATE TABLE IF NOT EXISTS post_reports (
                id TEXT PRIMARY KEY NOT NULL,
                post_id TEXT NOT NULL,
                user_id TEXT NOT NULL,
                reason TEXT NOT NULL,
                details TEXT NOT NULL,
                created_at TEXT NOT NULL,
                UNIQUE (post_id, user_id)
            );",
        )
        .await
        .map_err(|error| error.to_string())?;

    Ok(())
}

pub fn parse_topics(value: &str) -> Vec<String> {
    serde_json::from_str(value).unwrap_or_default()
}

pub fn optional_text(value: Option<&String>) -> String {
    value.cloned().unwrap_or_default()
}

pub fn row_text(row: &libsql::Row, index: i32) -> String {
    match row.get_value(index) {
        Ok(Value::Text(value)) => value,
        Ok(Value::Null) => String::new(),
        Ok(Value::Integer(value)) => value.to_string(),
        Ok(Value::Real(value)) => value.to_string(),
        Ok(Value::Blob(value)) => String::from_utf8_lossy(&value).to_string(),
        Err(_) => String::new(),
    }
}

pub fn row_bool(row: &libsql::Row, index: i32) -> bool {
    matches!(row.get_value(index), Ok(Value::Integer(1)))
}

pub fn row_integer(row: &libsql::Row, index: i32) -> i64 {
    match row.get_value(index) {
        Ok(Value::Integer(value)) => value,
        _ => 0,
    }
}

pub fn validate_user_id(user_id: &str) -> Result<(), ApiError> {
    uuid::Uuid::parse_str(user_id).map(|_| ()).map_err(|_| {
        ApiError(
            StatusCode::BAD_REQUEST,
            "user_id must be a UUID".to_string(),
        )
    })
}

pub async fn require_user(connection: &libsql::Connection, user_id: &str) -> Result<(), ApiError> {
    let mut rows = connection
        .query(
            "SELECT 1 FROM users WHERE user_id = ?1",
            libsql::params![user_id.to_string()],
        )
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    if rows
        .next()
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
        .is_none()
    {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            "User was not found; register the device first".to_string(),
        ));
    }
    Ok(())
}

pub async fn require_post(connection: &libsql::Connection, post_id: &str) -> Result<(), ApiError> {
    let mut rows = connection
        .query(
            "SELECT 1 FROM posts WHERE id = ?1",
            libsql::params![post_id.to_string()],
        )
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    if rows
        .next()
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
        .is_none()
    {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            format!("Post {post_id} was not found"),
        ));
    }
    Ok(())
}
