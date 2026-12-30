use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, patch, post},
};
use chrono::Utc;
use libsql::{Builder, Database, Value};
use serde::{Deserialize, Serialize};
use std::{env, sync::Arc};
use tower_http::cors::{Any, CorsLayer};

#[derive(Clone, Debug, Deserialize, Serialize)]
struct PostRecord {
    id: String,
    title: String,
    #[serde(default)]
    category: String,
    #[serde(default)]
    topics: Vec<String>,
    #[serde(default)]
    description: Option<String>,
    body: String,
    #[serde(default)]
    thumbnail_url: Option<String>,
    #[serde(default)]
    thumbnail_license: Option<String>,
    #[serde(default)]
    thumbnail_license_url: Option<String>,
    #[serde(default)]
    thumbnail_attribution: Option<String>,
    #[serde(default)]
    source_name: String,
    #[serde(default)]
    source_url: String,
    #[serde(default)]
    license: String,
    #[serde(default)]
    license_url: String,
    #[serde(default)]
    attribution: String,
    #[serde(default)]
    commercial_use_allowed: bool,
    #[serde(default)]
    attribution_required: bool,
    #[serde(default)]
    share_alike_required: bool,
    #[serde(default)]
    status: String,
    #[serde(default)]
    created_at: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum PostInput {
    One(PostRecord),
    Many(Vec<PostRecord>),
    Batch { posts: Vec<PostRecord> },
}

#[derive(Clone)]
struct AppState {
    database: Arc<Database>,
    ingest_api_key: Option<String>,
}

#[derive(Debug, Serialize)]
struct IngestResponse {
    inserted: usize,
    duplicates: usize,
}

#[derive(Debug, Serialize)]
struct ErrorResponse {
    error: String,
}

#[derive(Debug, Deserialize)]
struct ListQuery {
    #[serde(default = "default_limit")]
    limit: i64,
}

fn default_limit() -> i64 {
    100
}

#[derive(Debug)]
struct ApiError(StatusCode, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(ErrorResponse { error: self.1 })).into_response()
    }
}

async fn connect_database() -> Result<Database, String> {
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

async fn initialize_database(database: &Database) -> Result<(), String> {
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
                inserted_at TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_posts_created_at ON posts(created_at DESC);
            CREATE INDEX IF NOT EXISTS idx_posts_category ON posts(category);",
        )
        .await
        .map_err(|error| error.to_string())?;
    Ok(())
}

fn parse_topics(value: &str) -> Vec<String> {
    serde_json::from_str(value).unwrap_or_default()
}

fn optional_text(value: Option<&String>) -> String {
    value.cloned().unwrap_or_default()
}

fn row_text(row: &libsql::Row, index: i32) -> String {
    match row.get_value(index) {
        Ok(Value::Text(value)) => value,
        Ok(Value::Null) => String::new(),
        Ok(Value::Integer(value)) => value.to_string(),
        Ok(Value::Real(value)) => value.to_string(),
        Ok(Value::Blob(value)) => String::from_utf8_lossy(&value).to_string(),
        Err(_) => String::new(),
    }
}

fn row_bool(row: &libsql::Row, index: i32) -> bool {
    matches!(row.get_value(index), Ok(Value::Integer(1)))
}

async fn health() -> impl IntoResponse {
    Json(serde_json::json!({ "status": "ok" }))
}

async fn ingest_posts(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(input): Json<PostInput>,
) -> Result<Json<IngestResponse>, ApiError> {
    require_ingest_key(&state, &headers)?;

    let mut posts = match input {
        PostInput::One(post) => vec![post],
        PostInput::Many(posts) => posts,
        PostInput::Batch { posts } => posts,
    };

    for post in &mut posts {
        post.id = post.id.trim().to_string();
        if post.id.is_empty() {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                "Each post must include a non-empty id".to_string(),
            ));
        }
    }

    let connection = state
        .database
        .connect()
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;

    let mut inserted = 0;
    for post in &posts {
        let created_at = post
            .created_at
            .clone()
            .unwrap_or_else(|| Utc::now().to_rfc3339());

        let rows_inserted = connection
            .execute(
                "INSERT OR IGNORE INTO posts (
                    id, title, category, topics, description, body,
                    thumbnail_url, thumbnail_license, thumbnail_license_url, thumbnail_attribution,
                    source_name, source_url, license, license_url, attribution,
                    commercial_use_allowed, attribution_required, share_alike_required,
                    status, created_at, inserted_at
                ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10,
                          ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20, ?21)",
                libsql::params![
                    post.id.clone(),
                    post.title.clone(),
                    post.category.clone(),
                    serde_json::to_string(&post.topics).unwrap_or_default(),
                    optional_text(post.description.as_ref()),
                    post.body.clone(),
                    optional_text(post.thumbnail_url.as_ref()),
                    optional_text(post.thumbnail_license.as_ref()),
                    optional_text(post.thumbnail_license_url.as_ref()),
                    optional_text(post.thumbnail_attribution.as_ref()),
                    post.source_name.clone(),
                    post.source_url.clone(),
                    post.license.clone(),
                    post.license_url.clone(),
                    post.attribution.clone(),
                    post.commercial_use_allowed,
                    post.attribution_required,
                    post.share_alike_required,
                    post.status.clone(),
                    created_at,
                    Utc::now().to_rfc3339()
                ],
            )
            .await
            .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
        inserted += rows_inserted as usize;
    }

    Ok(Json(IngestResponse {
        inserted,
        duplicates: posts.len() - inserted,
    }))
}

async fn list_posts(
    State(state): State<AppState>,
    Query(query): Query<ListQuery>,
) -> Result<Json<Vec<PostRecord>>, ApiError> {
    let limit = query.limit.clamp(1, 500);
    let connection = state
        .database
        .connect()
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;

    let mut rows = connection
        .query(
            "SELECT id, title, category, topics, description, body,
                    thumbnail_url, thumbnail_license, thumbnail_license_url, thumbnail_attribution,
                    source_name, source_url, license, license_url, attribution,
                    commercial_use_allowed, attribution_required, share_alike_required,
                    status, created_at
             FROM posts
             ORDER BY inserted_at DESC
             LIMIT ?1",
            libsql::params![limit],
        )
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;

    let mut posts = Vec::new();
    while let Some(row) = rows
        .next()
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
    {
        posts.push(PostRecord {
            id: row_text(&row, 0),
            title: row_text(&row, 1),
            category: row_text(&row, 2),
            topics: parse_topics(&row_text(&row, 3)),
            description: Some(row_text(&row, 4)).filter(|value| !value.is_empty()),
            body: row_text(&row, 5),
            thumbnail_url: Some(row_text(&row, 6)).filter(|value| !value.is_empty()),
            thumbnail_license: Some(row_text(&row, 7)).filter(|value| !value.is_empty()),
            thumbnail_license_url: Some(row_text(&row, 8)).filter(|value| !value.is_empty()),
            thumbnail_attribution: Some(row_text(&row, 9)).filter(|value| !value.is_empty()),
            source_name: row_text(&row, 10),
            source_url: row_text(&row, 11),
            license: row_text(&row, 12),
            license_url: row_text(&row, 13),
            attribution: row_text(&row, 14),
            commercial_use_allowed: row_bool(&row, 15),
            attribution_required: row_bool(&row, 16),
            share_alike_required: row_bool(&row, 17),
            status: row_text(&row, 18),
            created_at: Some(row_text(&row, 19)).filter(|value| !value.is_empty()),
        });
    }

    Ok(Json(posts))
}

#[derive(Debug, Deserialize)]
struct UpdatePostInput {
    #[serde(default)]
    category: Option<String>,
    #[serde(default)]
    topics: Option<Vec<String>>,
    #[serde(default)]
    body: Option<String>,
}

fn require_ingest_key(state: &AppState, headers: &HeaderMap) -> Result<(), ApiError> {
    if let Some(expected) = &state.ingest_api_key {
        let provided = headers
            .get("x-api-key")
            .and_then(|header| header.to_str().ok());
        if provided != Some(expected.as_str()) {
            return Err(ApiError(
                StatusCode::UNAUTHORIZED,
                "Invalid API key".to_string(),
            ));
        }
    }
    Ok(())
}

async fn update_post(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(input): Json<UpdatePostInput>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_ingest_key(&state, &headers)?;
    let connection = state
        .database
        .connect()
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;

    let mut updated = 0usize;
    if let Some(category) = input.category {
        let category = category.trim();
        updated = connection
            .execute(
                "UPDATE posts SET category = ?1 WHERE id = ?2",
                libsql::params![category, id.clone()],
            )
            .await
            .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
            as usize;
    }
    if let Some(body) = input.body {
        let body = body.trim();
        if body.is_empty() {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                "body cannot be empty".to_string(),
            ));
        }
        updated = connection
            .execute(
                "UPDATE posts SET body = ?1 WHERE id = ?2",
                libsql::params![body, id.clone()],
            )
            .await
            .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
            as usize;
    }
    if let Some(topics) = input.topics {
        let topics = topics
            .iter()
            .map(|topic| topic.trim())
            .filter(|topic| !topic.is_empty())
            .take(5)
            .collect::<Vec<_>>();
        let topics_json = serde_json::to_string(&topics)
            .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
        updated = connection
            .execute(
                "UPDATE posts SET topics = ?1 WHERE id = ?2",
                libsql::params![topics_json, id.clone()],
            )
            .await
            .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
            as usize;
    }
    if updated == 0 {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            format!("Post {id} was not found"),
        ));
    }
    Ok(Json(serde_json::json!({ "updated": 1 })))
}

async fn delete_post(
    State(state): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Result<Json<serde_json::Value>, ApiError> {
    require_ingest_key(&state, &headers)?;
    let connection = state
        .database
        .connect()
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let deleted = connection
        .execute(
            "DELETE FROM posts WHERE id = ?1",
            libsql::params![id.clone()],
        )
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    if deleted == 0 {
        return Err(ApiError(
            StatusCode::NOT_FOUND,
            format!("Post {id} was not found"),
        ));
    }
    Ok(Json(serde_json::json!({ "deleted": 1 })))
}

fn build_app(database: Database) -> Router {
    let state = AppState {
        database: Arc::new(database),
        ingest_api_key: env::var("INGEST_API_KEY")
            .ok()
            .filter(|key| !key.is_empty()),
    };

    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any);

    Router::new()
        .route("/health", get(health))
        .route("/posts", post(ingest_posts).get(list_posts))
        .route("/posts/{id}", patch(update_post).delete(delete_post))
        .with_state(state)
        .layer(cors)
}

pub async fn vercel_app() -> Result<Router, String> {
    let database = connect_database().await?;
    initialize_database(&database).await?;
    Ok(build_app(database))
}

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
    let port = env::var("PORT").unwrap_or_else(|_| "3000".to_string());
    let address = format!("0.0.0.0:{port}");

    let listener = tokio::net::TcpListener::bind(&address)
        .await
        .expect("Could not bind HTTP listener");

    axum::serve(listener, app)
        .await
        .expect("HTTP server stopped unexpectedly");
}
