use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, patch, post, put},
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
    #[serde(default)]
    upvotes: i64,
    #[serde(default)]
    downvotes: i64,
    #[serde(default)]
    viewer_vote: i64,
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

#[derive(Debug, Deserialize)]
struct RegisterUserInput {
    user_id: String,
}

#[derive(Debug, Serialize)]
struct UserRecord {
    user_id: String,
    created_at: String,
}

#[derive(Debug, Deserialize)]
struct PreferencesInput {
    categories: Vec<String>,
    topics: Vec<String>,
}

#[derive(Debug, Serialize)]
struct PreferencesRecord {
    categories: Vec<String>,
    topics: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct VoteInput {
    user_id: String,
    vote: i64,
}

#[derive(Debug, Serialize)]
struct VoteResponse {
    upvotes: i64,
    downvotes: i64,
    viewer_vote: i64,
}

#[derive(Debug, Deserialize)]
struct CommentInput {
    user_id: String,
    body: String,
}

#[derive(Debug, Serialize)]
struct CommentRecord {
    id: String,
    body: String,
    created_at: String,
}

#[derive(Debug, Deserialize)]
struct ReportInput {
    user_id: String,
    reason: String,
    #[serde(default)]
    details: String,
}

#[derive(Debug, Deserialize)]
struct ReportsQuery {
    #[serde(default = "default_limit")]
    limit: i64,
}

#[derive(Debug, Serialize)]
struct ReportRecord {
    id: String,
    post_id: String,
    user_id: String,
    reason: String,
    details: String,
    created_at: String,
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
    #[serde(default)]
    user_id: Option<String>,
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

fn row_integer(row: &libsql::Row, index: i32) -> i64 {
    match row.get_value(index) {
        Ok(Value::Integer(value)) => value,
        _ => 0,
    }
}

fn validate_user_id(user_id: &str) -> Result<(), ApiError> {
    uuid::Uuid::parse_str(user_id).map(|_| ()).map_err(|_| {
        ApiError(
            StatusCode::BAD_REQUEST,
            "user_id must be a UUID".to_string(),
        )
    })
}

async fn require_user(connection: &libsql::Connection, user_id: &str) -> Result<(), ApiError> {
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

async fn require_post(connection: &libsql::Connection, post_id: &str) -> Result<(), ApiError> {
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

async fn health() -> impl IntoResponse {
    Json(serde_json::json!({ "status": "ok" }))
}

async fn register_user(
    State(state): State<AppState>,
    Json(input): Json<RegisterUserInput>,
) -> Result<Json<UserRecord>, ApiError> {
    let user_id = input.user_id.trim();
    validate_user_id(user_id)?;
    let connection = state
        .database
        .connect()
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let created_at = Utc::now().to_rfc3339();
    connection
        .execute(
            "INSERT OR IGNORE INTO users (user_id, created_at) VALUES (?1, ?2)",
            libsql::params![user_id.to_string(), created_at.clone()],
        )
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let mut rows = connection
        .query(
            "SELECT created_at FROM users WHERE user_id = ?1",
            libsql::params![user_id.to_string()],
        )
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let row = rows
        .next()
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
        .ok_or_else(|| {
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not load registered user".to_string(),
            )
        })?;
    Ok(Json(UserRecord {
        user_id: user_id.to_string(),
        created_at: row_text(&row, 0),
    }))
}

fn normalize_preferences(values: Vec<String>, label: &str) -> Result<Vec<String>, ApiError> {
    let mut normalized = Vec::new();
    for value in values {
        let value = value.trim();
        if value.is_empty() {
            continue;
        }
        if value.chars().count() > 80 {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!("Each preferred {label} must be 80 characters or fewer"),
            ));
        }
        if !normalized
            .iter()
            .any(|existing: &String| existing.eq_ignore_ascii_case(value))
        {
            normalized.push(value.to_string());
        }
        if normalized.len() > 20 {
            return Err(ApiError(
                StatusCode::BAD_REQUEST,
                format!("Choose no more than 20 preferred {label}"),
            ));
        }
    }
    Ok(normalized)
}

async fn get_user_preferences(
    State(state): State<AppState>,
    Path(user_id): Path<String>,
) -> Result<Json<PreferencesRecord>, ApiError> {
    validate_user_id(&user_id)?;
    let connection = state
        .database
        .connect()
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    require_user(&connection, &user_id).await?;
    let mut rows = connection
        .query(
            "SELECT categories, topics FROM user_preferences WHERE user_id = ?1",
            libsql::params![user_id],
        )
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let Some(row) = rows
        .next()
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
    else {
        return Ok(Json(PreferencesRecord {
            categories: Vec::new(),
            topics: Vec::new(),
        }));
    };
    Ok(Json(PreferencesRecord {
        categories: parse_topics(&row_text(&row, 0)),
        topics: parse_topics(&row_text(&row, 1)),
    }))
}

async fn save_user_preferences(
    State(state): State<AppState>,
    Path(user_id): Path<String>,
    Json(input): Json<PreferencesInput>,
) -> Result<Json<PreferencesRecord>, ApiError> {
    validate_user_id(&user_id)?;
    let categories = normalize_preferences(input.categories, "categories")?;
    let topics = normalize_preferences(input.topics, "topics")?;
    let categories_json = serde_json::to_string(&categories)
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let topics_json = serde_json::to_string(&topics)
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let connection = state
        .database
        .connect()
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    require_user(&connection, &user_id).await?;
    connection
        .execute(
            "INSERT INTO user_preferences (user_id, categories, topics, updated_at)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(user_id) DO UPDATE SET
                categories = excluded.categories,
                topics = excluded.topics,
                updated_at = excluded.updated_at",
            libsql::params![
                user_id,
                categories_json,
                topics_json,
                Utc::now().to_rfc3339()
            ],
        )
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    Ok(Json(PreferencesRecord { categories, topics }))
}

async fn vote_on_post(
    State(state): State<AppState>,
    Path(post_id): Path<String>,
    Json(input): Json<VoteInput>,
) -> Result<Json<VoteResponse>, ApiError> {
    validate_user_id(input.user_id.trim())?;
    if !(-1..=1).contains(&input.vote) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "vote must be -1, 0, or 1".to_string(),
        ));
    }
    let connection = state
        .database
        .connect()
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    require_user(&connection, input.user_id.trim()).await?;
    require_post(&connection, &post_id).await?;
    let mut previous_vote_rows = connection
        .query(
            "SELECT COALESCE((SELECT vote FROM post_votes WHERE post_id = ?1 AND user_id = ?2), 0)",
            libsql::params![post_id.clone(), input.user_id.trim().to_string()],
        )
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let previous_vote = previous_vote_rows
        .next()
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
        .map(|row| row_integer(&row, 0))
        .ok_or_else(|| {
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not load previous vote".to_string(),
            )
        })?;
    if input.vote == 0 {
        connection
            .execute(
                "DELETE FROM post_votes WHERE post_id = ?1 AND user_id = ?2",
                libsql::params![post_id.clone(), input.user_id.trim().to_string()],
            )
            .await
            .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    } else {
        connection
            .execute(
                "INSERT INTO post_votes (post_id, user_id, vote)
                 VALUES (?1, ?2, ?3)
                 ON CONFLICT(post_id, user_id) DO UPDATE SET vote = excluded.vote",
                libsql::params![
                    post_id.clone(),
                    input.user_id.trim().to_string(),
                    input.vote
                ],
            )
            .await
            .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    }
    let upvote_delta = (input.vote == 1) as i64 - (previous_vote == 1) as i64;
    let downvote_delta = (input.vote == -1) as i64 - (previous_vote == -1) as i64;
    connection
        .execute(
            "UPDATE posts
             SET upvotes = upvotes + ?1,
                 downvotes = downvotes + ?2
             WHERE id = ?3",
            libsql::params![upvote_delta, downvote_delta, post_id.clone()],
        )
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let mut rows = connection
        .query(
            "SELECT
                upvotes,
                downvotes,
                COALESCE((SELECT vote FROM post_votes WHERE post_id = ?1 AND user_id = ?2), 0)
             FROM posts
             WHERE id = ?1",
            libsql::params![post_id, input.user_id.trim().to_string()],
        )
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let row = rows
        .next()
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
        .ok_or_else(|| {
            ApiError(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Could not load vote totals".to_string(),
            )
        })?;
    Ok(Json(VoteResponse {
        upvotes: row_integer(&row, 0),
        downvotes: row_integer(&row, 1),
        viewer_vote: row_integer(&row, 2),
    }))
}

async fn list_comments(
    State(state): State<AppState>,
    Path(post_id): Path<String>,
) -> Result<Json<Vec<CommentRecord>>, ApiError> {
    let connection = state
        .database
        .connect()
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    require_post(&connection, &post_id).await?;
    let mut rows = connection
        .query(
            "SELECT id, body, created_at FROM post_comments
             WHERE post_id = ?1 ORDER BY created_at ASC, id ASC",
            libsql::params![post_id],
        )
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let mut comments = Vec::new();
    while let Some(row) = rows
        .next()
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
    {
        comments.push(CommentRecord {
            id: row_text(&row, 0),
            body: row_text(&row, 1),
            created_at: row_text(&row, 2),
        });
    }
    Ok(Json(comments))
}

async fn create_comment(
    State(state): State<AppState>,
    Path(post_id): Path<String>,
    Json(input): Json<CommentInput>,
) -> Result<(StatusCode, Json<CommentRecord>), ApiError> {
    let user_id = input.user_id.trim();
    validate_user_id(user_id)?;
    let body = input.body.trim();
    let body_length = body.chars().count();
    if body_length == 0 || body_length > 2000 {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "Comment must contain between 1 and 2000 characters".to_string(),
        ));
    }
    let connection = state
        .database
        .connect()
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    require_user(&connection, user_id).await?;
    require_post(&connection, &post_id).await?;
    let comment = CommentRecord {
        id: uuid::Uuid::new_v4().to_string(),
        body: body.to_string(),
        created_at: Utc::now().to_rfc3339(),
    };
    connection
        .execute(
            "INSERT INTO post_comments (id, post_id, user_id, body, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            libsql::params![
                comment.id.clone(),
                post_id,
                user_id.to_string(),
                comment.body.clone(),
                comment.created_at.clone()
            ],
        )
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    Ok((StatusCode::CREATED, Json(comment)))
}

async fn report_post(
    State(state): State<AppState>,
    Path(post_id): Path<String>,
    Json(input): Json<ReportInput>,
) -> Result<StatusCode, ApiError> {
    let user_id = input.user_id.trim();
    validate_user_id(user_id)?;
    let reason = input.reason.trim();
    if !["spam", "misinformation", "abuse", "copyright", "other"].contains(&reason) {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "Select a valid report reason".to_string(),
        ));
    }
    let details = input.details.trim();
    if details.chars().count() > 1000 {
        return Err(ApiError(
            StatusCode::BAD_REQUEST,
            "Report details cannot exceed 1000 characters".to_string(),
        ));
    }
    let connection = state
        .database
        .connect()
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    require_user(&connection, user_id).await?;
    require_post(&connection, &post_id).await?;
    connection
        .execute(
            "INSERT INTO post_reports (id, post_id, user_id, reason, details, created_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(post_id, user_id) DO UPDATE SET
                reason = excluded.reason,
                details = excluded.details,
                created_at = excluded.created_at",
            libsql::params![
                uuid::Uuid::new_v4().to_string(),
                post_id,
                user_id.to_string(),
                reason.to_string(),
                details.to_string(),
                Utc::now().to_rfc3339()
            ],
        )
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    Ok(StatusCode::CREATED)
}

async fn list_reports(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<ReportsQuery>,
) -> Result<Json<Vec<ReportRecord>>, ApiError> {
    require_ingest_key(&state, &headers)?;
    let connection = state
        .database
        .connect()
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let mut rows = connection
        .query(
            "SELECT id, post_id, user_id, reason, details, created_at
             FROM post_reports ORDER BY created_at DESC LIMIT ?1",
            libsql::params![query.limit.clamp(1, 500)],
        )
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    let mut reports = Vec::new();
    while let Some(row) = rows
        .next()
        .await
        .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?
    {
        reports.push(ReportRecord {
            id: row_text(&row, 0),
            post_id: row_text(&row, 1),
            user_id: row_text(&row, 2),
            reason: row_text(&row, 3),
            details: row_text(&row, 4),
            created_at: row_text(&row, 5),
        });
    }
    Ok(Json(reports))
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
    if let Some(user_id) = &query.user_id {
        validate_user_id(user_id)?;
        require_user(&connection, user_id).await?;
    }

    let mut rows = connection
        .query(
            "SELECT id, title, category, topics, description, body,
                    thumbnail_url, thumbnail_license, thumbnail_license_url, thumbnail_attribution,
                    source_name, source_url, license, license_url, attribution,
                    commercial_use_allowed, attribution_required, share_alike_required,
                    status, created_at,
                    upvotes,
                    downvotes,
                    COALESCE((SELECT vote FROM post_votes
                     WHERE post_id = posts.id AND user_id = ?1), 0)
             FROM posts
             ORDER BY inserted_at DESC
             LIMIT ?2",
            libsql::params![query.user_id.unwrap_or_default(), limit],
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
            upvotes: row_integer(&row, 20),
            downvotes: row_integer(&row, 21),
            viewer_vote: row_integer(&row, 22),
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
    require_post(&connection, &id).await?;
    for table in ["post_votes", "post_comments", "post_reports"] {
        connection
            .execute(
                &format!("DELETE FROM {table} WHERE post_id = ?1"),
                libsql::params![id.clone()],
            )
            .await
            .map_err(|error| ApiError(StatusCode::INTERNAL_SERVER_ERROR, error.to_string()))?;
    }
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
        .route("/users", post(register_user))
        .route(
            "/users/{user_id}/preferences",
            get(get_user_preferences).put(save_user_preferences),
        )
        .route("/posts", post(ingest_posts).get(list_posts))
        .route("/posts/{id}", patch(update_post).delete(delete_post))
        .route("/posts/{id}/vote", put(vote_on_post))
        .route(
            "/posts/{id}/comments",
            get(list_comments).post(create_comment),
        )
        .route("/posts/{id}/reports", post(report_post))
        .route("/reports", get(list_reports))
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

