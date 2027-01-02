use super::super::{
    db::{parse_topics, require_user, row_text, validate_user_id},
    error::ApiError,
    models::{PreferencesInput, PreferencesRecord, RegisterUserInput, UserRecord},
    state::AppState,
};
use axum::{
    Json,
    extract::{Path, State},
    http::StatusCode,
};
use chrono::Utc;

pub async fn register_user(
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

pub fn normalize_preferences(values: Vec<String>, label: &str) -> Result<Vec<String>, ApiError> {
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

pub async fn get_user_preferences(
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

pub async fn save_user_preferences(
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
