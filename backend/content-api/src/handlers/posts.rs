use super::super::{
    db::{
        optional_text, parse_topics, require_post, require_user, row_bool, row_integer, row_text,
        validate_user_id,
    },
    error::ApiError,
    models::{IngestResponse, ListQuery, PostInput, PostRecord, UpdatePostInput},
    state::AppState,
};
use axum::{
    Json,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
};
use chrono::Utc;

pub async fn ingest_posts(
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

pub async fn list_posts(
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

pub fn require_ingest_key(state: &AppState, headers: &HeaderMap) -> Result<(), ApiError> {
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

pub async fn update_post(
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

pub async fn delete_post(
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
