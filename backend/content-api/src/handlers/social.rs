use super::super::{
    db::{require_post, require_user, row_integer, row_text, validate_user_id},
    error::ApiError,
    handlers::posts::require_ingest_key,
    models::{
        CommentInput, CommentRecord, ReportInput, ReportRecord, ReportsQuery, VoteInput,
        VoteResponse,
    },
    state::AppState,
};
use axum::{
    Json,
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
};
use chrono::Utc;

pub async fn vote_on_post(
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

pub async fn list_comments(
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

pub async fn create_comment(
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

pub async fn report_post(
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

pub async fn list_reports(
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
