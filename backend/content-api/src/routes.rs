use super::{
    handlers::{
        health::health,
        posts::{delete_post, ingest_posts, list_posts, update_post},
        social::{create_comment, list_comments, list_reports, report_post, vote_on_post},
        users::{get_user_preferences, register_user, save_user_preferences},
    },
    state::AppState,
};
use axum::{
    Router,
    routing::{get, patch, post, put},
};
use libsql::Database;
use std::{env, sync::Arc};
use tower_http::cors::{Any, CorsLayer};

pub fn build_app(database: Database) -> Router {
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
