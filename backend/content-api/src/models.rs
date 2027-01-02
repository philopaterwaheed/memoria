use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PostRecord {
    pub id: String,
    pub title: String,
    #[serde(default)]
    pub category: String,
    #[serde(default)]
    pub topics: Vec<String>,
    #[serde(default)]
    pub description: Option<String>,
    pub body: String,
    #[serde(default)]
    pub thumbnail_url: Option<String>,
    #[serde(default)]
    pub thumbnail_license: Option<String>,
    #[serde(default)]
    pub thumbnail_license_url: Option<String>,
    #[serde(default)]
    pub thumbnail_attribution: Option<String>,
    #[serde(default)]
    pub source_name: String,
    #[serde(default)]
    pub source_url: String,
    #[serde(default)]
    pub license: String,
    #[serde(default)]
    pub license_url: String,
    #[serde(default)]
    pub attribution: String,
    #[serde(default)]
    pub commercial_use_allowed: bool,
    #[serde(default)]
    pub attribution_required: bool,
    #[serde(default)]
    pub share_alike_required: bool,
    #[serde(default)]
    pub status: String,
    #[serde(default)]
    pub created_at: Option<String>,
    #[serde(default)]
    pub upvotes: i64,
    #[serde(default)]
    pub downvotes: i64,
    #[serde(default)]
    pub viewer_vote: i64,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
pub enum PostInput {
    One(PostRecord),
    Many(Vec<PostRecord>),
    Batch { posts: Vec<PostRecord> },
}

#[derive(Debug, Deserialize)]
pub struct RegisterUserInput {
    pub user_id: String,
}

#[derive(Debug, Serialize)]
pub struct UserRecord {
    pub user_id: String,
    pub created_at: String,
}

#[derive(Debug, Deserialize)]
pub struct PreferencesInput {
    pub categories: Vec<String>,
    pub topics: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct PreferencesRecord {
    pub categories: Vec<String>,
    pub topics: Vec<String>,
}

#[derive(Debug, Deserialize)]
pub struct VoteInput {
    pub user_id: String,
    pub vote: i64,
}

#[derive(Debug, Serialize)]
pub struct VoteResponse {
    pub upvotes: i64,
    pub downvotes: i64,
    pub viewer_vote: i64,
}

#[derive(Debug, Deserialize)]
pub struct CommentInput {
    pub user_id: String,
    pub body: String,
}

#[derive(Debug, Serialize)]
pub struct CommentRecord {
    pub id: String,
    pub body: String,
    pub created_at: String,
}

#[derive(Debug, Deserialize)]
pub struct ReportInput {
    pub user_id: String,
    pub reason: String,
    #[serde(default)]
    pub details: String,
}

#[derive(Debug, Deserialize)]
pub struct ReportsQuery {
    #[serde(default = "default_limit")]
    pub limit: i64,
}

#[derive(Debug, Serialize)]
pub struct ReportRecord {
    pub id: String,
    pub post_id: String,
    pub user_id: String,
    pub reason: String,
    pub details: String,
    pub created_at: String,
}

#[derive(Debug, Serialize)]
pub struct IngestResponse {
    pub inserted: usize,
    pub duplicates: usize,
}

#[derive(Debug, Deserialize)]
pub struct ListQuery {
    #[serde(default = "default_limit")]
    pub limit: i64,
    #[serde(default)]
    pub user_id: Option<String>,
}

fn default_limit() -> i64 {
    100
}

#[derive(Debug, Deserialize)]
pub struct UpdatePostInput {
    #[serde(default)]
    pub category: Option<String>,
    #[serde(default)]
    pub topics: Option<Vec<String>>,
    #[serde(default)]
    pub body: Option<String>,
}
