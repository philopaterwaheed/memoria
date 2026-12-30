# Post validator

Validates rows in a local Turso/libSQL SQLite `.db` file and optionally uploads corrections/deletions to the posts backend.

```sh
cd backend/scripts/validate-posts
go run . /path/to/posts.db
```

Environment variables:

- `OLLAMA_URL` — Ollama base URL (default `http://localhost:11434`)
- `OLLAMA_MODEL` — category-check model (default `llama3.2`)
- `OLLAMA_EMBED_MODEL` — embedding model (default same as `OLLAMA_MODEL`)
- `QDRANT_URL` — optional Qdrant URL (default `http://localhost:6333`)
- `QDRANT_COLLECTION` — optional collection name
- `SIMILARITY_THRESHOLD` — cosine duplicate threshold (default `0.92`)
- `BACKEND_URL` — posts backend base URL, e.g. `https://example.vercel.app`
- `BACKEND_API_KEY` — optional `INGEST_API_KEY` value
- `POST_DB_PATH` — alternative to passing the database path as an argument

The script processes posts row by row, fetches each post's Wikipedia REST summary, and asks Ollama to verify the category and produce a JSON array of 1–5 short topics. Category and topic corrections are stored in a local `topics TEXT` column and mirrored to `PATCH /posts/:id` when `BACKEND_URL` is set.

For title groups with more than four rows, the script compares bodies using Ollama embeddings plus optional Qdrant storage and cosine similarity. Exact body duplicates are removed first. Duplicate deletions are mirrored to `DELETE /posts/:id` when `BACKEND_URL` is set. The existing post creation workflow is unchanged.
