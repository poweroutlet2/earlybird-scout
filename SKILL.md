---
name: earlybird-scout
description: Use Earlybird Scout to monitor job boards and semantically match new openings against the user's resume on demand or on a recurring schedule.
---

# Earlybird Scout Agent Skill

Use this skill when the user wants to track target companies or job boards and periodically check for new roles that match their resume.

## Storage & Zero-Config Default

Earlybird Scout defaults to a local SQLite database at `~/.earlybird-scout/scout.db` (no database server required). Set `DATABASE_URL=postgresql://...` only if connecting to a PostgreSQL instance.

## Onboarding a User

1. Read the user's resume (PDF, Markdown, or plain text) and extract:
   - Target `job_title` (e.g., `"Senior Data Engineer"`).
   - `level` (optional CSV: `senior,staff`).
   - `remote_ok` (`true`/`false`) and optional `metros` (e.g., `["nyc", "sf"]`).
   - `exclude` keywords (optional CSV: `manager,intern`).
2. Call `upsert_profile` (MCP) or `earlybird-scout profile create` (CLI) with the full `resume_text`.
3. If the user provides target company career URLs (Greenhouse, Lever, or Ashby), call `add_boards` (MCP) or `earlybird-scout board add <url>`.

## Periodic Check Workflow

Run this loop on demand or via your agent's recurring scheduler:

1. **Ingest:**
   - Call `poll_boards` to refresh tracked Greenhouse/Lever/Ashby boards.
   - Optionally call `scrape_jobspy` to discover new roles across Indeed/LinkedIn/ZipRecruiter and auto-register any linked ATS boards.
2. **Match:**
   - Call `run_matcher` (requires `OPENROUTER_API_KEY` for embeddings and `JEV_API_KEY` for pairwise scoring).
3. **Report:**
   - Call `list_matches(only_unseen=True, min_score=0.6, limit=20)`.
   - Present a concise ranked summary (Title, Company, Location, Score, Application URL, and why it fits).
   - When the user acts on a role, call `mark_match(match_id, "saved" | "applied" | "dismissed")` so it is not re-surfaced as unseen.
