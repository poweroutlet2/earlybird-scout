# Earlybird Scout

Agent-native job board ingestion and semantic resume-to-job matching engine.

Point your coding agent (Claude Code, Codex, OpenCode, etc.) at this repo, hand it your resume, and let it monitor Greenhouse, Lever, Ashby, and JobSpy boards on a schedule—surfacing only new, high-scoring roles.

## Zero-Config Quickstart (SQLite Default)

No database server required. By default, Earlybird Scout stores everything in `~/.earlybird-scout/scout.db`.

```bash
uv sync

# 1. Create a search profile from your resume
uv run earlybird-scout profile create \
  --name "Senior Data Infra" \
  --title "Senior Data Engineer" \
  --resume-file ./resume.txt \
  --level "senior,staff"

# 2. Add target company career URLs (Greenhouse, Lever, Ashby) — bring your own list
uv run earlybird-scout board add \
  https://job-boards.greenhouse.io/databricks \
  https://jobs.ashbyhq.com/modal

# 3. Poll tracked ATS boards and/or scrape JobSpy
uv run earlybird-scout poll --limit 50
uv run earlybird-scout scrape --title "Senior Data Engineer" --hours-old 24

# 4. Run semantic matching (requires OPENROUTER_API_KEY and JEV_API_KEY)
uv run earlybird-scout match

# 5. View unseen matches
uv run earlybird-scout matches --json
```

## Using with an AI Agent (MCP + Skill)

Earlybird Scout ships with a stdio MCP server and a [SKILL.md](SKILL.md) guide.

Register the MCP server with your agent client:

```json
{
  "mcpServers": {
    "earlybird-scout": {
      "command": "uv",
      "args": ["--directory", "/path/to/earlybird-scout", "run", "earlybird-scout-mcp"]
    }
  }
}
```

Available MCP tools: `get_stats`, `upsert_profile`, `list_profiles`, `add_boards`, `list_boards`, `poll_boards`, `scrape_jobspy`, `run_matcher`, `list_matches`, `mark_match`.

## Optional Local Web UI

```bash
uv sync --extra ui
uv run earlybird-scout ui
# Open http://127.0.0.1:8000
```

## Optional PostgreSQL Mode (Multi-Worker / Production)

For higher-throughput deployments or embedding into another application, set `DATABASE_URL` to a PostgreSQL connection string:

```bash
docker compose up -d postgres
DATABASE_URL=postgresql://scout:scout@localhost:5439/earlybird_scout uv run alembic upgrade head
```

PostgreSQL mode automatically enables `FOR UPDATE SKIP LOCKED` board leasing, `unnest` batched upserts, and custom `MatcherAdapter` integrations.

## Architecture

- **Ingestion (`earlybird_scout.ingestion`)**:
  - `ats_boards`: Direct poller for Greenhouse, Lever, and Ashby with ETag/fingerprint conditional requests, adaptive backoff, and closure tracking.
  - `jobspy`: Discovery scraper across Indeed, LinkedIn, and ZipRecruiter that automatically registers any discovered ATS boards.
- **Matcher (`earlybird_scout.matcher`)**:
  - `v2`: Hybrid retrieval (NumPy cosine similarity over stored float32 embeddings + deterministic location/level/exclude filters + pairwise LLM scoring).
  - `adapters`: Pluggable `MatcherAdapter` protocol so host applications can reuse the matching engine against their own tables.
- **Agent Interface (`earlybird_scout.cli`, `earlybird_scout.mcp_server`)**:
  - Zero-config SQLite CLI and MCP server designed for recurring agent workflows.

## License

MIT
