# OpenHands Automation Service

> ⚠️ **Beta**: This project is currently in beta. APIs and features may change without notice.

Scheduled and event-driven automation execution for OpenHands Cloud. This service allows users to create automations that run on a schedule (cron) or in response to events (webhooks).

## Features

- **Scheduled Automations**: Run OpenHands conversations on a cron schedule
- **Event-Driven**: Trigger automations via webhooks (e.g., GitHub events)
- **API Key Management**: Per-user API keys for secure automation access
- **Run History**: Track automation runs with status and results
- **Governed Targets**: Dispatch prompt, script, plugin and custom-tarball
  automations as one Agent Server conversation on a configured execution target
  (`AUTOMATION_TARGETS`), instead of the bash entrypoint. Each entry allows
  exactly the keys `id`, `name`, `url`, `api_key`, `origin` (defaults to the URL
  origin), `capability`, `policy_id`, `agent_profile_id` and `kinds` (defaults to
  `["prompt"]`); unknown keys fail startup. Unset or empty means no targets and
  legacy behavior. A plugin start carries the automation's stored `config`: a
  conversation runner's rendered arguments already include its values, and a
  governed start on a local workspace with non-empty config writes a
  per-conversation copy, named in the conversation's `AUTOMATION_CONFIG_PATH`.
  Empty config writes nothing.
- **Run-scoped plugin starts**: a governed run's worker starts its own
  conversations through `POST /api/automation/v1/conversations` with the
  run-scoped KV token. The start may name plugin sources, but the service
  resolves and pins them: it refuses a local path, refuses a source the
  automation does not declare, and refuses a target that does not advertise
  `conversation_plugins_v1`. A deployment can review sources once with
  `AUTOMATION_PLUGIN_SOURCES`, a JSON array of `source`, `ref` (a full commit
  SHA), and optional `repo_path` entries; the job receives that list in its
  bundle env as `AUTOMATION_PLUGIN_SOURCES` and may name those sources or its
  automation's own declared ones. Anything else is refused.
- **Job-eligible uploads**: a stored upload carries `job_compatible`, default
  `false`. A target with `job_bundle_default: true` sends only an upload that
  declares `true` to the job API; an explicit enrollment of one that does not
  fails `bundle_job_incompatible` and never runs on the host. A bundle that
  needs an inner Agent Server or the deployment session key must not declare
  `true`.

For a direct callback example, see [Teams outgoing webhooks](docs/teams-webhooks.md),
including source admission, API setup and acknowledgement behavior.

## Repository boundaries

The Automation Service owns automation definitions, cron scheduling, webhooks, run history, dispatch, and sandbox lifecycle orchestration. It manages when work runs; the Agent Server and [`OpenHands/software-agent-sdk`](https://github.com/OpenHands/software-agent-sdk) execute the agent conversations and own agent/tool behavior, workspaces, events, and API endpoints.

[`OpenHands/typescript-client`](https://github.com/OpenHands/typescript-client) provides typed browser access to the Agent Server API, while [`OpenHands/OpenHands`](https://github.com/OpenHands/OpenHands) owns Agent Canvas UI and frontend integration. If a change belongs in one of those repositories, open the PR there rather than duplicating the logic here.

## Fork releases (bleenk)

This repository is the kulikovav fork of `OpenHands/automation`. The fork
follows the same scheme as the other OpenHands forks:

- The `main` branch mirrors upstream only and never takes fork commits.
- The `dev` branch carries the bleenk patches on top of the upstream release
  tag it is based on (currently `1.34.1`).
- A release is an annotated tag on `dev`, named `<upstream>-bleenk.<n>`, for
  example `1.34.1-bleenk.0`. Push `dev` and the tag to `origin`.

Consumers install from the fork at the tag instead of patching site-packages.
The folded bleenk patches are the dispatcher dispatch-retry behavior and the
presets' SIGTERM interrupt handler; their image self-checks live as tests in
`tests/test_dispatch_retry_selfcheck.py` and `tests/test_sigterm_selfcheck.py`.

## Development

### Prerequisites

- Python 3.12+
- [uv](https://github.com/astral-sh/uv) >= 0.9.25 for dependency management
  (required for the seven-day cutoff and named first-party exemptions)
- PostgreSQL (or use testcontainers for testing)

### Setup

```bash
# Install dependencies
uv sync --group dev

# Run the service locally (requires PostgreSQL)
uv run uvicorn openhands.automation.app:app --host 0.0.0.0 --port 8000 --reload
```

### Testing

```bash
# Run all tests
uv run pytest

# Run with coverage
uv run pytest --cov=openhands/automation --cov-report=term-missing
```

### Code Quality

```bash
# Run pre-commit hooks
uv run pre-commit run --all-files

# Format code
uv run ruff format

# Lint code
uv run ruff check --fix

# Type check
uv run pyright
```

### Database Migrations

```bash
# Create a new migration
uv run alembic revision --autogenerate -m "description"

# Apply migrations
uv run alembic upgrade head
```

SQLite databases are migrated on startup. PostgreSQL databases are not, unless
`AUTOMATION_RUN_MIGRATIONS_ON_STARTUP=true` (or `1`). With it set, each replica runs
`alembic upgrade head` before it serves requests, and a failed migration stops it from
starting. Replicas that start at the same time take turns through an advisory lock.

Set `AUTOMATION_CREATE_DATABASE_IF_MISSING=true` (or `1`) to have the migrations create the
PostgreSQL database first if it does not exist. This works both on startup and with
`alembic upgrade head`. The migrations connect to the `postgres` database to create it, so
the database user needs the `CREATEDB` privilege.

## Docker

```bash
# Build the image
docker build -t automation -f containers/Dockerfile .

# Run the container
docker run -p 8000:8000 automation
```

## Project Structure

```
openhands/
└── automation/      # Main application package (openhands.automation namespace)
    ├── app.py           # FastAPI application entry point
    ├── router.py        # API routes for CRUD operations
    ├── scheduler.py     # Background scheduler for cron jobs
    ├── dispatcher.py    # Dispatches pending runs to OpenHands
    ├── models.py        # SQLAlchemy models
    ├── schemas.py       # Pydantic schemas for API
    └── utils/           # Utility functions
migrations/          # Alembic database migrations
tests/               # Unit tests
containers/          # Docker configuration
```

## Deployment

This service is deployed via the [deploy repository](https://github.com/All-Hands-AI/deploy). Docker images are automatically built and pushed to `ghcr.io/openhands/automation` on every push to main and on tags.
