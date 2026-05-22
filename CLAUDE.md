# CLAUDE.md — QueryWeaver

## Project Overview

**QueryWeaver** is a Text-to-SQL application that converts natural language questions into SQL queries using an AI agent pipeline. It supports PostgreSQL and MySQL as data sources, stores database schemas as graphs in FalkorDB, and streams query results back through a React chat interface.

---

## Repository Structure

```
QueryWeaver/
├── api/                        # FastAPI backend (Python 3.12)
│   ├── agents/                 # AI agent pipeline
│   │   ├── analysis_agent.py   # Converts NL → SQL, detects ambiguities
│   │   ├── relevancy_agent.py  # Checks if query is relevant to the schema
│   │   ├── follow_up_agent.py  # Generates follow-up questions
│   │   ├── healer_agent.py     # Attempts to auto-fix invalid SQL
│   │   ├── response_formatter_agent.py  # Formats result rows
│   │   └── utils.py
│   ├── auth/                   # OAuth 2.0 (Google / GitHub)
│   │   ├── oauth_handlers.py
│   │   └── user_management.py
│   ├── core/
│   │   ├── text2sql.py         # Main query pipeline (entry point for chat)
│   │   ├── schema_loader.py    # Lists and loads DB schemas from FalkorDB
│   │   └── errors.py           # Custom exception hierarchy
│   ├── loaders/                # Database introspection adapters
│   │   ├── base_loader.py      # Abstract interface
│   │   ├── postgres_loader.py
│   │   ├── mysql_loader.py
│   │   └── graph_loader.py
│   ├── memory/
│   │   └── graphiti_tool.py    # Conversation memory via graphiti + FalkorDB
│   ├── routes/                 # FastAPI route handlers
│   │   ├── graphs.py           # Schema upload, chat query endpoints
│   │   ├── database.py         # External DB connection management
│   │   ├── auth.py             # Login/logout, session
│   │   └── tokens.py           # API token CRUD
│   ├── sql_utils/
│   │   └── sql_sanitizer.py    # SQL input validation and identifier quoting
│   ├── app_factory.py          # FastAPI app factory (middleware, routing)
│   ├── config.py               # AI model selection and system prompts
│   ├── extensions.py           # Database extension helpers
│   ├── graph.py                # FalkorDB graph operation helpers
│   ├── index.py                # Uvicorn entry point
│   └── utils.py
├── app/                        # React + Vite frontend (TypeScript)
│   └── src/
│       ├── components/         # UI components
│       │   ├── ui/             # Radix UI primitives (shadcn/ui)
│       │   ├── chat/           # Chat interface components
│       │   ├── schema/         # Schema viewer
│       │   ├── modals/         # Modal dialogs
│       │   └── layout/
│       ├── contexts/           # React Context providers
│       │   ├── AuthContext.tsx
│       │   ├── ChatContext.tsx
│       │   └── DatabaseContext.tsx
│       ├── pages/              # Route-level page components
│       ├── services/           # API client layer
│       │   ├── auth.ts
│       │   ├── chat.ts
│       │   ├── database.ts
│       │   └── tokens.ts
│       ├── hooks/              # Custom React hooks
│       ├── lib/                # Utilities (utils.ts, csrf.ts)
│       ├── types/api.ts        # Shared TypeScript type definitions
│       ├── App.tsx             # Root component + routing
│       └── main.tsx            # App entry point
├── tests/                      # Pytest unit + E2E tests
│   ├── e2e/                    # Playwright browser tests
│   └── conftest.py             # Fixtures (FastAPI test server, Playwright pages)
├── docs/                       # Architecture and spec docs
├── .github/
│   ├── workflows/              # CI/CD pipelines
│   └── copilot-instructions.md # Detailed developer reference
├── Makefile                    # All dev commands (see below)
├── Pipfile                     # Python dependencies
├── Dockerfile                  # Multi-stage build (Python 3.12 + Node 22 + FalkorDB)
├── start.sh                    # Docker entrypoint
├── server.json                 # Server host/port config
└── .env.example                # Full environment variable template
```

---

## Tech Stack

| Layer | Technology |
|---|---|
| Backend framework | FastAPI 0.135+ |
| Backend language | Python 3.12 |
| Graph database | FalkorDB (Redis-based) |
| AI abstraction | LiteLLM 1.82 (wraps OpenAI / Azure OpenAI) |
| Memory | graphiti-core (graph embeddings in FalkorDB) |
| Auth | authlib 1.6 (OAuth 2.0) |
| DB drivers | psycopg2-binary (PostgreSQL), pymysql (MySQL) |
| MCP server | fastmcp 2.13 |
| Frontend framework | React 18.3 |
| Frontend build | Vite 7.3 |
| Frontend language | TypeScript 5.8 |
| UI library | Radix UI + Tailwind CSS 3.4 (shadcn/ui patterns) |
| State | React Context + TanStack Query v5 |
| Routing | React Router v6 |
| Charts | Recharts + D3 |
| Unit tests | pytest 8.4 + pytest-asyncio |
| E2E tests | Playwright 1.58 (pytest-playwright) |
| Linting | pylint 4.0 (Python), ESLint (TS) |

---

## Development Setup

### Prerequisites
- Python 3.12
- Node.js 22
- pipenv
- Docker (for FalkorDB)
- An OpenAI or Azure OpenAI API key

### First-time Setup

```bash
# Clone and set up the full dev environment
make setup-dev        # installs Python deps, frontend deps, Playwright browsers

# Copy and fill in the environment file
cp .env.example .env
# Edit .env with required values (at minimum FASTAPI_SECRET_KEY, FALKORDB_URL, and an AI key)

# Start FalkorDB
make docker-falkordb
```

### Running Locally (two terminals)

```bash
# Terminal 1 — Backend (port 5000, auto-reloads)
make run-dev

# Terminal 2 — Frontend dev server (port 8080, hot-reload, proxies to :5000)
cd app && npm run dev
```

The frontend proxies `/api/*`, `/login/*`, and `/logout` to `http://127.0.0.1:5000`.

### Building for Production

```bash
make build-prod       # builds Vite bundle into app/dist/
make run-prod         # runs FastAPI without --reload, serves built frontend
```

---

## Environment Variables

See `.env.example` for the full annotated list. Critical variables:

| Variable | Required | Purpose |
|---|---|---|
| `FASTAPI_SECRET_KEY` | Yes | Session cookie signing |
| `FALKORDB_URL` | Yes | FalkorDB connection (e.g. `redis://localhost:6379/0`) |
| `OPENAI_API_KEY` | One of | OpenAI API key |
| `AZURE_API_KEY` + `AZURE_API_BASE` + `AZURE_API_VERSION` | One of | Azure OpenAI |
| `GOOGLE_CLIENT_ID` / `GOOGLE_CLIENT_SECRET` | Optional | Google OAuth |
| `GITHUB_CLIENT_ID` / `GITHUB_CLIENT_SECRET` | Optional | GitHub OAuth |
| `MEMORY_TTL_SECONDS` | Optional | Conversation memory TTL (default 604800) |
| `DISABLE_MCP` | Optional | Set `true` to disable the MCP HTTP server |
| `APP_ENV` | Optional | `development` or `production` |
| `OAUTHLIB_INSECURE_TRANSPORT` | Dev only | Allow OAuth over HTTP |

---

## Testing

### Running Tests

```bash
make test             # all tests (requires FalkorDB + built frontend)
make test-unit        # unit tests only (no browser required)
make test-e2e         # E2E tests headless (Chromium)
make test-e2e-headed  # E2E tests with visible browser (for debugging)
```

### Equivalents via pipenv

```bash
pipenv run pytest tests/ -k "not e2e" --verbose
pipenv run pytest tests/e2e/ --browser chromium --video=on --screenshot=on
```

### Test Prerequisites

Before running the full test suite:
1. `make docker-falkordb` — FalkorDB must be up
2. `make build-dev` — Frontend must be built (E2E tests serve the static build)
3. Playwright browsers: `pipenv run playwright install chromium`

### Pytest Markers

| Marker | Meaning |
|---|---|
| `unit` | Pure unit tests, no external deps |
| `integration` | Requires FalkorDB running |
| `e2e` | Playwright browser tests |
| `auth` | Tests requiring OAuth session |
| `slow` | Long-running tests |

### E2E Test Fixtures (conftest.py)

- `fastapi_app` — Starts the FastAPI test server on port 5001
- `app_url` — Base URL for the test server
- `page_with_base_url` — Playwright page pre-navigated to `app_url`
- `authenticated_page` — Logged-in Playwright page

---

## Linting

```bash
make lint             # pylint on Python + ESLint on TypeScript
make lint-frontend    # ESLint only
pipenv run pylint $(git ls-files '*.py')  # pylint on all tracked Python files
cd app && npm run lint                    # ESLint
```

---

## Key Architectural Patterns

### AI Agent Pipeline

All natural language → SQL processing flows through `api/core/text2sql.py`. The pipeline calls agents sequentially:

1. **RelevancyAgent** — rejects off-topic queries early
2. **AnalysisAgent** — produces the SQL query and any ambiguity flags
3. **HealerAgent** — retries on SQL execution errors (auto-correction loop)
4. **ResponseFormatterAgent** — converts raw result rows to human-readable output
5. **FollowUpAgent** — suggests follow-up questions

Each agent extends `BaseAgent` (in `api/agents/`). Add new agents there and wire them into `text2sql.py`.

AI model settings and system prompts live in `api/config.py`. LiteLLM handles model routing — switching between OpenAI and Azure requires only environment variable changes.

### FalkorDB Graph Schema

Database schemas are stored as property graphs in FalkorDB (not flat SQL). Each user's uploaded or connected database gets its own named graph. `api/core/schema_loader.py` and `api/graph.py` manage read/write operations on these graphs.

### Authentication

OAuth flows (Google/GitHub) are configured in `api/auth/oauth_handlers.py` and mounted in `api/app_factory.py`. Sessions use Starlette `SessionMiddleware` with `FASTAPI_SECRET_KEY`. API tokens (for programmatic access) are managed via `api/routes/tokens.py`.

### Frontend State

Three React contexts carry global state:
- `AuthContext` — current user, login/logout actions
- `DatabaseContext` — selected database/graph, schema data
- `ChatContext` — chat messages, streaming state, conversation history

Components consume these via hooks; all API calls go through the `services/` layer (never fetch directly from components).

### SQL Safety

All user-supplied SQL identifiers pass through `api/sql_utils/sql_sanitizer.py` before execution. See `docs/SQL_IDENTIFIER_QUOTING.md` for the quoting strategy per database dialect.

### MCP Support

When `DISABLE_MCP` is not set, the application exposes an MCP HTTP server (via fastmcp) alongside the main API. This allows other AI tools to invoke QueryWeaver as a tool.

---

## API Endpoints

| Method | Path | Description |
|---|---|---|
| `GET` | `/api/graphs` | List user's database graphs |
| `POST` | `/api/graphs` | Upload schema JSON and create graph |
| `POST` | `/api/graphs/{graph_id}/chat` | Send NL query, returns streaming response |
| `GET` | `/api/graphs/{graph_id}/schema` | Get schema for a graph |
| `DELETE` | `/api/graphs/{graph_id}` | Delete a graph |
| `POST` | `/api/database/connect` | Connect to external PostgreSQL/MySQL |
| `GET` | `/api/tokens` | List API tokens |
| `POST` | `/api/tokens` | Create API token |
| `DELETE` | `/api/tokens/{token_id}` | Revoke API token |
| `GET` | `/login/google` | Start Google OAuth flow |
| `GET` | `/login/github` | Start GitHub OAuth flow |
| `GET` | `/logout` | End session |

Chat responses are **Server-Sent Events** (streaming). The frontend connects via `EventSource` and renders progress steps before the final SQL and results appear.

---

## CI/CD (GitHub Actions)

| Workflow | Trigger | What it does |
|---|---|---|
| `tests.yml` | push/PR to `main`, `staging` | Unit tests + pylint + ESLint |
| `playwright.yml` | push/PR to `main`, `staging` | E2E tests, saves video/screenshot artifacts |
| `pylint.yml` | every push | pylint on all tracked `.py` files |
| `dependency-review.yml` | PRs | Dependency vulnerability scanning |
| `spellcheck.yml` | PRs | Documentation spell check |
| `publish-docker.yml` | release tags | Builds and pushes Docker image |

CI uses a FalkorDB service container and creates a minimal `.env` from repository secrets. Workflows use concurrency groups to cancel duplicate runs on the same PR.

---

## Docker

```bash
# Build and run the full stack (FalkorDB + FastAPI + built frontend) in one container
docker build -t queryweaver .
docker run -p 5000:5000 --env-file .env queryweaver
```

The `Dockerfile` is a multi-stage build: Node 22 builds the frontend, Python 3.12 runs the API, FalkorDB starts via `start.sh`.

---

## Code Conventions

### Python
- Type hints on all function signatures; use `dataclasses` or Pydantic `BaseModel` for structured data
- Async/await throughout — all FastAPI routes and agent methods are `async`
- Custom exceptions live in `api/core/errors.py`; raise them rather than generic `Exception`
- Agent classes follow the `BaseAgent` interface — implement `run()` as the primary method
- Keep route handlers thin; business logic belongs in `core/` or `agents/`

### TypeScript / React
- Functional components only — no class components
- State lives in a Context or TanStack Query; components do not hold cross-component state locally
- All API calls go through `services/` — no `fetch()` directly in components
- TypeScript types shared across the app are defined in `app/src/types/api.ts`
- Tailwind classes for all styling — no separate `.css` files
- Radix UI primitives are wrapped in `components/ui/` (shadcn/ui pattern); import from there, not directly from `@radix-ui/*`

### General
- No magic strings for graph/route names — use constants defined in `config.py` (backend) or `config/` (frontend)
- Commit messages: imperative mood, short subject line, no period
- Branch naming: `feature/`, `fix/`, `chore/` prefixes

---

## Common Development Tasks

### Add a new AI agent

1. Create `api/agents/my_agent.py` extending `BaseAgent`
2. Implement `async def run(self, ...)` returning the appropriate type
3. Wire it into `api/core/text2sql.py` at the right pipeline step
4. Add tests in `tests/`

### Add a new API endpoint

1. Add the route handler to the appropriate file in `api/routes/`
2. Register it in `api/app_factory.py` if adding a new router
3. Add the corresponding service function in `app/src/services/`
4. Define request/response types in `app/src/types/api.ts`

### Add a new database loader

1. Create `api/loaders/my_db_loader.py` extending `BaseLoader`
2. Implement `load_schema()` and `execute_query()` methods
3. Register the new driver in `api/routes/database.py`

### Connect to a real database for testing

Use `POST /api/database/connect` with credentials. The loader will introspect the schema and store it as a FalkorDB graph automatically.

---

## Useful References

- `.env.example` — Full annotated environment variable reference
- `.github/copilot-instructions.md` — Detailed CI/CD pipeline breakdown and troubleshooting guide
- `docs/SQL_IDENTIFIER_QUOTING.md` — SQL quoting strategy across dialects
- `docs/postgres_loader.md` — PostgreSQL schema loading details
- `api/agents/README.md` — Agent module structure and extension guide
