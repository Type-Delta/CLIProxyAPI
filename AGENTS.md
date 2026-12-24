# AGENTS.md

Go 1.26+ proxy server providing OpenAI/Gemini/Claude/Codex compatible APIs with OAuth and round-robin load balancing.

## Commonly used

- [Check model availability with a routing dry run](internal/agentdocs/model-availability.md).
- [Agent documentation entrypoint](internal/agentdocs/llms.txt), served at `/llms.txt` by a running CPA instance.

## Glossary

- **CPA**: This CLIProxyAPI fork, including the Go proxy, its management API, and its release packaging.
- **CPAUK**: CPA Usage Keeper. In this repository, the name normally means the embedded analytics module ported from the upstream `cpa-usage-keeper` project. Use "upstream CPAUK" for the standalone source project.
- **CPAMC**: Cli-Proxy-API-Management-Center, the web management client shipped with CPA from the Type-Delta fork.

## Repository

- Fork: https://github.com/Type-Delta/CLIProxyAPI
- Upstream: https://github.com/router-for-me/CLIProxyAPI

## Syncing this fork with upstream repository

Sync with upstream only when asked. Merge without rebasing, keep every Divergence Log entry working, run the Sync Checklist in [FORK.md](./FORK.md), and record the sync in its Merge History.

## Commands
```bash
gofmt -w . # Format (required after Go changes)
go build -o cli-proxy-api ./cmd/server # Build
go run ./cmd/server # Run dev server
go test ./... # Run all tests
go test -v -run TestName ./path/to/pkg # Run single test
go build -o test-output ./cmd/server && unlink test-output # Verify compile (REQUIRED after changes)
./scripts/build-management-center.sh # Build the CPAMC bundle (HTML, manifest, assets)
```
- Common flags: `--config <path>`, `--tui`, `--standalone`, `--local-model`, `--no-browser`, `--oauth-callback-port <port>`

The `web/management-center` submodule is a required build dependency for anything that ships a
panel: `internal/managementasset/bundled/` holds build output and is gitignored except for
`.gitkeep`. Run `./scripts/build-management-center.sh` from the CPA repository root to produce the
bundle before building, testing, or packaging a panel; a plain `go build` without it serves a 503
instruction page at `/management.html`. The script requires Docker and a clean CPAMC worktree, and
accepts `ALLOW_DIRTY_PANEL=1` for local builds against uncommitted panel changes. When advancing the
CPAMC pin, commit the submodule gitlink only, and never copy `dist/index.html` by hand.

## Config
- Default config: `config.yaml` (template: `config.example.yaml`)
- `.env` is auto-loaded from the working directory
- Auth material defaults under `auths/`
- Storage backends: file-based default; optional Postgres/git/object store (`PGSTORE_*`, `GITSTORE_*`, `OBJECTSTORE_*`)

## Architecture
- `cmd/server/` — Server entrypoint
- `internal/api/` — Gin HTTP API (routes, middleware, modules)
- `internal/api/modules/amp/` — Amp integration (Amp-style routes + reverse proxy)
- `internal/thinking/` — Main thinking/reasoning pipeline. `ApplyThinking()` (apply.go) parses suffixes (`suffix.go`, suffix overrides body), normalizes config to canonical `ThinkingConfig` (`types.go`), normalizes and validates centrally (`validate.go`/`convert.go`), then applies provider-specific output via `ProviderApplier`. Do not break this "canonical representation → per-provider translation" architecture.
- `internal/runtime/executor/` — Per-provider runtime executors (incl. Codex WebSocket)
- `internal/translator/` — Provider protocol translators (and shared `common`)
- `internal/registry/` — Model registry + remote updater (`StartModelsUpdater`); `--local-model` disables remote updates
- `internal/store/` — Storage implementations and secret resolution
- `internal/managementasset/` — Config snapshots and management assets
- `internal/cache/` — Request signature caching
- `internal/watcher/` — Config hot-reload and watchers
- `internal/wsrelay/` — WebSocket relay sessions
- `internal/usage/` — Usage and token accounting
- `internal/home/` — CLIProxyAPIHome control plane integration (bootstrap, RESP communication, dispatch coordination)
- `internal/tui/` — Bubbletea terminal UI (`--tui`, `--standalone`)
- `sdk/cliproxy/` — Embeddable SDK entry (service/builder/watchers/pipeline)
- `test/` — Cross-module integration tests

## Shared Credential Logic
- Implement shared credential rules once in CLIProxyAPI and expose them through its public SDK. CLIProxyAPIHome must call the SDK directly and keep only project-specific logic, such as persistence and cluster scheduling.
- Verify that CLIProxyAPIHome inherits compatible rule changes for existing providers by updating only the CLIProxyAPI dependency in `go.mod`.

## Code Conventions
- Keep changes small and simple (KISS)
- Comments in English only
- If editing code that already contains non-English comments, translate them to English (don’t add new non-English comments)
- For user-visible strings, keep the existing language used in that file/area
- New Markdown docs should be in English unless the file is explicitly language-specific (e.g. `README_CN.md`)
- As a rule, do not make standalone changes to `internal/translator/`. You may modify it only as part of broader changes elsewhere.
- If a task requires changing only `internal/translator/`, run `gh repo view --json viewerPermission -q .viewerPermission` to confirm you have `WRITE`, `MAINTAIN`, or `ADMIN`. If you do, you may proceed; otherwise, file a GitHub issue including the goal, rationale, and the intended implementation code, then stop further work.
- `internal/runtime/executor/` should contain executors and their unit tests only. Place any helper/supporting files under `internal/runtime/executor/helps/`.
- Do not use `github.com/tidwall/gjson`, `github.com/tidwall/sjson`, Go's standard `encoding/json`, Go's standard `encoding/base64`, or Go's standard `regexp`. Always use `github.com/MoeForge/moego/json`, `github.com/MoeForge/moego/ojson`, `github.com/MoeForge/moego/base64`, and `github.com/MoeForge/moego/regexp` for all JSON, Base64, and regular expression operations. All JSON write operations (`Set`, `SetRaw`, `Delete`, etc.) MUST be performed on `*ojson.Doc` (`ojson.NewDoc` / `ojson.NewDocString`), passing `*ojson.Doc` across mutation stages and serializing only once at the final exit (`doc.Bytes()` / `doc.String()`), rather than mutating raw `[]byte` or `string` payloads directly.
- Payload configuration MUST be the final semantic barrier before sending requests in every executor, including streaming, WebSocket, continuation, retry/fallback, image, and token-count paths where applicable. Complete all built-in payload translation, normalization, injection, and cleanup first, then evaluate and apply user payload rules exactly once to the final business payload. No subsequent logic may overwrite configured values or restore filtered fields. Only necessary transport framing, serialization, signature calculation, and read-only validation may follow without changing business payload semantics. Add regression tests when introducing or changing request-building paths to enforce this ordering.
- Codex automatic-image exception: when CPA has injected `image_generation`, evaluate payload rules once against a private projection of the prepared request so rule-driven model or reasoning changes can determine whether that automatic tool remains compatible. Rule conditions and queries can therefore observe the prepared automatic tool even if it will not be sent. Remove only an unclaimed automatic tool before committing the retained rule operations exactly once. Explicit tool values, tool choices and final filters remain authoritative; no business-payload mutation may follow that commit. This exception does not apply to caller-supplied image tools or other executors.
- Follow `gofmt`; keep imports goimports-style; wrap errors with context where helpful
- Do not use `log.Fatal`/`log.Fatalf` (terminates the process); prefer returning errors and logging via logrus
- Shadowed variables: use method suffix (`errStart := server.Start()`)
- Wrap defer errors: `defer func() { if err := f.Close(); err != nil { log.Errorf(...) } }()`
- Use logrus structured logging; avoid leaking secrets/tokens in logs
- Avoid panics in HTTP handlers; prefer logged errors and meaningful HTTP status codes
- Timeouts are allowed only during credential acquisition; after an upstream connection is established, do not set timeouts for any subsequent network behavior. Intentional exceptions that must remain allowed are the Codex websocket liveness deadlines in `internal/runtime/executor/codex_websockets_executor.go`, the wsrelay session deadlines in `internal/wsrelay/session.go`, the management APICall timeout in `internal/api/handlers/management/api_tools.go`, the `cmd/fetch_antigravity_models` utility timeouts, and the per-attempt remote model catalog fetch timeout in `internal/registry/catalog_sources.go`
- This is the fork of original CLIProxyAPI; Changes diverge from the original should be documented in FORK.md. After making code changes, please update FORK.md with your changes.
- Avoid wall-clock `time.Sleep` in TTL, expiration, ordering, or cache-eviction unit tests due to platform timer granularity (e.g. Windows default timer resolution of ~15.6ms) and CI jitter under load; prefer controllable clocks (`nowFunc` / mock clock), explicit timestamp manipulation, or deterministic synchronization primitives.
- Note: if modifying features that involve CLIProxyAPIHome, check if corresponding updates are needed in the CLIProxyAPIHome repository.
- Endpoints under the `/v0/management` base URL are deprecated and no longer maintained. For any feature changes, do not modify endpoints under `/v0/management` unless necessary to fix compilation errors.
