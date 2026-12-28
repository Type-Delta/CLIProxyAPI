# v8 Management API

Agent documentation is served by CPA at `/llms.txt`.

The base path is `/v8/management`. Configuration endpoints follow the structure in
[config.example.yaml](../config.example.yaml); operational endpoints are grouped
by function. The existing `/v0/management` API remains supported. Its reference is
available in the [management API guide](https://help.router-for.me/management/api).

## Access

Management keys use the same remote-access policy for every scope. Legacy passwords
retain full access; additional named keys may have `full-access` or `read-only` scope.
`GET /v8/management/session` returns the authenticated scope. Read-only keys are limited
to explicitly allowed v8 observations and cannot access v0 management routes. Full-access
users manage named credentials through `/management-keys`. See
[scoped management keys](management-keys.md) for the CRUD contract and quota restrictions.
Send `Authorization: Bearer <management-key>` or `X-Management-Key: <management-key>`.
OAuth callbacks validate a pending login state and do not require a management-key
header. Home mode disables local management endpoints for both versions.

IP bans use CPA's resolved client address. When CPA is behind a reverse proxy, list
only that proxy's immediate IP addresses or CIDRs in `server.trusted-proxies`; CPA
then trusts forwarded client-IP headers from those peers. If the proxy is not
trusted, forwarded headers are ignored and all proxied callers share the proxy's
ban bucket. Restart CPA after changing the list, and do not trust public or broad
ranges that can accept connections from untrusted clients.

Authenticated management responses include `X-CPA-SERVER-ID` when an identity
is available, including on v0 routes that use the management key. Cross-origin
clients can read the header. Authentication failures, CORS preflights, OAuth
callbacks without key authentication, and non-management routes do not expose it.

`GET /v8/management/server/server-id` returns the active server identity:

```json
{"server-id":"20fb88e4-73ab-44db-b5b5-4e7120ba3368"}
```

The endpoint and its header use the same authenticated request snapshot. The
identity is distinct from the Home node identifier: Home config updates do not
replace the local runtime identity.

## Configuration endpoints

All paths below are relative to `/v8/management`.

| Path | Methods | Description |
| --- | --- | --- |
| `/config` | GET, PUT, PATCH | Read, replace, or merge the complete configuration as JSON. |
| `/config.yaml` | GET, PUT | Read or replace the complete configuration as YAML. Pass `?raw=true` on GET to read the exact stored file bytes untouched. |
| `/config/<section>/<field>` | GET, PUT, PATCH, DELETE | Read or modify a section or field using its path in the v8 tree. |

GET renders the persisted configuration in the v8 layout without migrating the
file or adding omitted runtime defaults. Pass `raw=true` (or `raw=1`) to
`GET /config.yaml` to return the exact stored configuration file bytes without
v8 projection, migration, comment rewriting, or YAML re-encoding. Successful v8
configuration writes save the latest layout; reads and rejected writes leave the
file unchanged. Historical v8 paths and request bodies remain accepted as
aliases.

`server.server-id` is a nonzero, hyphenated UUID. Successful v8 writes trim and
lowercase an explicit UUID. If the resulting identity is missing, null, blank,
or invalid, the write saves a fresh UUIDv4. For example, deleting
`/config/server/server-id` rotates the identity, while an unrelated PATCH keeps
an existing valid ID. Include the current ID when using a full replacement if
clients should continue to see the same deployment. Successful writes return
`status`, `config-version`, and the saved `server-id`; the response header matches
the saved value. A read-only configuration without an explicit ID can show its
process-local ID in the read view without persisting it. Set an explicit UUID
if a read-only deployment needs the same ID across restarts.

Only the first YAML document supplies runtime settings. JSON and path writes
preserve the remaining documents byte-for-byte; YAML PUT replaces the complete
stream and preserves the trailing documents supplied in that request. Invalid
YAML in any document rejects the write without modifying the file.

Configuration GET responses and successful writes return a strong `ETag` for
the exact stored bytes. Use it as `If-Match` to guard against lost updates. A
stale conditional write returns `412 Precondition Failed`; an unconditional
write whose file snapshot changes during processing returns `409 Conflict`.
Re-read the configuration before retrying either response.

JSON writes accept the value directly, without a `{ "value": ... }` envelope.
PUT replaces its target. PATCH merges objects and replaces lists and scalars.
Scalar field updates retain existing comments; complete replacements use the submitted document.
DELETE removes a field. Paths identify mapping keys, not array indexes; replace
an entire list to change its entries. Optional per-key `null` overrides inherit
the corresponding group value. Legacy field names are rejected by v8 writes.

| Example path | Value or purpose |
| --- | --- |
| `/config/access/api-keys` | Client authentication keys, for example `["client-key"]`. |
| `/config/api-keys` | All upstream provider groups. |
| `/config/api-keys/codex` | Codex upstream groups. |
| `/config/client/codex/optimize-multi-agent-v2` | Boolean, default `false`; applies to Codex clients across OAuth and API-key routes. |
| `/config/observability/logs/debug` | A boolean, for example `true`. |
| `/config/routing/retry/request-retry` | A number, for example `0`. |
| `/config/plugins/configs/<id>` | A plugin configuration object. |

For example, `PATCH /v8/management/config` with this body disables additional
request retries while preserving other settings:

```json
{
  "routing": {
    "retry": {
      "request-retry": 0
    }
  }
}
```

JSON reads omit TURN usernames and credentials under
`oauth.providers.codex.live-media-relay.ice-servers`; YAML reads include them.
The Home-owned revision fields
`credentials.concurrency.lifecycle-config-revision`,
`credentials.concurrency.observation-barrier-revision`, and `plugins.auth-revision`
cannot be changed through these endpoints.

### Weighted routing with session affinity

Set `routing.strategy` to `weighted-round-robin` to use per-credential integer
`weight` values (default `1`, maximum `1000000`; non-positive values are excluded).
With `routing.session-affinity` enabled, sticky requests, parent inheritance,
Guardian selections, and LCP matches also consume weighted credits without moving
existing bindings. New or reselected sessions favor under-served credentials
within the same eligible credential set. For example, with weights `3:1`, four
sticky requests to the second credential can be compensated by twelve new
requests to the first when both remain eligible.

Different priority tiers, transport preferences, and retry/cooldown candidate
sets keep separate credits; returning to a set resumes its retained credits.
Pinned requests account against the eligible pool before pinning, within the
pinned credential's priority tier and transport class, even when session affinity
is disabled. Pinned and ordinary requests share the same weighted credits. A
lower-priority binding never shifts the request ratio among higher-priority credentials.
When a custom routing rule supplies candidates, the strategy uses its eligible targets
across priority tiers with equal configured weights and separate picker state.
Dry runs mark this pool with `trace.tier.rule_pool`.

Settled credits are capped at ±32 times the eligible pool total, so request
ratios are approximate rather than guaranteed. While reservations are in flight,
committed balances can temporarily exceed the cap; their pending offsets remain
intact until the pool settles, including when the last reservation rolls back. Sticky requests still use their binding at
the cap, but stop adding compensation when their full credit delta cannot fit.
New sessions continue repaying debt and earning credit, so excessive sticky
traffic does not starve smaller-weight peers.

Credits are local to the CPA process and reset on restart, selector replacement,
or bounded pool-cache eviction. Concurrent selections see pending credit; local
selection/binding success confirms it, while failure releases it. In Home mode,
scheduling and credit accounting remain owned by Home. With matching CPA and Home
versions, retained WebSocket responses (including Codex duplex successors) report
`home_selection.reused` through usage so Home can charge later turns without
redispatching or acquiring another concurrency slot. The scheduling model is
carried separately from the upstream model. First-turn primary usage does not
charge again. Split additional-model billing records (such as image usage) carry
`home_selection.additional` and never add scheduling charges, even when they have
independent execution IDs. Each reused execution is charged once through primary
usage; redelivery of that execution ID is deduplicated.
Compensation arrives after completion and uses Home's current eligible
pool and API-key permissions, so it remains approximate. Old peers ignore the
optional metadata; missing usage cannot compensate a reused turn.

### Codex multi-agent configuration migration

`client.codex.optimize-multi-agent-v2` is the sole runtime setting. Loading older
YAML accepts `providers.codex.optimize-multi-agent-v2`,
`oauth.providers.codex.optimize-multi-agent-v2`, and the flat
`codex.optimize-multi-agent-v2` path. The client path always wins conflicts,
including explicit `false` or `null`. If it is absent, the historical OAuth path
wins over `providers`, which wins over the flat path.

These aliases now have client-wide semantics, not OAuth-only scope. Loading does
not rewrite legacy-only settings; normalization removes aliases conflicting with
the client path. A successful v8 write migrates the aliases while preserving their
comments. Historical API paths remain usable. Home configuration publishers
need matching client schema support before emitting the new path; older YAML
payloads remain readable.

## Operational endpoints

All paths below are relative to `/v8/management`. Request and response bodies
retain the corresponding business operation's fields.

| Path | Methods | Description |
| --- | --- | --- |
| `/config/upstream/<provider>` | GET, PUT, PATCH, DELETE | Manage shared provider settings. |
| `/server/server-id` | GET | Get the active deployment UUID. |
| `/server/latest-version` | GET | Get latest release information. |
| `/requests/api-call` | POST | Make an authenticated upstream call. |
| `/routing/cooldown/reset` | POST | Clear credential cooldown. |
| `/routing/session-affinity` | DELETE | Release session-affinity bindings for one `session_id` or one credential (`auth_index` / `name`). |
| `/routing/model-definitions/<channel>` | GET | Get model definitions. |
| `/observability/logs` | GET, DELETE | Read or clear application logs. |
| `/observability/logs/errors` | GET | List error-log files. |
| `/observability/logs/errors/<name>` | GET | Download an error-log file. |
| `/observability/logs/requests/<id>` | GET | Get a request log. |
| `/observability/usage/api-keys` | GET | Get API-key usage. |
| `/observability/usage/queue` | GET | Get queued usage events. |
| `/credentials` | GET, POST, DELETE | List, upload, or delete credential files. |
| `/credentials/models` | GET | Get credential models. |
| `/credentials/download` | GET | Download a credential file. |
| `/credentials/status` | PATCH | Change credential status. |
| `/credentials/fields` | PATCH | Change credential fields. |
| `/credentials/refresh` | POST | Refresh credentials. |
| `/credentials/verify` | POST | Run an operator-triggered, account-pinned inference verification using an isolated session and minimal 1-token prompt. |
| `/oauth/import?provider=vertex` | POST | Import a Vertex service account using a multipart `file` upload. |
| `/oauth/auth-url?provider=<provider>` | GET, POST | Start built-in or plugin OAuth (supports `name`/`auth_index` for targeted credential recovery and optional `verify` opt-in). |
| `/oauth/siwc/bind` | POST | Start SIWC binding to an existing file-backed Codex OAuth credential. |
| `/oauth/siwc/status` | GET | Read local SIWC credential status (`off`, `valid`, or `invalid`). |
| `/oauth/status?state=<state>` | GET | Get login status. |
| `/oauth/session?state=<state>` | DELETE | Cancel a login session. |
| `/oauth/callback` | GET, POST | Submit an OAuth callback. |
| `/plugins` | GET | List installed plugins (registered entries include runtime `priority`, `fused`, `artifact_sha256`, `runtime_generation`, and active `management_routes`; disabled or fused plugins advertise empty `management_routes`). |
| `/plugins/<id>` | DELETE | Delete a plugin. |
| `/plugin-routes/<id>/<subpath>` | GET, POST, PUT, PATCH, DELETE, HEAD | Atomically invoke a plugin-owned management route (`/v0/management/<subpath>`) using a dedicated prefix isolated from core `/v8/management/*`, `/v0/management/*`, and `<provider>-auth-url`; requires `X-CPA-Plugin-Generation` (per-process monotonic positive integer with random startup offset) and accepts optional `X-CPA-Plugin-SHA256` (64-char hex digest, recommended to verify binary identity across restarts). (`OPTIONS` is handled by global CORS preflight.) |
| `/plugins/store` | GET | List the plugin store (supports optional `?refresh=true` to bypass cached release checks). |
| `/plugins/store/<id>/install` | POST | Install or update a plugin. |
| `/plugins/<id>/quota` | GET, POST, DELETE | Read, fetch, or reset plugin quota. |

### Fork control-plane endpoints

CPA's management features use the same authenticated v8 base path. The
revisioned client-key contract is available at `/api-keys`; it returns a
`config_revision` and `key-identities`, and mutations must carry the current
revision. Current request and token usage is available at `/api-key-limits`,
with reset at `/api-key-limits/reset`.

Analytics administration is exposed under `/analytics/*`, including
`/analytics/health`, `/analytics/summary`, `/analytics/timeseries`, `/analytics/request-health`,
`/analytics/dimensions`, `/analytics/events`, `/analytics/pricing`,
`/analytics/providers`, `/analytics/quotas`, `/analytics/keys`,
`/analytics/leaderboard`, query/export, maintenance, and shared-viewer
operations. These routes accept the same management credential and keep key
identity filters in bounded request bodies or the conditional query header.

Event details use `GET /analytics/attempts/<attempt_id>` with `start`, `end`,
and `time_zone` query parameters. This route shares the event-detail handler and
access rules with the compatible `/analytics/events/<attempt_id>` route. The
`attempts` path avoids privacy-list rules that mistake `/analytics/event` URLs
for tracking requests. Both full-access and read-only management keys may read it.

### Request health

`GET /analytics/request-health` accepts RFC3339 `start` and `end` and an IANA `time_zone`. The range includes the start
and excludes the end. Set `grain=hour` or `grain=day`. The default is hourly for
ranges up to eight elapsed days and daily for longer ranges. Set `models` to
1 through 20 to request the most active models by attempt count (default 8).
Set `forecast_hours` to 0 through 24 (default 24). Zero disables the projection.

The operation accepts timeseries filters and key scopes through POST
`/analytics/query`. The dedicated GET uses the same URL-compatible filters
as timeseries. Keep key IDs and credential IDs in POST bodies. Here is a POST
body for a recent rolling range:

```json
{
  "schema_version": 2,
  "operation": "request_health",
  "range": {"preset": "last_n_days", "n": 7, "time_zone": "UTC"},
  "grain": "hour",
  "models": 8,
  "forecast_hours": 24,
  "filters": {"provider": ["codex"]}
}
```

The response contains `meta`, `start`, `end`, `grain`, the supported
`classes`, and `series`. The first series has `model: null` and covers all
matching attempts. Each selected model has a separate series. `attempts`
includes all selected outcomes. `health_failed` counts CPA and provider
failures in the range. Each series has a complete sequence of local time
buckets with `start`, `attempts`, `succeeded`, and a `failures` map keyed by
normalized failure class. A bucket without traffic has zero counts and an
empty map. Missing keys in the failure map represent zero counts.

The default provider failure rate is provider failures divided by succeeded
plus provider failures. To compute it, sum the `provider.*` entries in the
failure map. The request-health forecast uses the same denominator. Its hourly
points contain `start` (UTC), `failure_rate`, `low`, `high`, and `by_class`.
The rates and bounds are fractions between 0 and 1. The provider class rates
sum to the total rate. The model uses recent complete UTC hours, with a
time-of-day pattern and six-hour level correction for overloads and a recency
weighted rate for other provider failures. The forecast is absent when disabled,
when `end` is more than an hour in the past, or when the last 14 days contain
fewer than 200 eligible attempts. `forecast_status` is `ok` when points exist
and `insufficient_data` otherwise.

### Timeline

`GET /analytics/timeline/index` and `GET /analytics/timeline` read the dated record described in
[Timeline](timeline.md). Both accept RFC3339 `start` and `end`, the repeatable filters `class`, `kind`,
`severity`, `origin`, `provider` and `model`, and a text search `q`. Values of one filter are alternatives;
different filters must all match. An event matches a range when any part of it falls inside. Unknown
parameters return 400. Both responses carry an `ETag`.

The index holds one mark per event in parallel arrays under `marks`: `id`, `start_ms`, `end_ms` (0 for a
point in time, -1 while ongoing), `kind` (an index into `kinds`), `severity` (0 info, 1 warning,
2 critical) and `date_only` (the event is known by its UTC date only). `providers` and `models` name every
subject on record, whatever the filters. `coverage` gives the time since when each source has recorded; an empty stretch before that
time is unknown, not quiet.

The list returns whole events in pages. It adds `order` (`desc` by default), `limit` (1 to 500, default 100)
and `cursor` from the previous page's `next_cursor`.

Full-access keys can add, replace and delete events of their own at `/analytics/timeline/events` and
`/analytics/timeline/events/<id>`. Events CPA recorded or shipped return 409. A start may lie up to a year
ahead, and one event may take up to 32 KiB. Read-only keys can read events but get no credential name or ID, and shared analytics viewers have no
access. The capability `timeline_v1` reports support.

### Success rates and failure filters

Summary `success_rate` and the model leaderboard's `most_reliable` use
succeeded divided by succeeded plus `health_failed`. Client and cached failures
remain in the raw failure and attempt totals. Canceled attempts count as
succeeded. A populated range with no eligible outcomes has 100% health. An
empty summary has `success_rate: null`. The summary returns the percentage as
a decimal string and the leaderboard returns a fraction. Summary, timeseries,
activity, analysis activity buckets, and the reliability award report
`health_failed` alongside `failed`.

An `error_class` filter accepts a full class such as `provider.overloaded`
or a category such as `provider`. Arrays select the union of their entries.
The failure dimension returns normalized names. Legacy rows and rollups map
`rate_limited` to `provider.overloaded`, `upstream_unavailable` to
`provider.unavailable`, `upstream_rejected` to `provider.other`,
`transport_failure` to `cpa.network`, and `auth_unavailable` to `cached.other`.

For the model leaderboard, POST `{"schema_version":2,"operation":"model_leaderboard","start":"2026-10-01T00:00:00Z","end":"2026-10-01T01:00:00Z","time_zone":"UTC"}`
to `/analytics/query`. Omit the global filters. Named v2 ranges also work.
The start must be within raw retention (90 days by default). The general
400-elapsed-day query ceiling still applies. The reliability award requires
at least 200 attempts for a model in the selected range.

### Analytics response reuse

Analytics query operations and the key catalog share successful responses after
calculation. TTL follows the exact resolved time range, before minute grouping:

| Requested range | Cache TTL |
| --- | --- |
| Up to 6 hours | 1 minute |
| Over 6 hours, up to 24 hours | 3 minutes |
| Over 24 hours, up to 7 days | 15 minutes |
| Over 7 days, up to 30 days | 30 minutes |
| Over 30 days | 1 hour |

Days mean 24 elapsed hours. Explicit, custom, and named ranges use the same rules.
Request health with a current forecast request uses a one-minute TTL.

Matching requests from multiple authenticated administrators
reuse one response, and concurrent cache misses share one calculation. Identity
includes the operation, range, timezone, filters, key scope, bucket width, sort,
page size, cursor, and TTL tier. Named rolling ranges reuse the original response's
resolved `meta.range` while cached. New intake can therefore take up to one cache
interval to appear; configuration, pricing, service, and maintenance changes
invalidate responses sooner. Errors are not cached.

For requests without a cursor, cache identity floors explicit start and end
timestamps to whole UTC minutes, including custom named-range bounds. Requests
that differ only in seconds or fractional seconds share a snapshot within the
same TTL tier. The first request's exact bounds are used for calculation and
returned in `meta.range`.
Cursor continuations must use those exact returned bounds and are not rounded;
the cursor signature remains bound to its original selection. Timezones, filters,
and neighboring minutes still identify separate entries. The TTL starts when
calculation finishes; it does not expire at a wall-clock minute boundary. Key-catalog
requests keep exact bounds even on the first page.

For conditional reads, send `GET /analytics/query` with an `X-Analytics-Query`
header containing the query JSON encoded as UTF-8 and unpadded base64url. The
query schema is identical to the existing POST body. Do not supply URL query
parameters or a GET body. Keep key IDs and filter values out of URLs.

A successful read returns an `ETag`. Send it as `If-None-Match` on a later GET;
a matching representation returns `304 Not Modified` with an empty body and
the ETag. Clients must retain the matching response body to use that result.
Responses retain `Cache-Control: private, no-store`; CPAMC manages its validators
and bodies in connection-scoped memory rather than browser persistent storage.
ETag is exposed to cross-origin management clients through CORS.

`POST /analytics/query` shares the server cache but always returns a `200` body
on success. CPAMC uses this form when the encoded header exceeds 6000 characters
or an older server does not support the GET route. The decoded query limit is
64 KiB for either form. The legacy v0 routes and public shared viewer do not
participate in this management response cache.

The public shared viewer remains under `/v0/analytics/viewer/*`; it uses its
separate viewer session and cookie boundary and is not moved under the
authenticated management path.

## Credential model aliases

`POST /credentials` and `PATCH /credentials/fields` accept `model_aliases` as an
array of objects or `null`. The canonical field takes precedence over the legacy
`model-aliases` spelling. For example, `[{"name":"upstream","alias":"public","force-mapping":true}]`
routes `public` to `upstream`. Use JSON booleans for `fork`, `force-mapping` and
`openapi`. Invalid types and nested alias patches are rejected before saving
the credential. Patching the field with `[]` or `null` clears the override.
Aliases in `models`, plugin defaults and global rules can still apply.

## OAuth

The login URL is shared by all providers. Set the required `provider` query
parameter to `claude`, `codex`, `antigravity`, `kimi`, `kimi-ai`, `xai`, `devin`,
`copilot`, `meta`, or a registered plugin provider ID. For example:

```http
GET /v8/management/oauth/auth-url?provider=codex
Authorization: Bearer <management-key>
```

Keep any provider-specific login parameters in the query string. To target recovery
at a specific existing credential, pass `name` (or `auth_index`) via query parameter
or POST JSON body; authenticating a different account will be rejected rather than
overwriting or clearing the target credential's recovery state. By default, post-login
inference verification is not executed automatically to avoid unexpected token
consumption; operators may explicitly opt in by passing `verify: true` (and optional
`verify_model`) when starting the targeted login, or trigger verification explicitly
after adoption via `POST /v8/management/credentials/verify` (`{"name":"<file>","model":"<optional-model>"}`).
The login response includes the authorization URL and a session `state` (plus `target_auth_id`
when targeted). Use that state for status queries and cancellation.

Callbacks accept `provider`, `state`, `code`, and `error` as GET query parameters
or POST JSON fields. POST also accepts `redirect_url` containing the complete
callback URL. If `provider` is omitted, it is inferred from the pending state;
an explicit provider must match that state. Poll until the status is `ok` or
`error`; `wait` means the login is still pending. Callback acceptance alone does
not mean credential exchange and persistence have completed.

Import uses `POST /v8/management/oauth/import?provider=vertex`. The `provider`
query parameter is required; Vertex is currently the supported import provider.

### Sign in with ChatGPT (SIWC) binding

SIWC is a second credential partition of an existing Codex credential, not a new
provider. This flow is available only in standalone CPA with local file-backed
Codex OAuth credentials. Home mode and non-file storage backends are not supported.

Start a binding with management authentication:

```http
POST /v8/management/oauth/siwc/bind
Authorization: Bearer <management-key>
Content-Type: application/json

{"name":"codex-example.json"}
```

`name` identifies an existing managed credential by its ID or file name; it is not
an arbitrary filesystem path. The credential must contain nonempty outer Codex
access and refresh tokens. A successful start returns:

```json
{
  "status": "ok",
  "url": "https://auth.openai.com/api/accounts/authorize?...",
  "state": "<random-state>",
  "flow": "siwc_bind",
  "expires_in": 300
}
```

Opening the returned URL starts authorization. Its redirect URI is fixed to
`http://127.0.0.1:1455/auth/callback`. This endpoint does not start a listener on
port 1455: for remote deployments, paste the complete URL from the browser address
bar, even if the loopback page cannot be reached, and submit it to the server:

```http
POST /v8/management/oauth/callback
Content-Type: application/json

{"provider":"codex","redirect_url":"http://127.0.0.1:1455/auth/callback?state=<state>&code=<code>&client_id=<issued-client-id>"}
```

The v8 callback also accepts `state`, `code`, and `client_id` directly as POST JSON
fields or GET query parameters. Initial SIWC binding requires the **issued**
`client_id` from the callback; the authorization URL's `dynamic_agent_client` is
not a substitute. When rebinding a credential that already stores an issued
`siwc.client_id`, the server reuses that registration on the authorization URL
(without `agent_name_hint`), accepts callbacks that omit `client_id` or return the
same `client_id`, and rejects callbacks with a different `client_id` without
exchanging tokens. Error callbacks can supply `error` instead of `code` and
`client_id`. Conflicting parameters are rejected. The target, PKCE verifier, device
ID, saved client ID, and redirect URI are retained on the server and cannot be
changed by a callback. Callback values are handed directly to the SIWC session
rather than written to legacy callback files. Neither callbacks nor status responses
return tokens.

Poll `GET /oauth/status?state=<state>` until `ok` or `error`. `wait` means binding
has not completed, including while tokens are being exchanged. Success means the
new `siwc` partition and `use_siwc=true` have been saved and published to the auth
manager. Other credential fields are retained. Rebinding explicitly replaces the
SIWC partition while reusing a valid existing device ID and issued client ID.

`DELETE /oauth/session?state=<state>` cancels a pending binding. Cancellation that
wins the commit gate prevents saving a late token response; cancellation after
commit returns `cancelled:false`. Duplicate callbacks and a second pending binding
for the same credential return `409`. Missing targets return `404`; ineligible
targets and incomplete callbacks return `400`. Deleting or replacing the target
through the v8 credential API invalidates its pending binding. An old server
returns `404` for the start endpoint; clients must not fall back to ordinary Codex
login. Sessions are process-local, expire after five minutes, and do not survive
restart; deployments with multiple independent instances require session affinity.

Query local SIWC status for a Codex credential with `GET /v8/management/oauth/siwc/status?name=<name>` (or `?auth_index=<auth_index>`). The endpoint reads local credentials and runtime rejection state without triggering refresh or upstream verification requests, and returns `{"status": "off" | "valid" | "invalid"}`.

For Codex entries, `GET /credentials` includes these non-secret summary fields:

| Field | Type | Meaning |
| --- | --- | --- |
| `siwc_bind_supported` | boolean | This credential is eligible for the binding flow. Missing means unsupported. |
| `use_siwc` | boolean | Requests are configured to use the nested SIWC credential. |
| `siwc_status` | string | Local SIWC status: `off`, `valid`, or `invalid`. |
| `siwc_bound` | boolean | SIWC access token, refresh token, and issued client ID are present; not a live validity check. |
| `siwc_expires_at` | optional RFC3339 string | Stored SIWC expiration, when available. |
| `access_token_expires_at` | optional RFC3339 string | Active access token expiration deadline, when available. |
| `next_refresh_after` | optional RFC3339 string | Next scheduled automatic refresh check, when in the future. |
| `requires_sign_in` | boolean | Automatic renewal failed with a terminal grant rejection and independent sign-in is required. |
| `renewal_state` | string | Renewal lifecycle state: `sign_in_required`, `expired_sign_in_required`, `retry_scheduled`, `awaiting_first_renewal`, or `renewal_verified`. |
| `recovery_stage` | string | Post-login runtime adoption and verification stage: `sign_in_required`, `quota_blocked`, `loaded`, `inference_verified`, or `renewal_verified`. |
| `adopted` | boolean | Whether the current credential version is loaded in the running auth manager. |
| `inference_verified` | boolean | Whether the current credential version has completed an inference response. |
| `renewal_verified` | boolean | Whether the current credential version has completed an automatic refresh cycle. |
| `refresh_error` | optional object | Sanitized last refresh failure (`code`, `message`, `http_status`) with no tokens, codes, or URLs. |
| `next_action` | optional string | Required operator recovery action (`sign_in` when `requires_sign_in` is true). |
| `recovery_hint` | optional string | Operator guidance explaining instance-scoped OAuth recovery when `requires_sign_in` is true. |
| `renewal_event` | optional object | Deduplicated structured event (`renewal_sign_in_required`) for terminal renewal failures. |

The v0 callback and credential-list contracts are unchanged. SIWC activation,
unbinding, and standalone SIWC credential creation are not separate management
operations in this release.

## Session affinity release

Release session-affinity bindings without restarting the server or interrupting
in-flight requests:

- Release one session:
  ```http
  DELETE /v8/management/routing/session-affinity?session_id=<session_id>
  Authorization: Bearer <management-key>
  ```
- Release every binding held by one credential (by `auth_index` or `name`):
  ```http
  DELETE /v8/management/routing/session-affinity?auth_index=<auth_index>
  Authorization: Bearer <management-key>
  ```
  ```http
  DELETE /v8/management/routing/session-affinity?name=<credential_name>
  Authorization: Bearer <management-key>
  ```

Parameter rules and response semantics:

- `session_id` and credential selectors (`auth_index` / `name`) are mutually
  exclusive. Passing neither or both returns `400 Bad Request`.
- In credential mode, an unknown credential returns `404 Not Found`.
- Releasing a session (or credential) with no active bindings is idempotent and
  returns `200 OK` with `"removed": 0`.
- When `routing.session-affinity` is disabled, the endpoint returns `200 OK`
  with `"active": false` and `"removed": 0` (credential lookup still validates
  that the target exists).
- Requests already in flight are unaffected and cannot restore a released
  binding; subsequent requests for released sessions re-select under current
  priorities.

## v0 compatibility

The `/v0/management` endpoints keep their original paths and payloads. In
particular, `GET /v0/management/config` does not add `server-id` to its JSON.
Existing contracts include
provider-specific OAuth login URLs, callbacks, status queries, and cancellation.
For example, `GET /v0/management/codex-auth-url` and
`GET /v8/management/oauth/auth-url?provider=codex` start the same login flow.

Legacy flat configuration endpoints such as `/debug`, `/request-retry`, and
`/codex-api-key` exist under `/v0/management` only.
`/v0/management/api-keys` continues to manage client authentication keys for
older clients. New clients should use the revisioned `/v8/management/api-keys`
contract; the equivalent v8 configuration document path is
`/v8/management/config/access/api-keys`.

Legacy-only configuration files keep their layout until a successful v8
configuration write. When both layouts specify a field, the new field takes
precedence and its legacy equivalent is removed. V0 setters keep legacy-only
files in their original layout; existing v8 files are saved in the latest v8
layout. `PUT /v0/management/config.yaml` still replaces the complete file and
accepts legacy, new, or mixed layouts, normalizing v8 documents on save.

Plugin OAuth uses the shared v8 login endpoint. Other plugin-defined HTTP
extensions retain their declared `/v0/management` routes.
