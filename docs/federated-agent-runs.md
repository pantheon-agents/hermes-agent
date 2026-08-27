# Central federated agent runs

Hermes can expose one central, authenticated runtime API for logical agents that
are placed on the current node or an explicitly configured peer. The caller
never sends a node, profile, peer URL, or peer credential. Placement is resolved
once from `config.yaml`, and an unavailable assigned node fails without fallback.

The feature is off by default. It does not modify profiles, active gateway
configuration, or runtime services.

## Configuration

Configuration belongs under the API server platform's existing `extra` block.
Peer token values remain in the protected runtime environment; `config.yaml`
stores only the environment variable name.

```yaml
gateway:
  platforms:
    api_server:
      enabled: true
      extra:
        federation:
          enabled: true
          local_node_id: contabo
          nodes:
            mac-node:
              kind: peer
              base_url: https://mac-hermes.internal.example
              token_env: HERMES_MAC_NODE_API_TOKEN
              timeout_seconds: 30
          agents:
            optional-custom-agent:
              node_id: mac-node
              profile_id: optional-custom-profile
              preset_id: optional-custom-preset
          presets:
            optional-custom-preset:
              instructions: "Stable server-owned instructions for this placement."
```

A peer `base_url` must be an HTTP(S) URL without credentials, query, or fragment.
A peer requires `token_env`; inline `token` and `api_key` values are rejected.
Exactly one node is local: its ID is `local_node_id`. Every other configured
node must be `kind: peer`.
The durable mapping database is profile-safe at
`get_hermes_home()/state/federated_agent_runs.db`.

Built-in placement defaults:

| Logical agent | Node | Profile | Preset |
| --- | --- | --- | --- |
| `backend-java-sr` | `contabo` | `backend-java-sr` | — |
| `hermes-developer` | `contabo` | `hermes-developer` | — |
| `frontend-validator` | `mac-node` | `frontend-validator` | — |
| `e2e-validator` | `mac-node` | `e2e-validator` | — |
| `frontend-sr` | `mac-node` | `frontend-sr` | — |
| `ui-designer` | `mac-node` | `ui-designer` | — |
| `design-director` | `mac-node` | `design-director` | — |
| `communication-validator` | `mac-node` | `frontend-validator` | `communication` |

`agents` entries override these defaults by logical ID. Setting an entry to
`null` removes that logical agent.

## API schema

Every route uses the existing API server Bearer token. Every request also
requires `X-Hermes-Caller-Id`, a stable idempotency namespace. It is not a
separate security identity: all holders of the shared API token can choose this
header. Deploy one central machine token per trusted integration boundary.

### Create

```http
POST /v1/agent-runs
Authorization: Bearer CENTRAL_API_SERVER_TOKEN
X-Hermes-Caller-Id: olympus
Content-Type: application/json
```

```json
{
  "agentId": "communication-validator",
  "commandId": "company-42:task-123:attempt-1",
  "input": "Review this customer message",
  "instructions": "Optional caller instructions appended after the preset",
  "sessionId": "optional-stable-runtime-session",
  "metadata": {
    "tenantId": "company-42",
    "trackingId": "task-123"
  }
}
```

Required fields are `agentId`, `commandId`, and non-empty `input`. `metadata` is
tracking input included in the idempotency digest; it is not forwarded to the
runtime. The idempotency key is `(X-Hermes-Caller-Id, commandId)`. Repeating the
same canonical payload returns the same central and remote run IDs with HTTP
200 and `idempotent: true`; reusing the pair with a different payload returns
HTTP 409 `idempotency_conflict`.

A newly dispatched run returns HTTP 202 only after the assigned runtime returns
a concrete runtime run ID:

```json
{
  "object": "hermes.agent_run",
  "runId": "arun_...",
  "agentId": "communication-validator",
  "commandId": "company-42:task-123:attempt-1",
  "nodeId": "mac-node",
  "profileId": "frontend-validator",
  "remoteRunId": "run_...",
  "presetId": "communication",
  "status": "queued",
  "createdAt": 1787790000.0,
  "updatedAt": 1787790000.1,
  "idempotent": false
}
```

An accepted HTTP response is not terminal execution proof. Poll status or read
the terminal event and retain the full evidence chain:

`commandId -> runId -> nodeId/profileId -> remoteRunId -> terminal status`.

Status polling durably stores the latest terminal output, usage, classified
failure, and mapping so completed evidence remains readable after restart or
peer loss.

### Status, events, and stop

```text
GET  /v1/agent-runs/{runId}
GET  /v1/agent-runs/{runId}/events
POST /v1/agent-runs/{runId}/stop
```

All three require the same caller namespace used to create the run. A different
namespace receives 404.
Status and stop responses retain the central/remote/node/profile evidence.
Every proxied SSE data event replaces the runtime's `run_id` with:

```json
{
  "runId": "arun_...",
  "remoteRunId": "run_...",
  "nodeId": "mac-node",
  "profileId": "frontend-validator"
}
```

Failure classes are explicit and do not trigger alternate placement:
`assigned_node_unavailable`, `assigned_node_auth_failed`,
`assigned_profile_unavailable`, `dispatch_rejected`, `dispatch_outcome_unknown`,
`run_state_unavailable`, `run_events_unavailable`, and
`run_stop_unavailable`. If Hermes restarts in the narrow interval between its
durable idempotency claim and durable remote-run mapping, the same command
returns `dispatch_outcome_unknown`; Hermes does not risk duplicate execution.

## Capability discovery

`GET /v1/capabilities` advertises:

```json
{
  "features": {
    "agent_federation": true,
    "agent_run_idempotency": "caller+command",
    "agent_run_no_fallback": true
  }
}
```

The four `agent_run*` endpoint entries are present only while federation is
enabled and valid. Existing `/v1/runs` behavior remains unchanged.
