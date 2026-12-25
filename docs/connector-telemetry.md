# Optional Synapse Connector telemetry and moderation journal

Alita includes an opt-in in-process producer that reports its own health,
metrics, capabilities and structured moderation lifecycle to the existing
Synapse Connector v1 receiver. It does not add a service, queue, database or
credential file and never performs moderation actions.

## Configuration (all disabled by default)

| Environment | Meaning |
|---|---|
| `ALITA_CONNECTOR_ENABLE=1` | Enables the periodic producer job |
| `ALITA_CONNECTOR_URL` | HTTPS Connector base URL (loopback plain HTTP allowed for local tests) |
| `ALITA_CONNECTOR_TOKEN_ENV` | Optional env variable name holding the bearer token (default `ALITA_CONNECTOR_TOKEN`) |
| `ALITA_CONNECTOR_TOKEN` | Protected source credential; never logged or sent in payloads |

## Emitted contract

- Source `alita.outpost` (`project_id=alita`, `service_id=moderation`,
  `component_id=bot`, `instance_id=outpost`) with `audiences: ["owner","team"]`
  and `bot` metadata in the Synapse registry manifest.
- `heartbeat` + `capabilities` envelopes with `mode` (`polling`/`webhook`) and
  loaded module tokens from `modules.EnabledModules()`; the job runs inside
  the existing periodic job scheduler (`connectorTelemetry`, 60 s).
- Metric-profile observations: `updates.processed`, `errors.total`,
  `moderation.total`, `moderation.auto`, `moderation.admin`, `reports.total`,
  `reports.open`, `automessages.schedules`, `automessages.sent`,
  `automessages.missed`, `automessages.errors`, `greetings.sent`,
  `greetings.errors` (from existing Prometheus counters, the recurring
  scheduler and PostgreSQL models). The scheduler counts sent occurrences,
  skipped occurrences after downtime/delay, and send/claim errors without chat
  identifiers; greeting counters track delivered welcome/goodbye messages and
  send failures.
- Projection-only `alita.moderation.journal` events (`delivery: none`):
  moderation events (auto/admin ban/kick/mute/unban), report discoveries and
  dismissed/deleted report decisions, and warn entries. Event IDs are
  deterministic and idempotent; evidence is a fixed safe summary only (never
  reports' snippets/reasons, usernames or message content).

## Verification

`go test -tags testtools ./alita/utils/connector ./alita/config` covers endpoint
validation, case identity and envelope shape; production rollout verified the
container health, real Prometheus/DB metric values in the Synapse Read API and
moderation journal availability.


## Operational startup logging (2026-12-26, `b124d95`)

Technical startup details (update mode and loaded module list) remain in
process logs only. `postInit` no longer posts the diagnostic startup notice to
`MESSAGE_DUMP`, so operational Telegram topics such as MSHW Bots stay free of
startup/module-log noise. The obsolete notice messages 186/187 were removed
from the MSHW Bots topic; historical operational content and the pinned panel
were preserved.
