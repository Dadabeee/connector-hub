# connector-hub

A service that delivers outgoing webhooks and plugs in connectors. Events are published through the outbox pattern,
webhook deliveries are signed with HMAC and retried on failure, and a Slack connector reacts to `request_submitted` events.

## Architecture

```
POST /api/v1/events  -->  outbox_events table  -->  delivery worker (async poll)
                                                       |
                                                       +--> webhook POST with HMAC sig
                                                       +--> retry with exponential backoff
                                                       +--> dead letter after max attempts

POST /api/v1/events (request_submitted)  -->  Slack connector  -->  Slack API
```

## Local setup

### With Docker Compose

```bash
docker compose up --build
```

Once started, the service listens on `http://localhost:8000`, and the OpenAPI docs are at `http://localhost:8000/docs`.

At present the API neither authenticates callers nor applies a policy to outbound destinations.
Only run it on a development network you trust. If it were deployed publicly, API access would need authentication
and webhook destinations would need controls; HMAC vouches for the webhooks being sent out, not for whoever calls
the management API.

### Without Docker

You need Python 3.11 or newer and PostgreSQL 16 or newer.

```bash
# Create database
createdb connector_hub

# Install
pip install -e ".[dev]"

# Run migrations
alembic upgrade head

# Start service
uvicorn connector_hub.main:app --reload
```

## Environment variables

Every variable carries the `IH_` prefix:

| Variable | Default value | What it controls |
|----------|---------|-------------|
| `IH_DATABASE_URL` | `postgresql+asyncpg://postgres:postgres@localhost:5432/connector_hub` | Async database URL |
| `IH_DATABASE_URL_SYNC` | `postgresql://postgres:postgres@localhost:5432/connector_hub` | Sync database URL (Alembic) |
| `IH_DELIVERY_POLL_INTERVAL_SECONDS` | `2.0` | Polling interval of the worker for the outbox |
| `IH_DELIVERY_MAX_ATTEMPTS` | `5` | Attempt limit for one delivery or replay cycle, after which the event is dead-lettered |
| `IH_DELIVERY_BACKOFF_BASE_SECONDS` | `2.0` | Base used for the exponential backoff (2^attempt) |
| `IH_DELIVERY_TIMEOUT_SECONDS` | `10.0` | Timeout for the webhook HTTP delivery |
| `IH_SLACK_BOT_TOKEN` | `""` | OAuth token of the Slack bot |
| `IH_SLACK_DEFAULT_CHANNEL` | `#integrations` | Slack channel used for notifications by default |
| `IH_LOG_LEVEL` | `INFO` | Logging level |

## Examples of API calls

### Create a webhook subscription

```bash
curl -X POST http://localhost:8000/api/v1/subscriptions \
  -H "Content-Type: application/json" \
  -d '{
    "url": "https://your-service.com/webhook",
    "secret": "your-webhook-secret-key-min-16-chars",
    "events": ["request_submitted", "request_approved"],
    "enabled": true
  }'
```

### Publishing an event

```bash
curl -X POST http://localhost:8000/api/v1/events \
  -H "Content-Type: application/json" \
  -d '{
    "event_type": "request_submitted",
    "payload": {
      "title": "Access to production DB",
      "requester": "alice@company.com",
      "description": "Need read access for quarterly report"
    }
  }'
```

### Listing the delivery attempts of an event

```bash
curl http://localhost:8000/api/v1/admin/events/{event_id}/attempts
```

### Replay a dead-lettered event

```bash
curl -X POST http://localhost:8000/api/v1/admin/dead-letters/{dead_letter_id}/replay
```

When a replay is accepted, the response is HTTP 200 and `delivered: true` or `false` tells you how the receiver
responded. If the receiver fails, retries are scheduled (or the cycle hits its dead-letter limit); that does not mean
the item could not be found. Items that do not exist give 404, and 409 is returned when another delivery currently
holds the event.

## Delivery guarantees

- The due time of the most recent failed attempt governs automatic retries, so an older failure cannot jump ahead of a
  newer backoff. Events that are completed, dead-lettered, unmatched or not yet due are filtered out before the worker
  takes its batch of 50.
- Before delivering, a worker or a manual replay claims a single event row in PostgreSQL and then checks eligibility
  again. That claim is kept until the HTTP delivery and the following database commit are done; other workers skip
  events that are claimed and work on different ones. For a single event, subscriptions are handled one after another.
  Right before each send, the current credentials and routing of the subscription are read again under a shared row
  lock, which lets other events be delivered at the same time while updates or deletion wait until active sends finish.
- A manual replay gets a fresh budget of retries. Statuses of earlier attempts stay as they were, attempt numbers keep
  counting up over all cycles, and `DeadLetter.total_attempts` holds the attempt number over the event's lifetime.
  If a replay is requested manually, it may target a subscription that is disabled; disabling one stops automatic
  deliveries as well as retries.
- Delivery is **at least once**. If the process crashes after the receiver has accepted a request but before the
  database commit, the request may be sent again later. Receivers ought to deduplicate on the stable
  `X-Webhook-Event-Id`, because holding the row claim while live does not remove that crash window.

## Webhook payload format

These headers are sent with delivered webhooks:

| Header | What it carries |
|--------|-------------|
| `X-Webhook-Signature` | HMAC-SHA256 computed over the timestamp, then a dot, then the exact UTF-8 HTTP body |
| `X-Webhook-Timestamp` | Unix timestamp covered by the signature |
| `X-Webhook-Event` | Event type (e.g. `request_submitted`) |
| `X-Webhook-Event-Id` | Unique event ID |

To verify the signature:

```python
import hmac, hashlib

expected = hmac.new(secret.encode(), f"{timestamp}.{raw_body}".encode(), hashlib.sha256).hexdigest()

assert hmac.compare_digest(expected, signature_header)
```

## Observability

- **Structured logs**: JSON written to stdout through structlog
- **Metrics**: `GET /metrics`, in Prometheus format
- **Health check**: `GET /health`

## Testing

```bash
# Unit tests (no DB required)
pytest tests/test_signing.py tests/test_schemas.py tests/test_slack_connector.py tests/test_delivery.py -v

# Integration tests (requires Postgres)
pytest tests/test_api_integration.py tests/test_delivery_integration.py -v

# All tests
pytest -v
```

## CI

On every push or pull request to `main` or `master`, GitHub Actions runs linting with ruff, applies migrations and
executes the tests. The delivery tests check signature verification over the raw body, retries driven by due time,
progress through the queue, replay history and budgets, and separate PostgreSQL connections contending for one event.
See `.github/workflows/ci.yml`.

## Delivery demonstration

Start PostgreSQL, pick a demo database used only for this, and run the following from the repository root.
The assignments below are Bash syntax; set the same variables in whichever shell you use.

```bash
createdb connector_hub_demo
export IH_DATABASE_URL=postgresql+asyncpg://postgres:postgres@localhost:5432/connector_hub_demo
export IH_DATABASE_URL_SYNC=postgresql://postgres:postgres@localhost:5432/connector_hub_demo
alembic upgrade head
python examples/delivery_demo.py
```

In the demo, an event is published through the API into the real outbox, the delivery worker is started, and a real
HTTP receiver runs locally. That receiver checks the signature on its own and answers the first delivery with 503.
The second delivery gets 200. Afterwards the script checks both attempt records in the database, the payload with its
Unicode and nested values, and the stable event ID, and then prints the result as JSON. The demo subscription and event
are left in place so you can inspect them; use a fresh database for another run.
