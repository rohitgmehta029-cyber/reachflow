# event-nudge-orchestrator

[![CI](https://github.com/rohitgmehta029-cyber/event-nudge-orchestrator/actions/workflows/ci.yml/badge.svg)](https://github.com/rohitgmehta029-cyber/event-nudge-orchestrator/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/Go-1.26-00ADD8?logo=go&logoColor=white)
![Temporal](https://img.shields.io/badge/Temporal-workflows-141414)
![Kafka](https://img.shields.io/badge/Kafka-events-231F20?logo=apachekafka&logoColor=white)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Live demo](https://img.shields.io/badge/live%20demo-Render-46E3B7?logo=render&logoColor=white)](https://event-nudge-orchestrator.onrender.com)

**Event-driven reminders that stop the moment they're no longer needed.** A Kafka event starts a Temporal workflow that nudges a user over WhatsApp, email, SMS or an AI phone call until they finish the step.

**Live demo:** [event-nudge-orchestrator.onrender.com](https://event-nudge-orchestrator.onrender.com) (free instance: the first request after a quiet spell can take about 50 seconds)

![Demo: tests, a full workflow run and the demo API](docs/demo.gif)

<sub>Real output, nothing staged. [MP4 version](docs/demo.mp4) · [Text walkthrough](docs/demo.md)</sub>

## Features

- **Multi-channel nudges**: WhatsApp (Interakt), email (SendGrid), SMS (Twilio) and AI voice calls through any webhook-based provider.
- **Bring your own accounts**: switch a channel on by adding its keys to `.env`. With no keys, it runs on mock senders so you can try everything first.
- **Quiet hours in the user's time zone**: nudges are moved, not dropped, and spaced so they never pile up at 9 AM.
- **Stops on completion**: a `stage-completed` event cancels the pending timer at once.
- **Safe retries**: exponential backoff with a cap per nudge, provider 4xx treated as permanent, idempotency keys so a retry never sends twice.
- **Channel fallback and priority**: a channel that keeps failing hands over to the next one, and urgent journeys run ahead of bulk ones.
- **Per-journey rules in one file**: `config/policies.json` sets delays, caps, channels and quiet hours for each journey step.
- **Tested end to end**: Temporal's in-memory test suite covers the full workflow, plus HTTP-level tests for every provider adapter.

## How it works

When a user enters a step of a journey (verify an email, upload a document, finish a payment), your product publishes a `stage_entered` event. A Temporal workflow then waits, nudges, retries and rotates channels until the user finishes the step or the cap is reached. When they finish, a `stage_completed` event stops it.

The recording above shows three things, all from real output:

1. `make test`: every package passes, using Temporal's in-memory test environment.
2. `make simulate`: the real workflow, end to end, with a fast-forwarded clock. WhatsApp fails twice and succeeds on the third try, SMS rejects the number so it isn't retried, the overnight nudge waits for 09:00, and the user completing the payment cancels the last call.
3. The demo API working out when each nudge would go out for a user in New York.

## Why a workflow engine

A reminder sequence looks like a cron job until you list what can go wrong:

| Problem | What happens without care | What this project does |
| --- | --- | --- |
| The same event is delivered twice | Two reminder sequences, double messages | Workflow ID is derived from user, journey and stage, started with `USE_EXISTING` |
| User finishes the step mid-sequence | They keep getting nagged | A `stage-completed` signal cancels the pending timer at once |
| Reminder falls at 2 AM local time | Angry users, opt-outs | Send time is pushed to the end of quiet hours in the user's time zone |
| Several reminders fall overnight | They all arrive at 9:00 sharp | Each nudge is spaced from the previous send, not from its original slot |
| A provider times out | Lost nudge, or a retry storm | Activity retries with exponential backoff, capped per nudge |
| A provider says the request is wrong (bad key, unapproved template) | Retries that can never succeed | 4xx is marked non-retryable; 429 and 5xx are retried |
| A channel is down for hours | Every nudge fails | After the retry cap, the next nudge rotates to another channel |
| Retry after a lost acknowledgement | The provider sends twice | Stable idempotency key per workflow and nudge index |
| Worker restarts mid-wait | State is lost | Temporal persists timers and history; the workflow resumes |
| Backlog during a spike | Urgent reminders wait behind bulk ones | Temporal priority keys: high, normal, low |

## Design

```mermaid
flowchart LR
    P[Product services] -- stage_entered / stage_completed --> K[(Kafka topic<br/>stage-events)]
    K --> I[ingest<br/>at-least-once consumer]
    H[HTTP POST /events] --> I
    I -- start, USE_EXISTING --> T[(Temporal)]
    I -- signal stage-completed --> T
    T --> W[worker]
    W -- SendNudge activity<br/>retries + backoff --> C{Channel router}
    C --> WA[WhatsApp<br/>Interakt]
    C --> E[Email<br/>SendGrid]
    C --> S[SMS<br/>Twilio]
    C --> V[AI voice call<br/>webhook]
```

The workflow for one user and one stage:

```text
for each nudge i < max_nudges:
    due     = i == 0 ? entered_at + first_delay : previous_send + interval
    send_at = next_allowed(due)                                       # quiet hours
    wait until send_at, or until "stage-completed"  -> stop: completed
    channel = channels[i % len(channels)]
    SendNudge(channel)  with retries up to max_send_attempts
        failed after retries, or rejected -> record it; the next nudge uses another channel
done -> exhausted
```

### Layout

```text
cmd/worker     Temporal worker: workflow + activity, senders from env
cmd/ingest     Kafka consumer and POST /events, starts and signals workflows
cmd/simulate   runs the workflow end to end in memory and prints a timeline
cmd/demo       HTTP API over the scheduling rules (no Temporal or Kafka)
config/        policies.json: rules per journey and stage
internal/nudge     pure rules: policy, quiet hours, spacing, rotation, plan
internal/workflow  NudgeWorkflow, SendNudge activity, Temporal test suite tests
internal/ingest    event decoding, idempotent handling, Kafka and HTTP adapters
internal/channel   Sender interface, provider adapters, env config, mocks
internal/demo      demo HTTP server
```

## Quick start

Tests, which use Temporal's in-memory test environment and need nothing running:

```sh
make test
```

The full system (needs Docker; add a `.env` first if you want real sends):

```sh
make up                                    # Temporal, Redpanda, worker, ingest, demo
scripts/produce.sh examples/stage_entered.json
# watch the workflow at http://localhost:8233
scripts/produce.sh examples/stage_completed.json   # cancels the remaining nudges
```

Without Kafka, the ingest service also takes events over HTTP:

```sh
curl -X POST localhost:8081/events -d @examples/stage_entered.json
```

The demo API on its own:

```sh
make demo
curl 'localhost:8080/v1/plan?time_zone=Asia/Kolkata'
```

## Use it with your own accounts

### 1. Switch channels on with keys

Copy `.env.example` to `.env` and fill in only what you have. Each channel is independent:

| Channel | Provider | Keys | Without keys |
| --- | --- | --- | --- |
| `email` | SendGrid | `SENDGRID_API_KEY`, `SENDGRID_FROM_EMAIL` | mock |
| `sms` | Twilio | `TWILIO_ACCOUNT_SID`, `TWILIO_AUTH_TOKEN`, `TWILIO_FROM_NUMBER` | mock |
| `whatsapp` | Interakt | `INTERAKT_API_KEY`, `INTERAKT_TEMPLATE_NAME` | mock |
| `voice` | any AI calling provider | `VOICE_WEBHOOK_URL` (`VOICE_API_KEY`, `VOICE_AGENT_ID` optional) | mock |

The worker logs which channels are live and which are mocked when it starts. A channel with only some of its keys stops the worker with an error naming the missing ones, so a typo can't silently fall back to the mock.

Provider notes:

- **WhatsApp** only allows business-initiated messages from approved templates. Create a template in Interakt with one body variable; the nudge text fills it.
- **Voice** providers all have different APIs, so the adapter posts a small JSON body (`to`, `agent_id`, `script`, `metadata`) with an `Idempotency-Key` header to the URL you set. Point it at your provider's create-call endpoint if the shape fits, or at a few lines of your own code that translate it.
- Check each payload against your provider's current docs before you send to real users.

### 2. Describe your journeys

`config/policies.json` maps `journey/stage` to rules, with `default` for everything else:

```json
"checkout/payment_pending": {
  "first_delay": "30m",
  "interval": "4h",
  "max_nudges": 3,
  "max_send_attempts": 2,
  "channels": ["whatsapp", "sms", "voice"],
  "quiet_start": 21,
  "quiet_end": 9
}
```

The ingest service validates the file at startup and refuses to run with a bad entry.

### 3. Send two events from your product

```json
{"type": "stage_entered",   "user_id": "u_42", "journey": "checkout", "stage": "payment_pending",
 "occurred_at": "2026-03-02T14:45:00Z", "time_zone": "Asia/Kolkata", "priority": "high",
 "contact": {"email": "user@example.com", "phone": "+919800000000"}}

{"type": "stage_completed", "user_id": "u_42", "journey": "checkout", "stage": "payment_pending"}
```

Publish them to the `stage-events` topic, or `POST` them to the ingest service's `/events`. That's the whole integration.

### 4. Add a provider

Write a type with one method and register it in `internal/channel/config.go`:

```go
type MyProvider struct{ APIKey string }

func (p *MyProvider) Send(ctx context.Context, m channel.Message) error {
    // call the API; return ErrTransient to retry, ErrPermanent to stop
}
```

```go
{nudge.SMS, "myprovider", []string{"MYPROVIDER_API_KEY"},
    func(g func(string) string) Sender { return &MyProvider{APIKey: g("MYPROVIDER_API_KEY")} }},
```

Map the provider's errors with the shared helper in `httpsend.go`: 429 and 5xx retry, other 4xx don't. Use `m.IdempotencyKey` wherever the provider accepts one.

## Live demo

Live at **[event-nudge-orchestrator.onrender.com](https://event-nudge-orchestrator.onrender.com)**. Render's free plan can't run a Temporal server or Kafka, so the hosted instance runs `cmd/demo` only. It serves the same scheduling rules the workflow uses, so you can see when each nudge would go out and on which channel:

- [`GET /v1/plan?time_zone=America/New_York&entered_at=2026-03-02T20:30:00-05:00`](https://event-nudge-orchestrator.onrender.com/v1/plan?time_zone=America/New_York&entered_at=2026-03-02T20:30:00-05:00) shows the first nudge moved from 21:30 to 09:00 the next morning.
- `POST /v1/plan` with your own policy.

A test checks that the workflow's real send times match this plan, so the demo can't drift from the engine.

## Policy

```json
{
  "first_delay": 3600000000000,
  "interval": 86400000000000,
  "max_nudges": 4,
  "max_send_attempts": 3,
  "channels": ["whatsapp", "email", "sms"],
  "quiet_start": 21,
  "quiet_end": 9
}
```

In `config/policies.json` durations are strings like `"15m"`. In the demo API's JSON they are nanoseconds, as Go's `time.Duration` encodes them. Quiet hours are local hours and may wrap midnight; equal values turn them off.

## Design decisions

- **One workflow per user and stage.** The ID `nudge/<journey>/<stage>/<user>` makes duplicate events harmless and gives the completion event an address to signal.
- **Rules live outside the workflow.** `internal/nudge` is plain Go with no clock or I/O. The workflow calls it with `workflow.Now`, the demo calls it with the wall clock, and both are tested against the same plan.
- **Space from the last send.** Each nudge is due one interval after the previous one went out, so three nudges that fell overnight don't all land at 09:00.
- **Defer, don't drop.** A nudge that lands in quiet hours waits for morning instead of being skipped, so the number of nudges a user gets is predictable.
- **Retry what can succeed.** Provider errors are sorted once, in the adapter: rate limits and 5xx are retried with backoff, anything else is marked non-retryable so a bad key doesn't burn the retry budget.
- **Keys in the environment, mocks by default.** The repo runs end to end with no accounts; adding a provider's keys turns that one channel real.
- **Retry the send, rotate the channel.** Retries handle short blips. A channel that stays down for the whole retry budget is recorded as failed and the next nudge goes elsewhere, rather than retrying for hours.
- **Commit offsets after handling.** The consumer is at-least-once; idempotent workflow IDs make replays safe. Malformed events are logged and skipped so one bad message can't block the partition.
- **Completion that arrives first wins.** If the user finishes before the first nudge is due, nothing is sent. A signal for a workflow that has already ended is ignored.

## What production would add

- Per-provider rate limits, and delivery receipts from provider webhooks.
- Templates and localization for message copy.
- Opt-out and frequency caps across journeys, read in an activity.
- A dead-letter topic for invalid events, and metrics on sends, failures and completion rates.

## License

MIT
