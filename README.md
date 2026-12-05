# MailGopher - An Email Sender Microservice

A lightweight microservice for queuing and sending emails (plain text, optionally with an HTML alternative) over SMTP, written in Go. It accepts HTTP requests on a trusted internal network, fans them out atomically into individual per-recipient jobs, and processes each job in the background across multiple SMTP accounts - respecting strict hourly rate limits, handling automatic retries on failure, and draining queued jobs on shutdown.

> **Network & Persistence Notes:**
> - **No built-in HTTP authentication:** MailGopher is designed to run on a private/internal network (e.g. an internal Docker network) and should not be exposed directly to the public internet.
> - **In-memory queue:** Queued jobs are held in memory only. On `SIGTERM`/`SIGINT`, MailGopher stops accepting new requests and drains remaining queues at each account's rate limit, bounded by your container runtime's stop timeout (`docker stop --time` / `stop_grace_period`). Any jobs still queued when `SIGKILL` arrives are lost.

## Features

- **Per-recipient sending:** each address in a request is dispatched as its own individual job so the remote SMTP server counts every send exactly once, avoiding inflated outgoing counts from BCC grouping.
- **Per-account worker queues:** every configured SMTP account gets its own dedicated goroutine and bounded queue. Jobs are distributed via round-robin dispatch, so rate limits are deterministic and accounts never compete for the same channel.
- **Strict per-account hourly rate limiting:** each worker paces consecutive sends using an interval derived from `limit_per_hour` (must be `>= 1`), sending the first email immediately when idle and spacing subsequent bursts evenly over the hour.
- **Deliverability-friendly headers:** every message gets an RFC 5322 `Message-ID` on the sender's domain (stable across retries), and the SMTP client introduces itself with that domain in `EHLO` instead of `localhost`.
- **HTML with plain-text fallback:** pass `html` next to `content` and the message goes out as `multipart/alternative`.
- **SSL / STARTTLS support:** each account can independently use implicit TLS (port 465) or STARTTLS (port 587).
- **Automatic retry:** failed deliveries are re-queued into the same worker's queue and retried up to `MAX_RETRIES` times after the initial attempt before being permanently dropped (`0` disables retries).
- **Graceful shutdown:** on SIGTERM/SIGINT the HTTP listener closes first (no new requests accepted), then the service drains queued and in-flight jobs until finished or terminated by the runtime stop grace period.

## Configuration

The service is configured entirely via environment variables.

| Variable            | Default | Description                                                                      |
| ------------------- | ------- | -------------------------------------------------------------------------------- |
| `NAME`              | -       | Name of email sender (Global becase multiple address serve load balancing only ) |
| `PORT`              | `8080`  | HTTP port to listen on.                                                          |
| `LOG_LEVEL`         | `INFO`  | Log severity. Options: `DEBUG`, `INFO`, `WARN`, `ERROR`.                         |
| `LOG_FORMAT`        | `json`  | Log output format. Options: `json`, `text`.                                      |
| `MAX_RETRIES`       | `3`     | Number of times to retry a failed send before dropping the job.                  |
| `SMTP_ACCOUNTS`     | -       | **Required.** JSON array of SMTP account objects (see below).                    |
| `WORKER_QUEUE_SIZE` | `100`   | Number of jobs that can be buffered in each worker's queue before backpressure.  |

### SMTP Account Object

| Field            | Type    | Description                                                                               |
| ---------------- | ------- | ----------------------------------------------------------------------------------------- |
| `host`           | string  | SMTP server hostname (e.g. `smtp.gmail.com`).                                             |
| `port`           | string  | SMTP server port (e.g. `"587"` or `"465"`).                                               |
| `user`           | string  | SMTP login username, also used as the `From` address unless `from` is set.                |
| `from`           | string  | Optional sender address. Required when `user` is not an email address (see below).        |
| `pass`           | string  | SMTP login password.                                                                      |
| `limit_per_hour` | number  | Maximum emails this account may send per hour.                                            |
| `ssl`            | boolean | `true` for implicit TLS / port 465, `false` for STARTTLS / port 587. Defaults to `false`. |

The sender address (`from`, else `user`) must be a plain `local@domain` address; startup fails otherwise. Its domain is used for the `EHLO` name and the `Message-ID`.

Transactional providers (AWS SES, Postmark, Resend, Mailgun, ...) usually log in with an API key rather than a mailbox, so set `from` to an address on your verified sending domain:

```json
{ "host": "smtp.resend.com", "port": "465", "user": "resend", "pass": "re_xxx", "from": "noreply@example.com", "limit_per_hour": 300, "ssl": true }
```

Headers only go so far: for mail to land in the inbox the sending domain also needs SPF, DKIM and DMARC records that authorise the SMTP server in use.

### Example - Envs

```bash
export NAME="Email service"
export LOG_FORMAT=text
export LOG_LEVEL=DEBUG
export MAX_RETRIES=5
export WORKER_QUEUE_SIZE=100
export SMTP_ACCOUNTS='[
  {
    "host": "smtp.gmail.com",
    "port": "587",
    "user": "sender1@domain.com",
    "pass": "password_here",
    "limit_per_hour": 50,
    "ssl": false
  },
  {
    "host": "smtp.example.com",
    "port": "465",
    "user": "sender2@domain.com",
    "pass": "password_here",
    "limit_per_hour": 100,
    "ssl": true
  }
]'
```

## API

### POST /send

Queues an email for sending. Each address in `destination` is enqueued as a separate job, so a request with three addresses consumes three slots from the per-account rate limit budget.

**Request Body**

```json
{
	"destination": ["user1@example.com", "user2@example.com"],
	"subject": "System Alert",
	"content": "This is a plain text notification.",
	"html": "<p>This is an <b>HTML</b> notification.</p>"
}
```

`destination`, `subject` and `content` are required. `html` is optional; when present it is sent as the preferred alternative and `content` stays as the plain-text fallback.

**Responses**

| Status                         | Meaning                                                                                                                 |
| ------------------------------ | ----------------------------------------------------------------------------------------------------------------------- |
| `202 Accepted`                 | All per-recipient jobs successfully queued. Response body: `ok`.                                                        |
| `400 Bad Request`              | Invalid JSON, missing required fields, or invalid recipient email address.                                              |
| `405 Method Not Allowed`       | Request method was not POST.                                                                                            |
| `413 Request Entity Too Large` | Request body exceeded the 1 MiB limit.                                                                                  |
| `503 Service Unavailable`      | Insufficient queue capacity (`WORKER_QUEUE_SIZE` per account). Atomic: zero jobs from the request are queued; safe to retry. |

### GET /health

Returns a simple service is running indicator.

**Responses**

| Status   | Meaning                                  |
| -------- | ---------------------------------------- |
| `200 OK` | Service is healthy. Response body: `ok`. |

## Build & Run

### Local

```bash
go build -o mailgopher
./mailgopher
```

### Docker

```bash
docker build -t mailgopher .
docker run -d -p 8080:8080 --env-file .env mailgopher
```

## Release

Releases are tagged from the `main` branch and auto published on Github Registry as Docker images. To create a new release:

1. Commit the change and push to `main`.
2. Create a new tag matching the version (e.g. `git tag v1.0.0`).
3. Push the tag to trigger the release workflow (e.g. `git push origin v1.0.0`).
