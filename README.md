# Kinesis Decoder (Local) — Go Consumer + Vendor Router + Device Workers

Local-first stream processing pipeline written in **Go**.

This repo is designed to consume device packets from a Kinesis-like stream, route messages by **device vendor**, dispatch messages into **per-device channels**, decode packets concurrently using **goroutines**, and output decoded data.

✅ Runs locally using **Kinesalite** (Kinesis emulator) via Docker  
✅ **No AWS account** required  
✅ Clean, scalable Go project structure (production-style boundaries)

---

## Target Flow

```
Kinesis Consumer (Go)
   ↓
Normalize message (PacketMessage)
   ↓
Vendor Router (vendor-based selection)
   ↓
Device Dispatcher (device_id -> channel)
   ↓
Per-device goroutine / worker pool
   ↓
Vendor decoder (hex packet -> decoded struct)
   ↓
Output publisher (HTTP/Kafka/DB/etc.)
```

---

## Repository Structure

```
kinesis-decoder/
├── cmd/
│   └── consumer/
│       └── main.go               # entrypoint - starts consumer loop
│
├── internal/
│   ├── app/
│   │   └── consumer/
│   │       ├── app.go            # wiring (later)
│   │       └── config.go         # env config (later)
│   │
│   ├── ingest/
│   │   └── kinesis/
│   │       ├── client.go         # kinesis client for local endpoint
│   │       ├── consumer.go       # polling consumer logic (building)
│   │       ├── message.go        # PacketMessage model
│   │       └── types.go          # helpers (Int64String etc.)
│   │
│   ├── router/
│   │   └── router.go             # vendor routing (later)
│   │
│   ├── workers/
│   │   └── pool.go               # goroutine pool (later)
│   │
│   ├── vendors/
│   │   └── vendor.go             # decoder interface + vendor modules (later)
│   │
│   └── output/
│       └── publisher.go          # output interface (later)
│
├── docker-compose.yml
├── go.mod
└── README.md
```

---

## Prerequisites

- Go 1.20+ (recommended)
- Docker + Docker Compose

---

## Local Setup (Kinesalite)

### Start Kinesalite
```bash
docker compose up -d
docker ps
```

Kinesalite will run at:

- `http://localhost:4567`

> **Docker note:** If later your Go consumer runs inside Docker, the endpoint should be:
> `http://kinesalite:4567` (service name), **not** `localhost`.

---

## Go Setup

### Initialize module
```bash
go mod init kinesis-decoder
```

### Install AWS SDK (no AWS infra required)
```bash
go get github.com/aws/aws-sdk-go@v1.55.6
```

---

## Run Consumer

```bash
go run ./cmd/consumer
```

Expected behavior:

- Stream `device-packets` will be created (or ignored if already exists)
- Consumer starts polling continuously
- Incoming Kinesis records are logged
- Stop cleanly via `Ctrl + C`

---

## Message Schema

Kinesis record body is expected to be JSON like:

```json
{
  "device_id": 90139,
  "payload_id": "251173126",
  "created_at": "2025-08-22T21:17:53.000Z",
  "payload": "78780d01035851341500012b7b0d0a",
  "vendor": "concox"
}
```

### Notes
- `payload_id` is often a **string** (backend-friendly to avoid JS int precision issues)
- `created_at` is **RFC3339** (`...Z`), safe to parse as `time.Time`
- `payload` is **hex string**, decoding is vendor-specific

---

## Graceful Shutdown (Context)

This service is long-running and uses goroutines.

We use `context.Context` to propagate shutdown across:
- consumer loop
- router
- workers

When the process receives `SIGINT`/`SIGTERM`, `cancel()` is called, allowing clean shutdown without goroutine leaks.

---

## Roadmap (Step-by-step Build Plan)

### ✅ Step 1 (Done)
- [x] Local Kinesis emulator via Kinesalite
- [x] Go Kinesis client wired to local endpoint
- [x] Running consumer loop

### Step 2
- [ ] Normalize records into `PacketMessage`
- [ ] Message validation + strict error handling

### Step 3
- [ ] Vendor Router
- [ ] Vendor decoder registry

### Step 4
- [ ] Device dispatcher
  - `device_id -> chan PacketMessage`
  - per-device sequential processing (ordering preserved)
  - idle cleanup (TTL)

### Step 5
- [ ] Vendor decoders (Concox, Teltonika, etc.)

### Step 6
- [ ] Output publisher (log/HTTP/Kafka/DB)

### Step 7
- [ ] Metrics + observability
  - throughput, lag, decode latency
  - per-vendor error rates
  - Prometheus support

---

## Common Gotchas

### Import naming conflict: `kinesis`
Local package name `kinesis` conflicts with AWS SDK `kinesis`.

Use alias imports:

```go
awskinesis "github.com/aws/aws-sdk-go/service/kinesis"
ingestkinesis "kinesis-decoder/internal/ingest/kinesis"
```

### Per-device goroutine explosion
Spawning 1 goroutine per device can lead to tens of thousands of goroutines under load.

Mitigation plan:
- idle worker eviction (TTL)
- bounded channels
- global caps / worker pool fallback

### Backpressure
If decoding is slower than ingestion:
- channels fill
- consumer lags

Mitigation plan:
- bounded buffers + drop/DLQ policy
- retries with jitter
- controlled worker concurrency

---

## License
Private/internal project (license not defined yet).