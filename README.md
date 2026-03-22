# 🗼 WatchTower
### API Monitoring & Health Tracking System

> *You can't fix what you can't see.*

WatchTower is a production-grade backend system built in Java (Spring Boot) that monitors the health of any API endpoint — tracking uptime, response times, failure patterns, and anomalies, and alerting when things go wrong.

It is a **standalone monitoring platform** usable for any set of endpoints. It was directly inspired by a real gap discovered while building [DisputeFlow](https://github.com/Neetansh1457/DisputeFlow) — a distributed, Kafka-backed dispute processing system running across multiple bank portals — that had zero observability into whether its components were alive and healthy.

WatchTower is the answer to that gap. And to every engineer who has ever found out their system was down from a user, not a dashboard.

---

## 🧠 Why I Built This — The Interview Answer

When I shipped DisputeFlow, I had built something genuinely complex: Kafka consumers partitioned by bank ID, per-bank thread pools, a Python PDF processing engine, exponential backoff retry logic, mock bank APIs simulating real portal behaviour.

Then I asked myself a question that stopped me cold:

> *If the Python processor silently hangs right now — how long before I know?*

The honest answer was: when an investigator notices their batch hasn't completed.

That is not acceptable for a system processing 19,500 files a day. A silent hang in the processing engine means jobs queue silently. A bank portal API degrading means thread pools fill without warning. Retry backoff compounding across banks means throughput collapses invisibly.

Every production system I had read about — every post-mortem, every SRE war story — pointed to the same lesson: **observability is not optional, it's infrastructure.** You build it alongside the system, not after something breaks.

WatchTower is me building that infrastructure properly — as a project that teaches the concepts deeply, not as an afterthought bolted onto something that already shipped.

---

## 📌 What WatchTower Does

- **Endpoint registry** — register any API endpoint with per-endpoint config: check interval, timeout, expected status code, alert thresholds
- **Scheduled health checks** — periodic HTTP probes dispatched through an executor pool, never blocking the scheduler thread
- **Result persistence** — every check stores status code, response time (ms), timestamp, success/failure, and error detail
- **Uptime calculation** — pre-aggregated summaries, not full table scans. Dashboard never touches raw check results directly.
- **Response time percentiles** — P50 and P95 tracked over rolling 24-hour windows
- **Circuit breaker** — per-endpoint circuit (CLOSED → OPEN → HALF_OPEN) reduces check frequency on consistently failing endpoints
- **Statistical anomaly detection** — flags response times exceeding rolling P95 by more than 2 standard deviations. No black box. Fully explainable.
- **Alert system** — configurable thresholds per endpoint, consecutive failure detection, notification on state change
- **Hold state** — pause alerts on an endpoint with a time-bound expiry. Prevents alert storms during planned maintenance.
- **Health scoring** — composite score per endpoint combining uptime %, response time vs baseline, and recent failure rate
- **Dead man's switch** — if WatchTower itself goes silent, its `/heartbeat` endpoint fails. *Who monitors the monitor?* WatchTower has an answer.
- **JWT authentication** — role-based access (USER / ADMIN) from day one, not bolted on later

---

## 🏗️ Architecture

### Phase 1–3: Monolith

```
┌─────────────────────────────────────────────────────────────────┐
│                      REACT DASHBOARD                            │
│              Endpoint List │ Health View │ Alert Log            │
└──────────────────────────────┬──────────────────────────────────┘
                               │ REST API (JWT)
┌──────────────────────────────▼──────────────────────────────────┐
│                      SPRING BOOT MONOLITH                       │
│                                                                 │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │                     CONTROLLERS                            │ │
│  │  /endpoints   /checks   /alerts   /dashboard   /heartbeat  │ │
│  └────────────────────────────────────────────────────────────┘ │
│                                                                 │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │                     SERVICE LAYER                          │ │
│  │  EndpointService  │  HealthCheckService  │  AlertService   │ │
│  │  UptimeService    │  AnomalyService      │  CircuitBreaker │ │
│  └────────────────────────────────────────────────────────────┘ │
│                                                                 │
│  ┌──────────────────────┐   ┌──────────────────────────────┐   │
│  │   SCHEDULER          │   │   CHECK EXECUTOR             │   │
│  │                      │──▶│                              │   │
│  │  @Scheduled fires    │   │  ThreadPoolTaskExecutor      │   │
│  │  dispatches only —   │   │  performs HTTP calls         │   │
│  │  never does I/O      │   │  writes results              │   │
│  └──────────────────────┘   └──────────────────────────────┘   │
│                                                                 │
│  ┌────────────────────────────────────────────────────────────┐ │
│  │                    SPRING SECURITY                         │ │
│  │           JWT Filter │ Role-based Access Control          │ │
│  └────────────────────────────────────────────────────────────┘ │
└──────────────────────────────┬──────────────────────────────────┘
                               │
               ┌───────────────▼───────────────┐
               │          POSTGRESQL            │
               │                               │
               │  users                        │
               │  monitored_endpoints          │
               │  check_results  ← raw data    │
               │  uptime_summaries ← aggregated│
               │  percentile_snapshots         │
               │  alert_configs                │
               │  alert_events                 │
               └───────────────────────────────┘
```

### Phase 4: Microservices

```
┌──────────────────┐          ┌──────────────────────┐
│   API SERVICE    │  Kafka   │  MONITOR WORKER      │
│                  │◀────────▶│  SERVICE             │
│  Endpoint CRUD   │  events  │                      │
│  Auth + JWT      │          │  Scheduled checks    │
│  Dashboard API   │          │  Circuit breaker     │
│  Alert config    │          │  Result publishing   │
└──────────────────┘          └──────────┬───────────┘
                                         │
                                  Kafka events
                                         │
                              ┌──────────▼───────────┐
                              │  NOTIFICATION        │
                              │  SERVICE             │
                              │                      │
                              │  Alert evaluation    │
                              │  Threshold checking  │
                              │  Notification fanout │
                              └──────────────────────┘
```

**Why async between Monitor Worker and Notification Service?**
Check execution runs at high frequency — potentially thousands of results per minute. Notification evaluation is slower (rule matching, deduplication, delivery). Coupling them synchronously means a slow notification channel blocks health check execution. Kafka decouples the rates entirely.

---

## 🗄️ Database Schema

```
users
  └──< monitored_endpoints
            ├──< check_results
            │         (endpoint_id, checked_at) ← composite index
            │         raw per-check data — retained 30 days
            │
            ├──< uptime_summaries
            │         pre-aggregated — what dashboard queries read
            │
            ├──< percentile_snapshots
            │         P50 / P95 per rolling 24h window
            │
            └──< alert_configs
                      └──< alert_events
```

**The index that matters:**
```sql
CREATE INDEX idx_check_results_endpoint_time
ON check_results (endpoint_id, checked_at DESC);
```
Every dashboard query filters on `endpoint_id` and ranges on `checked_at`. Without this, every dashboard request degrades linearly as data grows. With it, queries stay fast regardless of table size.

**Data retention:**
At 100 endpoints × 30-second intervals = ~288,000 raw rows per day. A scheduled job rolls raw results into hourly aggregates after 7 days and purges raw records after 30 days. Without retention, the table grows to ~8.6M rows per month and query performance degrades silently.

---

## ⚙️ Key Design Decisions

### 1. Scheduler and executor are always separate

```
@Scheduled method  →  dispatches task  →  ThreadPoolTaskExecutor  →  HTTP call
```

The `@Scheduled` method never performs I/O. It only dispatches. This means slow endpoints never block the scheduling thread, the executor pool is independently tunable, and in Phase 4 the executor extracts cleanly into Monitor Worker Service with no rewrite needed. This is the decision made in Phase 1 that makes Phase 4 non-painful.

### 2. Uptime is never computed from raw results

Dashboard requests never scan `check_results` to calculate uptime. A background job writes `UptimeSummary` records periodically. Dashboard reads from summaries — keeping queries fast regardless of how many raw check results exist.

### 3. Circuit breaker is per-endpoint

| State | What happens |
|---|---|
| `CLOSED` | Normal — checks run at configured interval |
| `OPEN` | Endpoint failing — check frequency reduced automatically |
| `HALF_OPEN` | Single recovery probe sent |

Recovery probe succeeds → circuit closes. Probe fails → circuit stays open. This prevents hammering a failing dependency and stops a single bad endpoint from flooding the notification system.

### 4. Anomaly detection is statistical, not a model

Response time anomalies are flagged when the current response time exceeds the 24-hour rolling P95 by more than 2 standard deviations. No ML model. No black box. Fully explainable, tunable, and directly applicable in operational contexts where explainability matters.

### 5. Hold state is time-bound, not permanent

An endpoint in `HOLD` pauses alert evaluation with a hard expiry — defaulting to end of shift, non-extendable. The system enforces expiry automatically. This design is borrowed directly from the [Hold Queue](https://github.com/Neetansh1457/Hold-Queue) workflow proposal: *a short snooze optimises timing, but Hold guarantees intent with a deadline.*

---

## 🧰 Tech Stack

| Layer | Technology | Reason |
|---|---|---|
| Backend API | Java 17, Spring Boot 3 | Production-grade, strongly typed, rich ecosystem |
| Scheduling | `@Scheduled` + `ThreadPoolTaskExecutor` | Native Spring — no external scheduler dependency |
| Authentication | Spring Security + JWT (stateless) | Industry standard, scales horizontally |
| Database | PostgreSQL | ACID, strong indexing, time-range query performance |
| Caching | Caffeine (in-process) | Zero network overhead on hot dashboard reads |
| Frontend | React + Tailwind CSS | Component-based, fast to iterate |
| Containerisation | Docker + Docker Compose | Reproducible dev and deployment environments |

---

## 📋 Phase Roadmap

### Phase 1 — Monolithic MVP `[ In Progress ]`
*Weeks 1–4 · Core backend fundamentals*

- [ ] JWT auth + Spring Security (ADMIN / USER roles)
- [ ] Endpoint registry with full per-endpoint configuration
- [ ] `@Scheduled` dispatcher → `ThreadPoolTaskExecutor` separated from day one
- [ ] `CheckResult` persistence with composite index on `(endpoint_id, checked_at)`
- [ ] Pre-aggregated uptime summaries via background job
- [ ] `/api/health/heartbeat` dead man's switch endpoint
- [ ] Structured logging with MDC correlation IDs (`endpoint_id`, `request_id`)
- [ ] Unit tests for uptime logic + health scoring. Integration test for full check flow.

---

### Phase 2 — Reliability Patterns `[ Planned ]`
*Weeks 5–7 · Real distributed systems concepts*

- [ ] Circuit breaker per endpoint (CLOSED / OPEN / HALF_OPEN state machine)
- [ ] Alert thresholds — consecutive failures, uptime drop, response time spike
- [ ] P50 / P95 percentile tracking over rolling 24-hour windows
- [ ] Hold state with time-bound expiry and auto-resume
- [ ] Composite health score per endpoint (0–100)
- [ ] Alert deduplication — one notification per state change, not per failed check


---

### Phase 3 — Performance & Anomaly Detection `[ Planned ]`
*Weeks 8–10 · Where the ML background pays off in a backend context*

- [ ] Statistical anomaly detection (rolling P95 + 2σ threshold)
- [ ] Data retention policy — aggregation after 7 days, purge after 30
- [ ] Caffeine caching on uptime summaries and health scores (TTL: 60s)
- [ ] Query optimisation — `EXPLAIN ANALYZE` every dashboard query, document before/after query plans
- [ ] Full Docker Compose setup with resource limits configured and documented

---

### Phase 4 — Architecture Refactor `[ Planned ]`
*Weeks 11–14 · The conversation closer in every system design interview*

- [ ] Extract Monitor Worker Service (scheduling, check execution, circuit breaker)
- [ ] Extract Notification Service (alert evaluation, deduplication, fanout)
- [ ] Kafka between Monitor Worker and Notification Service
- [ ] API Service retains endpoint registry, auth, dashboard
- [ ] Post-mortem README section: *what was gained, what was lost, what I'd do differently*

---

## 🔗 Related Projects

| Project | Relationship |
|---|---|
| [DisputeFlow](https://github.com/Neetansh1457/DisputeFlow) | The system that exposed the observability gap WatchTower fills |
| [TagAssist](https://github.com/Neetansh1457/Tag-Assist) | ML-based fraud tag validation — same fraud operations domain |
| [Hold Queue](https://github.com/Neetansh1457/Hold-Queue) | Workflow design that directly inspired WatchTower's Hold state |

---

## 🚀 Getting Started

> Setup documentation added as Phase 1 builds out.

```bash
# Clone the repository
git clone https://github.com/Neetansh1457/WatchTower.git

# Start infrastructure
docker-compose up -d

# Run the API
./mvnw spring-boot:run

# Run the frontend
cd frontend && npm install && npm run dev
```

---

*Built by Neetansh — transactions risk investigator turned backend engineer.*
*Open to feedback, conversations, and opportunities.*
