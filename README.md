# Project Aegis-SRE — Autonomous Self-Healing SRE Factory

**Project Aegis-SRE** is an autonomous, guardrailed Site Reliability Engineering (SRE) multi-agent platform built with **Google Agent Development Kit (ADK)**, **Gemini**, and **FastAPI**. It continuously monitors **NexusPay** (a simulated ISO-20022 B2B wire settlement gateway) across Google SRE's **Four Golden Signals**, diagnoses live code defects across five distinct failure classes, validates patches behind a **4-invariant concurrency sandbox**, promotes fixes atomically with **post-deploy Canary auto-rollback**, and learns from verified recoveries via a **3-tier Remediation Pattern Memory** that drives recurring incident AI cost down to **$0.0000 (0 LLM tokens)**.

---

## Key Capabilities

* **Multi-Agent Google ADK Topology (`SRE_Commander`):** Orchestrates a `SequentialAgent` $\rightarrow$ `ParallelAgent` (`TelemetrySignalAgent` + `LogForensicsAgent`) $\rightarrow$ `LoopAgent` (`RootCauseArchitect` + `GuardrailVerifier`, `max_iterations=2`) $\rightarrow$ `PostMortemWriter` pipeline with pre-loaded ADK session state to eliminate redundant tool-calling roundtrips.
* **5 Isolated On-Demand Chaos Scenarios:** Inject and test five distinct failure classes independently from the `/admin` console without cross-fault collision.
* **3-Tier Remediation Pattern Memory (Self-Improving Feedback Loop):**
  * **Cold (`NOVEL_FAULT`):** Full 5-agent ADK investigation & code synthesis; `CanaryWatchdog` persists the verified patch once live health passes.
  * **60/40 Partial Reuse (`DELTA_SCAFFOLD`):** Word-token Jaccard + code similarity detects related variants (e.g., a new connection-leak branch). Runs 60% of the pipeline deterministically (`0` tokens: telemetry, aggregated logs, 4-invariant gate, post-mortem) and invokes Gemini strictly for the ~40% code delta.
  * **Exact Reuse (`EXACT_REUSE`):** Known recurrences bypass LLM synthesis completely (**0 tokens / $0.0000**, `< 2s` MTTR) while still enforcing write-ahead `.bak` backups, the 4-invariant sandbox gate, and Canary health checks. If a cached patch ever fails sandbox verification due to code drift, it automatically discards the stale candidate and falls back to live ADK synthesis.
* **4-Invariant Concurrency Sandbox Gate:** Every candidate patch must pass bytecode compilation plus four isolated runtime checks before touching live traffic:
  1. **Zero Connection Leaks:** 15-wire concurrent stress test completes with `0/5` active connections remaining.
  2. **Latency SLO Compliance:** Sandbox `p95` latency $\le 250\text{ ms}$.
  3. **Financial Integrity:** Liquidity deduction (`infra.deduct_liquidity()`) remains intact.
  4. **Duplicate-Charge Protection:** Replayed `X-Idempotency-Key` returns `IDEMPOTENT_REPLAY` with **$0.00 duplicate charges**.
* **Autonomy Controls & Canary Auto-Rollback:**
  * Live toggle between **Full Autonomous (`AUTONOMOUS`)** and **Human-in-the-Loop (`APPROVAL_GATE`)** deployment modes.
  * Write-ahead `.bak` snapshot prior to atomic file swap and live module hot-reload.
  * Post-promotion `CanaryWatchdog` executes a live probe wire; on regression, it automatically rolls back from `.bak`, locks the incident hash (`_halted_hashes`) to prevent poll-loop retry storms, surfaces `ROLLED_BACK` in the UI, and excludes failed attempts from the resolved-incident counter.
* **O(1) AI Cost Scaling & Real-Time USD Tracking:** Golden Signal aggregation, SHA-256 incident idempotency locks, and incident-aware `[xN]` log deduplication keep LLM token usage constant regardless of transaction volume. Live per-agent tokens, per-fix USD cost, and a cumulative top-right **Session Cost** counter stream over SSE in real time.

---

## Architecture Overview

```text
NexusPay Settlement Gateway (FastAPI)
  ├── '/'       Customer Treasury & Instant Wire Portal (Idempotency & Live Ledger)
  └── '/admin'  Aegis-SRE Command Center (Golden Signals, 5-Scenario Injector, SSE Stream, Live Cost)
         │
         ▼  (2s Golden Signals Monitor + SHA-256 Incident Lock + [xN] Log Deduplication)
  AutonomousIncidentWatcher (control_plane/watcher.py)
         │
         ├── Pattern Memory Lookup (aegis_agents/pattern_memory.py)
         │     ├── EXACT_REUSE    (>=90% / exact class) ──► 0-Token Fast Path (Auto-fallback to ADK on sandbox fail)
         │     ├── DELTA_SCAFFOLD (50–89% variant)      ──► 60% Deterministic + 40% Focused Gemini Delta Call
         │     └── NOVEL_FAULT    (<50% / cold)         ──► Full Google ADK SRE_Commander Pipeline
         │
         ▼
  Google ADK SRE_Commander (aegis_agents/agent.py)
    1. Parallel Triage   : TelemetrySignalAgent (LITE) || LogForensicsAgent (LITE)
    2. Guardrailed Loop  : RootCauseArchitect (REASONING) -> stage_shadow_patch (.bak + candidate)
                           -> GuardrailVerifier (LITE) -> 4-Invariant Sandbox Gate
    3. Post-Mortem Export: PostMortemWriter (REASONING) -> demo_artifacts/POSTMORTEM_*.md
         │
         ▼
  Atomic Swap & Hot-Reload ──► Post-Deploy CanaryWatchdog
                                 ├── Healthy ──► Save Verified Pattern + Emit incident_resolved
                                 └── Regress ──► Auto-Rollback (.bak) + Halt Lock + Emit incident_rollback
```

*(Tip: Drop team architecture/workflow diagrams into `docs/` and link them here.)*

---

## 5 Isolated Chaos Scenarios

Each scenario resets `settlement_handler.py` cleanly before injecting **one isolated defect** and its matching SLO breach:

| # | Scenario ID | Injected Fault | Triggered SLO Signal | Pattern Memory Role |
| :-: | :--- | :--- | :--- | :--- |
| **1** | `connection_pool_leak` | Compliance early return leaks DB connection | Pool Saturation 100% (`5/5`) + HTTP 503 | Cold `NOVEL_FAULT` $\rightarrow$ Repeat `EXACT_REUSE` (`0` tok) |
| **2** | `missing_idempotency_guard` | Removed `X-Idempotency-Key` replay guard | `ERROR duplicate_charge_detected` | Distinct `NOVEL_FAULT` (zero cross-cache bleed) |
| **3** | `latency_regression_spike` | Blocking synchronous `380ms` audit call | `p95` Latency `> 250ms` SLO breach | Proves latency-only remediation & `p95 <= 250ms` gate |
| **4** | `upstream_retry_storm` | Unbounded `5x` upstream FX retry amplification | `5xx` Error Rate `> 50%` + Burn Rate `> 14.4x` | Proves storm containment & overload recovery |
| **5** | `connection_pool_leak_sanctions_variant` | Sanctions IBAN early-return pool leak variant | Pool Saturation 100% (`5/5`) on sanctions path | Hits **60/40 `DELTA_SCAFFOLD`** after Scenario 1 |

---

## Measured Cost & Complexity-Band ROI

Live session accounting computes real-time USD from actual Gemini API `prompt_token_count` and `candidates_token_count` (using the Gemini Flash-Lite paid-tier reference rate of `$0.30 / 1M` input and `$2.50 / 1M` output tokens):

| Work-Unit Band | Execution Path | Tokens / Incident | Est. AI Cost / Incident | Typical MTTR | Manual Baseline Saved |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **Unoptimized Baseline** | Legacy 5-agent raw logs + tool loops | `~59.5k` | `~$0.04+` | `~35–45s` | — |
| **Band L — Cold Novel Fault** | `NOVEL_FAULT` (Pre-loaded ADK + `[xN]` logs) | `~3.5k – 5.0k` | `~$0.0030 – $0.0040` | `~10–15s` | `~45 min` (`0.75 hr`) |
| **Band M — Fault Variant** | `60/40 DELTA_SCAFFOLD` (1 lean Gemini call) | `~1.5k – 2.5k` | `~$0.0010 – $0.0020` | `~4–6s` | `~45 min` (`0.75 hr`) |
| **Band S — Known Recurrence** | `EXACT_REUSE` (Cached fix + 4-invariant gate) | **`0`** | **`$0.0000`** | **`< 2s`** | `~45 min` (`0.75 hr`) |

*Note on API Rate Sensitivity:* Because recurring incidents drop to `0` LLM tokens and variants cut AI calls by ~60–75%, the 3-tier Pattern Memory protects delivery margins even as flagship Flash model rates adjust over time.

---

## Project Structure

```text
project-aegis-sre/
├── aegis_agents/
│   ├── agent.py              # Google ADK Sequential -> Parallel -> Loop agent topology & Gemini failover chain
│   ├── callbacks.py          # Parent-child handoff telemetry, state validation & post-mortem artifact export
│   ├── chaos_scenarios.py    # 5 isolated fault injectors & traffic triggers
│   ├── pattern_memory.py     # Word-token Jaccard + code similarity 3-tier remediation cache
│   └── tools.py              # Golden signals, [xN] log aggregator, shadow staging, 4-invariant sandbox & Canary
├── control_plane/
│   ├── app.py                # FastAPI gateway, customer APIs, admin APIs, SSE stream & dual-route UI
│   ├── event_bus.py          # Async SSE pub/sub event bus
│   └── watcher.py            # Autonomous monitor, 3-tier router, live cost/session tracker & rollback manager
├── domain/
│   └── schemas.py            # Pydantic models (GoldenSignals, SettlementReceipt, AgentHandoffEvent, ROI)
├── nexuspay_service/
│   ├── pool_manager.py       # Simulated DB connection pool, treasury liquidity & structured logging
│   └── settlement_handler.py # Live target settlement module patched & hot-reloaded at runtime
├── frontend/
│   └── index.html            # Dual-view Tailwind UI ('/' Customer Portal & '/admin' SRE Command Center)
├── evals/
│   └── run_evals.py          # Automated 6-run evaluation suite covering all 5 scenarios & 3 pattern tiers
├── demo_artifacts/           # Exported blameless post-mortems, traces & eval_report.json
├── requirements.txt
└── Dockerfile
```

---

## Quick Start (Local Development)

### 1. Prerequisites
* Python `3.10+`
* A Google AI Studio API key (`GOOGLE_API_KEY`)

### 2. Clone & Install
```bash
git clone [https://github.com/DhananjayaKarri/project-aegis-sre.git](https://github.com/DhananjayaKarri/project-aegis-sre.git)
cd project-aegis-sre
python -m venv .venv
```

Activate the virtual environment and install dependencies:
* **Windows (CMD):**
  ```bat
  .venv\Scripts\activate
  pip install -r requirements.txt
  ```
* **macOS / Linux:**
  ```bash
  source .venv/bin/activate
  pip install -r requirements.txt
  ```

### 3. Configure Environment Variables
Create a `.env` file in the project root:
```env
GOOGLE_API_KEY=your_google_ai_studio_api_key
# Optional model tier overrides (active Gemini 3.x models):
# AEGIS_LITE_MODEL=gemini-3.5-flash-lite
# AEGIS_REASONING_MODEL=gemini-3.6-flash
```

### 4. Run the Application
```bash
uvicorn control_plane.app:app --host 127.0.0.1 --port 8080
```
* **Customer Portal:** `http://127.0.0.1:8080/`
* **Admin SRE Console:** `http://127.0.0.1:8080/admin`

---

## Automated Evaluation Suite

Verify all 5 isolated chaos scenarios, all 3 Pattern Memory tiers (`NOVEL_FAULT` $\rightarrow$ `EXACT_REUSE` $\rightarrow$ `DELTA_SCAFFOLD` $\rightarrow$ 3 distinct `NOVEL_FAULT` classes), the 4-invariant sandbox gate, and post-deploy Canary health checks in one command:

```bash
python evals/run_evals.py
```

Expected output: `"overall_passed": true` with `"passed_runs": 6` / `"total_runs": 6`, saved to `demo_artifacts/eval_report.json`.

---

## Suggested Live Demo Flow (3 Minutes)

1. Open `/admin` and click **Clear Pattern Memory** (resets cached patterns and sets top-right **Session Cost** to `$0.0000 · 0 fixes`).
2. **Cold Run (`NOVEL_FAULT`):** Select **1. Connection Pool Exhaustion** and click **Inject Selected Fault**. Watch parallel triage, shadow diff generation, 4-invariant sandbox verification, Canary save, and live token/USD accounting.
3. **Zero-Token Repeat (`EXACT_REUSE`):** Click **Inject Selected Fault** a second time on Scenario 1. Show instant recovery in `< 2s` with **`0` tokens / `$0.0000`** added to Session Cost.
4. **60/40 Partial Reuse (`DELTA_SCAFFOLD`):** Select **5. Pool Leak Variant — Sanctions Branch** and inject. Hover over the **`60/40 DELTA` ⓘ** badge to show how 60% of stages run deterministically at `0` tokens while Gemini synthesizes only the ~40% code delta.
5. **Distinct Fault & Financial Safety:** Select **2. Missing Idempotency Guard** and inject to prove zero cross-cache pollution and `$0.00` duplicate-charge enforcement, or switch to **Mode: Human Approval Gate** to demonstrate human-in-the-loop patch approval.

---

## API Reference

| Method | Endpoint | Description |
| :---: | :--- | :--- |
| `POST` | `/api/settle` | Execute a B2B wire transfer (supports `X-Idempotency-Key` header) |
| `GET` | `/api/ledger` | Fetch live treasury liquidity and recent transaction ledger |
| `GET` | `/api/metrics` | Snapshot real-time Four Golden Signals |
| `GET` | `/api/chaos/scenarios` | List all 5 isolated chaos failure scenarios |
| `POST` | `/api/chaos/inject` | Inject one isolated scenario (`{"scenario_id": "..."}`) |
| `GET` | `/api/admin/status` | Fetch current metrics, watcher state, cost/ROI, and cumulative session cost |
| `POST` | `/api/admin/mode` | Switch between `AUTONOMOUS` and `APPROVAL_GATE` |
| `POST` | `/api/admin/approve` | Approve and promote a staged candidate patch (triggers Canary check) |
| `POST` | `/api/admin/clear-patterns` | Clear Pattern Memory cache and reset cumulative session cost |
| `POST` | `/api/admin/reset` | Restore baseline handler and reset demo telemetry |
| `GET` | `/api/events/stream` | Server-Sent Events (SSE) live stream for the `/admin` dashboard |

---

## Cloud Run Deployment

Deploy with a single instance and always-on CPU so in-memory state, background polling, and SSE streams remain uninterrupted during live demos:

```bash
gcloud run deploy project-aegis-sre \
  --source . \
  --region us-central1 \
  --allow-unauthenticated \
  --max-instances 1 \
  --no-cpu-throttling \
  --timeout 3600 \
  --set-env-vars GOOGLE_API_KEY="YOUR_API_KEY"
```
