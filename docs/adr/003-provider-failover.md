# ADR 003: Gemini → Groq failover with a circuit breaker per provider

**Status:** Accepted (built in M3 part B) · **Date:** 2026-12-01

## Context

Generation runs on free tiers. Gemini Flash-Lite allows about 500 requests a day, roughly 30 courses, so its daily quota **will** run out, and an outage of one vendor would stop every course. A second Gemini model shares the vendor's outages and much of its quota. Retrying a provider whose quota is gone only spends time and log lines.

## Decision

- Providers sit behind a small adapter interface in the worker (`GenerateOutline`, `GenerateLesson`, `Repair`); the chain is configured with `LLM_PROVIDERS` (default `gemini,groq`).
- **One circuit breaker per provider** (`internal/llm/breaker`, written for this because a quota must hold a breaker open *until a given time*, which a fixed open timeout cannot express). Repeated failures open it; a daily-quota 429 opens it until the quota resets.
- A task makes up to `MAX_ATTEMPTS` (3) attempts with exponential backoff and full jitter. A retry tries a provider that has not failed since its last success first, so a lone task fails over before the breaker opens. When every breaker is open, the call waits within its task's deadline, then fails and goes to the DLQ.
- Groq's limits are per model, so Groq rotates through an ordered model list (`gpt-oss-120b`, `qwen3.8-27b`, `gpt-oss-20b`) on 429 before reporting itself exhausted. That is a *model switch*; a provider change is a *failover*.
- Every lesson records the provider and model that served it (`generatedBy`, `llm_calls`), so failovers are visible in the UI and the cost report.

## Consequences

- A Gemini outage or exhausted day degrades to slower generation on Groq (about 10 s per lesson across three models instead of about 4 s), not to failures.
- Groq's strict structured output drops the contract's length and count bounds, so the validator and repair carry more load on Groq (PLAN.md, Known Limitations).
- Quota detection depends on each vendor's error shape: Gemini's `QuotaFailure` `PerDay`, Groq's 429 message text. A reworded Groq message turns a daily limit into a per-minute one.
- Failover share and added latency are measured only with fakes (`chaos/provider-outage.sh` with `fake,fake`); no real-provider failover has been logged yet.
