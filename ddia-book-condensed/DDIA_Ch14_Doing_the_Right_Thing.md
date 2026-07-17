# Chapter 14 — Doing the Right Thing

*Condensed notes, reframed for JDK 21+ / Spring Boot 3.5+ microservice design.*

## Core content

### Predictive analytics
- **Bias and discrimination**: models trained on historical data can encode and amplify existing societal biases (e.g., biased loan/hiring/risk-scoring outcomes) even without any explicit protected-attribute field, since correlated proxy fields leak the same signal.
- **Responsibility and accountability**: when an automated decision harms someone, "the algorithm decided" is not an acceptable accountability boundary — organizations remain responsible for the systems they deploy, including the data pipelines feeding them.
- **Feedback loops**: predictive systems that act on their own predictions (e.g., predictive policing directing more attention to areas already over-surveilled) can create self-reinforcing, self-validating cycles that entrench the original bias.

### Privacy and tracking
- **Surveillance**: routine data collection by services (logs, analytics, tracking pixels) is, functionally, mass surveillance infrastructure, even when not intended as such — worth naming plainly rather than euphemizing.
- **Consent and freedom of choice**: consent is often not meaningfully free when a service is a de facto necessity (e.g., "agree to tracking or don't use this essential app") — informed, freely-given consent is harder to achieve in practice than a checkbox implies.
- **Privacy and use of data**: data collected for one purpose is frequently repurposed for another (secondary use) without the user's original understanding — a recurring source of privacy harm even without any data breach.
- **Data as assets and power**: large data holdings concentrate power/influence in the organizations that hold them, an economic and societal dynamic worth being aware of as an architect who decides what gets collected and retained.
- **Remembering the Industrial Revolution**: draws a historical parallel — new technology creates real benefits alongside real harms that societies eventually regulate; data/AI is treated as being at an early, under-regulated stage of that same arc.
- **Legislation and self-regulation**: GDPR/CCPA-style regulation as an (imperfect, still-evolving) response — the book argues engineers shouldn't wait for regulation to force good data practices, since technical design decisions made early are hard to retrofit.

## Architect takeaways for Spring Boot / microservices

1. **Data minimization is an architecture decision, not just a legal checkbox** — decide what fields your services actually need to collect/store *before* building the schema, rather than collecting broadly "in case it's useful later." Every field you store is a future liability (breach exposure, right-to-erasure obligation, audit scope).
2. **Design for deletion/erasure from day one, especially in event-sourced/Kafka-centric architectures.** An immutable event log makes "delete this user's data" (GDPR Article 17) architecturally hard after the fact — decide your approach up front: crypto-shredding (encrypt PII with a per-user key, delete the key to render data unrecoverable), tombstone events + compaction, or keeping PII out of the event log entirely (store only a reference ID, with PII in a separate erasable store).
3. **If your service builds any predictive/scoring feature** (risk scoring, recommendation ranking, fraud flags, eligibility checks), explicitly evaluate it for **proxy bias** (fields correlated with protected attributes, e.g., zip code as a proxy for race/income) and for **feedback-loop risk** (does the system's own output influence the future training data it will learn from?) as part of design review, not just accuracy metrics.
4. **Treat consent and purpose limitation as enforceable technical constraints, not just a privacy-policy sentence.** If data is collected for purpose A (e.g., fraud detection), don't let it silently flow into purpose B (e.g., marketing analytics) via a shared event stream or data lake without a deliberate, auditable decision — this is where CDC/event-driven architectures (Ch.12–13) make secondary use dangerously easy unless you gate it.
5. **Log/telemetry design is a privacy decision.** Structured logs, tracing spans, and analytics events (common in a well-instrumented Spring Boot/Micrometer setup) can accidentally capture PII (emails, tokens, free-text fields) — apply field-level redaction/allowlisting at the logging framework level, not as an afterthought cleanup task.
