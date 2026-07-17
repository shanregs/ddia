# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Repository purpose

This is a personal study repository for working through *Designing Data-Intensive
Applications* (2nd ed., Kleppmann & Riccomini) as a 12-week structured program, reframed
for a Spring Boot (JDK 21+, Spring Boot 3.5+) microservices architect. It contains **no
application code, no build system, and no tests** — it is entirely Markdown notes, a few
Office/PDF source documents, and ASCII-art architecture diagrams. There is nothing to
build, lint, run, or test here; work in this repo means reading, writing, and organizing
study notes and design documents.

## Structure

- `ddia-book-condensed/` — Condensed, chapter-by-chapter notes on the DDIA book itself
  (`DDIA_Ch03_...md` through `DDIA_Ch14_...md`, plus a combined `DDIA_Ch1_Ch2_Condensed_Notes.md`).
  These are theory summaries with an "Architect takeaway" callout under each subsection,
  translating book concepts into Spring Boot / microservices implications.
- `docs/` — The actual 12-week study program content. Two parallel note tracks per week:
  - `weekN_revised_ddia2ed_pg_sqlserver.md` — DDIA chapter theory revised/mapped against
    PostgreSQL and SQL Server specifics.
  - Topic-specific deep-dive notes named for their subject, e.g. `week1_pg_internals.md`,
    `week2_pg_mvcc_indexes.md`, `week3_replication_patroni_ha.md`,
    `week4_partitioning_vacuum_benchmark.md`, `week5_6_distributed_systems.md`,
    `week7_8_kafka_internals_streams.md`, `week9_10_cdc_debezium_schema.md`.
  - `weekN_c4_diagrams.pdf` — C4 architecture diagrams per week (binary, not edited directly).
  - `capstoneN_*.md` — Full capstone project design docs (ledger/ridesharing, multi-region
    commerce, collaborative document platform). These follow a consistent long-form
    structure: Table of Contents → "Why This Is Hard" → Architecture Design (ASCII C4-style
    diagrams) → Data Model & Partitioning → Infra Setup → Implementation Guide →
    Chaos Engineering Scenarios → Benchmark Targets & Validation → ADRs → Deliverables
    Checklist → Further Reading.
  - `ddia_capstone_master_blueprint_markdown.md` and `DDIA_Advanced_Capstone_Blueprint.md` —
    the overall 5-phase / 12-week program blueprint, shared non-functional requirement
    targets (TPS/QPS/latency/availability), and infrastructure topology that all capstones
    build on. The "Advanced" version is a revised, higher-scale replacement for the original.
  - Original source documents (`.pdf`, `.docx`, `.xlsx`) — reference material and a study
    tracker; treat as read-only source-of-truth, don't try to edit binary formats directly.
- `ddia-abbrev.txt` — glossary of abbreviations used throughout the notes (ADR, OLTP, OLAP, ...).

## Conventions when adding or editing notes

- Match the existing structure of the file you're editing (Table of Contents with anchor
  links, numbered `##` sections, ASCII-box diagrams in fenced ```text``` blocks, Markdown
  tables for tradeoff/metric comparisons).
- Weekly deep-dive docs and capstone docs consistently end each design decision with an
  explicit tradeoff callout (e.g. "Architect takeaway:" or an ADR entry) — preserve that
  pattern rather than just stating facts.
- Non-functional requirement targets (TPS, QPS, p99 latency, availability, replica lag,
  etc.) are defined once in the master blueprint docs and referenced/inherited by the
  per-week and per-capstone docs — keep numbers consistent with the blueprint unless you
  are deliberately revising it (as `DDIA_Advanced_Capstone_Blueprint.md` did for the
  original blueprint).
- Keep the Spring Boot / JDK 21+ / PostgreSQL-and-Kafka-centric framing already used
  throughout — notes translate DDIA's general theory into that specific stack.
