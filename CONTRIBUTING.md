# Contributing

Thanks for your interest in this project. It is a portfolio-grade
healthcare lakehouse built on **synthetic data only** — the rules below
exist so that stays true and so the published numbers never drift from
the code.

## Ground rules

- **Synthetic data only.** Never commit real patient data, real
  credentials, account IDs, endpoints, or secrets. Generated data uses
  deterministic seeds (`healthcare_de.synthetic`); new generators must
  do the same so runs are reproducible.
- **No silent drops.** Records that fail validation go to a quarantine
  table/output with a named reason, never discarded. Every quarantine
  reason is part of the data contracts in `contracts/` — if you add or
  rename one, update the contract YAML in the same change.
- **Idempotent by logical date.** Pipeline stages replace a day's
  partitions on retry/backfill instead of duplicating rows. New stages
  must preserve that property and prove it with a test.
- **Docs are pinned to code.** The README Results section is generated
  by `healthcare_de.results`, and tests pin the architecture doc, data
  contracts, Power BI spec, and notebooks to the code. If your change
  alters behaviour, regenerate/update the pinned docs in the same
  commit — a red pin test means the docs are lying, not that the test
  is wrong.

## Setup

Requires Python 3.10+. The core pipeline has no runtime dependencies;
pytest is the only dev dependency.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
```

Optional extras: `pip install -e ".[spark]"` for PySpark work. The
Databricks notebooks in `notebooks/` are source-format files meant to
run in a Databricks workspace; locally they are covered by structural
tests, not executed.

## Run it

```bash
# Full daily pipeline (bronze -> silver -> gold -> quality gate)
python -m healthcare_de.pipeline --logical-date 2026-01-15

# Data-quality report on its own (JSON + Markdown)
python -m healthcare_de.quality

# Streaming ADT micro-batch demo (live inpatient census)
python -m healthcare_de.streaming

# Regenerate the README Results section after behaviour changes
python -m healthcare_de.results --update-readme README.md
```

## Tests

```bash
python -m pytest
```

Every change needs tests. The suite is plain pytest with no network,
no Spark cluster, and no cloud access — keep it that way. New FHIR
resources follow the existing pattern: a deterministic generator in
`healthcare_de.synthetic`, silver conformance with quarantine reasons,
a contract in `contracts/`, and tests covering dedupe, quarantine, and
the derived metrics.

## Making a change

1. Branch from `main`; keep each change one coherent increment.
2. Run `python -m pytest` and fix failures before opening a PR.
3. If behaviour changed, regenerate the README Results section
   (`python -m healthcare_de.results --update-readme README.md`) and update any pinned docs
   (architecture, contracts, Power BI spec) in the same commit.
4. Update the README roadmap checkbox if your change completes a
   roadmap item.
5. Write a commit message that says what changed and why, not just
   which files moved.

## Code style

- Standard library first; the core package stays dependency-free.
- Money is `Decimal`, never `float`, in conformance and marts.
- Timestamps are timezone-aware UTC; dates on facts are service dates.
- Type hints on public functions; small modules, one concern each,
  mirroring the medallion layer they implement.
