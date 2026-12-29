# Data contracts

One YAML contract per source feed. A contract is the agreement between
the producing system and this platform: what fields arrive, which of
them are PHI, how fresh and complete the feed must be, and what happens
when a record breaks the rules. Contracts describe the feeds as the
code actually consumes them today — `tests/test_contracts.py` pins every
contract to the generator and conformance modules so a contract cannot
drift from the pipeline it describes.

**Synthetic data only.** Source-system names, owners, and contacts below
are placeholders for the synthetic feeds in this repository; no real
system, endpoint, or credential is named anywhere in `contracts/`.

## Contracts

| Contract | Feed | Record type | Cadence | Freshness SLA |
| --- | --- | --- | --- | --- |
| `fhir-patient.yaml` | FHIR R4 Patient | `Patient` | daily batch | 24 h |
| `fhir-encounter.yaml` | FHIR R4 Encounter | `Encounter` | daily batch | 24 h |
| `fhir-claim.yaml` | FHIR R4 Claim | `Claim` | daily batch | 24 h |
| `fhir-condition.yaml` | FHIR R4 Condition | `Condition` | daily batch | 24 h |
| `fhir-observation.yaml` | FHIR R4 Observation | `Observation` | daily batch | 24 h |
| `fhir-medication-request.yaml` | FHIR R4 MedicationRequest | `MedicationRequest` | daily batch | 24 h |
| `fhir-procedure.yaml` | FHIR R4 Procedure | `Procedure` | daily batch | 24 h |
| `fhir-diagnostic-report.yaml` | FHIR R4 DiagnosticReport | `DiagnosticReport` | daily batch | 24 h |
| `fhir-coverage.yaml` | FHIR R4 Coverage | `Coverage` | daily batch | 24 h |
| `fhir-practitioner.yaml` | FHIR R4 Practitioner | `Practitioner` | daily batch | 24 h |
| `hl7-adt.yaml` | HL7 v2 ADT (A01/A03/A08) | `HL7:ADT^A01` etc. | streaming | 1 h lateness |

## How a contract is enforced

1. **Bronze** (`healthcare_de.bronze`) lands payloads exactly as
   received, wrapped with `batch_id`, `source_system`, `ingested_at`,
   and a SHA-256 `payload_hash`. Bronze enforces only identity: a FHIR
   resource without `resourceType`/`id`, or an HL7 message without
   MSH/PID/MSH-10/PID-3, fails the batch loudly rather than being
   dropped, because a silently dropped record breaks reconciliation.
2. **Silver / gold conformance** enforces the per-field and
   quality rules in each contract. A violating record is quarantined
   with the machine-readable `quarantine_reason` named in the rule —
   never silently dropped and never coerced into a guess — so
   `input = duplicates_removed + quarantined + conformed` always
   reconciles.
3. **Quality gate** (`healthcare_de.quality`) enforces the feed-level
   SLAs: freshness against the contract's `freshness_sla_hours`
   (24 h default) and a quarantine-rate warning above 5% of records.
   A freshness breach fails the gate; a quarantine-rate breach warns
   and stays visible in the report.

Exact replays are not violations: bronze/silver dedupe on
`(record_type, natural_key, payload_hash)`, so re-sending a batch is
idempotent. The same natural key with *different* content is a new
version (SCD2 for patients, latest-status-wins for conditions,
medications, encounters, procedures, diagnostic reports, and coverages), except HL7 control ids, where different content under
one MSH-10 is a source bug and raises.

## Versioning and breaking changes

Each contract carries a semantic `version`. Compatible changes (new
optional field, new allowed code value, relaxed rule) bump the minor
version. Breaking changes — removing or renaming a field, tightening
a required field, narrowing an allowed value set, changing a field's
meaning or unit — bump the major version, require the producer and
consumer owners named in the contract to agree a cutover date, and
land as a new contract file revision before the feed changes, never
after. Quarantine reasons are part of the contract surface: renaming
one is breaking for anything alerting on it.

## PHI handling

Fields marked `phi: true` are direct identifiers or clinical facts
about an identifiable patient. They may land in bronze/silver (access
controlled, synthetic here) but must not appear in logs, alert
payloads, or gold marts beyond the patient key the marts are grained
on. Unity Catalog row filters / column masking for these columns are
the Phase 3 governance item on the roadmap; until then the contracts
are the inventory of what needs masking.
