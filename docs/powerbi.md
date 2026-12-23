# Power BI dashboard spec

Semantic model and report specification for the gold layer. This is a
build spec, not a `.pbix`: every table, relationship, and DAX measure
below maps to a table this repository already produces, so the report
can be rebuilt from scratch against a fresh workspace and validated
against the Python/dbt definitions it mirrors.

**Synthetic data only.** No real patient data, credentials, workspace
URLs, or account identifiers appear in this spec; connection values are
placeholders to fill in at build time.

## Source connection

| Setting | Value |
|---|---|
| Connector | Azure Databricks (Unity Catalog) |
| Server hostname | `<workspace-hostname>` (placeholder) |
| HTTP path | `<sql-warehouse-http-path>` (placeholder) |
| Catalog | `<catalog>` (placeholder, matches the notebooks' `catalog` widget) |
| Schemas | `silver`, `gold` (match the notebooks' schema widgets) |
| Storage mode | Import for the marts and dimensions below; DirectQuery only if row counts outgrow import refresh windows |

Import is the default because the gold marts are small, pre-aggregated,
and rebuilt by the pipeline; a scheduled refresh after the daily
Airflow DAG (`dags/healthcare_medallion_dag.py`) is fresher than the
data changes. Switch a fact table to DirectQuery only with a measured
reason (refresh duration or model size), not by default.

## Data model

Star schema. Dimensions filter facts in one direction only; no
bidirectional relationships, so a slicer on a fact column can never
silently shrink a dimension denominator (this matters for prevalence,
below).

### Dimensions

| Table | Source | Grain | Key columns |
|---|---|---|---|
| `dim_patient` | `silver.dim_patient` filtered to `is_current = true` | one row per current patient | `patient_id` (key), `patient_key`, `gender`, `birth_date` |
| `dim_date` | generated date table (DAX below) | one row per day | `date` (key), `year`, `month`, `year_month`, `month_start` |
| `dim_condition` | distinct `icd10_code` / `display` / `is_chronic` from silver `fact_condition` | one row per ICD-10 code | `icd10_code` (key), `display`, `is_chronic` |
| `dim_encounter_class` | static: `IMP` Inpatient, `AMB` Ambulatory, `EMER` Emergency | one row per class | `encounter_class` (key), `encounter_class_name` |

`dim_patient` carries no names in the report model. The silver
dimension holds `given_name` / `family_name` for conformance, but the
BI layer drops direct identifiers at import (Power Query: remove
columns) — the dashboard answers population questions, and the
patient-360 drillthrough page keys on `patient_id` only.

### Facts and marts

| Table | Source | Grain |
|---|---|---|
| `fact_encounter` | gold-conformed Encounter facts (`healthcare_de.gold.conform_facts`) | one row per encounter: `encounter_id`, `patient_id`, `encounter_class`, `start_date`, `end_date`, `reason` |
| `fact_claim` | gold-conformed Claim facts | one row per claim: `claim_id`, `patient_id`, `encounter_id`, `service_month`, `total` |
| `fact_condition` | silver `fact_condition` (`healthcare_de.conditions`) | one row per (patient, ICD-10 code), latest clinical status: `patient_id`, `icd10_code`, `clinical_status`, `is_chronic` |
| `mart_pmpm` | `gold.mart_pmpm` (dbt `mart_pmpm`) | one row per `service_month`: `claim_count`, `total_cost`, `member_months`, `pmpm` |
| `mart_readmissions` | `gold.mart_readmissions` (dbt `mart_readmissions`) | one row per readmission: `patient_id`, `index_encounter_id`, `readmission_encounter_id`, `index_discharge_date`, `readmission_date`, `days_since_discharge` |
| `mart_patient_360` | `gold.mart_patient_360` (dbt `mart_patient_360`) | one row per current patient with encounter/claim rollups |

### Relationships

All single-direction, dimension → fact, many-to-one from fact to
dimension:

- `fact_encounter[patient_id]` → `dim_patient[patient_id]`
- `fact_encounter[start_date]` → `dim_date[date]` (active);
  `fact_encounter[end_date]` → `dim_date[date]` (inactive, activated
  with `USERELATIONSHIP` for discharge-based measures)
- `fact_encounter[encounter_class]` → `dim_encounter_class[encounter_class]`
- `fact_claim[patient_id]` → `dim_patient[patient_id]`
- `fact_condition[patient_id]` → `dim_patient[patient_id]`
- `fact_condition[icd10_code]` → `dim_condition[icd10_code]`
- `mart_readmissions[patient_id]` → `dim_patient[patient_id]`
- `mart_readmissions[readmission_date]` → `dim_date[date]`
- `mart_patient_360[patient_id]` → `dim_patient[patient_id]`
  (one-to-one; keep both only if the drillthrough page needs the
  rollups — otherwise fold the rollups into `dim_patient` at import)

`mart_pmpm` joins to `dim_date` on a derived `month_start` date column
(`DATE(LEFT(service_month,4), RIGHT(service_month,2), 1)` in Power
Query), never on the `YYYY-MM` text, so time-intelligence measures work.

### Date table

```dax
dim_date =
VAR MinDate = DATE ( 2023, 1, 1 )
VAR MaxDate = DATE ( 2027, 12, 31 )
RETURN
ADDCOLUMNS (
    CALENDAR ( MinDate, MaxDate ),
    "year", YEAR ( [Date] ),
    "month", MONTH ( [Date] ),
    "year_month", FORMAT ( [Date], "YYYY-MM" ),
    "month_start", DATE ( YEAR ( [Date] ), MONTH ( [Date] ), 1 )
)
```

Mark `dim_date` as the model's date table on `date`. The calendar
bounds are placeholders sized to the synthetic data; widen them rather
than letting `CALENDAR` auto-extend, so refresh behavior is explicit.

## Measures

Definitions mirror the Python gold layer exactly
(`src/healthcare_de/gold.py`, `src/healthcare_de/conditions.py`) and
the dbt marts; where the two could drift, the validation section below
ties them out. Money columns are `DECIMAL(18,2)` end to end — format
measures as currency, never round in DAX.

### Cost and PMPM

PMPM's denominator is enrolled members, not claimants: dividing by
claimants only would hide utilisation changes. `mart_pmpm` already
carries that denominator (`member_months` = current patient count), so
the headline measure divides the mart's own columns rather than
recomputing from claims.

```dax
Total Claim Cost = SUM ( mart_pmpm[total_cost] )

Member Months = SUM ( mart_pmpm[member_months] )

PMPM = DIVIDE ( [Total Claim Cost], [Member Months] )

Claim Count = SUM ( mart_pmpm[claim_count] )

Avg Claim Cost = DIVIDE ( [Total Claim Cost], [Claim Count] )
```

`PMPM` as a ratio of sums (not `AVERAGE(mart_pmpm[pmpm])`) is
deliberate: averaging monthly PMPM values weights a low-volume month
the same as a high-volume one. Months with no claims are absent from
`mart_pmpm` rather than zero rows, so trend visuals show a gap, not a
false drop to zero — do not enable "show items with no data" on the
month axis.

Month-over-month movement, for the trend page:

```dax
PMPM Prior Month =
CALCULATE (
    [PMPM],
    DATEADD ( dim_date[date], -1, MONTH )
)

PMPM MoM % =
DIVIDE ( [PMPM] - [PMPM Prior Month], [PMPM Prior Month] )
```

Claim-level drillthrough (from `fact_claim`, e.g. cost by encounter
class or patient cohort) uses its own measure so it can never be
confused with the mart tie-out:

```dax
Claim Cost (Fact) = SUM ( fact_claim[total] )

Distinct Claimants = DISTINCTCOUNT ( fact_claim[patient_id] )
```

### Readmissions

A readmission is an inpatient admission 1–30 days after the most
recent prior inpatient discharge for the same patient; same-day
returns are transfers, and ambulatory/emergency visits never open or
close a window. That logic lives in `gold.readmissions` /
`mart_readmissions` — the report counts flagged rows, it does not
re-derive the window in DAX.

```dax
Readmissions = COUNTROWS ( mart_readmissions )

Avg Days to Readmission =
AVERAGE ( mart_readmissions[days_since_discharge] )

Readmitted Patients =
DISTINCTCOUNT ( mart_readmissions[patient_id] )
```

The rate denominator is inpatient discharges whose 30-day window has
fully matured; counting a discharge from last week in the denominator
before its window closes understates the rate.

```dax
Inpatient Discharges (Matured) =
VAR WindowClose = MAX ( dim_date[date] ) - 30
RETURN
CALCULATE (
    COUNTROWS ( fact_encounter ),
    fact_encounter[encounter_class] = "IMP",
    fact_encounter[end_date] <= WindowClose,
    USERELATIONSHIP ( fact_encounter[end_date], dim_date[date] )
)

Readmission Rate % =
DIVIDE ( [Readmissions], [Inpatient Discharges (Matured)] )
```

Note the asymmetry this creates on purpose: the numerator is filtered
by `readmission_date`, the denominator by discharge date. For a
single-month view, read the rate as "readmissions landing in this
month per matured discharge", and label it that way on the page.

### Condition prevalence

Prevalence counts distinct patients with a currently active condition,
never condition rows, and a resolved acute episode never inflates a
chronic cohort — the same rules as
`conditions.condition_prevalence`.

```dax
Patients with Condition =
CALCULATE (
    DISTINCTCOUNT ( fact_condition[patient_id] ),
    fact_condition[clinical_status] = "active"
)

Current Patients =
DISTINCTCOUNT ( dim_patient[patient_id] )

Prevalence % =
DIVIDE ( [Patients with Condition], [Current Patients] )

Chronic Patients with Condition =
CALCULATE (
    [Patients with Condition],
    dim_condition[is_chronic] = TRUE ()
)
```

Because relationships run dimension → fact only, slicing by
`dim_condition[icd10_code]` or `display` filters the numerator and
leaves `Current Patients` at the full enrolled population — which is
the definition of prevalence. If a future model change adds a
bidirectional relationship, this measure breaks silently; the
validation check below exists to catch exactly that.

### Utilisation (supporting)

```dax
Encounters = COUNTROWS ( fact_encounter )

Inpatient Encounters =
CALCULATE ( [Encounters], fact_encounter[encounter_class] = "IMP" )

Distinct Patients Seen =
DISTINCTCOUNT ( fact_encounter[patient_id] )
```

## Report pages

1. **Executive** — KPI cards: `PMPM` (latest month), `Readmission
   Rate %`, `Current Patients`, `Total Claim Cost`; PMPM trend line by
   `month_start`; readmissions by month (column). Slicers: year,
   encounter class. No patient-level visuals on this page.
2. **Cost / PMPM** — PMPM trend with `PMPM MoM %` as a conditional-
   formatted table by month (`service_month`, `Claim Count`,
   `Total Claim Cost`, `Member Months`, `PMPM`); claim cost by
   encounter class from `fact_claim` via the encounter relationship;
   top conditions by claim cost is out of scope until claims carry a
   diagnosis link — do not approximate it from `reason` text.
3. **Readmissions** — `Readmission Rate %` trend, distribution of
   `days_since_discharge` (histogram, 1–30), table of readmissions
   (`patient_id`, index discharge, readmission date, days) with
   drillthrough to Patient 360. Callout text states the 1–30 day,
   inpatient-only, same-day-transfer-excluded definition verbatim.
4. **Prevalence** — bar chart of `Prevalence %` by `display`, sorted
   descending, chronic conditions highlighted via `is_chronic`;
   slicer for chronic vs acute; table with `Patients with Condition`,
   `Current Patients`, `Prevalence %` so the denominator is always
   visible next to the percentage.
5. **Patient 360 (drillthrough)** — one patient: encounter count,
   inpatient count, claim count, total/avg claim cost from
   `mart_patient_360`, active condition list from `fact_condition`,
   encounter timeline. Drillthrough filter on `patient_id`; page is
   hidden from normal navigation.
6. **Data quality** — quarantine counts by reason and layer, row-count
   reconciliation bronze → silver → gold, freshness of the last
   pipeline run, from the quality report
   (`python -m healthcare_de.quality`). A dashboard whose pipeline is
   stale should say so on its own page, not in a separate system.

Formatting: currency measures `$#,##0.00`, percentages `0.0%`, counts
`#,##0`. Every percentage visual shows its numerator and denominator
in the tooltip or adjacent table. Colour is never the only encoding:
chronic/acute and pass/fail also carry a label.

## Row-level security

Two roles, defined even though the data is synthetic, so the pattern
is in place before any real deployment:

- `Population` — no patient-level access: RLS filter
  `dim_patient[patient_id] = ""` is **not** used (it would zero the
  prevalence denominator); instead this role gets the Executive,
  Cost, Readmissions, and Prevalence pages via audience/page
  permissions, and the Patient 360 page is excluded for the audience.
- `Care Management` — full model access including drillthrough.

Document the distinction in the workspace: page/audience permissions
hide visuals, RLS filters rows; using RLS to hide a page breaks
denominator measures, as noted above.

## Refresh and validation

- Scheduled refresh after the daily pipeline run; refresh failure
  alerts to the report owner, and the Data quality page shows the
  last successful pipeline timestamp so stale data is visible.
- Tie-outs after every model change (compare report values to the
  Python/dbt outputs on the same synthetic seed):
  - `Total Claim Cost` and `PMPM` per month equal `gold.pmpm` /
    `mart_pmpm` (`total_cost`, `pmpm`); dbt test
    `assert_pmpm_reconciles_to_claims` must pass upstream.
  - `Readmissions` equals `len(gold.readmissions(...))` /
    `mart_readmissions` row count; every
    `days_since_discharge` is between 1 and 30 (dbt
    `assert_readmission_window`).
  - `Prevalence %` per ICD-10 code equals
    `conditions.condition_prevalence` (`patients` /
    `total_patients`); slicing to one code must not change
    `Current Patients`.
  - `Current Patients` equals the current-row count of the silver
    SCD2 dimension (`is_current = true`), not total dimension rows.
