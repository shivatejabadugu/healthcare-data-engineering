"""Deterministic synthetic healthcare data generator.

Generates FHIR-R4-shaped Patient, Encounter, Claim, Condition, Observation,
MedicationRequest, Procedure, DiagnosticReport, Coverage and
Practitioner records
with a fixed seed so tests and demos are reproducible. No real patient
data is used.
"""

from __future__ import annotations

import calendar
import hashlib
import random
from dataclasses import dataclass
from datetime import date, timedelta

FIRST_NAMES = ["Ava", "Liam", "Maya", "Noah", "Priya", "Ethan", "Sofia", "Lucas"]
LAST_NAMES = ["Sharma", "Johnson", "Patel", "Garcia", "Kim", "Brown", "Singh", "Lee"]
CONDITIONS = ["E11.9 Type 2 diabetes", "I10 Hypertension", "J45.909 Asthma",
              "N18.3 Chronic kidney disease", "I50.9 Heart failure"]


@dataclass(frozen=True)
class Patient:
    patient_id: str
    given_name: str
    family_name: str
    birth_date: date
    gender: str

    def to_fhir(self) -> dict:
        return {
            "resourceType": "Patient",
            "id": self.patient_id,
            "name": [{"given": [self.given_name], "family": self.family_name}],
            "birthDate": self.birth_date.isoformat(),
            "gender": self.gender,
        }


def _patient_id(seed: int, index: int) -> str:
    digest = hashlib.sha256(f"{seed}:{index}".encode()).hexdigest()
    return f"pat-{digest[:12]}"


def generate_patients(count: int, seed: int = 42) -> list[Patient]:
    """Generate `count` synthetic patients, deterministically for a seed."""
    rng = random.Random(seed)
    patients = []
    for i in range(count):
        birth = date(1940, 1, 1) + timedelta(days=rng.randrange(0, 30_000))
        patients.append(Patient(
            patient_id=_patient_id(seed, i),
            given_name=rng.choice(FIRST_NAMES),
            family_name=rng.choice(LAST_NAMES),
            birth_date=birth,
            gender=rng.choice(["female", "male"]),
        ))
    return patients


ENCOUNTER_CLASSES = ["IMP", "AMB", "EMER"]  # inpatient, ambulatory, emergency

# Expanded Encounter feed (contract fhir-encounter v1.1.0): service and
# visit types are local placeholder code systems (synthetic feed only);
# admit source / discharge disposition use the FHIR valuesets silver
# validates against, so generator and conformance agree by construction.
_SERVICE_TYPES = {
    "IMP": ["general-medicine", "cardiology", "nephrology", "pulmonology"],
    "AMB": ["primary-care", "endocrinology", "cardiology", "nephrology"],
    "EMER": ["emergency-medicine"],
}
_VISIT_TYPES = {
    "IMP": ["acute", "consultation"],
    "AMB": ["initial", "follow-up", "preventive", "consultation"],
    "EMER": ["acute"],
}
_PRIORITIES = {  # (code, weight) per class
    "IMP": [("urgent", 5), ("emergent", 3), ("elective", 2)],
    "AMB": [("routine", 7), ("elective", 2), ("urgent", 1)],
    "EMER": [("emergent", 6), ("urgent", 4)],
}
_ADMIT_SOURCES = [("emd", 5), ("outp", 3), ("gp", 2),
                  ("hosp-trans", 1), ("nursing", 1)]
_DISCHARGE_DISPOSITIONS = [("home", 10), ("snf", 2), ("rehab", 1),
                           ("other-hcf", 1), ("hosp", 1), ("aadvice", 1)]
_LOCATIONS = {
    "IMP": [("loc-ward-4a", "Ward 4A"), ("loc-ward-5b", "Ward 5B"),
            ("loc-icu-1", "ICU 1")],
    "AMB": [("loc-clinic-main", "Main Clinic"),
            ("loc-clinic-north", "North Clinic")],
    "EMER": [("loc-ed-main", "Emergency Department")],
}
_PLACEHOLDER_SYSTEM = "https://example.invalid/fhir/CodeSystem"


def _weighted(rng: random.Random, pairs: list[tuple[str, int]]) -> str:
    return rng.choices([code for code, _ in pairs],
                       weights=[weight for _, weight in pairs])[0]


def _expand_encounter(encounter: dict, rng: random.Random) -> dict:
    """Add the v1.1.0 fields to one base encounter, in place.

    Runs on its own RNG stream after the base fields are drawn, so
    ids, classes, periods and reasons -- everything claims, gold
    marts and the pinned README results depend on -- are unchanged
    from the pre-expansion generator for the same seed.
    """
    encounter_class = encounter["class"]["code"]
    start = date.fromisoformat(encounter["period"]["start"])
    end = date.fromisoformat(encounter["period"]["end"])
    stay_days = (end - start).days

    # Coded reason: CONDITIONS entries are "<ICD-10> <display>"; keep
    # the original text so existing consumers see no change.
    reason_text = encounter["reasonCode"][0]["text"]
    icd10_code, _, display = reason_text.partition(" ")
    encounter["reasonCode"] = [{
        "coding": [{
            "system": "http://hl7.org/fhir/sid/icd-10-cm",
            "code": icd10_code,
            "display": display,
        }],
        "text": reason_text,
    }]
    encounter["type"] = [{"coding": [{
        "system": f"{_PLACEHOLDER_SYSTEM}/visit-type",
        "code": rng.choice(_VISIT_TYPES[encounter_class]),
    }]}]
    encounter["serviceType"] = {"coding": [{
        "system": f"{_PLACEHOLDER_SYSTEM}/service-type",
        "code": rng.choice(_SERVICE_TYPES[encounter_class]),
    }]}
    encounter["priority"] = {"coding": [{
        "system": f"{_PLACEHOLDER_SYSTEM}/encounter-priority",
        "code": _weighted(rng, _PRIORITIES[encounter_class]),
    }]}
    location_id, location_display = rng.choice(_LOCATIONS[encounter_class])
    encounter["location"] = [{
        "location": {"reference": f"Location/{location_id}",
                     "display": location_display},
        "status": "active",
    }]
    if encounter_class == "IMP":
        encounter["length"] = {"value": stay_days * 24, "unit": "h",
                               "system": "http://unitsofmeasure.org",
                               "code": "h"}
        encounter["hospitalization"] = {
            "admitSource": {"coding": [{
                "system": "http://terminology.hl7.org/CodeSystem/admit-source",
                "code": _weighted(rng, _ADMIT_SOURCES),
            }]},
            "dischargeDisposition": {"coding": [{
                "system": ("http://terminology.hl7.org/CodeSystem/"
                           "discharge-disposition"),
                "code": _weighted(rng, _DISCHARGE_DISPOSITIONS),
            }]},
        }
    else:
        encounter["length"] = {"value": rng.randint(1, 6), "unit": "h",
                               "system": "http://unitsofmeasure.org",
                               "code": "h"}
    return encounter


def generate_encounters(patients: list[Patient], seed: int = 42) -> list[dict]:
    """Generate 1-4 encounters per patient as FHIR-shaped dicts.

    Inpatient stays last 1-9 days; ambulatory and emergency visits end the
    day they start, so readmission logic has a real discharge date to
    measure from. Each encounter also carries the expanded v1.1.0 feed
    fields (visit/service type, priority, coded ICD-10 reason, location,
    length, and for inpatient stays admit source + discharge
    disposition) that silver conformance in ``healthcare_de.encounters``
    validates.
    """
    rng = random.Random(seed + 1)
    encounters = []
    for patient in patients:
        for _ in range(rng.randint(1, 4)):
            start = date(2025, 1, 1) + timedelta(days=rng.randrange(0, 365))
            encounter_class = rng.choice(ENCOUNTER_CLASSES)
            stay_days = rng.randint(1, 9) if encounter_class == "IMP" else 0
            encounters.append({
                "resourceType": "Encounter",
                "id": f"enc-{len(encounters):06d}",
                "status": "finished",
                "class": {"code": encounter_class},
                "subject": {"reference": f"Patient/{patient.patient_id}"},
                "period": {
                    "start": start.isoformat(),
                    "end": (start + timedelta(days=stay_days)).isoformat(),
                },
                "reasonCode": [{"text": rng.choice(CONDITIONS)}],
            })
    expand_rng = random.Random(seed + 11)
    return [_expand_encounter(encounter, expand_rng)
            for encounter in encounters]


def generate_claims(encounters: list[dict], seed: int = 42) -> list[dict]:
    """Generate one FHIR-shaped Claim per encounter, deterministically.

    Claim totals scale with encounter class (inpatient >> emergency >
    ambulatory) and length of stay, the way real allowed amounts behave.
    Amounts are rounded to cents.
    """
    rng = random.Random(seed + 2)
    base_by_class = {"IMP": 4500.0, "EMER": 1800.0, "AMB": 220.0}
    claims = []
    for encounter in encounters:
        encounter_class = encounter["class"]["code"]
        start = date.fromisoformat(encounter["period"]["start"])
        end = date.fromisoformat(encounter["period"]["end"])
        stay_days = (end - start).days
        total = base_by_class[encounter_class] * (1 + 0.35 * stay_days)
        total *= rng.uniform(0.7, 1.6)
        claims.append({
            "resourceType": "Claim",
            "id": f"clm-{len(claims):06d}",
            "status": "active",
            "patient": {"reference": encounter["subject"]["reference"]},
            "billablePeriod": {
                "start": encounter["period"]["start"],
                "end": encounter["period"]["end"],
            },
            "item": [{
                "encounter": [{"reference": f"Encounter/{encounter['id']}"}],
            }],
            "total": {"value": round(total, 2), "currency": "USD"},
        })
    return claims


# (ICD-10 code, display, is_chronic) -- the diagnosis catalog Conditions
# are drawn from. Chronic flags drive the silver chronic-condition
# classification, so generator and conformance agree by construction.
CONDITION_CATALOG = [
    ("E11.9", "Type 2 diabetes mellitus without complications", True),
    ("I10", "Essential (primary) hypertension", True),
    ("J45.909", "Unspecified asthma, uncomplicated", True),
    ("N18.3", "Chronic kidney disease, stage 3", True),
    ("I50.9", "Heart failure, unspecified", True),
    ("E78.5", "Hyperlipidemia, unspecified", True),
    ("J06.9", "Acute upper respiratory infection, unspecified", False),
    ("M54.5", "Low back pain", False),
    ("S52.501A", "Unspecified fracture of the lower end of right radius", False),
]


def generate_conditions(patients: list[Patient], seed: int = 42) -> list[dict]:
    """Generate 0-3 FHIR Condition resources per patient, deterministically.

    A patient never gets the same ICD-10 code twice (a problem list holds
    one row per diagnosis), chronic conditions stay ``active`` while acute
    ones are usually ``resolved``, and onset is never before birth.
    """
    rng = random.Random(seed + 3)
    conditions = []
    for patient in patients:
        catalog = list(CONDITION_CATALOG)
        rng.shuffle(catalog)
        for code, display, is_chronic in catalog[: rng.randint(0, 3)]:
            earliest = max(patient.birth_date, date(2015, 1, 1))
            span = max((date(2025, 12, 31) - earliest).days, 0)
            onset = earliest + timedelta(days=rng.randrange(0, span + 1))
            status = "active" if is_chronic or rng.random() < 0.25 else "resolved"
            conditions.append({
                "resourceType": "Condition",
                "id": f"cond-{len(conditions):06d}",
                "clinicalStatus": {"coding": [{
                    "system": "http://terminology.hl7.org/CodeSystem/condition-clinical",
                    "code": status,
                }]},
                "category": [{"coding": [{
                    "system": "http://terminology.hl7.org/CodeSystem/condition-category",
                    "code": "problem-list-item",
                }]}],
                "code": {"coding": [{
                    "system": "http://hl7.org/fhir/sid/icd-10-cm",
                    "code": code,
                    "display": display,
                }], "text": display},
                "subject": {"reference": f"Patient/{patient.patient_id}"},
                "onsetDateTime": onset.isoformat(),
                "recordedDate": onset.isoformat(),
            })
    return conditions


# (LOINC code, display, UCUM unit, plausible low, plausible high) -- the
# vitals/labs catalog Observations are drawn from. Ranges are wider than
# the silver reference ranges so generated data contains genuinely
# abnormal results, not only normal ones.
OBSERVATION_CATALOG = [
    ("4548-4", "Hemoglobin A1c/Hemoglobin.total in Blood", "%", 4.5, 11.0),
    ("2345-7", "Glucose [Mass/volume] in Serum or Plasma", "mg/dL", 60.0, 320.0),
    ("8480-6", "Systolic blood pressure", "mm[Hg]", 90.0, 190.0),
    ("39156-5", "Body mass index (BMI) [Ratio]", "kg/m2", 16.0, 45.0),
    ("2160-0", "Creatinine [Mass/volume] in Serum or Plasma", "mg/dL", 0.4, 3.5),
]


def generate_observations(patients: list[Patient], seed: int = 42) -> list[dict]:
    """Generate 0-6 FHIR Observation resources per patient, deterministically.

    Each observation is one LOINC-coded vital/lab with a UCUM unit and a
    2025 effective date, status ``final`` -- the shape silver conformance
    expects, with values spanning normal and abnormal ranges.
    """
    rng = random.Random(seed + 4)
    observations = []
    for patient in patients:
        for _ in range(rng.randint(0, 6)):
            code, display, unit, low, high = rng.choice(OBSERVATION_CATALOG)
            effective = date(2025, 1, 1) + timedelta(days=rng.randrange(0, 365))
            observations.append({
                "resourceType": "Observation",
                "id": f"obs-{len(observations):06d}",
                "status": "final",
                "category": [{"coding": [{
                    "system": "http://terminology.hl7.org/CodeSystem/observation-category",
                    "code": "laboratory" if code in ("4548-4", "2345-7", "2160-0") else "vital-signs",
                }]}],
                "code": {"coding": [{
                    "system": "http://loinc.org",
                    "code": code,
                    "display": display,
                }], "text": display},
                "subject": {"reference": f"Patient/{patient.patient_id}"},
                "effectiveDateTime": effective.isoformat(),
                "valueQuantity": {
                    "value": round(rng.uniform(low, high), 2),
                    "unit": unit,
                    "system": "http://unitsofmeasure.org",
                    "code": unit,
                },
            })
    return observations


# (RxNorm code, display, dosage instruction) -- medications drawn for
# MedicationRequest generation; chronic-disease staples plus acute courses.
MEDICATION_CATALOG = [
    ("860975", "metformin hydrochloride 500 MG Oral Tablet", "500 mg by mouth twice daily"),
    ("314076", "lisinopril 10 MG Oral Tablet", "10 mg by mouth once daily"),
    ("83367", "atorvastatin 20 MG Oral Tablet", "20 mg by mouth at bedtime"),
    ("745752", "albuterol 0.09 MG/ACTUAT Metered Dose Inhaler", "2 puffs every 4 hours as needed"),
    ("197361", "amoxicillin 500 MG Oral Capsule", "500 mg by mouth three times daily for 7 days"),
    ("866924", "furosemide 40 MG Oral Tablet", "40 mg by mouth once daily"),
    ("1049221", "insulin glargine 100 UNT/ML Injectable Solution", "20 units subcutaneously at bedtime"),
]


def generate_medication_requests(patients: list[Patient], seed: int = 42) -> list[dict]:
    """Generate 0-7 FHIR MedicationRequest resources per patient, deterministically.

    A patient never gets the same RxNorm code twice (one current order per
    medication), most orders are ``active`` and the rest ``completed`` or
    ``stopped``, so active-med and polypharmacy logic has real signal.
    """
    rng = random.Random(seed + 5)
    requests = []
    for patient in patients:
        catalog = list(MEDICATION_CATALOG)
        rng.shuffle(catalog)
        for code, display, dosage in catalog[: rng.randint(0, 7)]:
            authored = date(2025, 1, 1) + timedelta(days=rng.randrange(0, 365))
            status = rng.choices(
                ["active", "completed", "stopped"], weights=[7, 2, 1])[0]
            requests.append({
                "resourceType": "MedicationRequest",
                "id": f"med-{len(requests):06d}",
                "status": status,
                "intent": "order",
                "medicationCodeableConcept": {"coding": [{
                    "system": "http://www.nlm.nih.gov/research/umls/rxnorm",
                    "code": code,
                    "display": display,
                }], "text": display},
                "subject": {"reference": f"Patient/{patient.patient_id}"},
                "authoredOn": authored.isoformat(),
                "dosageInstruction": [{"text": dosage}],
            })
    return requests


# (CPT code, display, category, encounter classes it is performed in) --
# the procedure catalog Procedures are drawn from. Categories are the
# surgical / diagnostic / therapeutic buckets silver validates against,
# and class restrictions keep e.g. a knee arthroplasty out of an
# ambulatory visit, so generator and conformance agree by construction.
PROCEDURE_CATALOG = [
    ("93000", "Electrocardiogram, routine ECG with interpretation",
     "diagnostic", ("AMB", "IMP", "EMER")),
    ("71046", "Radiologic examination, chest, 2 views",
     "diagnostic", ("AMB", "IMP", "EMER")),
    ("36415", "Collection of venous blood by venipuncture",
     "diagnostic", ("AMB", "IMP", "EMER")),
    ("76700", "Ultrasound, abdominal, complete",
     "diagnostic", ("AMB", "IMP")),
    ("93306", "Echocardiography, transthoracic, complete",
     "diagnostic", ("AMB", "IMP")),
    ("45378", "Colonoscopy, diagnostic",
     "diagnostic", ("AMB", "IMP")),
    ("43239", "Upper gastrointestinal endoscopy with biopsy",
     "diagnostic", ("AMB", "IMP")),
    ("27447", "Total knee arthroplasty",
     "surgical", ("IMP",)),
    ("33533", "Coronary artery bypass, single arterial graft",
     "surgical", ("IMP",)),
    ("44970", "Laparoscopic appendectomy",
     "surgical", ("IMP",)),
    ("12001", "Simple repair of superficial wounds, 2.5 cm or less",
     "surgical", ("AMB", "EMER")),
    ("36556", "Insertion of non-tunneled central venous catheter",
     "surgical", ("IMP", "EMER")),
    ("31500", "Intubation, endotracheal, emergency procedure",
     "surgical", ("IMP", "EMER")),
    ("96372", "Therapeutic, prophylactic, or diagnostic injection",
     "therapeutic", ("AMB", "IMP")),
    ("97110", "Therapeutic exercise",
     "therapeutic", ("AMB",)),
    ("94640", "Pressurized or nonpressurized inhalation treatment",
     "therapeutic", ("AMB", "IMP", "EMER")),
]

_NOT_DONE_REASONS = ["patient declined (synthetic)",
                     "contraindicated (synthetic)",
                     "equipment unavailable (synthetic)"]


def generate_procedures(encounters: list[dict], seed: int = 42) -> list[dict]:
    """Generate 0-3 FHIR Procedure resources per encounter, deterministically.

    Procedures hang off encounters (patient, encounter, location and
    ICD-10 reason are inherited, performed date falls inside the
    encounter period), a CPT code never repeats within one encounter,
    and the catalog restricts each procedure to plausible encounter
    classes. Most are ``completed``; a few are ``in-progress`` or
    ``not-done`` (the latter carries a ``statusReason`` and no
    performed period), so completed-only aggregates have real signal.
    Runs on its own RNG stream: existing feeds are unchanged for a seed.
    """
    rng = random.Random(seed + 6)
    procedures = []
    for encounter in encounters:
        encounter_class = encounter["class"]["code"]
        catalog = [entry for entry in PROCEDURE_CATALOG
                   if encounter_class in entry[3]]
        rng.shuffle(catalog)
        start = date.fromisoformat(encounter["period"]["start"])
        end = date.fromisoformat(encounter["period"]["end"])
        for code, display, category, _classes in catalog[: rng.randint(0, 3)]:
            status = rng.choices(
                ["completed", "in-progress", "not-done"],
                weights=[17, 1, 1])[0]
            procedure = {
                "resourceType": "Procedure",
                "id": f"proc-{len(procedures):06d}",
                "status": status,
                "category": {"coding": [{
                    "system": f"{_PLACEHOLDER_SYSTEM}/procedure-category",
                    "code": category,
                }]},
                "code": {"coding": [{
                    "system": "http://www.ama-assn.org/go/cpt",
                    "code": code,
                    "display": display,
                }], "text": display},
                "subject": {"reference": encounter["subject"]["reference"]},
                "encounter": {"reference": f"Encounter/{encounter['id']}"},
                "reasonCode": [dict(encounter["reasonCode"][0])],
                "location": dict(
                    encounter["location"][0]["location"]),
            }
            if status == "not-done":
                procedure["statusReason"] = {
                    "text": rng.choice(_NOT_DONE_REASONS)}
            else:
                performed = start + timedelta(
                    days=rng.randint(0, (end - start).days))
                procedure["performedPeriod"] = {
                    "start": performed.isoformat(),
                    "end": performed.isoformat(),
                }
            procedures.append(procedure)
    return procedures


# (LOINC code, display, category, encounter classes, performer) --
# the report-panel catalog DiagnosticReports are drawn from.
# Categories are the HL7 v2-0074 diagnostic service sections silver
# validates against, and performers are placeholder organizations, so
# generator and conformance agree by construction.
DIAGNOSTIC_REPORT_CATALOG = [
    ("24331-1", "Lipid panel in Serum or Plasma",
     "LAB", ("AMB", "IMP"), "org-lab-main"),
    ("58410-2", "CBC W Auto Differential panel in Blood",
     "LAB", ("AMB", "IMP", "EMER"), "org-lab-main"),
    ("24323-8", "Comprehensive metabolic 2000 panel in Serum or Plasma",
     "LAB", ("AMB", "IMP", "EMER"), "org-lab-main"),
    ("11502-2", "Laboratory report",
     "LAB", ("AMB", "IMP", "EMER"), "org-lab-main"),
    ("18748-4", "Diagnostic imaging study",
     "RAD", ("AMB", "IMP", "EMER"), "org-radiology-main"),
    ("11524-6", "EKG study",
     "ECG", ("AMB", "IMP", "EMER"), "org-cardiology-main"),
]

_CONCLUSION_TEXT = {
    "normal": "No critical findings (synthetic).",
    "abnormal": "Abnormal result; follow-up advised (synthetic).",
    "critical": "Critical result; urgent follow-up (synthetic).",
}


def generate_diagnostic_reports(encounters: list[dict],
                                seed: int = 42) -> list[dict]:
    """Generate 0-2 FHIR DiagnosticReport resources per encounter.

    Reports hang off encounters (patient inherited, effective date
    inside the encounter period, a LOINC panel never repeats within
    one encounter, catalog restricts panels to plausible encounter
    classes). Most are ``final`` -- issued 0-3 days after the
    effective date with a normal/abnormal/critical conclusion; a few
    are ``preliminary``/``partial`` (issued, no conclusion yet) or
    ``cancelled`` (neither issued nor conclusion), so final-only
    volume, turnaround and abnormal-rate aggregates have real
    signal. Runs on its own RNG stream: existing feeds are unchanged
    for a seed.
    """
    rng = random.Random(seed + 7)
    reports = []
    for encounter in encounters:
        encounter_class = encounter["class"]["code"]
        catalog = [entry for entry in DIAGNOSTIC_REPORT_CATALOG
                   if encounter_class in entry[3]]
        rng.shuffle(catalog)
        start = date.fromisoformat(encounter["period"]["start"])
        end = date.fromisoformat(encounter["period"]["end"])
        for code, display, category, _classes, performer in \
                catalog[: rng.randint(0, 2)]:
            status = rng.choices(
                ["final", "preliminary", "partial", "cancelled"],
                weights=[17, 1, 1, 1])[0]
            effective = start + timedelta(
                days=rng.randint(0, (end - start).days))
            report = {
                "resourceType": "DiagnosticReport",
                "id": f"diag-{len(reports):06d}",
                "status": status,
                "category": [{"coding": [{
                    "system": ("http://terminology.hl7.org/CodeSystem/"
                               "v2-0074"),
                    "code": category,
                }]}],
                "code": {"coding": [{
                    "system": "http://loinc.org",
                    "code": code,
                    "display": display,
                }], "text": display},
                "subject": {"reference": encounter["subject"]["reference"]},
                "encounter": {"reference": f"Encounter/{encounter['id']}"},
                "effectiveDateTime": effective.isoformat(),
                "performer": [{
                    "reference": f"Organization/{performer}",
                    "display": performer,
                }],
            }
            if status != "cancelled":
                issued = effective + timedelta(days=rng.randint(0, 3))
                report["issued"] = issued.isoformat()
            if status == "final":
                conclusion = rng.choices(
                    ["normal", "abnormal", "critical"],
                    weights=[14, 5, 1])[0]
                report["conclusion"] = _CONCLUSION_TEXT[conclusion]
                report["conclusionCode"] = [{"coding": [{
                    "system": f"{_PLACEHOLDER_SYSTEM}/report-conclusion",
                    "code": conclusion,
                }]}]
            reports.append(report)
    return reports


# (type code, display, payor org, payor display, weight) -- the
# eligibility catalog Coverages are drawn from. Type codes are the
# COMM/MCARE/MCAID buckets silver validates against and payors are
# placeholder organizations, so generator and conformance agree by
# construction.
COVERAGE_CATALOG = [
    ("COMM", "Commercial", "org-payer-commercial-a",
     "Commercial Payer A (synthetic)", 45),
    ("COMM", "Commercial", "org-payer-commercial-b",
     "Commercial Payer B (synthetic)", 20),
    ("MCARE", "Medicare", "org-payer-medicare",
     "Medicare (synthetic)", 20),
    ("MCAID", "Medicaid", "org-payer-medicaid",
     "Medicaid (synthetic)", 15),
]


def _coverage_resource(coverage_id: str, patient: Patient, entry: tuple,
                       status: str, order: int, start: date,
                       end: date, subscriber_id: str) -> dict:
    type_code, display, payor, payor_display, _weight = entry
    return {
        "resourceType": "Coverage",
        "id": coverage_id,
        "status": status,
        "type": {"coding": [{
            "system": f"{_PLACEHOLDER_SYSTEM}/coverage-type",
            "code": type_code,
            "display": display,
        }], "text": display},
        "beneficiary": {"reference": f"Patient/{patient.patient_id}"},
        "subscriberId": subscriber_id,
        "payor": [{
            "reference": f"Organization/{payor}",
            "display": payor_display,
        }],
        "period": {"start": start.isoformat(), "end": end.isoformat()},
        "order": order,
    }


def generate_coverages(patients: list[Patient],
                       seed: int = 42) -> list[dict]:
    """Generate FHIR Coverage (eligibility) resources per patient.

    Most patients carry one active primary coverage for the 2025
    plan year -- the year encounters/claims fall in, so
    member-months line up with the PMPM service months -- with
    mid-year starts/ends (churn) on a minority, a few cancelled
    primaries, a secondary coverage (different payor, ``order`` 2)
    for roughly one insured patient in seven, and a small uninsured
    share with no Coverage at all, so eligibility denominators have
    real signal instead of equalling the patient count. Runs on its
    own RNG stream: existing feeds are unchanged for a seed.
    """
    rng = random.Random(seed + 8)
    coverages = []
    for index, patient in enumerate(patients):
        if rng.random() < 0.08:
            continue  # uninsured: no Coverage resource at all
        entry = rng.choices(
            COVERAGE_CATALOG,
            weights=[e[4] for e in COVERAGE_CATALOG])[0]
        status = rng.choices(["active", "cancelled"],
                             weights=[23, 2])[0]
        start = (date(2025, 1, 1) if rng.random() < 0.75
                 else date(2025, rng.randint(2, 6), 1))
        if rng.random() < 0.8:
            end = date(2025, 12, 31)
        else:
            end_month = rng.randint(start.month, 12)
            end = date(2025, end_month,
                       calendar.monthrange(2025, end_month)[1])
        subscriber_id = f"SUB-{index:06d}"
        coverages.append(_coverage_resource(
            f"cov-{len(coverages):06d}", patient, entry, status, 1,
            start, end, subscriber_id))
        if status == "active" and rng.random() < 0.15:
            secondary = rng.choice(
                [e for e in COVERAGE_CATALOG if e[2] != entry[2]])
            coverages.append(_coverage_resource(
                f"cov-{len(coverages):06d}", patient, secondary,
                "active", 2, start, end, subscriber_id))
    return coverages


# (specialty code, display, weight) -- the provider-directory catalog
# Practitioners are drawn from. Codes are the specialty buckets silver
# validates against and align with the Encounter service types, so
# generator and conformance agree by construction.
PRACTITIONER_SPECIALTIES = [
    ("family-medicine", "Family Medicine", 25),
    ("internal-medicine", "Internal Medicine", 20),
    ("cardiology", "Cardiology", 15),
    ("nephrology", "Nephrology", 10),
    ("pulmonology", "Pulmonology", 10),
    ("endocrinology", "Endocrinology", 10),
    ("emergency-medicine", "Emergency Medicine", 10),
]


def generate_practitioners(count: int = 40,
                           seed: int = 42) -> list[dict]:
    """Generate FHIR Practitioner (provider directory) resources.

    A fixed-size directory independent of the patient panel: each
    practitioner carries a synthetic ``NPI-`` prefixed identifier
    (never a real NPI), one specialty qualification aligned with
    the Encounter service types, and a qualification period that
    mostly covers 2025 -- the year encounters/claims fall in -- with
    a minority already lapsed or expiring inside it, so the
    recredentialing worklist has real signal. Roughly one in ten is
    inactive directory history. Runs on its own RNG stream:
    existing feeds are unchanged for a seed.
    """
    rng = random.Random(seed + 9)
    practitioners = []
    for index in range(count):
        specialty, display, _weight = rng.choices(
            PRACTITIONER_SPECIALTIES,
            weights=[e[2] for e in PRACTITIONER_SPECIALTIES])[0]
        active = rng.random() >= 0.1
        start = date(rng.randint(2019, 2023), rng.randint(1, 12), 1)
        roll = rng.random()
        if roll < 0.7:
            end = date(2026 + rng.randint(0, 2), rng.randint(1, 12), 1)
        elif roll < 0.9:
            end = date(2025, rng.randint(1, 12), 1)
        else:
            end = date(2024, rng.randint(1, 12), 1)  # already lapsed
        practitioners.append({
            "resourceType": "Practitioner",
            "id": f"prac-{index:06d}",
            "active": active,
            "identifier": [{
                "system": f"{_PLACEHOLDER_SYSTEM}/npi",
                "value": f"NPI-{1_000_000_000 + index:010d}",
            }],
            "name": [{
                "family": rng.choice(LAST_NAMES),
                "given": [rng.choice(FIRST_NAMES)],
                "prefix": ["Dr."],
            }],
            "gender": rng.choice(["female", "male"]),
            "qualification": [{
                "code": {"coding": [{
                    "system": f"{_PLACEHOLDER_SYSTEM}/specialty",
                    "code": specialty,
                    "display": display,
                }], "text": display},
                "period": {"start": start.isoformat(),
                           "end": end.isoformat()},
            }],
        })
    return practitioners
