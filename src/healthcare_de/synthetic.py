"""Deterministic synthetic healthcare data generator.

Generates FHIR-R4-shaped Patient, Encounter, Claim and Condition records
with a fixed seed so tests and demos are reproducible. No real patient
data is used.
"""

from __future__ import annotations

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


def generate_encounters(patients: list[Patient], seed: int = 42) -> list[dict]:
    """Generate 1-4 encounters per patient as FHIR-shaped dicts.

    Inpatient stays last 1-9 days; ambulatory and emergency visits end the
    day they start, so readmission logic has a real discharge date to
    measure from.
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
    return encounters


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
