"""Deterministic synthetic healthcare data generator.

Generates FHIR-R4-shaped Patient, Encounter and Claim records with a fixed
seed so tests and demos are reproducible. No real patient data is used.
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


def generate_encounters(patients: list[Patient], seed: int = 42) -> list[dict]:
    """Generate 1-4 encounters per patient as FHIR-shaped dicts."""
    rng = random.Random(seed + 1)
    encounters = []
    for patient in patients:
        for _ in range(rng.randint(1, 4)):
            start = date(2025, 1, 1) + timedelta(days=rng.randrange(0, 365))
            encounters.append({
                "resourceType": "Encounter",
                "id": f"enc-{len(encounters):06d}",
                "status": "finished",
                "subject": {"reference": f"Patient/{patient.patient_id}"},
                "period": {"start": start.isoformat()},
                "reasonCode": [{"text": rng.choice(CONDITIONS)}],
            })
    return encounters
