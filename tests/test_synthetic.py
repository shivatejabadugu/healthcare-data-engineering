from healthcare_de.synthetic import generate_encounters, generate_patients


def test_patients_are_deterministic():
    assert generate_patients(10, seed=7) == generate_patients(10, seed=7)


def test_patient_ids_are_unique():
    patients = generate_patients(500)
    assert len({p.patient_id for p in patients}) == 500


def test_patient_fhir_shape():
    fhir = generate_patients(1)[0].to_fhir()
    assert fhir["resourceType"] == "Patient"
    assert fhir["name"][0]["given"]
    assert fhir["birthDate"]


def test_encounters_reference_patients():
    patients = generate_patients(20)
    ids = {p.patient_id for p in patients}
    for enc in generate_encounters(patients):
        ref = enc["subject"]["reference"]
        assert ref.startswith("Patient/")
        assert ref.split("/")[1] in ids
