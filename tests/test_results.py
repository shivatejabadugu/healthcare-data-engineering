"""README Results section is generated, and pinned to the code.

If a generator/conformance change moves any published metric, these
tests fail until `python -m healthcare_de.results --update-readme
README.md` is re-run — the README can never silently go stale.
"""

from decimal import Decimal
from pathlib import Path

from healthcare_de.results import (
    END_MARKER,
    START_MARKER,
    collect_results,
    render_results_markdown,
    splice_readme,
)

README = Path(__file__).resolve().parents[1] / "README.md"


def test_collect_results_is_deterministic():
    assert collect_results() == collect_results()


def test_metrics_reconcile_across_layers():
    results = collect_results()
    bronze, silver, gold = results["bronze"], results["silver"], results["gold"]
    assert bronze["records"] == (
        bronze["patients"] + bronze["encounters"] + bronze["claims"]
    )
    assert silver["current_patients"] == bronze["patients"]
    assert gold["patient_360_rows"] == silver["current_patients"]
    assert gold["encounter_facts"] + gold["quarantined_facts"] >= (
        bronze["encounters"]
    )
    assert gold["claim_facts"] == bronze["claims"]
    # PMPM overall is total cost over member-months (ratio of sums).
    expected = (
        Decimal(gold["total_claim_cost"]) / gold["member_months"]
    ).quantize(Decimal("0.01"))
    assert Decimal(gold["pmpm_overall"]) == expected
    assert gold["member_months"] == (
        gold["pmpm_months"] * silver["current_patients"]
    )
    assert results["quality"]["passed"] is True
    assert results["quality"]["failures"] == []


def test_readme_results_section_matches_generated_output():
    readme = README.read_text(encoding="utf-8")
    section = render_results_markdown(collect_results())
    assert splice_readme(readme, section) == readme
    body = readme.split(START_MARKER)[1].split(END_MARKER)[0]
    assert "seed 42" in body and "200 patients" in body


def test_splice_replaces_only_the_marked_section():
    original = f"before\n{START_MARKER}\nold\n{END_MARKER}\nafter\n"
    spliced = splice_readme(original, "new body\n")
    assert spliced == (
        f"before\n{START_MARKER}\n\nnew body\n\n{END_MARKER}\nafter\n"
    )
