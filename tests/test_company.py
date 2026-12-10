from pathlib import Path

import pytest

from radar import company

FIXTURE = Path(__file__).parent / "fixtures" / "company_changes.json"


def test_find_company_changes_filters_padded_cik():
    changes = company.find_company_changes("0001234567", FIXTURE)

    assert len(changes) == 2
    assert {row["company"] for row in changes} == {"Example Corporation"}
    assert [row["concept"] for row in changes] == [
        "Revenue",
        "Cash and equivalents",
    ]


def test_cli_displays_changed_figures(monkeypatch, capsys):
    monkeypatch.setattr(company, "EXPORT_PATH", FIXTURE)

    assert company.main(["1234567"]) == 0

    output = capsys.readouterr().out
    assert "Example Corporation (CIK 0001234567): 2 changed figures" in output
    assert (
        "2024-12-31 | Revenue [RevenueFromContractWithCustomerExcludingAssessedTax] | "
        "10-K filed 2025-02-15 $1,234,000 -> 10-K/A filed 2025-03-01 $1,200,000 | "
        "-2.76% | amendment"
    ) in output


def test_cli_reports_when_cik_has_no_changes(monkeypatch, capsys):
    monkeypatch.setattr(company, "EXPORT_PATH", FIXTURE)

    assert company.main(["9999999999"]) == 0

    assert "No changed figures found for CIK 9999999999." in capsys.readouterr().out


def test_cik_must_be_a_positive_number():
    with pytest.raises(ValueError, match="positive number"):
        company.normalize_cik("12-34")
