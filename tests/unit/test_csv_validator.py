import pytest

from app.domain.exceptions import CSVValidationError, PayloadTooLargeError
from app.services.csv_validator import CSVValidator


def test_valid_csv_with_optional_phone_and_bom() -> None:
    validator = CSVValidator(max_hospitals=20)
    csv_bytes = (
        "\ufeff Name , ADDRESS , Phone \n"
        "General Hospital, 123 Main St , 555-0100 \n"
        "City Clinic, 456 Oak Ave ,   \n"
        "\n"
    ).encode("utf-8")

    result = validator.validate_bytes(csv_bytes)
    assert result.valid is True
    assert result.total_hospitals == 2
    assert result.rows[0].row == 1
    assert result.rows[0].name == "General Hospital"
    assert result.rows[0].address == "123 Main St"
    assert result.rows[0].phone == "555-0100"
    assert result.rows[1].row == 2
    assert result.rows[1].phone is None


def test_valid_csv_without_phone_column() -> None:
    validator = CSVValidator(max_hospitals=20)
    csv_bytes = b"name,address\nAlpha Hospital,1 Alpha Way\n"

    rows = validator.parse_or_raise(csv_bytes)
    assert len(rows) == 1
    assert rows[0].phone is None


def test_rejects_exceeding_max_hospitals() -> None:
    validator = CSVValidator(max_hospitals=20)
    lines = ["name,address,phone"] + [
        f"Hospital {i},{i} Main St,555-01{i:02d}" for i in range(1, 22)
    ]
    result = validator.validate_bytes("\n".join(lines).encode("utf-8"))
    assert result.valid is False
    assert any("21 hospitals" in e["message"] for e in result.errors)


def test_rejects_missing_required_headers_and_unknown_headers() -> None:
    validator = CSVValidator()
    result = validator.validate_bytes(b"name,phone_number\nGeneral,555-0100\n")
    assert result.valid is False
    messages = [e["message"] for e in result.errors]
    assert any("Missing required CSV column(s): address" in m for m in messages)
    assert any("Unexpected CSV column(s): phone_number" in m for m in messages)


def test_rejects_duplicate_headers() -> None:
    validator = CSVValidator()
    result = validator.validate_bytes(b"name,address,name\nA,B,C\n")
    assert result.valid is False
    assert any("Duplicate CSV header" in e["message"] for e in result.errors)


def test_collects_all_row_errors_in_one_pass() -> None:
    validator = CSVValidator()
    csv_bytes = (
        b"name,address,phone\n"
        b"   ,123 Main St,555-0100\n"
        b"City Hospital,   ,555-0101\n"
        b"Extra Col,123 St,555,overflow\n"
    )
    with pytest.raises(CSVValidationError) as exc_info:
        validator.parse_or_raise(csv_bytes)

    errors = exc_info.value.errors
    assert len(errors) == 3
    assert {(e["row"], e["field"]) for e in errors} == {(1, "name"), (2, "address"), (3, "row")}


def test_rejects_empty_and_non_utf8_and_oversized() -> None:
    validator = CSVValidator(max_size_bytes=50)
    assert validator.validate_bytes(b"").valid is False
    assert validator.validate_bytes(b"name,address\n").valid is False
    assert validator.validate_bytes(b"\xff\xfe\x00\x00").valid is False

    with pytest.raises(PayloadTooLargeError):
        validator.validate_bytes(b"a" * 51)
