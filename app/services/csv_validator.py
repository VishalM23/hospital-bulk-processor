import csv
import io
from dataclasses import dataclass, field
from typing import Any

from app.domain.exceptions import CSVValidationError, PayloadTooLargeError
from app.domain.models import ParsedHospitalRow

REQUIRED_COLUMNS: frozenset[str] = frozenset({"name", "address"})
ALLOWED_COLUMNS: frozenset[str] = frozenset({"name", "address", "phone"})


@dataclass
class CSVValidationResult:
    valid: bool
    rows: list[ParsedHospitalRow] = field(default_factory=list)
    errors: list[dict[str, Any]] = field(default_factory=list)

    @property
    def total_hospitals(self) -> int:
        return len(self.rows)


class CSVValidator:
    """Validates and parses uploaded hospital CSV files upfront."""

    def __init__(self, max_hospitals: int = 20, max_size_bytes: int = 1_048_576) -> None:
        self.max_hospitals = max_hospitals
        self.max_size_bytes = max_size_bytes

    def validate_bytes(self, content: bytes) -> CSVValidationResult:
        if len(content) > self.max_size_bytes:
            raise PayloadTooLargeError(
                f"CSV file size ({len(content)} bytes) exceeds maximum allowed "
                f"limit of {self.max_size_bytes} bytes"
            )

        if not content or not content.strip():
            return CSVValidationResult(
                valid=False,
                errors=[{"row": 0, "field": "file", "message": "CSV file is empty"}],
            )

        try:
            text = content.decode("utf-8-sig")
        except UnicodeDecodeError:
            return CSVValidationResult(
                valid=False,
                errors=[
                    {
                        "row": 0,
                        "field": "file",
                        "message": "CSV file must be valid UTF-8 encoded text",
                    }
                ],
            )

        reader = csv.reader(io.StringIO(text, newline=""))
        try:
            raw_headers = next(reader)
        except StopIteration:
            return CSVValidationResult(
                valid=False,
                errors=[{"row": 0, "field": "header", "message": "CSV file has no header row"}],
            )

        headers = [h.strip().lower() for h in raw_headers]
        header_errors: list[dict[str, Any]] = []

        if any(h == "" for h in headers):
            header_errors.append(
                {
                    "row": 0,
                    "field": "header",
                    "message": "CSV header contains empty column name(s)",
                }
            )

        seen: set[str] = set()
        duplicates: list[str] = []
        for h in headers:
            if h and h in seen and h not in duplicates:
                duplicates.append(h)
            seen.add(h)
        if duplicates:
            header_errors.append(
                {
                    "row": 0,
                    "field": "header",
                    "message": f"Duplicate CSV header column(s): {', '.join(duplicates)}",
                }
            )

        missing = sorted(REQUIRED_COLUMNS - set(headers))
        if missing:
            header_errors.append(
                {
                    "row": 0,
                    "field": "header",
                    "message": f"Missing required CSV column(s): {', '.join(missing)}",
                }
            )

        unknown = sorted(h for h in set(headers) if h and h not in ALLOWED_COLUMNS)
        if unknown:
            header_errors.append(
                {
                    "row": 0,
                    "field": "header",
                    "message": (
                        f"Unexpected CSV column(s): {', '.join(unknown)}. "
                        "Allowed columns are: name, address, phone"
                    ),
                }
            )

        if header_errors:
            return CSVValidationResult(valid=False, errors=header_errors)

        header_index = {col: idx for idx, col in enumerate(headers)}
        parsed_rows: list[ParsedHospitalRow] = []
        row_errors: list[dict[str, Any]] = []
        data_row_num = 0

        for raw_row in reader:
            # Ignore completely blank lines (e.g., trailing newlines).
            if not raw_row or all(cell.strip() == "" for cell in raw_row):
                continue

            data_row_num += 1

            if len(raw_row) > len(headers):
                row_errors.append(
                    {
                        "row": data_row_num,
                        "field": "row",
                        "message": (
                            f"Row has {len(raw_row)} columns, expected at most {len(headers)}"
                        ),
                    }
                )
                continue

            def _cell(col_name: str, row_data: list[str] = raw_row) -> str:
                idx = header_index.get(col_name)
                if idx is None or idx >= len(row_data):
                    return ""
                return row_data[idx].strip()

            name = _cell("name")
            address = _cell("address")
            phone_raw = _cell("phone")
            phone = phone_raw if phone_raw else None

            row_has_error = False
            if not name:
                row_errors.append(
                    {
                        "row": data_row_num,
                        "field": "name",
                        "message": "Hospital name is required and cannot be empty",
                    }
                )
                row_has_error = True

            if not address:
                row_errors.append(
                    {
                        "row": data_row_num,
                        "field": "address",
                        "message": "Hospital address is required and cannot be empty",
                    }
                )
                row_has_error = True

            if not row_has_error:
                parsed_rows.append(
                    ParsedHospitalRow(
                        row=data_row_num,
                        name=name,
                        address=address,
                        phone=phone,
                    )
                )

        if data_row_num == 0:
            row_errors.append(
                {
                    "row": 0,
                    "field": "file",
                    "message": "CSV contains no hospital data rows",
                }
            )
        elif data_row_num > self.max_hospitals:
            row_errors.append(
                {
                    "row": 0,
                    "field": "file",
                    "message": (
                        f"CSV contains {data_row_num} hospitals, exceeding the maximum "
                        f"allowed limit of {self.max_hospitals}"
                    ),
                }
            )

        return CSVValidationResult(
            valid=len(row_errors) == 0,
            rows=parsed_rows if len(row_errors) == 0 else [],
            errors=row_errors,
        )

    def parse_or_raise(self, content: bytes) -> list[ParsedHospitalRow]:
        result = self.validate_bytes(content)
        if not result.valid:
            raise CSVValidationError(
                message="CSV validation failed",
                errors=result.errors,
            )
        return result.rows
