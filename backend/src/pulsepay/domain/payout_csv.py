"""Payout CSV parsing.

Each physical line is parsed on its own. That way an unbalanced quote spoils one
row instead of swallowing the rest of the file, and a byte offset is always a safe
place to resume from.
"""

import csv
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

from pulsepay.core.errors import AppError
from pulsepay.domain.money import MAX_AMOUNT_CENTS

COLUMNS = ("external_ref", "recipient_account_id", "amount_cents", "updated_at")
MAX_LINE_BYTES = 8_192
MAX_REF_LENGTH = 128
RAW_ROW_LIMIT = 500

_INTEGER = re.compile(r"[0-9]{1,18}", re.ASCII)
_BOM = b"\xef\xbb\xbf"


@dataclass(slots=True, frozen=True)
class PayoutRow:
    line_no: int
    external_ref: str
    recipient_account_id: int
    amount_cents: int
    updated_at: datetime
    raw: str

    def same_content(self, other: "PayoutRow") -> bool:
        return (self.recipient_account_id, self.amount_cents, self.updated_at) == (
            other.recipient_account_id,
            other.amount_cents,
            other.updated_at,
        )


@dataclass(slots=True, frozen=True)
class RowError:
    line_no: int
    code: str
    message: str
    raw: str


@dataclass(slots=True, frozen=True)
class RawLine:
    line_no: int
    content: bytes
    too_long: bool = False


@dataclass(slots=True, frozen=True)
class FileChunk:
    lines: list[RawLine]
    next_offset: int
    at_end: bool


class RowInvalid(Exception):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def printable(content: bytes) -> str:
    """Decode for the error report. PostgreSQL text cannot hold NUL."""
    text = content[: RAW_ROW_LIMIT * 4].decode("utf-8", errors="replace").replace("\x00", "\ufffd")
    return text.rstrip("\r\n")[:RAW_ROW_LIMIT]


def split_line(line: str) -> list[str]:
    if '"' not in line:
        return line.split(",")
    return next(csv.reader([line], strict=True))


def parse_header(line: bytes) -> tuple[int, ...]:
    """Return the position of each expected column, whatever order they come in."""
    try:
        names = [
            name.strip().lower()
            for name in split_line(line.removeprefix(_BOM).decode("utf-8").rstrip("\r\n"))
        ]
    except (UnicodeDecodeError, csv.Error) as exc:
        raise AppError("CSV header is not readable UTF-8 text", code="INVALID_CSV_HEADER") from exc
    missing = [column for column in COLUMNS if column not in names]
    if missing:
        raise AppError(f"CSV header is missing: {', '.join(missing)}", code="INVALID_CSV_HEADER")
    if len(set(names)) != len(names):
        raise AppError("CSV header has duplicate columns", code="INVALID_CSV_HEADER")
    return (*(names.index(column) for column in COLUMNS), len(names))


def read_chunk(path: Path, offset: int, first_line_no: int, max_rows: int) -> FileChunk:
    """Read up to `max_rows` lines from `offset`, with memory bounded per line."""
    lines: list[RawLine] = []
    with path.open("rb") as file:
        file.seek(offset)
        line_no = first_line_no
        while len(lines) < max_rows:
            content = file.readline(MAX_LINE_BYTES)
            if not content:
                break
            too_long = len(content) == MAX_LINE_BYTES and not content.endswith(b"\n")
            if too_long:
                while (rest := file.readline(MAX_LINE_BYTES)) and not rest.endswith(b"\n"):
                    pass
            lines.append(RawLine(line_no, content, too_long))
            line_no += 1
        next_offset = file.tell()
        at_end = not file.read(1)
    return FileChunk(lines, next_offset, at_end)


def parse_row(line: RawLine, layout: tuple[int, ...]) -> PayoutRow:
    if line.too_long:
        raise RowInvalid("ROW_TOO_LONG", f"row is longer than {MAX_LINE_BYTES} bytes")
    try:
        text = line.content.decode("utf-8").rstrip("\r\n")
    except UnicodeDecodeError:
        raise RowInvalid("INVALID_ENCODING", "row is not valid UTF-8") from None
    if not text.strip():
        raise RowInvalid("EMPTY_ROW", "row is empty")
    if "\x00" in text:
        raise RowInvalid("INVALID_ENCODING", "row contains a NUL byte")
    try:
        fields = split_line(text)
    except csv.Error as exc:
        raise RowInvalid("MALFORMED_ROW", f"row is not valid CSV: {exc}") from None

    ref_at, recipient_at, amount_at, updated_at_at, width = layout
    if len(fields) != width:
        raise RowInvalid("MALFORMED_ROW", f"expected {width} columns, found {len(fields)}")

    external_ref = fields[ref_at].strip()
    if not external_ref:
        raise RowInvalid("INVALID_EXTERNAL_REF", "external_ref is empty")
    if len(external_ref) > MAX_REF_LENGTH:
        raise RowInvalid(
            "INVALID_EXTERNAL_REF", f"external_ref exceeds {MAX_REF_LENGTH} characters"
        )

    recipient = fields[recipient_at].strip()
    if not _INTEGER.fullmatch(recipient):
        raise RowInvalid("INVALID_RECIPIENT", "recipient_account_id must be a positive integer")

    amount = fields[amount_at].strip()
    if not _INTEGER.fullmatch(amount) or not 0 < int(amount) <= MAX_AMOUNT_CENTS:
        raise RowInvalid(
            "INVALID_AMOUNT", f"amount_cents must be an integer from 1 to {MAX_AMOUNT_CENTS}"
        )

    return PayoutRow(
        line_no=line.line_no,
        external_ref=external_ref,
        recipient_account_id=int(recipient),
        amount_cents=int(amount),
        updated_at=_parse_timestamp(fields[updated_at_at].strip()),
        raw=text[:RAW_ROW_LIMIT],
    )


def _parse_timestamp(value: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value)
        # Timestamps without an offset are read as UTC.
        return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)
    except (ValueError, OverflowError):
        raise RowInvalid("INVALID_UPDATED_AT", "updated_at must be an ISO 8601 timestamp") from None


def parse_chunk(
    lines: list[RawLine], layout: tuple[int, ...]
) -> tuple[list[PayoutRow], list[RowError]]:
    rows: list[PayoutRow] = []
    errors: list[RowError] = []
    for line in lines:
        try:
            rows.append(parse_row(line, layout))
        except RowInvalid as exc:
            errors.append(RowError(line.line_no, exc.code, exc.message, printable(line.content)))
    return rows, errors


def latest_per_ref(rows: list[PayoutRow]) -> tuple[list[PayoutRow], list[PayoutRow], int]:
    """Collapse repeats of an external_ref inside one chunk.

    Returns (winners, stale rows, exact repeats). The newest updated_at wins and the
    first row wins a tie, which is also what the database upsert does across chunks.
    """
    winners: dict[str, PayoutRow] = {}
    stale: list[PayoutRow] = []
    repeats = 0
    for row in rows:
        current = winners.get(row.external_ref)
        if current is None:
            winners[row.external_ref] = row
        elif row.updated_at > current.updated_at:
            winners[row.external_ref] = row
            stale.append(current)
        elif row.same_content(current):
            repeats += 1
        else:
            stale.append(row)
    return list(winners.values()), stale, repeats
