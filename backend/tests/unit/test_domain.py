from datetime import UTC, datetime
from pathlib import Path

import pytest

from pulsepay.core.errors import AppError
from pulsepay.domain import signing
from pulsepay.domain.money import platform_fee
from pulsepay.domain.payout_csv import (
    RawLine,
    RowInvalid,
    latest_per_ref,
    parse_chunk,
    parse_header,
    parse_row,
    read_chunk,
)
from pulsepay.services.batches import _cell
from pulsepay.services.payouts import decode_cursor, encode_cursor
from pulsepay.services.settlement import plan_settlement
from pulsepay.services.webhooks import backoff_s

LAYOUT = parse_header(b"external_ref,recipient_account_id,amount_cents,updated_at\n")
STAMP = "2026-12-01T10:00:00Z"


def row(text: str | bytes, line_no: int = 2):
    content = text.encode() if isinstance(text, str) else text
    return parse_row(RawLine(line_no, content), LAYOUT)


@pytest.mark.parametrize(
    ("amount", "fee"), [(1, 0), (49, 0), (50, 1), (100, 1), (149, 1), (150, 2), (10_000, 100)]
)
def test_fee_is_one_percent_rounded_half_up(amount, fee):
    assert platform_fee(amount) == fee


def test_header_accepts_any_order_bom_and_extra_columns():
    header = b"\xef\xbb\xbfupdated_at, Amount_Cents,note,external_ref,recipient_account_id\r\n"
    assert parse_header(header) == (3, 4, 1, 0, 5)


@pytest.mark.parametrize("header", [b"a,b,c\n", b"", b"\xff\xfe\n", b"external_ref,external_ref\n"])
def test_bad_header_is_rejected(header):
    with pytest.raises(AppError):
        parse_header(header)


def test_valid_rows():
    assert row(f"a,1001,500,{STAMP}\n").updated_at == datetime(2026, 12, 1, 10, tzinfo=UTC)
    assert row(f'"a,b",1001,500,{STAMP}').external_ref == "a,b"
    assert row("a,1001,500,2026-12-01T15:30:00+05:30").updated_at.hour == 10
    assert row("a,1001,500,2026-12-01 10:00:00").updated_at.tzinfo is UTC


@pytest.mark.parametrize(
    ("line", "code"),
    [
        (f",1001,500,{STAMP}", "INVALID_EXTERNAL_REF"),
        (f"{'x' * 129},1001,500,{STAMP}", "INVALID_EXTERNAL_REF"),
        (f"a,abc,500,{STAMP}", "INVALID_RECIPIENT"),
        (f"a,1001,0,{STAMP}", "INVALID_AMOUNT"),
        (f"a,1001,-5,{STAMP}", "INVALID_AMOUNT"),
        (f"a,1001,5.5,{STAMP}", "INVALID_AMOUNT"),
        (f"a,1001,1_000,{STAMP}", "INVALID_AMOUNT"),
        (f"a,1001,\u0665,{STAMP}", "INVALID_AMOUNT"),
        (f"a,1001,99999999999999999,{STAMP}", "INVALID_AMOUNT"),
        ("a,1001,500,yesterday", "INVALID_UPDATED_AT"),
        ("a,1001,500,0001-01-01T00:00:00+14:00", "INVALID_UPDATED_AT"),
        ("a,1001", "MALFORMED_ROW"),
        (f"a,1001,500,{STAMP},x", "MALFORMED_ROW"),
        (f'"a,1001,500,{STAMP}', "MALFORMED_ROW"),
        ("\n", "EMPTY_ROW"),
        (b"\xff\xfe,1001,500,x", "INVALID_ENCODING"),
        (f"a\x00,1001,500,{STAMP}", "INVALID_ENCODING"),
    ],
)
def test_invalid_rows(line, code):
    with pytest.raises(RowInvalid) as caught:
        row(line)
    assert caught.value.code == code


def test_errors_for_unreadable_rows_can_be_stored():
    _, errors = parse_chunk([RawLine(2, b"\xff\x00bad\n")], LAYOUT)
    assert "\x00" not in errors[0].raw


def test_unbalanced_quote_spoils_only_its_own_row(tmp_path: Path):
    path = tmp_path / "f.csv"
    path.write_bytes(f'"broken,1001,500,{STAMP}\nok,1001,500,{STAMP}\n'.encode())
    rows, errors = parse_chunk(read_chunk(path, 0, 2, 10).lines, LAYOUT)
    assert [r.external_ref for r in rows] == ["ok"]
    assert [e.line_no for e in errors] == [2]


@pytest.mark.parametrize("ending", [b"", b"\n"])
def test_chunks_resume_exactly_where_the_last_one_ended(tmp_path: Path, ending):
    path = tmp_path / "f.csv"
    path.write_bytes(b"\n".join(b"row%d" % n for n in range(10)) + ending)
    offset, seen, at_end = 0, [], False
    while not at_end:
        chunk = read_chunk(path, offset, len(seen) + 2, 3)
        seen += chunk.lines
        offset, at_end = chunk.next_offset, chunk.at_end
    assert [line.content.strip() for line in seen] == [b"row%d" % n for n in range(10)]
    assert [line.line_no for line in seen] == list(range(2, 12))


def test_giant_line_is_skipped_without_losing_the_next(tmp_path: Path):
    path = tmp_path / "f.csv"
    path.write_bytes(b"x" * 100_000 + b"\n" + f"ok,1001,500,{STAMP}\n".encode())
    chunk = read_chunk(path, 0, 2, 10)
    assert chunk.lines[0].too_long
    assert chunk.lines[1].content.startswith(b"ok")


def test_latest_per_ref():
    old = row("a,1001,1,2026-12-01T10:00:00Z", 2)
    new = row("a,1001,2,2026-12-01T11:00:00Z", 3)
    older = row("a,1001,3,2026-12-01T09:00:00Z", 4)
    repeat = row("a,1001,2,2026-12-01T11:00:00Z", 5)
    tie = row("a,1001,9,2026-12-01T11:00:00Z", 6)
    winners, stale, repeats = latest_per_ref([old, new, older, repeat, tie])
    assert winners == [new]
    assert [r.line_no for r in stale] == [2, 4, 6]
    assert repeats == 1


def test_settlement_plan_never_overdraws_and_conserves_money():
    plan = plan_settlement([(1, 600), (2, 500), (1, 400), (3, 1)], available=1_000)
    assert plan.paid == [True, False, True, False]
    assert plan.debit == 1_000
    assert sum(plan.credits.values()) + plan.fee_total == plan.debit
    assert plan.credits == {1: 990}


def test_signature_round_trip_and_tampering():
    header = signing.sign("secret", b"body", 1_000)
    assert signing.verify("secret", b"body", header, now=1_100)
    assert not signing.verify("secret", b"other", header, now=1_100)
    assert not signing.verify("wrong", b"body", header, now=1_100)
    assert not signing.verify("secret", b"body", header, now=2_000)
    for junk in ("", "t=x,v1=y", "v1=abc", "t=1000,v1=\u00e9"):
        assert not signing.verify("secret", b"body", junk, now=1_000)


def test_cursor_round_trip_and_rejection():
    assert decode_cursor(encode_cursor(123)) == 123
    for junk in ("", "abc", "djE6LTE", "djI6NQ", "\u00e9"):
        with pytest.raises(AppError):
            decode_cursor(junk)


def test_backoff_grows_and_is_capped():
    assert 0.5 <= backoff_s(1, 1, 60) <= 1
    assert 4 <= backoff_s(4, 1, 60) <= 8
    assert backoff_s(50, 1, 60) <= 60


def test_report_cells_are_quoted_and_formulas_disarmed():
    assert _cell('a"b') == '"a""b"'
    assert _cell("=1+1") == '"\'=1+1"'
