#!/usr/bin/env python3
"""Generates the synthetic FoxPro tables in data/ that are used by test/sql/read_dbf_foxpro.test."""

import struct
from datetime import date
from pathlib import Path

DATA = Path(__file__).resolve().parent.parent / "data"
BLOCK_SIZE = 64


class Memo:
    def __init__(self):
        self.blocks = bytearray(512)

    def add(self, text, block_type=1):
        block = len(self.blocks) // BLOCK_SIZE
        self.blocks += struct.pack(">II", block_type, len(text)) + text
        self.blocks += bytes(-len(self.blocks) % BLOCK_SIZE)
        return block

    def write(self, path):
        self.blocks[0:8] = struct.pack(">IHH", len(self.blocks) // BLOCK_SIZE, 0, BLOCK_SIZE)
        path.write_bytes(self.blocks)


def write_dbf(path, version, fields, records):
    """fields: (name, type, length, decimals, flags), records: (deleted, [bytes per field])"""
    header_size = 32 + 32 * len(fields) + 1 + (263 if version == 0x30 else 0)
    record_size = 1 + sum(f[2] for f in fields)
    out = bytearray(struct.pack("<B3BIHH20x", version, 26, 1, 1, len(records), header_size, record_size))
    offset = 1
    for name, kind, length, decimals, flags in fields:
        out += struct.pack("<11scIBBB13x", name.encode(), kind.encode(), offset, length, decimals, flags)
        offset += length
    out += b"\r"
    out += bytes(header_size - len(out))
    for deleted, values in records:
        out += b"*" if deleted else b" "
        for value, field in zip(values, fields, strict=True):
            assert len(value) == field[2], field[0]
            out += value
    path.write_bytes(out + b"\x1a")


def datetime(year, month, day, milliseconds):
    return struct.pack("<ii", date(year, month, day).toordinal() + 1721425, milliseconds)


def currency(ten_thousandths):
    return struct.pack("<q", ten_thousandths)


def pointer(block):
    return struct.pack("<I", block)


def visual_foxpro():
    memo = Memo()
    long_text = b"".join(b"line %04d\r\n" % i for i in range(1000))
    fields = [
        ("ID", "I", 4, 0, 0),
        ("NOTE", "M", 4, 0, 2),
        ("VARTEXT", "V", 5, 0, 2),  # not supported, but takes two bits in _NullFlags
        ("CREATED", "T", 8, 0, 2),
        ("AMOUNT", "Y", 8, 4, 2),
        ("LABEL", "C", 5, 0, 0),
        ("_NullFlags", "0", 1, 0, 5),
    ]
    # Bits: 0 = NOTE null, 1 = VARTEXT length, 2 = VARTEXT null, 3 = CREATED null, 4 = AMOUNT null
    second = 1000
    hour = 3600 * second
    records = [
        (
            False,
            [
                pointer(memo.add(b"  hello\r\nworld ")),
                b"abcde",
                datetime(2024, 2, 29, 8 * hour),
                currency(12345678),
                b"one  ",
                b"\x00",
            ],
        ),
        # one millisecond short, negative amount, memo that spans many blocks
        (
            False,
            [
                pointer(memo.add(long_text)),
                b"abcde",
                datetime(2024, 2, 29, 8 * hour - 1),
                currency(-5),
                b"two  ",
                b"\x00",
            ],
        ),
        # empty, which is not the same as null for currency
        (False, [pointer(0), b"     ", bytes(8), currency(0), b"three", b"\x00"]),
        (True, [pointer(999999), b"     ", bytes(8), currency(0), b"gone ", b"\x00"]),
        # null
        (False, [pointer(0), b"     ", bytes(8), currency(0), b"four ", b"\x1d"]),
        # limits, rounds up to the next day, windows-1252 characters
        (
            False,
            [
                pointer(memo.add(b"Jos\xe9 \x93ok\x94")),
                b"abcde",
                datetime(1999, 12, 31, 24 * hour - 1),
                currency(2**63 - 1),
                b"five ",
                b"\x00",
            ],
        ),
        (False, [pointer(memo.add(b"")), b"abcde", datetime(1900, 1, 1, 0), currency(-(2**63)), b"six  ", b"\x00"]),
    ]
    records = [(d, [struct.pack("<i", i + 1)] + v) for i, (d, v) in enumerate(records)]
    write_dbf(DATA / "vfp_types.dbf", 0x30, fields, records)
    memo.write(DATA / "vfp_types.fpt")

    fields = [("ID", "I", 4, 0, 0), ("NOTE", "M", 4, 0, 0)]
    records = [(False, [struct.pack("<i", 1), pointer(8)])]
    write_dbf(DATA / "vfp_missing_memo.dbf", 0x30, fields, records)

    # Record 1 points behind the end of the memo file, record 2 has a length that is too large
    memo = Memo()
    broken = memo.add(b"broken")
    struct.pack_into(">I", memo.blocks, broken * BLOCK_SIZE + 4, 0xFFFFFFFF)
    records = [(False, [struct.pack("<i", 1), pointer(0xFFFFFFFF)])]
    write_dbf(DATA / "vfp_bad_pointer.dbf", 0x30, fields, records)
    memo.write(DATA / "vfp_bad_pointer.fpt")
    records = [(False, [struct.pack("<i", 1), pointer(broken)])]
    write_dbf(DATA / "vfp_bad_length.dbf", 0x30, fields, records)
    memo.write(DATA / "vfp_bad_length.fpt")

    # Many deleted records in a row
    records = [(True, [b"x"])] * 100000 + [(False, [b"y"])]
    write_dbf(DATA / "vfp_deleted.dbf", 0x30, [("FLAG", "C", 1, 0, 0)], records)


def foxpro2():
    memo = Memo()
    fields = [("ID", "N", 3, 0, 0), ("NOTE", "M", 10, 0, 0)]
    records = [
        (False, [b"  1", b"%10d" % memo.add(b"foxpro 2 memo")]),
        (False, [b"  2", b" " * 10]),
    ]
    write_dbf(DATA / "fox2_memo.dbf", 0xF5, fields, records)
    memo.write(DATA / "fox2_memo.FPT")


visual_foxpro()
foxpro2()
