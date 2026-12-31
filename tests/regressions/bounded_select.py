"""Run with python3 tests/regressions/bounded_select.py ./zig-out/bin/csvql."""
import csv
import io
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def encode(rows, order):
    stream = io.StringIO(newline="")
    writer = csv.writer(stream, lineterminator="\n")
    writer.writerows([row[i] for i in order] for row in rows)
    return stream.getvalue().encode()


def check(exe, path, rows):
    path.write_bytes(encode(rows, [0, 1, 2])[:-1])  # EOF without newline
    expected = encode(rows, [1, 0, 2])
    for workers in (1, 6, 8):
        output = subprocess.check_output(
            [exe, "--threads", str(workers), f"SELECT txt,id,tail FROM '{path}'"],
            env=dict(os.environ, LAB_MODE="2", LAB_KIB="512"),
            timeout=60,
        )
        assert output == expected, (workers, len(output), len(expected))


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "records.csv"
        header = ["id", "txt", "tail"]
        check(sys.argv[1], path, [header] + [
            [str(i), "A" * ((i * 137) % 1000) + '\n"quoted",\r\nB', ""]
            for i in range(14000)
        ])
        check(sys.argv[1], path, [
            header, ["1", "x" * 720000, "001"],
            ["2", 'a,b"c\r\nd' * 250000, "002"], ["3", "last", "003"],
        ])
