import argparse
import csv
import hashlib
import io
from pathlib import Path
from tempfile import NamedTemporaryFile
from urllib.request import urlopen


SOURCE_URL = "https://choosme.com/donnees/barometre-noel-2026/references.csv"
EXPECTED_HASH = "2f3fe7c505cbed4e3e8df45cb318a13c25920abcbd56f0fc7994e897051c2958"
DEFAULT_OUTPUT = Path(__file__).resolve().parents[1] / "data" / "raw" / "chooseme_2026-11-30.csv"


def verify_snapshot(data):
    digest = hashlib.sha256(data).hexdigest()
    if digest != EXPECTED_HASH:
        raise ValueError("L’empreinte du fichier diffère de celle du relevé vérifié, fichier ignoré.")

    rows = csv.reader(io.StringIO(data.decode("utf-8-sig")), delimiter=";")
    next(rows)
    return sum(bool(row) for row in rows), digest


def main():
    parser = argparse.ArgumentParser(description="Télécharge le CSV figé du baromètre ChooseMe.")
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT, help="Fichier CSV à conserver")
    destination = parser.parse_args().output

    try:
        if destination.exists():
            count, digest = verify_snapshot(destination.read_bytes())
        else:
            with urlopen(SOURCE_URL, timeout=30) as response:
                data = response.read(1_000_001)
            count, digest = verify_snapshot(data)
            destination.parent.mkdir(parents=True, exist_ok=True)
            with NamedTemporaryFile(dir=destination.parent, delete=False) as staging:
                snapshot = Path(staging.name)
            try:
                snapshot.write_bytes(data)
                snapshot.replace(destination)
            finally:
                snapshot.unlink(missing_ok=True)
    except (OSError, ValueError) as exc:
        parser.exit(1, f"Impossible de préparer le CSV. {exc}\n")

    print(f"{destination} | {count} lignes | SHA-256 {digest}")


if __name__ == "__main__":
    main()
