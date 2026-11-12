#!/usr/bin/env python3
"""Download checksum-pinned Java interoperability dependencies. No implicit test downloads."""
import hashlib
import os
from pathlib import Path
import tempfile
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
ARTIFACTS = (
    ("org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar",
     "7568b998572d256f0b7bc0afdc1b7a2588b8b08415c62ce314c864a6851ae9d9"),
    ("org/slf4j/slf4j-api/1.7.36/slf4j-api-1.7.36.jar",
     "d3ef575e3e4979678dc01bf1dcce51021493b4d11fb7f1be8ad982877c16a1c0"),
)


def prepare():
    directory = Path(os.environ.get("XKAFKA_INTEROP_DIR", ROOT / "target" / "interop"))
    directory.mkdir(parents=True, exist_ok=True)
    for artifact, expected in ARTIFACTS:
        destination = directory / artifact.rsplit("/", 1)[1]
        if destination.exists() and hashlib.sha256(destination.read_bytes()).hexdigest() == expected:
            print(f"verified {destination}")
            continue
        url = "https://repo.maven.apache.org/maven2/" + artifact
        with urllib.request.urlopen(url, timeout=60) as response:
            data = response.read()
        actual = hashlib.sha256(data).hexdigest()
        if actual != expected:
            raise RuntimeError(f"SHA-256 mismatch for {url}: expected {expected}, got {actual}")
        temporary = None
        try:
            with tempfile.NamedTemporaryFile(dir=directory, delete=False) as out:
                temporary = Path(out.name)
                out.write(data)
                out.flush()
                os.fsync(out.fileno())
            temporary.replace(destination)
        finally:
            if temporary is not None:
                temporary.unlink(missing_ok=True)
        print(f"downloaded and verified {destination}")


if __name__ == "__main__":
    prepare()
