"""Fetch and verify one original Microsoft Copilot trace shard."""

import argparse
import hashlib
from pathlib import Path
import shutil
import tarfile
import tempfile
from urllib.request import urlretrieve


ROOT = Path(__file__).resolve().parents[1]
RELEASE = "ghcp-coding-agent-2026"
MEMBER = "date=2026-06-06/shard-0000.jsonl.gz"
URL = (
    "https://github.com/Azure/AzurePublicDataset/releases/download/"
    f"{RELEASE}/date.2026-06-06.tar.gz"
)
SHA256 = "60c39f3898487fc6efadb5cbac10935fa485c911811854e113cf5b8e4c958db6"
OUTPUT = ROOT / "data" / "raw" / MEMBER


def extract_verified(archive: Path, destination: Path) -> None:
    # The archive is read sequentially; only the named shard is extracted.
    with tarfile.open(archive, "r|gz") as tar:
        for member in tar:
            if member.name == MEMBER and member.isfile():
                source = tar.extractfile(member)
                if source is None:
                    raise ValueError("Shard has no readable content")
                with source, destination.open("wb") as target:
                    shutil.copyfileobj(source, target)
                break
        else:
            raise ValueError(f"Missing archive member: {MEMBER}")

    if hashlib.sha256(destination.read_bytes()).hexdigest() != SHA256:
        raise ValueError("The extracted shard does not match the pinned SHA-256")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, help="Use an already downloaded release archive")
    args = parser.parse_args()
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    if OUTPUT.exists() and hashlib.sha256(OUTPUT.read_bytes()).hexdigest() == SHA256:
        print(f"Verified local sample: {OUTPUT}")
        return

    with tempfile.TemporaryDirectory(dir=OUTPUT.parent) as temporary:
        workspace = Path(temporary)
        archive = args.archive
        if archive is None:
            archive = workspace / "release.tar.gz"
            print(f"Downloading archive: {URL}")
            urlretrieve(URL, archive)
        extracted = workspace / "shard.jsonl.gz"
        extract_verified(archive, extracted)
        extracted.replace(OUTPUT)
    print(f"Verified and saved: {OUTPUT}")


if __name__ == "__main__":
    main()
