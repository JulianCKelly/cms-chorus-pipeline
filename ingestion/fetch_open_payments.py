"""
CMS Open Payments — bulk download for Program Year 2023.

Downloads the full Program Year ZIP from CMS (~874MB), extracts the
General Payments CSV, and lands it locally for downstream upload to S3.

Production pattern: bulk file ingestion is the right tool for full-year
loads. The Socrata-style API exists for ad-hoc queries, not full pulls.

Run:
    python ingestion/fetch_open_payments.py
"""
from __future__ import annotations

import hashlib
import logging
import os
import shutil
import sys
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

import requests

# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

PROGRAM_YEAR = 2023

# CMS publishes the full program-year ZIP at a stable path. The dataset page
# lists this as "2023 Program Year (ZIP) (874MB)".
CMS_BULK_ZIP_URL = (
    "https://download.cms.gov/openpayments/PGYR2023_P01302025_01212025.zip"
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw" / f"open_payments_{PROGRAM_YEAR}"
ZIP_PATH = RAW_DIR / f"open_payments_{PROGRAM_YEAR}.zip"
EXTRACT_DIR = RAW_DIR / "extracted"

# CMS includes multiple files in the ZIP; we want General Payments specifically.
GENERAL_PAYMENTS_FILENAME_HINT = "OP_DTL_GNRL_PGYR2023"

CHUNK_SIZE = 1024 * 1024  # 1 MB streaming chunks

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-7s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("fetch_open_payments")


# ---------------------------------------------------------------------------
# Result type
# ---------------------------------------------------------------------------


@dataclass
class IngestionResult:
    """Metadata about what was downloaded. Will be logged to RAW.INGESTION_LOG."""

    zip_path: Path
    zip_bytes: int
    zip_sha256: str
    extracted_csv_path: Path
    extracted_csv_bytes: int


# ---------------------------------------------------------------------------
# Steps
# ---------------------------------------------------------------------------


def _stream_download(url: str, dest: Path) -> tuple[int, str]:
    """Stream a remote file to disk, computing SHA-256 on the fly.

    Returns (bytes_written, sha256_hex).
    """
    dest.parent.mkdir(parents=True, exist_ok=True)
    sha = hashlib.sha256()
    bytes_written = 0

    with requests.get(url, stream=True, timeout=(10, 300)) as resp:
        resp.raise_for_status()
        total = int(resp.headers.get("Content-Length", 0))
        log.info(
            "Downloading %s (%.1f MB) -> %s",
            url,
            total / 1_048_576 if total else 0,
            dest,
        )

        with dest.open("wb") as f:
            for chunk in resp.iter_content(chunk_size=CHUNK_SIZE):
                if not chunk:
                    continue
                f.write(chunk)
                sha.update(chunk)
                bytes_written += len(chunk)
                if total and bytes_written % (50 * CHUNK_SIZE) == 0:
                    pct = bytes_written / total * 100
                    log.info("  %.0f%% (%.1f MB)", pct, bytes_written / 1_048_576)

    log.info("Download complete: %.1f MB", bytes_written / 1_048_576)
    return bytes_written, sha.hexdigest()


def _find_general_payments_member(zf: zipfile.ZipFile) -> str:
    """Locate the General Payments CSV inside the program-year ZIP."""
    candidates = [
        n for n in zf.namelist()
        if GENERAL_PAYMENTS_FILENAME_HINT in n and n.lower().endswith(".csv")
    ]
    if not candidates:
        raise FileNotFoundError(
            f"No General Payments CSV found in ZIP. "
            f"Looked for files containing '{GENERAL_PAYMENTS_FILENAME_HINT}'. "
            f"Members present: {zf.namelist()}"
        )
    # CMS sometimes ships multiple parts; take the largest.
    candidates.sort(key=lambda n: zf.getinfo(n).file_size, reverse=True)
    return candidates[0]


def _extract_general_payments(zip_path: Path, extract_dir: Path) -> Path:
    """Extract the General Payments CSV from the program-year ZIP."""
    extract_dir.mkdir(parents=True, exist_ok=True)

    with zipfile.ZipFile(zip_path) as zf:
        member = _find_general_payments_member(zf)
        log.info("Extracting %s", member)
        zf.extract(member, path=extract_dir)

    extracted_path = extract_dir / member
    log.info(
        "Extracted: %s (%.1f MB)",
        extracted_path,
        extracted_path.stat().st_size / 1_048_576,
    )
    return extracted_path


# ---------------------------------------------------------------------------
# Orchestration
# ---------------------------------------------------------------------------


def fetch(force: bool = False) -> IngestionResult:
    """Download + extract the 2023 General Payments CSV.

    Idempotent: skips download if the ZIP already exists and `force=False`.
    """
    if ZIP_PATH.exists() and not force:
        log.info("ZIP already present at %s — skipping download (use force=True to re-download)", ZIP_PATH)
        zip_bytes = ZIP_PATH.stat().st_size
        sha = hashlib.sha256()
        with ZIP_PATH.open("rb") as f:
            for chunk in iter(lambda: f.read(CHUNK_SIZE), b""):
                sha.update(chunk)
        zip_sha256 = sha.hexdigest()
    else:
        zip_bytes, zip_sha256 = _stream_download(CMS_BULK_ZIP_URL, ZIP_PATH)

    extracted_csv = _extract_general_payments(ZIP_PATH, EXTRACT_DIR)

    result = IngestionResult(
        zip_path=ZIP_PATH,
        zip_bytes=zip_bytes,
        zip_sha256=zip_sha256,
        extracted_csv_path=extracted_csv,
        extracted_csv_bytes=extracted_csv.stat().st_size,
    )

    log.info("=" * 60)
    log.info("Ingestion summary")
    log.info("  ZIP:           %s", result.zip_path)
    log.info("  ZIP size:      %.1f MB", result.zip_bytes / 1_048_576)
    log.info("  ZIP sha256:    %s", result.zip_sha256)
    log.info("  CSV:           %s", result.extracted_csv_path)
    log.info("  CSV size:      %.1f MB", result.extracted_csv_bytes / 1_048_576)
    log.info("=" * 60)

    return result


if __name__ == "__main__":
    force = "--force" in sys.argv
    fetch(force=force)