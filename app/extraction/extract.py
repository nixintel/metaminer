"""Turn a file on disk into an ExtractionResult. No database, no network."""
import logging
from pathlib import Path

from app.extraction.exiftool import extract_metadata, get_exiftool_version
from app.extraction.files import sha256_file
from app.extraction.models import ExtractionResult, MetadataVariant
from app.extraction.pdf import extract_pdf_both_variants, is_pdf
from app.extraction.settings import get_settings

logger = logging.getLogger("metaminer.extraction")


def extract_file(
    path: str | Path,
    pdf_mode: bool | None = None,
    sha256: str | None = None,
) -> ExtractionResult:
    """Hash a file and read its metadata with exiftool.

    pdf_mode: None uses PDF_MODE_ENABLED. When on, a PDF gets an "original" variant
    and, if it has incremental updates to strip, a "rollback" variant.
    sha256: pass it if the caller already hashed the file, to skip a second read.

    Blocking: call it in a thread from async code. Raises FileNotFoundError, or
    ExiftoolError if exiftool can't read the file.
    """
    path = Path(path)
    if not path.is_file():
        raise FileNotFoundError(f"File not found: {path}")

    file_hash = sha256 or sha256_file(path)
    file_size = path.stat().st_size
    use_pdf_mode = pdf_mode if pdf_mode is not None else get_settings().PDF_MODE_ENABLED

    if use_pdf_mode and is_pdf(path):
        logger.info("PDF detected | file=%s | extracting original + rollback variants", path.name)
        original_meta, rollback_meta = extract_pdf_both_variants(path)
        variants = [MetadataVariant(variant="original", metadata=original_meta)]
        if rollback_meta:
            variants.append(MetadataVariant(variant="rollback", metadata=rollback_meta))
        else:
            logger.info(
                "No rollback variant (no incremental update layers or structural issue) | file=%s",
                path.name,
            )
    else:
        logger.info("Running exiftool extraction | file=%s | pdf_mode_enabled=%s",
                    path.name, use_pdf_mode)
        variants = [MetadataVariant(variant=None, metadata=extract_metadata(path))]

    return ExtractionResult(
        file_name=path.name,
        file_size=file_size,
        sha256=file_hash,
        exiftool_version=get_exiftool_version(),
        variants=variants,
    )
