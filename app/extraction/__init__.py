"""
Metadata extraction that agents can run.

Everything in this package works on local files and needs no database, Redis or
Celery, and imports none of the rest of the app (tests/unit/test_extraction_boundary.py
enforces this). The central service saves results with
app.services.metadata_service.ingest_result.
"""
from app.extraction.extract import extract_file
from app.extraction.models import SCHEMA_VERSION, ExtractionResult, MetadataVariant

__all__ = ["extract_file", "ExtractionResult", "MetadataVariant", "SCHEMA_VERSION"]
