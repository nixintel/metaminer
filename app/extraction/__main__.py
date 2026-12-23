"""
Extract metadata from local files and print one ExtractionResult JSON per line.

    python -m app.extraction [--pdf-mode on|off] FILE [FILE ...]

Needs only exiftool: no database, Redis or network. Exits 1 if any file failed.
"""
import argparse
import logging
import sys

from app.extraction import extract_file


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m app.extraction", description=__doc__.split("\n\n")[0])
    parser.add_argument("files", nargs="+")
    parser.add_argument("--pdf-mode", choices=["on", "off"], default=None,
                        help="default: PDF_MODE_ENABLED")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.WARNING, stream=sys.stderr)

    pdf_mode = None if args.pdf_mode is None else args.pdf_mode == "on"
    failed = False
    for name in args.files:
        try:
            print(extract_file(name, pdf_mode=pdf_mode).model_dump_json(), flush=True)
        except Exception as e:
            print(f"{name}: {e}", file=sys.stderr)
            failed = True
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
