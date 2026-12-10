"""Isolated model edit for ATS Corporation job paths."""
import re
from collections.abc import Callable

def classify_job_path(path: str) -> str:
    approved_prefixes = ["/job/", "/PA/job/", "/Comecer/job/"]

    if not any(path.startswith(prefix) for prefix in approved_prefixes):
        raise ValueError("Path must start with an approved prefix")

    matched_prefix = None
    for prefix in approved_prefixes:
        if path.startswith(prefix):
            matched_prefix = prefix
            break

    # After matching the approved prefix, accept one nonempty slash-delimited slug.
    # Keep its raw spelling, including percent escapes and underscores.
    remaining = path[len(matched_prefix):]
    remaining_parts = remaining.split("/")

    if len(remaining_parts) != 3:
        raise ValueError("Path structure invalid")

    slug_part = remaining_parts[0]
    digit_part = remaining_parts[1]
    trailing_part = remaining_parts[2]

    # Slug must be nonempty
    if not slug_part:
        raise ValueError("Slug must be nonempty")

    # Digits must be 4 to 24 ASCII decimal digits
    if not digit_part or not re.match(r"^[0-9]{4,24}$", digit_part):
        raise ValueError("Digits must be 4 to 24 ASCII decimal digits")

    # Path must end with a trailing slash
    if trailing_part != "":
        raise ValueError("Path must end with a trailing slash")

    # Digits must be 4 to 24 ASCII decimal digits
    if not digit_part or not re.match(r"^[0-9]{4,24}$", digit_part):
        raise ValueError("Digits must be 4 to 24 ASCII decimal digits")

    # Path must end with a trailing slash
    if trailing_part != "":
        raise ValueError("Path must end with a trailing slash")

    return digit_part
