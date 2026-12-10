"""Exact identity policy shared by review queue intake and import."""


def identity_errors(row):
    reasons = []
    for field in ("job_key", "source_hash"):
        value = row.get(field)
        if value is None or value == "":
            reason = "missing"
        elif not isinstance(value, str):
            reason = "not_text"
        elif not value.strip():
            reason = "whitespace_only"
        else:
            continue
        reasons.append(f"{field}:{reason}")
    return reasons


def identity(row):
    if identity_errors(row):
        raise ValueError("Missing exact job_key + source_hash; never guess an identity")
    return row["job_key"], row["source_hash"]
