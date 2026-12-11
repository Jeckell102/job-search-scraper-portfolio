"""Scan the proposed Git publication tree, printing locations rather than values."""
from collections import Counter
from hashlib import sha256
from pathlib import Path
import argparse
import json
import re
import struct
import subprocess

ROOT = Path(__file__).resolve().parents[1]
PATTERNS = {
    "private-key": r"-----BEGIN (?:RSA |EC |OPENSSH |ENCRYPTED )?PRIVATE KEY-----",
    "google-api-key": r"AIza[A-Za-z0-9_-]{35}",
    "google-document-id": r"(?<!\w)1[A-Za-z0-9_-]{42,45}(?!\w)",
    "access-token": r"(?<!\w)(?:sk-(?:proj-)?[A-Za-z0-9_-]{20,}|gh[pousr]_[A-Za-z0-9]{20,}|AKIA[A-Z0-9]{16}|xox[baprs]-[A-Za-z0-9-]{15,}|ya29\.[A-Za-z0-9_-]{20,})",
    "private-user-path": r"(?<![A-Za-z0-9])/(?:home|Users)/[A-Za-z0-9._-]+/(?:[^\s'\"<>]+)",
    "private-network-address": r"\b(?:10\.(?:\d{1,3}\.){2}\d{1,3}|192\.168\.\d{1,3}\.\d{1,3}|172\.(?:1[6-9]|2\d|3[01])\.\d{1,3}\.\d{1,3})\b",
    "literal-named-secret": r"""(?ix)
       ["']?(?:x-algolia-api-key|api[_-]?key|client[_-]?secret|refresh[_-]?token|access[_-]?token)["']?
       \s*[:=]\s*["'][A-Za-z0-9_./+=-]{18,}["']""",
    "url-credential": r"https?://[^/\s:@]+:[^/\s@]+@[^/\s]+",
    "email": r"(?i)[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}",
    "original-internal-id": r"(?i)\bcomp[-_][0-9]{4}\b",
}
FORBIDDEN = re.compile(r"(?i)(?:^|/)(?:\.state|\.secrets|\.ssh|\.venv|credentials[^/]*|token[^/]*\.json|demo-output|__pycache__)(?:/|$)|\.(?:db|sqlite|sqlite3|log|jsonl|pem|key|p12|zip|tar|gz)$")
TEXT_SUFFIX = {".py", ".md", ".json", ".toml", ".txt", ".dot", ".svg", ".example", ".yml", ".yaml", ""}
MEDIA_SUFFIX = {".gif", ".webp", ".mp4"}
# Audit script contains the detector patterns by design. The scanner still
# checks every other source file, all nonignored new files and allowed binaries.
SELF = "scripts/audit_public.py"

def paths():
    names = subprocess.check_output(["git", "-C", str(ROOT), "ls-files", "-z", "--cached", "--others", "--exclude-standard"]).decode().split("\0")
    return sorted({name for name in names if name and (ROOT / name).is_file()})

def png_chunks(data):
    if not data.startswith(b"\x89PNG\r\n\x1a\n"):
        raise ValueError("not a PNG")
    pos = 8
    chunks = []
    while pos + 12 <= len(data):
        length = struct.unpack(">I", data[pos:pos+4])[0]
        kind = data[pos+4:pos+8].decode("ascii")
        if pos + length + 12 > len(data):
            raise ValueError("truncated PNG")
        chunks.append(kind)
        pos += length + 12
        if kind == "IEND":
            if pos != len(data):
                raise ValueError("trailing PNG content")
            return chunks
    raise ValueError("missing IEND")

def scan():
    findings = []
    manifest = []
    categories = Counter()
    for name in paths():
        p = ROOT / name
        if p.is_symlink() or FORBIDDEN.search(name):
            findings.append((name, 0, "forbidden-path-or-symlink"))
            continue
        data = p.read_bytes()
        manifest.append({"path": name, "sha256": sha256(data).hexdigest(), "bytes": len(data)})
        if p.suffix == ".png":
            try:
                chunks = png_chunks(data)
                if set(chunks) - {"IHDR", "IDAT", "IEND", "sRGB", "gAMA", "pHYs", "cHRM", "PLTE", "tRNS"}:
                    findings.append((name, 0, "unexpected-PNG-metadata"))
                categories["png"] += 1
            except ValueError:
                findings.append((name, 0, "invalid-PNG"))
            continue
        if p.suffix in MEDIA_SUFFIX:
            categories["media"] += 1
            continue
        if p.suffix not in TEXT_SUFFIX and name not in {".gitignore", ".env.example"}:
            findings.append((name, 0, "unexpected-file-type"))
            continue
        try:
            content = data.decode("utf-8")
        except UnicodeDecodeError:
            findings.append((name, 0, "non-text"))
            continue
        categories["text"] += 1
        if name == SELF:
            continue
        for number, line in enumerate(content.splitlines(), 1):
            for label, pattern in PATTERNS.items():
                for match in re.finditer(pattern, line):
                    value = match.group()
                    # Exact, deliberate negative test inputs; not credential configuration.
                    if name == "tests/test_ats.py" and label in {"email", "url-credential"} and "https://user:secret@jobs.lever.co/acme" in line:
                        categories["classified-fixture-matches"] += 1
                        continue
                    if name == "tests/test_discovery.py" and label in {"email", "url-credential"} and "https://user:secret@acme.example/x" in line:
                        categories["classified-fixture-matches"] += 1
                        continue
                    if name == "tests/test_discovery.py" and label == "private-network-address" and value == "10.0.0.1" and "test_private_and_mixed_dns_answers" in content:
                        categories["classified-fixture-matches"] += 1
                        continue
                    if label == "email" and value.casefold().endswith(("@example.com", "@example.org", "@example.test")):
                        continue
                    if label == "url-credential" and "example.com" in value:
                        continue
                    findings.append((name, number, label))
    return findings, manifest, categories

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--manifest", type=Path, help="Optional manifest of candidate files (write outside the Git tree)")
    args = parser.parse_args()
    findings, manifest, categories = scan()
    for name, line, label in findings:
        print(f"{name}:{line}: {label}")
    if args.manifest:
        args.manifest.write_text(json.dumps(manifest, indent=2) + "\n")
    print(f"Scanned {categories['text'] + categories['png'] + categories['media']} candidate files: {dict(categories)}; {len(findings)} findings.")
    return bool(findings)

if __name__ == "__main__":
    raise SystemExit(main())
