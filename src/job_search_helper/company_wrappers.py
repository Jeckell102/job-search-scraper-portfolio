"""Discover an admitted independent company wrapper without editing dispatch.

This is a source identity and compatibility contract, not a release gate or
sandbox.  Only the native release mechanism admits reviewed source; this
loader resolves a fixed company filename and validates its literal declaration
before executing those already-admitted bytes. Legacy modules without the
declaration retain their existing routing.
"""
from __future__ import annotations

import ast
import hashlib
import json
from pathlib import Path
import re
import types
from urllib.parse import urlsplit

from .wrapper_api import WrapperContext, WrapperFetchError, WrapperResult

PACKAGE = "src/job_search_helper"
DECLARATION_SCHEMA = "company-wrapper-v1"
DEPENDENCY_SCHEMA = "company-wrapper-dependencies-v1"
MAX_WRAPPER_BYTES = 256 * 1024
MAX_WRAPPER_FETCHES = 128
MAX_HTML_BYTES = 2 * 1024 * 1024
STATUSES = {"complete", "partial", "blocked", "failed", "unsupported"}
_ALLOWED_MODULE_IMPORTS = {
    "__future__", "collections", "dataclasses", "datetime", "decimal", "enum",
    "functools", "hashlib", "html", "html.parser", "itertools", "json", "math",
    "re", "statistics", "typing", "unicodedata", "urllib.parse",
}


def wrapper_path(company_id: str) -> str:
    if not isinstance(company_id, str) or not re.fullmatch(r"COMP-[0-9]{4,10}", company_id):
        raise ValueError("Independent wrapper requires an exact company ID.")
    return f"{PACKAGE}/company_{company_id.lower().replace('-', '_')}.py"


def _root() -> Path:
    return Path(__file__).resolve().parents[2]


def _source(root: Path, relative: str, *, optional=False) -> bytes | None:
    root = Path(root).resolve(strict=True)
    path = root / relative
    if path.is_symlink() or any(p.is_symlink() for p in (root / "src", root / PACKAGE)):
        raise ValueError("Independent wrapper source must not be a symlink.")
    if not path.exists() and optional:
        return None
    if not path.is_file() or path.stat().st_size > MAX_WRAPPER_BYTES:
        # Shared scraper files currently fit this bound as well.
        raise ValueError("Independent wrapper source missing or too large.")
    return path.read_bytes()


def _module_declaration(raw: bytes, company_id: str) -> tuple[dict | None, ast.Module]:
    tree = ast.parse(raw)
    assignments = []
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
                isinstance(target, ast.Name) and target.id == "WRAPPER" for target in node.targets):
            if len(node.targets) != 1:
                raise ValueError("Independent wrapper declaration must have one target.")
            assignments.append(node.value)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.target.id == "WRAPPER":
            assignments.append(node.value)
    if not assignments:
        return None, tree
    if len(assignments) != 1:
        raise ValueError("Independent wrapper declaration is ambiguous.")
    value = ast.literal_eval(assignments[0])
    if (type(value) is not dict
            or set(value) != {"schema", "company_id", "company", "source", "ats", "public_hosts"}
            or value["schema"] != DECLARATION_SCHEMA or value["company_id"] != company_id
            or any(not isinstance(value[k], str) or not value[k] or value[k] != value[k].strip()
                   for k in ("company", "source", "ats"))
            or len(value["company"]) > 200 or len(value["source"]) > 4096 or len(value["ats"]) > 200):
        raise ValueError("Independent wrapper declaration has invalid source identity.")
    hosts = value["public_hosts"]
    if (type(hosts) is not list or not 1 <= len(hosts) <= 8
            or any(not isinstance(h, str)
                   or not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]*[a-z0-9])?)+", h)
                   for h in hosts)
            or len(hosts) != len(set(hosts))):
        raise ValueError("Independent wrapper declaration has invalid exact host scope.")
    _scoped_url(value["source"], hosts)
    # The v1 contract has a fixed dependency set: the public API plus standard
    # library parsing. A different local/provider dependency is a contract
    # change, not an unmeasured runtime import.
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            if any(alias.name not in _ALLOWED_MODULE_IMPORTS for alias in node.names):
                raise ValueError("Independent wrapper imports an unbound dependency.")
        elif isinstance(node, ast.ImportFrom):
            if node.level == 1 and node.module == "wrapper_api":
                if any(alias.name not in {"WrapperContext", "WrapperFetchError", "WrapperResult"}
                       for alias in node.names):
                    raise ValueError("Independent wrapper imports an unbound API symbol.")
            elif node.level or node.module not in _ALLOWED_MODULE_IMPORTS or any(a.name == "*" for a in node.names):
                raise ValueError("Independent wrapper imports an unbound dependency.")
    if not any(isinstance(n, ast.FunctionDef) and n.name == "fetch_wrapper" for n in tree.body):
        raise ValueError("Independent wrapper must define fetch_wrapper(context).")
    return value, tree


def _scoped_url(url, hosts) -> str:
    if (not isinstance(url, str) or not url or len(url) > 4096 or url != url.strip()
            or any(ord(c) <= 32 or ord(c) == 127 for c in url) or "\\" in url):
        raise ValueError("Independent wrapper requires an exact public HTTPS URL.")
    parsed = urlsplit(url)
    if (parsed.scheme != "https" or parsed.hostname not in hosts
            or parsed.username is not None or parsed.password is not None
            or parsed.port not in (None, 443) or parsed.fragment):
        raise ValueError("Independent wrapper URL is outside its approved host scope.")
    return url


def read_declaration(root, company_id) -> dict | None:
    raw = _source(Path(root), wrapper_path(company_id), optional=True)
    return None if raw is None else _module_declaration(raw, company_id)[0]


def _matches(declaration, *, company, source, ats):
    return (isinstance(ats, str) and declaration["company"] == company
            and declaration["source"] == source
            and declaration["ats"].strip().casefold() == ats.strip().casefold())


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _json_sha(value) -> str:
    return _sha(json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode())


def _symbol_records(raw: bytes):
    """Top-level definition index; fingerprints exclude comments/locations."""
    definitions = {}
    for node in ast.parse(raw).body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            definitions[node.name] = (node, None)
        elif isinstance(node, (ast.Assign, ast.AnnAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            for target in targets:
                if isinstance(target, ast.Name):
                    definitions[target.id] = (node, None)
        elif isinstance(node, (ast.Import, ast.ImportFrom)):
            for alias in node.names:
                name = alias.asname or alias.name.split(".")[0]
                # Bind only the selected import alias rather than unrelated
                # names written on the same import line.
                if isinstance(node, ast.ImportFrom):
                    ref = ast.ImportFrom(module=node.module, level=node.level, names=[alias])
                    local = (node.module, alias.name) if node.level == 1 else None
                else:
                    ref = ast.Import(names=[alias])
                    local = None
                definitions[name] = (ref, local)
    return definitions


def _browser_entry_dependencies(root: Path, company_id: str) -> dict[str, str]:
    """Bind the actual wrapper entry before the unreachable browser branches.

    Narrowing is valid only for the reviewed exact control flow: invocation
    (including the progress path), immediate denial return, and the outer
    wrapper's source normalization and return. Any structural change to that
    entry holds compatibility pending review; it cannot silently omit newly
    reachable code. Subsequent unrelated provider branches remain independent.
    """
    relative = f"{PACKAGE}/browser_scraper.py"
    entry, _ = _symbol_records(_source(root, relative)).get("with_browser_fallback", (None, None))
    expected = ast.parse("""
def with_browser_fallback(fetcher):
    def fetch_resolved(ats: str, careers_url: str, company_id: str, company: str, progress_factory=None):
        progress_fetcher = getattr(fetcher, 'fetch_with_progress', None)
        if progress_factory is not None and progress_fetcher is not None:
            result = progress_fetcher(ats, careers_url, company_id, company, progress_factory=progress_factory)
        else:
            result = fetcher(ats, careers_url, company_id, company)
        if not result.browser_fallback_allowed:
            return result
    def wrapped(ats: str, careers_url: str, company_id: str, company: str, *, progress_factory=None):
        from .company_sources import repair_source
        ats, careers_url, note = repair_source(ats, careers_url, company_id, company)
        result = fetch_resolved(ats, careers_url, company_id, company, progress_factory)
        if note:
            result.reason = note + result.reason
        return result
    wrapped.fetch_with_progress = wrapped
    return wrapped
""").body[0]
    if (not isinstance(entry, ast.FunctionDef) or len(entry.body) != 4
            or not isinstance(entry.body[0], ast.FunctionDef)):
        raise ValueError("Independent browser entry changed; review and retest required.")
    entry.body[0].body = entry.body[0].body[:3]
    measured = ast.dump(entry, include_attributes=False)
    if measured != ast.dump(expected, include_attributes=False):
        raise ValueError("Independent browser entry changed; review and retest required.")

    # The outer wrapper invokes repair_source before the dispatcher. Bind its
    # reviewed implementation and only this company's actual registry entry.
    # Read literal registry construction statically, never execute candidate
    # source, and hold if a new construction form can affect the selection.
    source_relative = f"{PACKAGE}/company_sources.py"
    registry = None
    repair_digest = None
    for node in ast.parse(_source(root, source_relative)).body:
        if (isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant)
                and isinstance(node.value.value, str)):
            continue
        if isinstance(node, ast.FunctionDef) and node.name == "repair_source" and repair_digest is None:
            repair_digest = _sha(ast.dump(node, include_attributes=False).encode())
            continue
        if isinstance(node, ast.Assign) and len(node.targets) == 1:
            target = node.targets[0]
            if isinstance(target, ast.Name) and target.id == "REPAIRS" and registry is None:
                registry = ast.literal_eval(node.value)
                if type(registry) is dict:
                    continue
            if (type(registry) is dict and isinstance(target, ast.Subscript)
                    and isinstance(target.value, ast.Subscript)
                    and isinstance(target.value.value, ast.Name)
                    and target.value.value.id == "REPAIRS"):
                key = ast.literal_eval(target.value.slice)
                field = ast.literal_eval(target.slice)
                registry[key][field] = ast.literal_eval(node.value)
                continue
        if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call):
            call = node.value
            if (type(registry) is dict and isinstance(call.func, ast.Attribute)
                    and isinstance(call.func.value, ast.Name) and call.func.value.id == "REPAIRS"
                    and call.func.attr == "update" and len(call.args) == 1 and not call.keywords):
                values = ast.literal_eval(call.args[0])
                if type(values) is dict:
                    registry.update(values)
                    continue
        raise ValueError("Independent source normalization construction changed; review and retest required.")
    if (type(registry) is not dict or repair_digest !=
            "e0a6b9853443a2ab387f510d4b1d7257bb152d6bae99f3984a437913008db380"):
        raise ValueError("Independent source normalization changed; review and retest required.")
    return {
        f"{relative}::with_browser_fallback_independent_entry": _sha(measured.encode()),
        f"{source_relative}::repair_source": repair_digest,
        f"{source_relative}::REPAIRS[{company_id}]": _json_sha(registry.get(company_id)),
    }


def _shared_dependencies(root: Path, company_id: str) -> dict[str, str]:
    """Conservative closure over actual public reader/entry definitions.

    Unrelated provider branches in ats.py and listing recognizers in
    discovery.py are deliberately not included. Selected definitions, imports
    and their referenced current module globals are included recursively.
    """
    records = {}
    indices = {}
    active = set()
    # The scoped HTML reader creates only untyped FetchError instances. Bind
    # the constructor and its actual no-envelope branch, not the unrelated
    # provider-specific validators which the branch never calls. A later
    # transport/constructor change invalidates this proof and is measured
    # conservatively through the full dependency closure.
    ats_index = _symbol_records(_source(root, f"{PACKAGE}/ats.py"))
    discovery_index = _symbol_records(_source(root, f"{PACKAGE}/discovery.py"))
    expected_fetch_error = ast.parse("""
class FetchError(Exception):
    def __init__(self, status: str, reason: str, *, outcome_failure=None, verified_discovery_gap=False):
        super().__init__(reason)
        self.status = status
        self.reason = reason
        self.outcome_failure = (validate_outcome_failure(outcome_failure)
                                if outcome_failure is not None else None)
        self.verified_discovery_gap = verified_discovery_gap is True
""").body[0]
    untyped_reader = (
        ast.dump(ats_index["FetchError"][0], include_attributes=False)
        == ast.dump(expected_fetch_error, include_attributes=False)
        and all(len(call.args) == 2 and not call.keywords
                for symbol in ("CareersTransport", "public_careers_url", "_public_addresses")
                for call in ast.walk(discovery_index[symbol][0])
                if isinstance(call, ast.Call) and isinstance(call.func, ast.Name)
                and call.func.id == "FetchError")
    )
    indices.update(ats=ats_index, discovery=discovery_index)

    def visit(module, name):
        relative = f"{PACKAGE}/{module}.py"
        key = f"{relative}::{name}"
        if key in records or key in active:
            return
        if module not in indices:
            indices[module] = _symbol_records(_source(root, relative))
        definitions = indices[module]
        if name not in definitions:
            raise ValueError(f"Independent wrapper dependency is missing: {key}")
        node, local = definitions[name]
        active.add(key)
        records[key] = _sha(ast.dump(node, include_attributes=False).encode())
        if local:
            visit(*local)
        else:
            # Loads may include shadowed local names; binding such an existing
            # global is conservative rather than risking an unmeasured helper.
            for ref in ast.walk(node):
                if isinstance(ref, ast.Name) and isinstance(ref.ctx, ast.Load) and ref.id in definitions:
                    # The legacy fallback is never reached by an admitted
                    # declaration; it has its own release and tests.
                    if (module == "ats" and name == "fetch_inventory" and ref.id == "_fetch_inventory"):
                        continue
                    if not (untyped_reader and module == "ats" and name == "FetchError"
                            and ref.id in {"outcome_failure", "validate_outcome_failure"}):
                        visit(module, ref.id)
                # A new local import inside a selected implementation is a
                # dependency too. Entry fallback imports are intentionally not
                # included because approved wrappers never reach that branch;
                # the entire small entry definition itself is still bound.
                elif isinstance(ref, ast.ImportFrom) and ref.level == 1:
                    for alias in ref.names:
                        if (module == "ats" and name == "fetch_inventory"
                                and ((ref.module,alias.name) in {
                                    ("company_sources","repair_source"),
                                    ("company_wrappers","dispatch")})):
                            continue
                        if ref.module is None or alias.name == "*":
                            raise ValueError("Independent dependency has an unbound relative import.")
                        visit(ref.module, alias.name)
        active.remove(key)

    for module, name in (
        ("ats", "fetch_inventory"), ("ats", "Inventory"), ("ats", "HTTPResponse"),
        ("ats", "_challenge"), ("ats", "FetchError"),
        ("discovery", "CareersTransport"), ("discovery", "public_careers_url"),
    ):
        visit(module, name)
    for file in ("company_wrappers.py", "wrapper_api.py"):
        relative = f"{PACKAGE}/{file}"
        records[relative] = _sha(_source(root, relative))
    if company_id == "COMP-73690":
        relative = f"{PACKAGE}/tk_public_reader.py"
        records[relative] = _sha(_source(root, relative))
    try:
        records.update(_browser_entry_dependencies(root, company_id))
    except (KeyError, TypeError, SyntaxError) as exc:
        raise ValueError("Independent browser entry or source normalization changed; review and retest required.") from exc
    return dict(sorted(records.items()))


def dependency_identity(root, company_id, *, company, source, ats) -> dict:
    root = Path(root)
    raw = _source(root, wrapper_path(company_id))
    declaration, _ = _module_declaration(raw, company_id)
    if declaration is None or not _matches(declaration, company=company, source=source, ats=ats):
        raise ValueError("Independent wrapper declaration does not match the current company/source.")
    result = {
        "schema": DEPENDENCY_SCHEMA, "declaration": declaration,
        "module_sha256": _sha(raw), "dependency_sha256": _shared_dependencies(root, company_id),
    }
    return {**result, "digest": _json_sha(result)}


def _hold(reason, status="unsupported"):
    return WrapperResult(status=status, reason=reason)


def _reader(declaration, transport):
    from .ats import FetchError, HTTPResponse, _challenge
    from .discovery import CareersTransport, public_careers_url

    client = transport if transport is not None else CareersTransport(deny_before_body=True)
    requests = 0

    def read(url):
        nonlocal requests
        try:
            _scoped_url(url, declaration["public_hosts"])
            if public_careers_url(url) != url:
                raise ValueError("Source URL changed during validation.")
        except (ValueError, FetchError):
            raise WrapperFetchError("unsupported", "Independent wrapper attempted an out-of-scope URL.") from None
        requests += 1
        if requests > MAX_WRAPPER_FETCHES:
            raise WrapperFetchError("partial", "Independent wrapper reached its public request bound.")
        try:
            response = client.get(url)
        except FetchError as exc:
            raise WrapperFetchError(exc.status, exc.reason) from None
        if not isinstance(response, HTTPResponse) or not isinstance(response.body, bytes):
            raise WrapperFetchError("failed", "Independent wrapper received an invalid public response.")
        if response.status in (401, 403, 429) or _challenge(response, expect_html=True):
            raise WrapperFetchError("blocked", "Official careers source denied access or requires human verification.")
        if not 200 <= response.status < 300:
            raise WrapperFetchError("partial", "Official careers source returned a non-success response; redirects are not followed.")
        if len(response.body) > MAX_HTML_BYTES:
            raise WrapperFetchError("partial", "Official careers source exceeded the HTML size bound.")
        content_type = next((str(v).casefold() for k, v in response.headers.items()
                             if str(k).casefold() == "content-type"), "")
        if not any(t in content_type for t in ("text/html", "application/xhtml+xml")):
            raise WrapperFetchError("partial", "Official careers source did not return HTML.")
        return response.body.decode("utf-8", "replace")

    return read


def _validate_result(result, declaration):
    if type(result) is not WrapperResult or result.status not in STATUSES or type(result.jobs) is not list:
        return _hold("Independent wrapper returned an invalid inventory.", "failed")
    if not isinstance(result.reason, str) or len(result.jobs) > 10_000:
        return _hold("Independent wrapper returned an invalid inventory.", "failed")
    # v1 requires positive, source-backed inventory; empty completeness
    # needs a separate provider-specific verified-zero contract.
    if result.verified_zero is not None or (result.status == "complete" and not result.jobs):
        return _hold("Independent wrapper did not prove a nonempty inventory.", "partial")
    identities = set()
    urls = set()
    try:
        for job in result.jobs:
            if (type(job) is not dict
                    or job.get("company_id") != declaration["company_id"]
                    or job.get("company") != declaration["company"]
                    or not isinstance(job.get("ats"), str)
                    or job["ats"].strip().casefold() != declaration["ats"].casefold()
                    or any(not isinstance(job.get(k), str) or not job[k].strip()
                           for k in ("posting_id", "url", "title", "description"))):
                raise ValueError
            _scoped_url(job["url"], declaration["public_hosts"])
            if job["posting_id"] in identities or job["url"] in urls:
                raise ValueError
            identities.add(job["posting_id"])
            urls.add(job["url"])
    except ValueError:
        return _hold("Independent wrapper returned duplicate or mismatched posting identity.", "partial")
    return result


def dispatch(company_id, company, source, ats, transport=None) -> WrapperResult | None:
    """None preserves legacy routing; any declared mismatch holds closed."""
    try:
        path = wrapper_path(company_id)
    except ValueError:
        return None  # existing non-COMP fixture and legacy identity
    try:
        root = _root()
        raw = _source(root, path, optional=True)
        if raw is None:
            return None
        declaration, tree = _module_declaration(raw, company_id)
        if declaration is None:
            return None
        if not _matches(declaration, company=company, source=source, ats=ats):
            return _hold("Independent wrapper approval does not match the configured company/source.")
        # Compile the exact checked bytes, not a stale cached .pyc or another
        # sys.path module. The fixed package context supports relative API
        # import; no module name is accepted from user data.
        name = __package__ + "." + Path(path).stem
        module = types.ModuleType(name)
        module.__package__ = __package__
        module.__file__ = str(root / path)
        exec(compile(tree, module.__file__, "exec", dont_inherit=True), module.__dict__)
        if module.WRAPPER != declaration or not callable(module.fetch_wrapper):
            return _hold("Independent wrapper declaration changed during load.", "failed")
        if company_id == "COMP-73690":
            from .tk_public_reader import build_context
            context = build_context(company_id, company, source, ats, transport)
        else:
            context = WrapperContext(company_id, company, source, ats, _reader(declaration, transport))
        result = module.fetch_wrapper(context)
        return _validate_result(result, declaration)
    except WrapperFetchError as exc:
        return _hold(exc.reason, exc.status if exc.status in STATUSES else "failed")
    except (ValueError, OSError, SyntaxError, ImportError, TypeError, AttributeError):
        return _hold("Independent wrapper source or declaration failed validation.", "failed")
