"""Admitted application entry point for one owner-qualified repair delivery."""
import argparse
from contextlib import ExitStack, closing, contextmanager
from hashlib import sha256
import os
from pathlib import Path
import re

from . import cli, private_file_custody as private
from .company_events import source_revision
from .company_repair_delivery import SCHEMA, deliver_verified_repair_jobs, open_verified_repair_jobs
from .engine import Engine, State
from .inbox import InventoryInbox
from .integration_release import assert_active_release_binding
from .qualification_evidence import binding_evidence_allowed
from .release_qualification import _FIELDS as QUALIFICATION_FIELDS, _SCHEMA as QUALIFICATION_SCHEMA
from .retained_work_runner import assert_normal_lifecycle_not_held
from .sheet_profile import COMPACT_PROFILE, COMPACT_SCHEMAS
from .sheets_sync import SheetsSynchronizer
from .sqlite_repository import SQLiteRepository

COMMAND = "publish-repair-delivery"
SCOPE_ENV = "WRAPPER_REPAIR_DELIVERY_SCOPE_SHA256"
SCOPE_SCHEMA = "verified-repair-delivery-scope-v1"
LOCATOR_SCHEMA = "verified-repair-delivery-locator-v1"
SCOPE = "repair-delivery-scope.json"
DIRECTORY = "ordinary-wrapper-auto-qualification"
ARTIFACTS = "verified-repair-jobs"
JOURNAL = "writer-delivery.sqlite3"


def _sha(value):
    return isinstance(value, str) and re.fullmatch(r"[a-f0-9]{64}", value) is not None


@contextmanager
def _owner(state_root, release_id, locator_sha256, workbook_id):
    configured = os.environ.get(SCOPE_ENV)
    if not _sha(configured):
        raise ValueError("Repair publication requires an enabled, owner-pinned delivery scope.")
    if not re.fullmatch(r"REL-[a-f0-9]{24}", release_id) or not _sha(locator_sha256):
        raise ValueError("One exact repair release and locator digest are required.")
    root = state_root / DIRECTORY
    descriptor = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        identity = private.directory(os.fstat(descriptor))
        stamps = {}

        def read(name, digest, limit):
            raw, _, stamp = private.read_file(descriptor, name, limit)
            if sha256(raw).hexdigest() != digest:
                raise ValueError("Repair publication approval, locator, or qualification digest differs.")
            stamps[name] = stamp
            return private.decode(raw)

        scope = read(SCOPE, configured, 4096)
        locator = read(release_id + ".repair-delivery.json", locator_sha256, 8192)
        if (set(locator) != {"schema", "binding", "artifact_sha256", "scope_sha256"}
                or locator["schema"] != LOCATOR_SCHEMA or locator["scope_sha256"] != configured):
            raise ValueError("Repair delivery locator is invalid or belongs to a different approved scope.")
        binding = locator["binding"]
        required = {"schema", "case_id", "attempt_id", "company_id", "source_revision", "candidate_sha256",
                    "qualification_sha256", "capture_sha256", "workbook_id"}
        if (not isinstance(binding, dict) or set(binding) != required or binding["schema"] != SCHEMA
                or not all(isinstance(binding[k], str) and 0 < len(binding[k]) <= 128
                           for k in ("case_id", "attempt_id", "company_id", "workbook_id"))
                or not all(_sha(binding[k]) for k in ("source_revision", "candidate_sha256",
                                                     "qualification_sha256", "capture_sha256"))
                or binding["workbook_id"] != workbook_id or not _sha(locator["artifact_sha256"])):
            raise ValueError("Invalid repair delivery binding or workbook.")
        expected_scope = {"schema": SCOPE_SCHEMA, "workbook_id": workbook_id, "company_id": binding["company_id"],
                          "source_revision": binding["source_revision"], "owner_identity": identity}
        if private.encode(scope) != private.encode(expected_scope):
            raise ValueError("Repair delivery does not match the configured owner, company, and source.")
        receipt = read(release_id + ".json", binding["qualification_sha256"], 16384)
        if (set(receipt) != QUALIFICATION_FIELDS or receipt["schema"] != QUALIFICATION_SCHEMA
                or receipt["result"] != "PASS" or not binding_evidence_allowed(receipt, binding)
                or receipt["release_qualification"] is not True
                or receipt["manifest_sha256"] != binding["candidate_sha256"]
                or receipt["capture_manifest_sha256"] != binding["capture_sha256"]
                or not _sha(receipt["candidate_validation_sha256"]) or not _sha(receipt["reviewed_tools_sha256"])):
            raise ValueError("Repair delivery qualification does not match its exact verified capture.")
        artifacts = root / ARTIFACTS
        artifact_identity = private.named_path_identity(artifacts)

        def confirm_owner():
            if (os.environ.get(SCOPE_ENV) != configured
                    or private.directory(os.fstat(descriptor)) != identity
                    or private.named_path_identity(root) != identity
                    or private.named_path_identity(artifacts) != artifact_identity):
                raise ValueError("Repair delivery owner or configured approval changed.")
            for name, stamp in stamps.items():
                private.named_file(descriptor, name, stamp)

        confirm_owner()
        yield artifacts, locator, confirm_owner
    finally:
        os.close(descriptor)


def _private_journal(path):
    """Reserve only this existing owner's private, fixed SQLite journal path."""
    try:
        descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_WRONLY, 0o600)
    except FileExistsError:
        private.file(path.lstat())
    else:
        try:
            os.fchmod(descriptor, 0o600)
        finally:
            os.close(descriptor)
    for suffix in ("-wal", "-shm"):
        sidecar = path.with_name(path.name + suffix)
        try:
            private.file(sidecar.lstat())
        except FileNotFoundError:
            pass
    return path


def execute_approved_repair_delivery(project, admission, *, release_id, locator_sha256, remote_factory=None):
    """Consume a pre-import admitted launch without reacquiring its scraper lock."""
    database, jobs, runtime = admission
    root = Path(project).resolve(strict=True) / ".state"
    workbook_id = os.environ.get("SPREADSHEET_ID", "").strip()
    if (database != root / "state.db" or jobs != root / "jobs.sqlite3"
            or cli.storage_backend() != "sqlite" or runtime.get("state") != "COMPLETE"
            or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", workbook_id)):
        raise ValueError("Repair delivery needs canonical SQLite stores and a completed installed runtime.")
    installed = {"schema": "integration-release-binding-v1",
                 **{key: value for key, value in runtime.items() if key != "state"}}
    with _owner(root, release_id, locator_sha256, workbook_id) as (artifacts, locator, confirm_owner):
        with cli.writer_lock(root / "writer.lock"), ExitStack() as resources:
            assert_active_release_binding(root, installed)
            assert_normal_lifecycle_not_held(root, jobs)
            confirm_owner()
            binding = locator["binding"]
            payload_sha256 = locator["artifact_sha256"]
            open_verified_repair_jobs(artifacts, binding, payload_sha256, workbook_id=workbook_id)
            with closing(SQLiteRepository(jobs, workbook_id, readonly=True)) as reader:
                rows = reader.matches("Companies", {"Company ID": binding["company_id"]})
                current = rows[0][1] if len(rows) == 1 else None
                if (reader.get_meta("sheets_profile") != COMPACT_PROFILE
                        or not current or source_revision(current) != binding["source_revision"]
                        or str(current.get("Company Status", "")).strip().casefold() != "active"
                        or any(str(current.get(key) or "").strip() for key in ("Claimed By", "Claim Token"))
                        or (current.get("Scan State") == "Blocked / Manual Review"
                            and str(current.get("Automatic Retry?", "")).strip().casefold() == "no")):
                    raise ValueError("Current Company source or workbook no longer permits repair delivery.")
            confirm_owner()
            if remote_factory is None:
                remote_factory = cli.get_remote_repository
            remote = remote_factory(write=True, interactive=False, schemas=COMPACT_SCHEMAS, evidence_archives=False)
            if getattr(remote, "spreadsheet_id", None) != workbook_id or remote.schemas != COMPACT_SCHEMAS:
                raise ValueError("Repair delivery writer targets a different workbook.")
            remote.validate_schema()
            confirm_owner()
            local = resources.enter_context(closing(SQLiteRepository(jobs, workbook_id)))
            state = resources.enter_context(closing(State(database, readonly=True)))
            inbox = resources.enter_context(
                closing(InventoryInbox(_private_journal(artifacts / JOURNAL), workbook_id)))
            engine = Engine(local, state, runtime_binding=runtime)
            return deliver_verified_repair_jobs(
                artifacts, binding, payload_sha256, engine=engine, sync=SheetsSynchronizer(local, remote),
                inbox=inbox, assert_writer_ownership=lambda *_args: confirm_owner(),
            )


def repair_delivery_command(project, argv, admission):
    parser = argparse.ArgumentParser(prog="./job-search-scraper " + COMMAND, allow_abbrev=False)
    parser.add_argument("--release-id", required=True)
    parser.add_argument("--locator-sha256", required=True)
    args = parser.parse_args(argv)
    return execute_approved_repair_delivery(
        project, admission, release_id=args.release_id, locator_sha256=args.locator_sha256,
    )
