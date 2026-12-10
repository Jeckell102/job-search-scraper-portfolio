"""Index producer-stamped engineering observations in the scraper checkpoint transaction."""
from collections import Counter
import json
import re

from .wrapper_handoff import _ordinary_failure_request


def install(db):
    db.execute("""CREATE TABLE IF NOT EXISTS ordinary_wrapper_requests (
        cycle_id TEXT NOT NULL, company_id TEXT NOT NULL, source_revision TEXT NOT NULL,
        failure_fingerprint TEXT NOT NULL, observation_sha256 TEXT NOT NULL, request TEXT NOT NULL,
        PRIMARY KEY (cycle_id,company_id,source_revision,failure_fingerprint)
    )""")


FIELDS = ('cycle_id', 'company_id', 'source_revision', 'failure_fingerprint', 'category', 'evidence_code')


def record(db, request, observation):
    if not _ordinary_failure_request(request) or not isinstance(observation, str) or not re.fullmatch('[a-f0-9]{64}', observation):
        raise ValueError('A typed ordinary wrapper request and producer observation are required.')
    db.execute("""INSERT INTO ordinary_wrapper_requests
        (cycle_id,company_id,source_revision,failure_fingerprint,observation_sha256,request)
        VALUES (?,?,?,?,?,?) ON CONFLICT DO UPDATE SET observation_sha256=excluded.observation_sha256,
        request=excluded.request WHERE observation_sha256!=excluded.observation_sha256""",
        (request['cycle_id'], request['company_id'], request['source_revision'], request['failure_fingerprint'],
         observation, json.dumps(request, sort_keys=True)))


def present(db, request, observation):
    identity = tuple(request[key] for key in ('cycle_id', 'company_id', 'source_revision', 'failure_fingerprint'))
    row = db.execute("""SELECT observation_sha256,request FROM ordinary_wrapper_requests
        WHERE cycle_id=? AND company_id=? AND source_revision=? AND failure_fingerprint=?""", identity).fetchone()
    return row is not None and row[0] == observation and json.loads(row[1]) == request


def current_company_controls(connection):
    """Project unique local companies and claim presence without returning claim values."""
    fields = ('Company ID', 'Company', 'Company Status', 'Official Careers URL', 'ATS / Source',
              'Scan State', 'Automatic Retry?', 'Active Cycle ID')
    claims = ('Claimed By', 'Claim Token', 'Claim Expires At')
    columns = ['json_extract(data, ?)'] * len(fields)
    columns += ["coalesce(json_extract(data, ?), '') != ''"] * len(claims)
    headers = fields + claims
    paths = [f'$."{field}"' for field in headers]
    rows = connection.execute(
        "SELECT " + ", ".join(columns) + " FROM records WHERE tab='Companies' LIMIT 2001",
        paths,
    ).fetchall()
    if len(rows) > 2000:
        raise ValueError('Company projection exceeds its bound')
    counts = Counter(str(row[0] or '').strip().casefold() for row in rows)
    return {row[0]: dict(zip(headers, row)) for row in rows
            if row[0] and counts[str(row[0]).strip().casefold()] == 1}


def read_partial_cases(db, *, companies=None, request_id=None):
    """Read retained case history and apply the current local ownership/source controls."""
    from .partial_wrapper_intake import read_cases

    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='partial_wrapper_cases'").fetchone():
        return []
    return read_cases(db, current_companies=companies, request_id=request_id)


def linked_engineering_requests(db, request_ids, *, companies):
    """Resolve public request IDs, retaining each company's separate occurrence evidence."""
    results = []
    for request_id in sorted(request_ids):
        members = read_partial_cases(db, companies=companies, request_id=request_id)
        # A held request remains traceable through read_partial_cases.
        if any(member['status'] == 'request' for member in members):
            results.append({'request_id': request_id, 'cases': members})
    return results
