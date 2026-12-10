"""Receipt evidence classes for guarded wrapper qualification."""

LIVE_NORMAL_DISPATCH = 'live_normal_dispatch'
LIVE_INDIVIDUAL_COMPANY = 'live_individual_company'
CROWN_COMPANY_ID = 'COMP-74869'
CROWN_SOURCE_FILES = frozenset({
    'src/job_search_helper/successfactors.py',
    'src/job_search_helper/successfactors_sitemap.py',
})
CROWN_AFTER_HASHES = {
    'src/job_search_helper/successfactors.py':
        '0000000000000000000000000000000000000000000000000000000000000000',
    'src/job_search_helper/successfactors_sitemap.py':
        '0000000000000000000000000000000000000000000000000000000000000000',
}


def individual_manifest_is_crown(manifest):
    """Return true only for the reviewed Crown two-file candidate."""
    if not isinstance(manifest, dict) or manifest.get('company_id') != CROWN_COMPANY_ID:
        return False
    files = manifest.get('files')
    if not isinstance(files, dict) or set(files) != set(CROWN_SOURCE_FILES):
        return False
    return all(
        isinstance(files[path], dict)
        and isinstance(files[path].get('after'), dict)
        and files[path]['after'].get('sha256') == expected
        for path, expected in CROWN_AFTER_HASHES.items()
    )


def receipt_evidence_allowed(receipt, manifest):
    """Validate the receipt class while preserving normal-dispatch behavior."""
    if not isinstance(receipt, dict):
        return False
    evidence = receipt.get('evidence_class')
    if evidence == LIVE_NORMAL_DISPATCH:
        return True
    # Private individual-company approvals are not carried into this edition.
    return False


def binding_evidence_allowed(receipt, binding):
    """Validate a sealed locator after its manifest was already checked."""
    if not isinstance(receipt, dict):
        return False
    evidence = receipt.get('evidence_class')
    return evidence == LIVE_NORMAL_DISPATCH
