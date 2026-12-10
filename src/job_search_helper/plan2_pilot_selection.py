"""Select one current-cycle job for a one-shot Plan 2 pilot."""

from .pending_scan_receipts import covered, valid_cycle


def confirmed_candidates(local, cycle_id):
    """Yield exact current Pending rows whose insertion was acknowledged by Sheets."""
    if not valid_cycle(cycle_id) or not covered(local.db, cycle_id):
        return
    receipts = local.db.execute(
        "SELECT job_key, row_id FROM pending_scan_receipts "
        "WHERE state='confirmed' AND cycle_id=? ORDER BY confirmed_at, job_key", (cycle_id,))
    for key, row_id in receipts:
        row = local.row('Job History', row_id) or {}
        baseline = local.baseline('Job History', row_id) or {}
        source = row.get('Source Hash')
        if (source and row.get('Job Key') == baseline.get('Job Key') == key
                and baseline.get('Source Hash') == source
                and row.get('Added to Opportunities?') == baseline.get('Added to Opportunities?') == 'Pending'
                and row.get('Review Status') == 'Needs Review'):
            yield key, source
