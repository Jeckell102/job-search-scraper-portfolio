"""Exact source repair guard and a fictional portfolio configuration.

The original employer registry is intentionally not exported.
"""
REPAIRS = {
    "DEMO-SOURCE": {
        "company": "Fictional Sample Company",
        "ats": "Greenhouse",
        "expected_ats": "Official careers",
        "expected_url": "https://sample.example/careers",
        "url": "https://boards.greenhouse.io/demo-sample",
        "evidence": "Synthetic fixture; no real employer or live verification.",
    }
}

def repair_source(ats, url, company_id, company):
    entry = REPAIRS.get(company_id)
    if (not entry or not isinstance(company, str) or not isinstance(url, str)
            or company.strip().casefold() not in {
            name.casefold() for name in (entry['company'], *entry.get('company_aliases', []))}
            or url.strip() not in (entry['expected_url'], *entry.get('expected_urls', []))
            # New investigation-first proposals include the original canonical
            # ATS source. Old verified registry entries remain unchanged.
            or ('expected_ats' in entry and (
                not isinstance(ats, str)
                or not isinstance(entry['expected_ats'], str)
                or ats.strip().casefold() != entry['expected_ats'].strip().casefold()
            ))):
        return ats, url, ''
    return entry['ats'], entry['url'], 'Verified company source repair: ' + entry['url'] + '. '
