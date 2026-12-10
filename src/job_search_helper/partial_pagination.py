"""Bounded two-page public listing evidence; independent of employer counts."""
from urllib.parse import urlsplit, urljoin
import time
import re


def validate_two_page(proof):
    """Validate identity, board continuity and disjoint source posting IDs."""
    fields = {'company_id', 'source', 'board', 'first_url', 'second_url', 'filters',
              'advertised_total', 'advertised_pages', 'page_size', 'control',
              'first', 'second', 'stop_operation', 'control_href'}
    if type(proof) is not dict or set(proof) != fields:
        return None
    try:
        if not re.fullmatch(r'COMP-[0-9]{4,}', proof['company_id']):
            return None
        board = proof['board']
        if not isinstance(board, str) or len(board) > 512 or proof['source'] != board:
            return None
        root = urlsplit(board)
        if root.scheme != 'https' or not root.hostname or root.username or root.password or root.query or root.fragment:
            return None
        second_url = _second_page_url(board, proof['control_href'])
        if (second_url is None or proof['first_url'] != board or proof['filters'] != {}
                or proof['second_url'] != second_url):
            return None
        if proof['control'] not in {'next-link', 'next-button', 'view-more-jobs'} or proof['stop_operation'] not in {'generic_listing_continuation_not_discovered','provider_listing_continuation_not_discovered'}:
            return None
        total, pages, size = (proof[k] for k in ('advertised_total', 'advertised_pages', 'page_size'))
        if type(size) is not int or not 1<=size<=100:
            return None
        if total is None:
            if pages is not None:
                return None
        elif type(total) is not int or type(pages) is not int or not size<total<=10000 or pages != (total+size-1)//size:
            return None
        ids = []
        for key, expected in [('first', size), ('second', min(size, total-size) if total is not None else None)]:
            entries = proof[key]
            if type(entries) is not dict or not 1<=len(entries)<=100 or (expected is not None and len(entries)!=expected):
                return None
            for ident, url in entries.items():
                if not isinstance(ident, str) or not re.fullmatch(r'[0-9]{1,25}', ident) or not isinstance(url, str) or len(url)>512:
                    return None
                target = urlsplit(url)
                if (target.scheme, target.netloc) != (root.scheme, root.netloc) or target.query or target.fragment or '/job/' not in target.path or not target.path.endswith('/'+ident):
                    return None
            ids.append(set(entries))
        if ids[0] & ids[1]:
            return None
    except (ValueError, TypeError, KeyError):
        return None
    return proof


def _same_board_control(source, href):
    if not isinstance(href, str) or len(href)>512:
        return False
    if href in ('', '#', '#!', source):
        return True
    root = urlsplit(source)
    target = urlsplit(urljoin(source, href))
    if (target.scheme, target.netloc) != (root.scheme, root.netloc) or target.fragment:
        return False
    # Some boards render numbered placeholders relative to the search or results path.
    paths = {root.path, '/' + root.path.rsplit('/', 1)[-1]}
    placeholders = {path + suffix for path in paths for suffix in ('&p=2', '/results&p=2')}
    return (target.path in placeholders and not target.query
            or target.path in paths and target.query in ('page=2','p=2'))


def _second_page_url(source, href):
    """Keep the configured path on an explicit same-board page-two control."""
    if not _same_board_control(source, href):
        return None
    if href in ('', '#', '#!', source):
        return source
    target = urlsplit(urljoin(source, href))
    return urlsplit(source)._replace(query=target.query or 'p=2').geturl()


def _listing_snapshot(page, source, page_number, expected_total=None):
    """Use the existing source parser when totals exist; otherwise read exact visible IDs."""
    from .talentbrew import page_entries
    from .ats import FetchError
    section=page.locator('#search-results')
    if section.count()!=1:
        raise FetchError('partial','Missing structured listing container.')
    attrs=section.evaluate('(e)=>Object.fromEntries(Array.from(e.attributes).map(a=>[a.name,a.value]))')
    if attrs.get('data-total-job-results') is not None:
        return page_entries(page,source,page_number,expected_total)
    if expected_total is not None or attrs.get('data-current-page')!=str(page_number):
        raise FetchError('partial','Listing scope or page marker changed.')
    for key in ('data-keywords','data-location','data-facet-term','data-custom-facet-name','data-organization-ids','data-refined-keywords','data-active-facet-id','data-postal-code','data-latitude','data-longitude'):
        if attrs.get(key) not in ('','0','[]',None):
            raise FetchError('unsupported','Filtered listing scope not verified.')
    rows=section.locator('a[data-job-id]').evaluate_all('(els)=>els.filter(e=>e.getClientRects().length).map(e=>({id:e.dataset.jobId,url:e.href,title:e.innerText.trim()}))')
    if not 1<=len(rows)<=100 or len({e['id'] for e in rows})!=len(rows):
        raise FetchError('partial','Missing or repeated visible posting identity.')
    root=urlsplit(source)
    for entry in rows:
        u=urlsplit(entry['url'])
        if not re.fullmatch(r'[0-9]{1,25}',entry['id']) or not entry['title'] or (u.scheme,u.netloc)!=(root.scheme,root.netloc) or u.query or u.fragment or '/job/' not in u.path or not u.path.endswith('/'+entry['id']):
            raise FetchError('partial','Invalid public posting identity.')
    return rows,None,len(rows)


def observe_two_page(page, source, company_id, timeout_ms, *, diagnostic=None, provider_failure=False):
    """Observe a public next control on a structured TalentBrew-style board.

    The caller retains its first-page links. The probe follows one verified
    continuation on a stable unfiltered same-host listing.
    """
    if page.url != source or timeout_ms <= 0:
        return None
    deadline = time.monotonic() + timeout_ms/1000
    def remaining():
        return max(1, int((deadline-time.monotonic())*1000))
    observed = {'schema':'public_listing_diagnostic_v1', 'company_id':company_id,
                'board':source, 'source':source, 'first_url':page.url,
                'operation':'read_first_listing', 'result':'unknown', 'first':{},
                'advertised_total':None, 'advertised_pages':None, 'control_href':'', 'filters':{}}
    def failure(operation, result):
        observed.update(operation=operation, result=result)
        if diagnostic is not None and valid_listing_diagnostic(observed):
            diagnostic.update(observed)
    operation = 'read_first_listing'
    try:
        first, total, size = _listing_snapshot(page, source, 1)
        observed.update(first={e['id']:e['url'] for e in first}, advertised_total=total,
                        advertised_pages=max(1,(total+size-1)//size) if total is not None else None)
        if len(observed['first']) != len(first):
            failure(operation, 'duplicate_posting_ids')
            return None
        if total is not None and total <= size:
            failure(operation, 'no_advertised_continuation')
            return None
        operation = 'locate_next_control'
        control = page.locator('#search-results a.next, #search-results button.next, #search-results a[rel="next"], #search-results button[aria-label="Next page" i], #search-results a[aria-label="Next page" i]')
        append=False
        if control.count() != 1 or not control.is_visible() or not control.is_enabled():
            # The public job-specific button is distinct from content/news
            # controls. Never activate the hidden numbered links.
            alternative=page.locator('#search-results').get_by_role('button',name='View More Jobs',exact=True)
            if alternative.count()!=1 or not alternative.is_visible() or not alternative.is_enabled():
                failure(operation, 'missing_or_ambiguous_control')
                return None
            control=alternative;append=True
            observed['control_kind']='view-more-jobs'
        kind = control.evaluate('(e)=>e.tagName.toLowerCase()')
        href = control.get_attribute('href') or ''
        second_url = _second_page_url(source, href)
        if second_url is None:
            failure(operation, 'unverified_control_destination')
            return None
        observed['control_href'] = href
        denied = []
        def observe(response):
            if urlsplit(response.url).netloc == urlsplit(source).netloc and response.status in (401,403,429,451,503):
                denied.append(response.status)
        page.on('response', observe)
        try:
            if second_url == source:
                operation = 'click_next_control'
                control.click(timeout=remaining())
            else:
                operation = 'open_numbered_listing'
                response = page.goto(second_url, wait_until='domcontentloaded', timeout=remaining())
                if response is None or response.status != 200 or page.url != second_url:
                    failure(operation, 'access_restricted' if denied else 'scope_or_count_changed')
                    return None
            operation = 'wait_second_listing'
            page.wait_for_function('()=>document.querySelector("#search-results")?.getAttribute("data-current-page")==="2"', timeout=remaining())
            operation = 'read_second_listing'
            if append and total is not None:
                from .talentbrew import page_entries
                try:
                    expanded, observed_total, observed_size = page_entries(page,source,2,total,cumulative=True)
                    initial={e['id']:e['url'] for e in first}
                    after={e['id']:e['url'] for e in expanded}
                    if len(after)!=len(expanded) or any(after.get(k)!=v for k,v in initial.items()):
                        failure(operation,'repeated_or_invalid_posting_ids');return None
                    second=[e for e in expanded if e['id'] not in initial]
                except Exception:
                    second, observed_total, observed_size = _listing_snapshot(page, source, 2, total)
            else:
                second, observed_total, observed_size = _listing_snapshot(page, source, 2, total)
        finally:
            page.remove_listener('response', observe)
        if denied or page.url != second_url or observed_total != total or (total is not None and observed_size != size):
            failure(operation, 'access_restricted' if denied else 'scope_or_count_changed')
            return None
        proof = dict(company_id=company_id, source=source, board=source, first_url=source,
                     second_url=page.url, filters={}, advertised_total=total,
                     advertised_pages=(total+size-1)//size if total is not None else None, page_size=size,
                     control='view-more-jobs' if append else ('next-link' if kind=='a' else 'next-button'), control_href=href, first={e['id']:e['url'] for e in first},
                     second={e['id']:e['url'] for e in second},
                     stop_operation='provider_listing_continuation_not_discovered' if provider_failure else 'generic_listing_continuation_not_discovered')
        checked = validate_two_page(proof)
        if checked is None:
            failure(operation, 'repeated_or_invalid_posting_ids')
        return checked
    except Exception as exc:
        failure(operation, 'timeout' if type(exc).__name__ == 'TimeoutError' else 'unexpected_listing_result')
        return None


def valid_listing_diagnostic(value):
    """A bounded non-qualifying witness, never treated as repair admission."""
    fields = {'schema','company_id','source','board','first_url','operation','result',
              'first','advertised_total','advertised_pages','control_href','filters'}
    if type(value) is not dict or set(value) not in (fields,fields|{'control_kind'}) or value['schema'] != 'public_listing_diagnostic_v1':
        return False
    if 'control_kind' in value and value['control_kind']!='view-more-jobs':return False
    try:
        root = urlsplit(value['board'])
        if (not re.fullmatch(r'COMP-[0-9]{4,}',value['company_id']) or len(value['board'])>512
                or not root.hostname or root.scheme!='https' or root.username or root.password or root.query or root.fragment
                or value['source']!=value['board'] or value['first_url']!=value['board'] or value['filters']!={}):
            return False
        if value['operation'] not in {'read_first_listing','locate_next_control','wait_listing_controller','click_next_control','open_numbered_listing','wait_second_listing','read_second_listing'}:
            return False
        if value['result'] not in {'duplicate_posting_ids','no_advertised_continuation','missing_or_ambiguous_control','unverified_control_destination','access_restricted','scope_or_count_changed','repeated_or_invalid_posting_ids','timeout','unexpected_listing_result'}:
            return False
        if not _same_board_control(value['board'],value['control_href']):
            return False
        total,pages=value['advertised_total'],value['advertised_pages']
        if not ((total is None and pages is None) or (type(total) is int and type(pages) is int and 0<=total<=10000 and 1<=pages<=10000)):
            return False
        entries=value['first']
        if type(entries) is not dict or len(entries)>100:
            return False
        for ident,url in entries.items():
            target=urlsplit(url)
            if (not re.fullmatch(r'[0-9]{1,25}',ident) or len(url)>512 or (target.scheme,target.netloc)!=(root.scheme,root.netloc)
                or target.query or target.fragment or '/job/' not in target.path or not target.path.endswith('/'+ident)):
                return False
        return True
    except (ValueError,TypeError,KeyError):
        return False
