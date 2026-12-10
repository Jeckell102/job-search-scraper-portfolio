"""Teamtailor public counted job list and structured full job descriptions."""
import re
from urllib.parse import urlsplit,urljoin
from .ats import Inventory,FetchError,text,outcome_failure
from .discovery import CareersTransport
from .shared_boards import checked,Links,Scripts,schema_job

STARSHIP=('COMP-77871','Starship Technologies','https://starship.teamtailor.com/jobs')
REVIEWED_SINGLE_PAGE_MAX=50

def listing(t,url,*,reviewed_single=False):
 body=checked(t.get(url),True)
 if 'teamtailor' not in body or not re.search(r'id=["\']jobs_list_container["\']',body):raise FetchError('partial','Teamtailor verified listing container missing.')
 totals=re.findall(r'<h2[^>]*>\s*(\d+)\s+(?:jobs?|offres?)\s*(?:<span[^>]*>\s*</span>)?\s*</h2>',body,re.S|re.I)
 if len(totals)!=1:raise FetchError('partial','Teamtailor listing total unavailable.')
 total=int(totals[0]);rows={};host=urlsplit(url).hostname
 if total>10000:raise FetchError('partial','Teamtailor listing exceeds bounded inventory size.')
 if reviewed_single and not 0<total<=REVIEWED_SINGLE_PAGE_MAX:raise FetchError('partial','Reviewed Teamtailor single-page inventory is outside its bounds.')
 hosts={host}
 if host=='careers.mildef.com':hosts.add('karriere.mildef.com')
 for page in range(1,501):
  next_links=set(); before=len(rows)
  for a,title in Links(body).links:
   u=urljoin(url,a.get('href',''));p=urlsplit(u)
   if p.scheme!='https' or p.username or p.password or p.port not in (None,443) or p.fragment:continue
   if a.get('data-turbo-stream')=='true' and p.hostname==host and p.path=='/jobs/show_more':
    if p.query!=f'page={page+1}':raise FetchError('partial','Teamtailor unexpected pagination cursor.')
    next_links.add(u);continue
   m=re.fullmatch('/jobs/([0-9]+)-[a-zA-Z0-9_-]+',p.path)
   if not m or p.hostname not in hosts or p.query:continue
   ident=m[1];title=text(title)
   entry={'id':ident,'url':u,'title':title}
   if not title or (ident in rows and rows[ident]!=entry):raise FetchError('partial','Teamtailor title identity missing or conflicting.')
   rows[ident]=entry
  if page>1 and len(rows)==before:raise FetchError('partial','Teamtailor pagination made no progress.')
  if len(rows)>total or len(next_links)>1:raise FetchError('partial','Teamtailor pagination conflicts with listing total.')
  if not next_links:
   if len(rows)!=total:raise FetchError('partial','Teamtailor listing is paginated or its total disagrees.')
   break
  if len(rows)==total:raise FetchError('partial','Teamtailor listing advertises an unexpected remaining page.')
  if reviewed_single:raise FetchError('partial','Reviewed Teamtailor listing is not single-page.')
  response=t.get(next(iter(next_links)),accept='text/vnd.turbo-stream.html')
  body=checked(response,True)
  if not re.search(r'<turbo-stream\s+action="append"\s+target="jobs_list_container"\s*>',body):raise FetchError('partial','Teamtailor pagination response missing listing stream.')
 else:raise FetchError('partial','Teamtailor pagination limit reached.')
 return rows

def fetch_teamtailor(url,cid,company,transport=None):
 jobs=[]
 try:
  p=urlsplit(url)
  allowed={'careers.mildef.com':{'','/jobs'},'leafspace.teamtailor.com':{'','/jobs','/en-GB','/en-GB/jobs'},'career.sbg-systems.com':{'','/jobs'},'starship.teamtailor.com':{'/jobs'}}
  reviewed=(cid,company,url)==STARSHIP
  if p.hostname=='starship.teamtailor.com' and not reviewed:raise FetchError('unsupported','Teamtailor employer identity does not match the reviewed route.')
  if reviewed and p.hostname not in allowed:
   listing(transport or CareersTransport(),url,reviewed_single=True)
   raise FetchError('unsupported','Reviewed Teamtailor employer has no enabled route.',outcome_failure=outcome_failure('adapter_regression','unhandled_public_job_links'))
  if p.scheme!='https' or p.hostname not in allowed or p.username or p.password or p.port not in (None,443) or p.path.rstrip('/') not in allowed[p.hostname] or p.query or p.fragment:raise FetchError('unsupported','Teamtailor requires an unfiltered employer openings URL.')
  path=p.path.rstrip('/')
  if not path.endswith('/jobs'):
   path+='/jobs'
  url=p._replace(path=path).geturl()
  t=transport or CareersTransport();entries=listing(t,url,reviewed_single=reviewed)
  for ident,e in entries.items():
   body=checked(t.get(e['url']),True);records=Scripts(body).jobs()
   if len(records)!=1 or str((records[0].get('identifier') or {}).get('value'))!=ident or text(records[0].get('title'))!=e['title']:raise FetchError('partial','Teamtailor structured job identity mismatch.')
   if reviewed and text((records[0].get('hiringOrganization') or {}).get('name'))!=company:raise FetchError('partial','Reviewed Teamtailor employer identity mismatch.')
   job=schema_job(records[0],e['url'],ident,'Teamtailor',cid,company)
   if reviewed and not text(job.get('location')):raise FetchError('partial','Reviewed Teamtailor location missing.')
   jobs.append(job)
  if listing(t,url,reviewed_single=reviewed)!=entries:raise FetchError('partial','Teamtailor inventory changed during scan.')
  return Inventory('complete',jobs,f'Teamtailor: retrieved {len(jobs)} full postings and verified listing total twice.',url,'Teamtailor')
 except FetchError as e:return Inventory(e.status,jobs,str(e),url,'Teamtailor',outcome_failure=e.outcome_failure if (cid,company,url)==STARSHIP else None)
 except (ValueError,TypeError,KeyError,AttributeError):return Inventory('partial',jobs,'Teamtailor schema validation failed.',url,'Teamtailor')
