"""Reusable declarative public HTML inventory collector.

Company-specific selectors and identity rules are supplied by the caller.
The existing source-bound context owns every fetch. No direct transport.
"""
from html.parser import HTMLParser
import re
from urllib.parse import urljoin, urlsplit

class InvalidInventory(ValueError):
    pass

class InvalidRule(InvalidInventory):
    """A fixed extraction field failed; never include page text or URLs."""
    FIELDS={'board_title_selector','board_title','container','row','row_title','row_link','path_pattern',
            'canonical','employer','detail_title','location','description_about','description_requirements'}
    def __init__(self,field):
        self.field=field if field in self.FIELDS else 'unknown'
        super().__init__('source_rule:'+self.field)

def required_node(field,parent,rule):
    try:return one(parent,rule)
    except (InvalidInventory,ValueError,TypeError,AttributeError,KeyError):raise InvalidRule(field) from None

def required_text(field,parent,rule):
    try:return nonempty(required_node(field,parent,rule).text())
    except (InvalidInventory,ValueError,TypeError,AttributeError,KeyError):raise InvalidRule(field) from None

class Node:
    def __init__(self, tag, attrs, parent=None):
        self.tag, self.attrs, self.parent = tag, dict(attrs), parent
        self.children = []

    def descendants(self):
        todo = list(reversed(self.children))
        while todo:
            value = todo.pop()
            if isinstance(value, Node):
                yield value
                todo.extend(reversed(value.children))

    def hidden(self):
        node = self
        while node:
            attrs = node.attrs
            if ('hidden' in attrs or attrs.get('aria-hidden') == 'true'
                or 'hidden' in (attrs.get('class') or '').split()
                or re.search(r'display\s*:\s*none|visibility\s*:\s*hidden', attrs.get('style') or '', re.I)):
                return True
            node = node.parent
        return False

    def text(self):
        parts, todo = [], list(reversed(self.children))
        while todo:
            value = todo.pop()
            if isinstance(value, str):
                parts.append(value)
            elif not value.hidden() and value.tag not in {'script','style','template','svg','noscript'}:
                todo.extend(reversed(value.children))
        return ' '.join(' '.join(parts).split())

class Document(HTMLParser):
    VOID = frozenset('area base br col embed hr img input link meta param source track wbr'.split())
    def __init__(self, html):
        super().__init__(convert_charrefs=True)
        self.root = self.current = Node('document', ())
        self.feed(html)
        self.close()

    def handle_starttag(self, tag, attrs):
        node = Node(tag, attrs, self.current)
        self.current.children.append(node)
        if tag not in self.VOID:
            self.current = node

    def handle_startendtag(self, tag, attrs):
        self.current.children.append(Node(tag, attrs, self.current))

    def handle_endtag(self, tag):
        node = self.current
        while node.parent:
            if node.tag == tag:
                self.current = node.parent
                break
            node = node.parent

    def handle_data(self, data):
        self.current.children.append(data)

def select(parent, rule):
    """Fixed selector vocabulary: tag, class tokens, exact attributes."""
    if not isinstance(rule, dict) or not set(rule) <= {'tag','classes','attrs'}:
        raise InvalidInventory('Invalid selector')
    tag=rule.get('tag')
    classes,attrs=rule.get('classes',[]),rule.get('attrs',{})
    if (tag is not None and (not isinstance(tag,str) or not re.fullmatch(r'[a-z][a-z0-9-]*',tag))
        or not isinstance(classes,list) or any(not isinstance(c,str) or not c or any(x.isspace() for x in c) for c in classes)
        or len(classes)!=len(set(classes))
        or not isinstance(attrs,dict) or any(not isinstance(k,str) or not isinstance(v,str) or not k for k,v in attrs.items())
        or (tag is None and not classes)):
        raise InvalidInventory('Invalid selector')
    result = []
    for node in parent.descendants():
        if ((tag is None or node.tag == tag) and not node.hidden()
            and set(rule.get('classes', ())) <= set((node.attrs.get('class') or '').split())
            and all(node.attrs.get(k) == v for k,v in rule.get('attrs', {}).items())):
            result.append(node)
    return result

def one(parent, rule):
    matches = select(parent, rule)
    if len(matches) != 1:
        raise InvalidInventory('Expected exactly one matching element')
    return matches[0]

def nonempty(value):
    if not isinstance(value, str) or not value.strip():
        raise InvalidInventory('Required field missing')
    return value.strip()

def canonical_link(source, href, pattern, trailing_slash):
    href = nonempty(href)
    value = urljoin(source, href)
    parsed, origin = urlsplit(value), urlsplit(source)
    if (parsed.scheme, parsed.netloc) != (origin.scheme, origin.netloc) or parsed.scheme != 'https' or parsed.query or parsed.fragment:
        raise InvalidInventory('Unexpected posting URL')
    if trailing_slash and not value.endswith('/'):
        value += '/'
        parsed = urlsplit(value)
    match = re.fullmatch(pattern, parsed.path)
    if not match or len(match.groups()) != 1:
        raise InvalidInventory('Posting URL does not establish identity')
    return value, nonempty(match.group(1))

def listing_remote_witness(node):
    """Only an exact visible board-row location may supply an empty detail.

    Other alone is not location evidence. A single direct row field must
    agree with its independent public data-position label and explicitly
    name Remote. Conflicting or ambiguous labels are not accepted.
    """
    country=node.attrs.get('data-country')
    if not isinstance(country,str) or country.casefold() not in {'other','unknown','unspecified'}:
        return None
    position=node.attrs.get('data-position')
    if country!='Other' or not isinstance(position,str) or not position.strip():
        raise InvalidRule('location')
    prefix=' '.join(position.split())+' - '
    fields=[child.text() for child in node.children
            if isinstance(child,Node) and not child.hidden() and child.text().startswith(prefix)]
    if fields!=[prefix+'Remote']:
        raise InvalidRule('location')
    return 'Remote'


def listing(context, rules):
    doc = Document(context.get(context.source))
    if required_text('board_title_selector',doc.root,rules['board_title_selector']) != rules['board_title']:
        raise InvalidRule('board_title')
    container = required_node('container',doc.root,rules['container'])
    result, urls = {}, set()
    try:rows=select(container,rules['row'])
    except (InvalidInventory,ValueError,TypeError,AttributeError,KeyError):raise InvalidRule('row') from None
    for node in rows:
        title = required_text('row_title',node,rules['row_title'])
        link = required_node('row_link',node,rules['row_link'])
        if link.attrs.get(rules['link_title_attribute']) != title:
            raise InvalidRule('row_title')
        try:url,key=canonical_link(context.source,link.attrs.get('href'),rules['path_pattern'],rules['trailing_slash'])
        except (InvalidInventory,ValueError,TypeError,AttributeError,KeyError):raise InvalidRule('path_pattern') from None
        if key in result or url in urls:
            raise InvalidRule('path_pattern')
        remote = listing_remote_witness(node)
        result[key] = (title, url, remote) if remote else (title, url)
        urls.add(url)
    if not result:
        raise InvalidRule('row')
    # Entire document membership is independent of the chosen row/container.
    # A stable incomplete subset is not a complete inventory.
    all_urls=[]
    for node in doc.root.descendants():
        if node.tag!='a' or node.hidden():continue
        href=node.attrs.get('href')
        if not href:continue
        parsed=urlsplit(urljoin(context.source,href))
        path=parsed.path
        if rules['trailing_slash'] and not path.endswith('/'):path+='/'
        if not re.fullmatch(rules['path_pattern'],path):continue
        url,key=canonical_link(context.source,href,rules['path_pattern'],rules['trailing_slash'])
        all_urls.append(url)
    if len(all_urls)!=len(set(all_urls)) or set(all_urls)!=urls:
        raise InvalidRule('row')
    return result

def detail(context, key, row, rules):
    if len(row)==3:
        title, url, remote = row
        if remote!='Remote':raise InvalidRule('location')
    else:
        title, url = row
        remote = None
    doc = Document(context.get(url))
    if required_node('canonical',doc.root,rules['canonical']).attrs.get('href')!=url:
        raise InvalidRule('canonical')
    if required_node('employer',doc.root,rules['employer']).attrs.get(rules['employer_attribute'])!=context.company:
        raise InvalidRule('employer')
    if required_text('detail_title',doc.root,rules['detail_title'])!=title:
        raise InvalidRule('detail_title')
    # When source exposes explicit posting identity metadata, corroborate the
    # source-bound URL ID. Canonical-only fixtures remain valid, but a present
    # witness may never contradict the confirmed public identity contract.
    uid_attribute=rules.get('posting_uid_attribute')
    if uid_attribute:
        witnesses=[n.attrs[uid_attribute] for n in doc.root.descendants() if uid_attribute in n.attrs]
        if witnesses and (not all(witnesses) or set(witnesses)!={key}):
            raise InvalidRule('path_pattern')
    if remote:
        if required_node('location',doc.root,rules['location']).text():
            raise InvalidRule('location')
        location = remote
    else:
        location = required_text('location',doc.root,rules['location'])
    if len(rules['description_sections'])!=2:raise InvalidRule('description_about')
    description = '\n'.join(required_text(field,doc.root,rule) for field,rule in zip(('description_about','description_requirements'),rules['description_sections']))
    return dict(company_id=context.company_id, company=context.company, ats=context.ats,
                posting_id=key, url=url, title=title, location=location, description=nonempty(description))

def collect(context, rules, result_type, fetch_error_type):
    """Return complete only for a stable, fully verified positive inventory."""
    try:
        mode=rules.get('listing_mode')
        if mode is None:
            list_rows,read_detail=listing,detail
        elif mode=='embedded-json':
            list_rows,read_detail=embedded_listing,embedded_detail
        else:
            raise InvalidInventory('Unsupported listing mode')
        first=list_rows(context,rules)
        if not first:
            raise InvalidInventory('Empty listing')
        jobs=[read_detail(context,key,row,rules) for key,row in first.items()]
        if list_rows(context,rules)!=first:
            raise InvalidInventory('Listing changed during collection')
        return result_type('complete',jobs,'')
    except fetch_error_type as exc:
        return result_type(exc.status,[],exc.reason)
    except InvalidRule as exc:
        return result_type('partial',[],'Public inventory could not be verified; '+str(exc))
    except EmbeddedListingError as exc:
        field=getattr(exc,'field',None)
        reason='Public inventory could not be verified'
        if field in InvalidRule.FIELDS:
            reason+='; '+str(InvalidRule(field))
        return result_type('partial',[],reason)
    except (InvalidInventory,ValueError,TypeError,AttributeError,KeyError):
        return result_type('partial',[],'Public inventory could not be verified')

# BEGIN EXACT EMBEDDED RUNTIME BUNDLE
"""Bounded same-origin embedded JSON listing runtime.

Pure standard-library code; this file can be bundled with the declarative
framework. It does not fetch anything except context.get(configured source).
"""
import json
import re
from html import unescape
from html.parser import HTMLParser
from urllib.parse import urljoin, urlsplit

EMBEDDED_MAX_HTML = 2 * 1024 * 1024
EMBEDDED_MAX_ROWS = 126  # leaves room for two listing reads in the native 128 cap


class EmbeddedListingError(ValueError):
    def __init__(self, reason, field=None):
        super().__init__(reason)
        self.field=field


def _embedded_field(field,operation,*args):
    try:
        return operation(*args)
    except EmbeddedListingError as exc:
        if exc.field is None:exc.field=field
        raise


def _embedded_require(ok, reason):
    if not ok:
        raise EmbeddedListingError(reason)


def _embedded_exact(value, keys):
    return isinstance(value, dict) and set(value) == set(keys)


def _embedded_distinct_pairs(pairs):
    result = {}
    for key, value in pairs:
        _embedded_require(key not in result, 'Duplicate embedded JSON object key')
        result[key] = value
    return result


def _embedded_invalid_constant(value):
    raise EmbeddedListingError('Non-finite JSON constant')


def parse_embedded_object(raw):
    _embedded_require(isinstance(raw,str) and 0<len(raw.encode('utf-8'))<=EMBEDDED_MAX_HTML,
                      'Missing or oversized JSON object')
    try:
        value=json.loads(raw,object_pairs_hook=_embedded_distinct_pairs,parse_constant=_embedded_invalid_constant)
    except (ValueError,RecursionError) as exc:
        raise EmbeddedListingError('Invalid or duplicate-key embedded JSON') from exc
    _embedded_require(isinstance(value,dict),'Embedded payload is not an object')
    return value


class _EmbeddedMarkup(HTMLParser):
    _void=frozenset('area base br col embed hr img input link meta param source track wbr'.split())
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.stack=[]
        self.records=[]
        self.attribute_counts={}
        self.titles=[]
        self.active_title=None

    def handle_starttag(self,tag,attrs):
        hidden=(bool(self.stack and self.stack[-1][1]) or tag in {'script','style','template','noscript','iframe'}
                or any(k=='hidden' for k,_ in attrs)
                or any(k=='class' and 'hidden' in (v or '').split() for k,v in attrs)
                or any(k=='aria-hidden' and str(v).casefold()=='true' for k,v in attrs)
                or any(k=='style' and re.search(r'display\s*:\s*none|visibility\s*:\s*hidden',v or '',re.I) for k,v in attrs))
        if tag=='title' and not hidden:
            self.active_title=[]
            self.titles.append(self.active_title)
        for key,value in attrs:
            if key.startswith('data-'):
                self.attribute_counts[key]=self.attribute_counts.get(key,0)+1
            if key.startswith('data-') and isinstance(value,str) and value.lstrip().startswith('{'):
                self.records.append((tag,key,value,hidden))
                _embedded_require(len(self.records)<=64,'Too many embedded JSON payload candidates')
        if tag not in self._void:
            self.stack.append((tag,hidden))

    def handle_startendtag(self,tag,attrs):
        self.handle_starttag(tag,attrs)
        if tag not in self._void:
            self.handle_endtag(tag)

    def handle_data(self,data):
        if self.active_title is not None:
            self.active_title.append(data)

    def handle_endtag(self,tag):
        if tag=='title':
            self.active_title=None
        for i in range(len(self.stack)-1,-1,-1):
            if self.stack[i][0]==tag:
                del self.stack[i:]
                break


def embedded_markup(html):
    _embedded_require(isinstance(html,str) and 0<len(html.encode('utf-8'))<=EMBEDDED_MAX_HTML,
                      'Missing or oversized embedded listing HTML')
    parser=_EmbeddedMarkup()
    parser.feed(html)
    parser.close()
    titles=[' '.join(''.join(parts).split()) for parts in parser.titles]
    _embedded_require(len(titles)==1 and bool(titles[0]),'Expected one document title')
    # An empty/malformed occurrence of the same attribute still represents an
    # ambiguous app instance; don't silently ignore it because only one of
    # its values looked like JSON.
    data_keys={key for _,key,_,_ in parser.records}
    for key in data_keys:
        present=sum(record[1]==key for record in parser.records)
        missing=parser.attribute_counts[key]-present
        if missing:
            parser.records.append(('',key,None,True))
    return parser.records,titles[0]


def embedded_payload(records,rule):
    _embedded_require(_embedded_exact(rule,{'kind','tag','attribute'}) and rule['kind']=='embedded-json'
                      and isinstance(rule['tag'],str) and re.fullmatch(r'[a-z][a-z0-9-]*',rule['tag'])
                      and isinstance(rule['attribute'],str) and re.fullmatch(r'data-[a-z0-9-]{1,80}',rule['attribute']),
                      'Unsupported embedded container descriptor')
    matches=[(tag,key,raw,hidden) for tag,key,raw,hidden in records if key==rule['attribute']]
    _embedded_require(len(matches)==1 and matches[0][0]==rule['tag'] and not matches[0][3],
                      'Embedded data attribute is duplicate, hidden or missing')
    return parse_embedded_object(matches[0][2])


def _embedded_key(value):
    return isinstance(value,str) and re.fullmatch(r'[A-Za-z][A-Za-z0-9_]{0,79}',value) is not None


def _embedded_id(value):
    _embedded_require(type(value) is int and 0<value<10**12,'Posting ID is not a positive bounded integer')
    return str(value)


def _embedded_text(value):
    _embedded_require(isinstance(value,str) and 0<len(value)<=2048 and bool(value.strip()),'Required JSON text missing')
    return ' '.join(unescape(value).split())


def embedded_objects(payload,rule):
    _embedded_require(_embedded_exact(rule,{'kind','key'}) and rule['kind']=='json-array' and _embedded_key(rule['key']),
                      'Unsupported embedded row descriptor')
    value=payload.get(rule['key'])
    _embedded_require(isinstance(value,list) and 1<=len(value)<=EMBEDDED_MAX_ROWS
                      and all(isinstance(row,dict) for row in value),'Missing, oversized or invalid JSON job rows')
    return value


def embedded_route(source,payload,rule):
    _embedded_require(_embedded_exact(rule,{'kind','base_key','id_key','suffix'})
                      and rule['kind']=='json-id-route' and _embedded_key(rule['base_key'])
                      and _embedded_key(rule['id_key'])
                      and isinstance(rule['suffix'],str) and re.fullmatch(r'[A-Za-z0-9_-]{1,40}/',rule['suffix']),
                      'Unsupported embedded route descriptor')
    parsed=urlsplit(source)
    base=payload.get(rule['base_key'])
    _embedded_require(parsed.scheme=='https' and parsed.netloc and not parsed.query and not parsed.fragment
                      and isinstance(base,str) and base.startswith('/') and base.endswith('/')
                      and not base.startswith('//') and not any(x in base for x in ('?','#','%','\\'))
                      and base.rstrip('/')==parsed.path.rstrip('/')
                      and all(re.fullmatch(r'[A-Za-z0-9_-]+',part) for part in base.strip('/').split('/')),
                      'Embedded detail base differs from configured source scope')
    prefix=base+rule['suffix']
    return parsed.scheme+'://'+parsed.netloc+prefix, re.escape(prefix)+r'([1-9][0-9]{0,11})'


def embedded_title(record,rule):
    _embedded_require(_embedded_exact(rule,{'kind','key'}) and rule['kind']=='json-text' and _embedded_key(rule['key']),
                      'Unsupported embedded text descriptor')
    return _embedded_text(record.get(rule['key']))


def embedded_location(payload,record,rule):
    _embedded_require(_embedded_exact(rule,{'kind','text_key','list_key','catalog_key','id_key','name_key'})
                      and rule['kind']=='json-location'
                      and all(_embedded_key(v) for k,v in rule.items() if k!='kind'),'Unsupported embedded location descriptor')
    text=_embedded_text(record.get(rule['text_key']))
    items=record.get(rule['list_key']);catalog=payload.get(rule['catalog_key'])
    _embedded_require(isinstance(items,list) and 1<=len(items)<=32 and isinstance(catalog,list)
                      and 1<=len(catalog)<=128 and all(isinstance(x,dict) for x in [*items,*catalog]),
                      'Missing structured location evidence')
    def identity(x):
        return _embedded_id(x.get(rule['id_key'])),_embedded_text(x.get(rule['name_key']))
    catalogue={}
    for item in catalog:
        id_,name=identity(item)
        _embedded_require(id_ not in catalogue,'Duplicate location catalogue identity')
        catalogue[id_]=name
    names=[];seen=set()
    for item in items:
        id_,name=identity(item)
        _embedded_require(id_ not in seen and catalogue.get(id_)==name,'Location membership differs from source catalogue')
        names.append(name);seen.add(id_)
    _embedded_require(text==', '.join(names),'Location text differs from structured location evidence')
    return text


def embedded_listing(context,rules):
    """Extract complete typed JSON inventory, no hidden filter or model code."""
    records,title=_embedded_field('container',embedded_markup,context.get(context.source))
    _embedded_field('board_title',_embedded_require,title==rules['board_title'] and rules['board_title_selector']=={'tag':'title'},
                    'Embedded document title differs')
    _embedded_field('path_pattern',_embedded_require,rules['trailing_slash'] is False,'Embedded detail route must be exact, no slash')
    payload=_embedded_field('container',embedded_payload,records,rules['container'])
    rows=_embedded_field('row',embedded_objects,payload,rules['row'])
    prefix,pattern=_embedded_field('row_link',embedded_route,context.source,payload,rules['row_link'])
    _embedded_field('path_pattern',_embedded_require,pattern==rules['path_pattern'],'Posting pattern differs from selected bounded route')
    # Independent within-document completeness: reject another positive array
    # containing the same posting fields. Do not let the selected row rule hide
    # any positive job objects or silently filter individual rows.
    required={rules['row_link']['id_key'],rules['row_title']['key'],rules['location']['text_key'],rules['location']['list_key']}
    other=[key for key,value in payload.items() if key!=rules['row']['key'] and isinstance(value,list)
           and any(isinstance(item,dict) and required<=set(item) for item in value)]
    _embedded_field('row',_embedded_require,not other,'Ambiguous competing positive job arrays')
    result={};urls=set()
    for row in rows:
        _embedded_field('row',_embedded_require,required<=set(row),'Incomplete job row')
        key=_embedded_field('row_link',_embedded_id,row.get(rules['row_link']['id_key']))
        url=prefix+key
        _embedded_field('row_link',_embedded_require,key not in result and url not in urls,'Duplicate posting identity')
        result[key]=(_embedded_field('row_title',embedded_title,row,rules['row_title']),url,
                     _embedded_field('location',embedded_location,payload,row,rules['location']))
        urls.add(url)
    _embedded_require(len(result)==len(rows),'Embedded membership differs from source array')
    return result

def embedded_norm(value):
    return ' '.join(nonempty(value).split())

def embedded_section_body(doc,rule,field):
    """Select exactly one named heading and its immediate visible body.

    A generic shared body class alone is ambiguous. The rule is a typed
    heading/adjacency relation; no caller-supplied executable selector logic.
    """
    try:
        if (not isinstance(rule,dict) or set(rule)!={'heading_selector','heading_text','body_selector'}
            or not isinstance(rule['heading_text'],str) or not 1<=len(rule['heading_text'])<=100
            or not isinstance(rule['heading_selector'],dict)
            or rule['heading_selector'].get('tag') not in {'h1','h2','h3','h4','h5','h6'}):
            raise InvalidInventory('invalid heading-body rule')
        heading_text=embedded_norm(rule['heading_text']).casefold()
        headings=[n for n in select(doc.root,rule['heading_selector'])
                  if n.text() and embedded_norm(n.text()).casefold()==heading_text]
        if len(headings)!=1:
            raise InvalidInventory('heading cardinality')
        heading=headings[0]
        siblings=[n for n in heading.parent.children if isinstance(n,Node) and not n.hidden()]
        index=siblings.index(heading)
        bodies=select(heading.parent,rule['body_selector'])
        if len(bodies)!=1 or index+1>=len(siblings) or bodies[0] is not siblings[index+1]:
            raise InvalidInventory('body not immediately following heading')
        body=bodies[0]
        if body.tag not in {'div','section','article','p','ul','ol'}:
            raise InvalidInventory('unsupported body type')
        nonempty(body.text())
        return body
    except (InvalidInventory,ValueError,TypeError,AttributeError,KeyError):
        raise InvalidRule(field) from None

def embedded_detail(context,key,row,rules):
    """Read exact same-origin URL; identity/description corroborate embedded row."""
    try:
        if isinstance(row,dict):
            if set(row)!={'title','url','location'}:
                raise InvalidInventory('invalid embedded row')
            title,url,location=(row['title'],row['url'],row['location'])
        else:
            title,url,location=row
        title=embedded_norm(title); location=embedded_norm(location)
        bound_url,bound_key=canonical_link(context.source,url,rules['path_pattern'],rules['trailing_slash'])
        if bound_url!=url or str(key)!=bound_key:
            raise InvalidInventory('detail URL lost embedded ID binding')
    except (InvalidInventory,ValueError,TypeError,AttributeError,KeyError):
        raise InvalidRule('path_pattern') from None
    doc=Document(context.get(url))
    if required_node('canonical',doc.root,rules['canonical']).attrs.get('href')!=url:
        raise InvalidRule('canonical')
    if required_node('employer',doc.root,rules['employer']).attrs.get(rules['employer_attribute'])!=context.company:
        raise InvalidRule('employer')
    if embedded_norm(required_node('detail_title',doc.root,rules['detail_title']).text())!=title:
        raise InvalidRule('detail_title')
    sections=rules.get('description_sections')
    if not isinstance(sections,list) or len(sections)!=2:
        raise InvalidRule('description_about')
    about=embedded_section_body(doc,sections[0],'description_about')
    requirements=embedded_section_body(doc,sections[1],'description_requirements')
    if about is requirements or any(n is requirements for n in about.descendants()) or any(n is about for n in requirements.descendants()):
        raise InvalidRule('description_requirements')
    # Location is an independently validated embedded-row field. Detail intro
    # may be absent or use a narrower local value; never silently overwrite it.
    return dict(company_id=context.company_id,company=context.company,ats=context.ats,
                posting_id=str(key),title=title,url=url,location=location,
                description=about.text()+'\n'+requirements.text())
# END EXACT EMBEDDED RUNTIME BUNDLE

RULES = {'board_title_selector': {'tag': 'title'}, 'board_title': 'Careers - Elsight', 'link_title_attribute': 'aria-label', 'trailing_slash': True, 'canonical': {'tag': 'link', 'attrs': {'rel': 'canonical'}}, 'employer': {'tag': 'meta', 'attrs': {'property': 'og:site_name'}}, 'employer_attribute': 'content', 'posting_uid_attribute': 'data-position-uid', 'container': {'tag': 'div', 'attrs': {'id': 'career-posts-wrap'}}, 'row': {'tag': 'div', 'classes': ['career-row']}, 'row_link': {'tag': 'a', 'classes': ['btn-blue']}, 'row_title': {'tag': 'h4'}, 'path_pattern': '/careers/co/[a-z0-9-]{1,256}/([0-9A-F]{2}\\.[0-9A-F]{3})/[a-z0-9-]{1,256}/all/', 'detail_title': {'classes': ['comeet-position-name'], 'tag': 'h2'}, 'location': {'classes': ['comeet-position-location']}, 'description_sections': [{'classes': ['comeet-position-description', 'comeet-user-text'], 'tag': 'div'}, {'classes': ['comeet-position-requirements', 'comeet-user-text'], 'tag': 'div'}]}

WRAPPER = {'schema': 'company-wrapper-v1', 'company_id': 'COMP-91824', 'company': 'Elsight', 'source': 'https://www.elsight.com/careers/', 'ats': 'official careers page', 'public_hosts': ['www.elsight.com']}

def fetch_wrapper(context):
    from .wrapper_api import WrapperResult, WrapperFetchError
    return collect(context, RULES, WrapperResult, WrapperFetchError)
