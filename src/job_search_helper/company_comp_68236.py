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
        result[key] = (title, url)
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
    title, url = row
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

# BEGIN EXACT SILKROAD RUNTIME BUNDLE
from urllib.parse import urlsplit
SR_MODE='silkroad-anchor-dom-v1'

SR_MAX_HTML=2*1024*1024

SR_MAX_ROWS=126

class SilkroadListingError(ValueError):
    def __init__(self,reason,field=None):
        super().__init__(reason); self.field=field

def sr_require(ok,reason,field=None):
    if not ok:raise SilkroadListingError(reason,field)

class SRNode:
    def __init__(self,tag,attrs,parent=None):
        self.tag=tag;self.attrs=dict(attrs);self.parent=parent;self.children=[]
    def descendants(self):
        pending=list(reversed(self.children))
        while pending:
            item=pending.pop()
            if isinstance(item,SRNode):
                yield item;pending.extend(reversed(item.children))
    def hidden(self):
        node=self
        while node:
            a=node.attrs
            if ('hidden' in a or (a.get('aria-hidden') or '').casefold()=='true'
                or 'hidden' in (a.get('class') or '').split()
                or re.search(r'display\s*:\s*none|visibility\s*:\s*hidden',a.get('style') or '',re.I)):
                return True
            node=node.parent
        return False
    def text(self):
        out=[];pending=list(reversed(self.children))
        while pending:
            item=pending.pop()
            if isinstance(item,str):out.append(item)
            elif not item.hidden() and item.tag not in {'script','style','template','noscript','svg'}:
                pending.extend(reversed(item.children))
        return ' '.join(' '.join(out).split())

class SRDocument(HTMLParser):
    _void=frozenset('area base br col embed hr img input link meta param source track wbr'.split())
    def __init__(self,html):
        sr_require(isinstance(html,str) and 0<len(html.encode('utf-8'))<=SR_MAX_HTML,'Missing/oversized public source')
        super().__init__(convert_charrefs=True)
        self.root=self.current=SRNode('document',())
        self.feed(html);self.close()
    def handle_starttag(self,tag,attrs):
        node=SRNode(tag,attrs,self.current);self.current.children.append(node)
        if tag not in self._void:self.current=node
    def handle_startendtag(self,tag,attrs):
        self.current.children.append(SRNode(tag,attrs,self.current))
    def handle_endtag(self,tag):
        p=self.current
        while p.parent:
            if p.tag==tag:self.current=p.parent;break
            p=p.parent
    def handle_data(self,data):self.current.children.append(data)

def sr_select(parent,rule,*,include_self=False):
    sr_require(isinstance(rule,dict) and set(rule)<={'tag','classes','attrs'},'Invalid bounded DOM selector')
    tag=rule.get('tag');classes=rule.get('classes',[]);attrs=rule.get('attrs',{})
    sr_require((tag is None or isinstance(tag,str) and re.fullmatch(r'[a-z][a-z0-9-]*',tag))
               and isinstance(classes,list) and all(isinstance(c,str) and re.fullmatch(r'[^\s]+',c) for c in classes)
               and len(classes)==len(set(classes)) and isinstance(attrs,dict)
               and all(isinstance(k,str) and k and isinstance(v,str) for k,v in attrs.items())
               and (tag is not None or classes),'Invalid bounded DOM selector fields')
    nodes=([parent] if include_self else [])+list(parent.descendants())
    return [n for n in nodes if not n.hidden() and (tag is None or n.tag==tag)
            and set(classes)<=set((n.attrs.get('class') or '').split())
            and all(n.attrs.get(k)==v for k,v in attrs.items())]

def sr_one(parent,rule,field=None,*,include_self=False):
    matches=sr_select(parent,rule,include_self=include_self)
    sr_require(len(matches)==1,'Expected one exact node',field);return matches[0]

def sr_scope(source):
    p=urlsplit(source)
    sr_require(p.scheme=='https' and p.netloc=='jobs.silkroad.com' and not p.query and not p.fragment
               and not p.username and not p.password and re.fullmatch(r'/[A-Za-z0-9_-]{1,80}/[A-Za-z0-9_-]{1,80}',p.path),
               'Unsupported unfiltered SilkRoad board source')
    return p.path

def sr_posting(source,href):
    sr_require(isinstance(href,str) and bool(href),'Missing posting URL','row_link')
    path=sr_scope(source)
    p=urlsplit(urljoin(source,href))
    m=re.fullmatch(re.escape(path)+r'/jobs/([1-9][0-9]{0,11})',p.path,re.I)
    sr_require(m and p.scheme=='https' and p.netloc=='jobs.silkroad.com'
               and not p.username and not p.password and not p.query and not p.fragment,
               'Posting URL is not exact public same-portal path','row_link')
    return p.geturl(),m[1]

def sr_unfiltered(doc,source):
    # The source carries no query. Confirm published search form has no
    # active filters and no public pagination/continuation controls.
    board=sr_scope(source)
    form=sr_one(doc.root,{'tag':'form','attrs':{'id':'Jobs_JobSearch_SearchForm'}})
    action=urlsplit(urljoin(source,form.attrs.get('action','')))
    sr_require(form.attrs.get('method','').casefold()=='get' and action.scheme=='https'
               and action.netloc=='jobs.silkroad.com' and action.path.casefold()==board.casefold()
               and not action.query and not action.fragment,'Board search route changed')
    fields={};catalogue=None
    for n in form.descendants():
        name=n.attrs.get('name')
        if not name or 'disabled' in n.attrs or n.tag not in {'input','select','textarea'}:continue
        sr_require(name not in fields,'Duplicate board search field')
        fields[name]=n
        if n.tag=='input':
            sr_require(n.attrs.get('value','')=='','Filtered board is not complete')
        elif n.tag=='textarea':
            sr_require(not n.text(),'Filtered board is not complete')
        else:
            opts=[o for o in n.descendants() if o.tag=='option']
            sr_require(not any('selected' in o.attrs and o.attrs.get('value') for o in opts),'Filtered board is not complete')
            if name=='SelectedCategory':
                catalogue={o.attrs.get('value'):o.text() for o in opts if o.attrs.get('value')}
                sr_require(len(catalogue)==sum(bool(o.attrs.get('value')) for o in opts) and all(catalogue.values()),
                           'Category catalogue ambiguous')
    sr_require(set(fields)=={'StartDate','EndDate','SearchString','SelectedLocations','SelectedCategory'}
               and catalogue,'Unknown or missing public filter fields')
    for n in doc.root.descendants():
        if n.tag in {'a','link','button','nav','ul','div'}:
            ident=(n.attrs.get('id','')+' '+n.attrs.get('class','')).casefold()
            sr_require(not (('pagedjoblist' in ident and re.search(r'pag(?:er|ination)|nextpage|previouspage|loadmore',ident))
                            or 'next' in n.attrs.get('rel','').casefold().split()
                            or ('pagination' in ident and n.tag in {'nav','ul','div'} and not n.hidden())),
                       'Board pagination/continuation is unsupported')
    return catalogue

def sr_membership(doc,source):
    """Whole-document source witness independent of model selectors."""
    board=sr_scope(source)
    catalogue=sr_unfiltered(doc,source)
    found={};nodes={};seen_category={}
    for n in doc.root.descendants():
        if n.tag!='a':continue
        href=n.attrs.get('href','')
        ident=n.attrs.get('id','')
        p=urlsplit(urljoin(source,href))
        if not (ident.startswith('Jobs_PagedJobList_Job-') or p.path.casefold().startswith(board.casefold()+'/jobs/')):continue
        sr_require(not n.hidden(),'Posting row exists but is not visible','row')
        url,key=sr_posting(source,href)
        sr_require(ident=='Jobs_PagedJobList_Job-'+key and key not in found,'Panel posting identity mismatch or duplicate','row')
        title=sr_one(n,{'attrs':{'id':'Jobs_PagedJobList_JobTitle-'+key},'tag':'div'},'row_title')
        location=sr_one(n,{'attrs':{'id':'Jobs_PagedJobList_JobLocation-'+key},'tag':'div'},'row_title')
        sr_require(title.text() and location.text(),'Title or location missing','row_title')
        parent=n.parent
        sr_require(parent is not None and parent.tag=='article','Posting missing category section','row')
        heading=sr_one(parent,{'tag':'h2'},'row')
        cat=re.fullmatch(r'Jobs_PagedJobList_Category__([1-9][0-9]*)',heading.attrs.get('id',''))
        sr_require(cat and catalogue.get(cat[1])==heading.text(),'Posting category differs from public catalogue','row')
        sr_require(cat[1] not in seen_category or seen_category[cat[1]] is parent,'Duplicate category section','row')
        seen_category[cat[1]]=parent
        found[key]=(title.text(),url,location.text());nodes[key]=(n,title,location)
    sr_require(0<len(found)<=SR_MAX_ROWS and set(seen_category)==set(catalogue),'Missing or oversized complete board membership','row')
    sr_require(len({x[1] for x in found.values()})==len(found),'Duplicate public posting URL','row_link')
    return found,nodes

def sr_locator_pattern(source,rows):
    paths={urlsplit(row[1]).path.rsplit('/',1)[0] for row in rows.values()}
    sr_require(len(paths)==1 and next(iter(paths)).casefold()==sr_scope(source).casefold()+'/jobs','Ambiguous posting locator shape','path_pattern')
    return re.escape(next(iter(paths)))+r'/([1-9][0-9]{0,11})'

def sr_selected_listing(html,source,rules):
    doc=SRDocument(html)
    sr_require(sr_one(doc.root,rules['board_title_selector'],'board_title').text()==rules['board_title'],
               'Board title differs from source binding','board_title')
    independent,nodes=sr_membership(doc,source)
    sr_require(rules['path_pattern']==sr_locator_pattern(source,independent),'Posting locator differs from source shape','path_pattern')
    parent=sr_one(doc.root,rules['container'],'container')
    rows=sr_select(parent,rules['row'])
    sr_require(len(rows)==len(independent),'Model rows omit or duplicate whole-board membership','row')
    result={}
    for row in rows:
        link=sr_one(row,rules['row_link'],'row_link',include_self=True)
        sr_require(row is link and row.tag=='a','SilkRoad posting row must be its own anchor','row_link')
        url,key=sr_posting(source,link.attrs.get('href'))
        sr_require(key in independent and key not in result and link is nodes[key][0]
                   and re.fullmatch(rules['path_pattern'],urlsplit(url).path).group(1)==key,
                   'Model row/link differs from independent posting identity','row_link')
        title=sr_one(row,rules['row_title'],'row_title')
        sr_require(title is nodes[key][1],'Model title differs from independent title','row_title')
        result[key]=(title.text(),url,nodes[key][2].text())
    sr_require(result==independent,'Selected fields differ from whole independent membership','row')
    return result

def silkroad_listing(context,rules):
    sr_require(rules.get('listing_mode')==SR_MODE and rules.get('trailing_slash') is False,
               'Invalid source mode')
    return sr_selected_listing(context.get(context.source),context.source,rules)

RUNTIME_FUNCTIONS = ('silkroad_unique', 'silkroad_detail_witness', 'silkroad_detail')

def silkroad_unique(doc, field, tag, attr=None, value=None, *, visible=True):
    nodes = [n for n in doc.root.descendants() if n.tag == tag
             and (attr is None or n.attrs.get(attr) == value)
             and (not visible or not n.hidden())]
    if len(nodes) != 1:
        raise InvalidRule(field)
    return nodes[0]

def silkroad_detail_witness(doc, key, row, rules):
    """Independent identity and full-body witnesses, not selected rule outputs."""
    title, url, location = row
    actual = urlsplit(url)
    if (actual.scheme != 'https' or actual.query or actual.fragment
            or not re.fullmatch(r'[1-9][0-9]{0,11}', key)
            or actual.path.rsplit('/', 1)[-1] != key):
        raise InvalidRule('path_pattern')
    og = silkroad_unique(doc, 'canonical', 'meta', 'property', 'og:url')
    observed = urlsplit(og.attrs.get('content') or '')
    if (observed.scheme not in {'http', 'https'} or observed.netloc != actual.netloc
            or observed.path != actual.path or observed.query or observed.fragment):
        raise InvalidRule('canonical')
    # No canonical was published in these captures. If later present it must agree.
    canonical = [n for n in doc.root.descendants()
                 if n.tag == 'link' and 'canonical' in (n.attrs.get('rel') or '').split()]
    if len(canonical) > 1 or (canonical and canonical[0].attrs.get('href') != url):
        raise InvalidRule('canonical')
    label = rules['employer_label']
    if not isinstance(label, str) or not label.strip():
        raise InvalidRule('employer')
    page_title = silkroad_unique(doc, 'employer', 'title').text()
    og_title = silkroad_unique(doc, 'employer', 'meta', 'property', 'og:title').attrs.get('content')
    og_description = silkroad_unique(doc, 'employer', 'meta', 'property', 'og:description').attrs.get('content')
    if (not page_title.startswith(title + ' - ') or not page_title.endswith(' - ' + label)
            or og_title != page_title or og_description != 'Find a career with ' + label):
        raise InvalidRule('employer')
    hidden = silkroad_unique(doc, 'path_pattern', 'input', 'id', 'jobId', visible=False)
    tracking = silkroad_unique(doc, 'path_pattern', 'span', 'id', 'Jobs_JobDetail_JobIdText')
    suffix = rules['tracking_suffix']
    if (not re.fullmatch(r'[1-9][0-9]{0,11}', suffix) or hidden.attrs.get('type') != 'hidden'
            or hidden.attrs.get('value') != key or tracking.text() != key + '-' + suffix):
        raise InvalidRule('path_pattern')
    heading = silkroad_unique(doc, 'detail_title', 'h1', 'id', 'Jobs_JobDetail_TitleText')
    place = silkroad_unique(doc, 'location', 'div', 'id', 'Jobs_JobDetail_LocationText')
    body = silkroad_unique(doc, 'description_about', 'div', 'id', 'Jobs_JobDetail_JobDescriptionText')
    if heading.text() != title:
        raise InvalidRule('detail_title')
    if place.text() != location or not location.strip():
        raise InvalidRule('location')
    if (not body.text().strip() or not any(n.text().strip() for n in body.descendants()
            if n.tag in {'p', 'li', 'div'} and not n.hidden())
            or any(n.tag in {'form', 'input', 'button', 'select', 'textarea'} and not n.hidden()
                   for n in body.descendants())):
        raise InvalidRule('description_about')
    return {'canonical': og, 'employer': silkroad_unique(doc, 'employer', 'meta', 'property', 'og:title'),
            'detail_title': heading, 'location': place, 'description_about': body}

def silkroad_detail(context, key, row, rules):
    title, url, location = row
    doc = Document(context.get(url))
    witnesses = silkroad_detail_witness(doc, key, row, rules)
    for field in ('detail_title', 'location', 'description_about'):
        if required_node(field, doc.root, rules[field]) is not witnesses[field]:
            raise InvalidRule(field)
    return dict(company_id=context.company_id, company=context.company, ats=context.ats,
                posting_id=key, url=url, title=title, location=location,
                description=witnesses['description_about'].text())

def collect(context, rules, result_type, fetch_error_type):
    try:
        mode = rules.get('listing_mode')
        if mode == 'silkroad-anchor-dom-v1':
            list_rows, read_detail = silkroad_listing, silkroad_detail
        elif mode is None:
            list_rows, read_detail = listing, detail
        elif mode == 'embedded-json':
            list_rows, read_detail = embedded_listing, embedded_detail
        else:
            raise InvalidInventory('Unsupported listing mode')
        first = list_rows(context, rules)
        if not first:
            raise InvalidInventory('Empty listing')
        jobs = [read_detail(context, key, row, rules) for key, row in first.items()]
        ids = [job.get('posting_id') for job in jobs]
        if any(not isinstance(value, str) or not value for value in ids) or len(ids) != len(set(ids)):
            raise InvalidRule('path_pattern')
        if list_rows(context, rules) != first:
            raise InvalidInventory('Listing changed during collection')
        return result_type('complete', jobs, '')
    except fetch_error_type as exc:
        return result_type(exc.status, [], exc.reason)
    except InvalidRule as exc:
        return result_type('partial', [], 'Public inventory could not be verified; ' + str(exc))
    except SilkroadListingError as exc:
        field = getattr(exc, 'field', None)
        reason = 'Public inventory could not be verified'
        if field in InvalidRule.FIELDS:
            reason += '; ' + str(InvalidRule(field))
        return result_type('partial', [], reason)
    except (InvalidInventory, ValueError, TypeError, AttributeError, KeyError):
        return result_type('partial', [], 'Public inventory could not be verified')
# END EXACT SILKROAD RUNTIME BUNDLE

RULES = {'listing_mode': 'silkroad-anchor-dom-v1', 'board_title_selector': {'tag': 'title'}, 'board_title': 'Mitsubishi Electric Automation, Inc. (MEAU) - Automating the World', 'trailing_slash': False, 'employer_label': 'Mitsubishi Electric Automation, Inc. (MEAU)', 'tracking_suffix': '966', 'container': {'tag': 'div', 'attrs': {'id': 'mainContent'}}, 'row': {'tag': 'a', 'classes': ['sr-panel']}, 'row_link': {'tag': 'a'}, 'row_title': {'tag': 'div', 'classes': ['sr-panel__title']}, 'path_pattern': '/MEAU/MEAUportal/jobs/([1-9][0-9]{0,11})', 'detail_title': {'tag': 'h1', 'attrs': {'id': 'Jobs_JobDetail_TitleText'}}, 'location': {'tag': 'div', 'attrs': {'id': 'Jobs_JobDetail_LocationText'}}, 'description_about': {'tag': 'div', 'attrs': {'id': 'Jobs_JobDetail_JobDescriptionText'}}, 'description_requirements': {'tag': 'div', 'attrs': {'id': 'Jobs_JobDetail_JobDescriptionText'}}, 'description_sections': [{'tag': 'div', 'attrs': {'id': 'Jobs_JobDetail_JobDescriptionText'}}, {'tag': 'div', 'attrs': {'id': 'Jobs_JobDetail_JobDescriptionText'}}]}

WRAPPER = {'schema': 'company-wrapper-v1', 'company_id': 'COMP-68236', 'company': 'Mitsubishi Electric Automation', 'source': 'https://jobs.silkroad.com/meau/meauportal', 'ats': 'silkroad', 'public_hosts': ['jobs.silkroad.com']}

def fetch_wrapper(context):
    from .wrapper_api import WrapperResult, WrapperFetchError
    return collect(context, RULES, WrapperResult, WrapperFetchError)
