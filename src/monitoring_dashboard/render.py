"""Self-contained read-only HTML rendering for normalized dashboard observations."""

from html import escape
from datetime import datetime
from typing import Any
from .contract import PARTIAL_HOLDS, PARTIAL_QUESTIONS, PARTIAL_REQUEST_REASONS


_STYLE = """
:root {
  color-scheme: light; font: 15px/1.5 system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
  color: #172c3c; background: #f0f4f6; font-variant-numeric: tabular-nums;
  --ink: #172c3c; --muted: #526676; --line: #d5dfe5; --paper: #fff;
  --good: #11674d; --warn: #925308; --bad: #a52938;
}
* { box-sizing:border-box; }
body { margin:0; }
header { background:#173646; color:#fff; padding:2rem max(1rem,calc((100% - 1210px)/2)); }
h1 { font-size:clamp(1.6rem,4vw,2.35rem); line-height:1.15; margin:.3rem 0 .65rem; letter-spacing:-.035em; }
h2 { margin:0; font-size:1.15rem; line-height:1.4; }
h3 { margin:0 0 .65rem; font-size:1rem; }
p { margin:.3rem 0 .8rem; }
header p { color:#d6e5eb; margin:.4rem 0; }
header time { font-size:.88rem; }
.eyebrow { text-transform:uppercase; letter-spacing:.09em; font-weight:650; font-size:.73rem; }
.fixture-tag { background:#dfece8; color:#15513d; display:inline-block; padding:.25rem .65rem; font-size:.76rem; font-weight:700; border-radius:.3rem; }
nav { background:#244b5c; padding:.55rem max(1rem,calc((100% - 1210px)/2)); display:flex; flex-wrap:wrap; gap:.3rem 1.1rem; }
nav a { padding:.35rem .1rem; color:#fff; font-size:.88rem; text-underline-offset:.22em; }
nav a:focus-visible, a:focus-visible { outline:3px solid #bbedd9; outline-offset:3px; border-radius:.2rem; }
.skip { position:absolute; top:-8rem; left:1rem; background:white; color:#173646; padding:.8rem; z-index:5; }
.skip:focus { top:.4rem; }
main { max-width:1242px; margin:0 auto; padding:1.4rem 1rem 2rem; }
.dashboard-grid { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:1rem; align-items:start; }
.dashboard-grid > .card { grid-column:span 2; }
.dashboard-grid > .card.half { grid-column:span 1; }
#companies .source-values { display:grid; grid-template-columns:minmax(12rem,1fr) minmax(0,2.4fr); gap:.4rem 1.4rem; align-items:center; }
#companies .source-values .note { grid-column:1/-1; }
#companies .metric-grid { grid-template-columns:minmax(0,1fr); }
#companies.overview-card .source-values > .metric-grid { grid-column:1/-1; grid-template-columns:repeat(2,minmax(0,1fr)); }
#companies.overview-card { grid-column:span 2; }
#companies.overview-card.half { grid-column:span 1; }
#companies .section-head { padding-bottom:.45rem; margin-bottom:.55rem; }
#companies .source-meta { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:.25rem 1rem; margin-top:.45rem; padding-top:.4rem; }
#companies .source-meta p { margin:0; }
#companies .note { margin:.2rem 0; }
#cycles { container-type:inline-size; }
#cycles .metric-grid { grid-template-columns:repeat(4,minmax(0,1fr)); }
#cycles .metric dt { overflow-wrap:anywhere; }
#wrapper .metric-grid { grid-template-columns:repeat(4,minmax(0,1fr)); }
#cycles .detail { grid-template-columns:repeat(2,minmax(0,1fr) minmax(0,1.5fr)); }
section.card { min-width:0; background:var(--paper); border:1px solid var(--line); border-radius:.65rem; padding:1.25rem; box-shadow:0 1px 3px #1736460e; scroll-margin-top:1rem; }
.card[draggable="true"] { cursor:grab; }
.card.dragging { opacity:.55; }
.card-grip { cursor:grab; color:var(--muted); font-size:.78rem; user-select:none; }
.card-grip::before { content:'⋮⋮'; letter-spacing:-.18em; margin-right:.35rem; }
.card-resize { position:absolute; top:0; right:-.45rem; bottom:0; width:.9rem; cursor:ew-resize; border:0; background:transparent; }
.card-resize:focus-visible { outline:3px solid #287f65; outline-offset:-2px; border-radius:.3rem; }
.card-resize::after { content:'↔'; position:absolute; top:50%; right:.2rem; color:#91a1ac; opacity:.75; }
.card { position:relative; }
.section-head { display:flex; align-items:flex-start; flex-wrap:wrap; justify-content:space-between; gap:.6rem; padding-bottom:.9rem; border-bottom:1px solid var(--line); margin-bottom:1rem; }
.freshness { font-size:.72rem; letter-spacing:.02em; font-weight:750; border:1px solid #aec8bc; border-radius:1rem; padding:.13rem .6rem; color:var(--good); background:#e7f3ee; white-space:nowrap; }
[data-state=stale] .freshness { border-color:#e4c68a; color:var(--warn); background:#fff3dc; }
[data-state=unavailable] .freshness { color:#596a78; border-color:#ccd5db; background:#f0f3f5; }
.source-meta { font-size:.78rem; color:var(--muted); margin-top:.9rem; border-top:1px solid var(--line); padding-top:.65rem; overflow-wrap:anywhere; }
.source-meta p { margin:.2rem 0; }
.note { font-size:.82rem; color:var(--muted); margin:.6rem 0; }
.metric-grid { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:.6rem; }
.metric, .cycle-group { padding:.65rem .75rem; border:1px solid var(--line); border-radius:.4rem; min-width:0; background:#f8fafb; }
.metric dt { color:var(--muted); font-size:.78rem; }
.metric dd { margin:.25rem 0 0; font-weight:700; line-height:1.25; font-size:1rem; overflow-wrap:anywhere; }
.metric dd.number { font-size:1.65rem; letter-spacing:-.035em; }
.metric dd.missing { color:#657585; font-size:.93rem; font-weight:550; }
.metric[data-kind=complete] { border-top:3px solid var(--good); }
.metric[data-kind=partial] { border-top:3px solid #bd820f; }
.metric[data-kind=exceptions] { border-top:3px solid #bb5262; }
.metric[data-kind=remaining], .cycle-group { border-top:3px solid #657c8c; }
.summary { display:flex; gap:.5rem; align-items:center; flex-wrap:wrap; margin:0 0 .75rem; }
.cycle-id { font:600 .88rem ui-monospace, SFMono-Regular, Consolas, monospace; color:#425565; overflow-wrap:anywhere; }
.summary strong { background:#e8eff3; border-radius:.3rem; font-size:.82rem; padding:.2rem .55rem; }
.detail { display:grid; grid-template-columns:minmax(0,1.1fr) minmax(0,1fr); gap:.35rem .7rem; margin:.8rem 0; font-size:.87rem; }
.detail dt { color:var(--muted); }
.detail dd { margin:0; overflow-wrap:anywhere; }
.activity-split { display:grid; grid-template-columns:minmax(0,1.3fr) minmax(0,1fr); gap:1.5rem; }
.activity-row { display:grid; grid-template-columns:5.3rem minmax(0,1fr) auto; gap:.65rem; align-items:center; border-top:1px solid var(--line); padding:.55rem 0; font-size:.81rem; }
.run-table { display:grid; grid-template-columns:minmax(7rem,1.25fr) minmax(8rem,1.5fr) minmax(5rem,.8fr) repeat(4,minmax(3.2rem,.55fr)); gap:0 .45rem; overflow:auto; font-size:.78rem; margin-top:.8rem; }
.run-table > div { padding:.42rem .25rem; border-top:1px solid var(--line); white-space:nowrap; }
.run-table .run-head { color:var(--muted); font-size:.72rem; font-weight:700; border-top:0; }
.run-table .run-number { text-align:right; }
.cycle-layout { display:grid; gap:.6rem; }
.cycle-group .detail { margin:0; }
.cycle-group .run-table { margin-top:0; }
@container (min-width:60rem) {
  .cycle-layout { grid-template-columns:minmax(0,1fr) minmax(0,1.9fr); }
  #cycles .detail { grid-template-columns:minmax(0,1.1fr) minmax(0,1fr); }
  .cycle-layout .run-table {
    grid-template-columns:minmax(9.25rem,1.2fr) minmax(9rem,1.4fr) minmax(3.7rem,.65fr) minmax(3.5rem,.55fr) minmax(2.7rem,.45fr) minmax(4.5rem,.65fr) minmax(2.15rem,.4fr);
    gap:0 .25rem;
  }
  .cycle-layout .run-head { white-space:normal; }
}
.bar { height:.55rem; border-radius:6px; background:#e5e9ed; overflow:hidden; display:flex; }
.bar span { height:100%; }
.segment-complete { background:#287f65; }
.segment-partial { background:#d49a35; }
.segment-exceptions { background:#bd5262; }
.legend { display:flex; flex-wrap:wrap; gap:.4rem 1.2rem; color:var(--muted); font-size:.77rem; margin:.35rem 0 1rem; }
.legend i { display:inline-block; width:.65rem; height:.65rem; border-radius:.1rem; margin-right:.2rem; }
.event { display:grid; grid-template-columns:minmax(0,1fr) auto; gap:.5rem; padding:.65rem 0; align-items:start; border-top:1px solid var(--line); font-size:.82rem; }
.event time { color:var(--muted); }
.coverage { background:#fff6e4; border-left:3px solid #ba8422; padding:.6rem .75rem; font-size:.82rem; margin-bottom:.8rem; }
.clock-unavailable { color:#82521f; font-size:.88rem; }
[hidden] { display:none !important; }
footer { max-width:1242px; margin:0 auto; padding:0 1rem 2rem; color:var(--muted); font-size:.82rem; }
@media(max-width:760px) { .dashboard-grid,.activity-split, #companies .source-values { grid-template-columns:minmax(0,1fr); } .dashboard-grid > .card,.dashboard-grid > .card.half { grid-column:span 1; } #wrapper .metric-grid, #cycles .metric-grid { grid-template-columns:repeat(2,minmax(0,1fr)); } #cycles .detail { grid-template-columns:minmax(0,1.1fr) minmax(0,1fr); } header { padding:1.5rem 1rem; } section.card { padding:1rem; } }
@media(max-width:760px) { #companies.overview-card { grid-column:span 1; } }
@media(max-width:400px) { .metric, .cycle-group { padding:.55rem; } .metric dd.number { font-size:1.4rem; } .activity-row { grid-template-columns:4rem minmax(0,1fr) auto; gap:.35rem; } .detail, #cycles .detail { grid-template-columns:minmax(0,1fr); } .detail dd { margin:0 0 .35rem; } }
"""


_SCRIPT = """
(() => {
  const generated = document.querySelector('#generated-at');
  const generatedTime = Date.parse(generated?.dateTime || '');
  const grid = document.querySelector('#dashboard-cards');
  const sections = document.querySelectorAll('[data-source]');
  const dayTime = new Intl.DateTimeFormat(undefined, {dateStyle:'medium', timeStyle:'short'});
  document.querySelectorAll('time[data-local]').forEach(time => {
    const ms = Date.parse(time.dateTime);
    if (Number.isFinite(ms)) {
      time.textContent = dayTime.format(ms);
    }
  });
  const savedLayout = (() => { try { return JSON.parse(localStorage.getItem('job-scraper-dashboard-layout') || '{}'); } catch (_) { return {}; } })();
  if (grid) {
    [...grid.children].sort((a, b) => (savedLayout.order || []).indexOf(a.id) - (savedLayout.order || []).indexOf(b.id)).forEach(card => grid.appendChild(card));
    grid.querySelectorAll('.card').forEach(card => {
      card.draggable = true;
      if (savedLayout.half?.includes(card.id)) card.classList.add('half');
      const grip = card.querySelector('.card-grip');
      grip?.addEventListener('dragstart', event => { card.classList.add('dragging'); event.dataTransfer.effectAllowed = 'move'; });
      card.addEventListener('dragend', () => { card.classList.remove('dragging'); saveLayout(); });
      card.addEventListener('dragover', event => {
        event.preventDefault();
        const dragging = grid.querySelector('.dragging');
        if (dragging && dragging !== card) grid.insertBefore(dragging, event.clientY < card.getBoundingClientRect().top + card.offsetHeight / 2 ? card : card.nextSibling);
      });
      const resize = card.querySelector('.card-resize');
      resize?.addEventListener('pointerdown', event => {
        event.preventDefault();
        const startX = event.clientX;
        const move = moveEvent => { if (Math.abs(moveEvent.clientX - startX) > 70) { card.classList.toggle('half', moveEvent.clientX < startX); resize.releasePointerCapture?.(event.pointerId); resize.removeEventListener('pointermove', move); saveLayout(); } };
        resize.setPointerCapture?.(event.pointerId);
        resize.addEventListener('pointermove', move);
        resize.addEventListener('pointerup', () => resize.removeEventListener('pointermove', move), {once:true});
      });
    });
  }
  function saveLayout() { if (!grid) return; try { localStorage.setItem('job-scraper-dashboard-layout', JSON.stringify({order:[...grid.children].map(card => card.id), half:[...grid.querySelectorAll('.card.half')].map(card => card.id)})); } catch (_) {} }
  const update = () => {
    const now = Date.now();
    document.querySelectorAll('[data-run-started-at]').forEach(duration => {
      const started = Date.parse(duration.dataset.runStartedAt || '');
      if (!Number.isFinite(generatedTime) || generatedTime > now || now - generatedTime > 120000) {
        duration.textContent = 'Activity observation expired';
        return;
      }
      if (!Number.isFinite(started) || started > now) {
        duration.textContent = 'Unavailable';
        return;
      }
      let seconds = Math.floor((now - started) / 1000);
      const days = Math.floor(seconds / 86400); seconds %= 86400;
      const hours = Math.floor(seconds / 3600); seconds %= 3600;
      const minutes = Math.floor(seconds / 60); seconds %= 60;
      const parts = [];
      if (days) parts.push(days + 'd');
      if (hours || days) parts.push(hours + 'h');
      if (minutes || hours || days) parts.push(minutes + 'm');
      parts.push(seconds + 's');
      duration.textContent = parts.join(' ');
    });
    for (const section of sections) {
      const sample = Date.parse(section.dataset.sampledAt || '');
      const interval = Number(section.dataset.interval);
      const original = section.dataset.originalState;
      const freshness = section.querySelector('.freshness');
      const age = section.querySelector('.age');
      const values = section.querySelector('.source-values');
      const clock = section.querySelector('.clock-unavailable');
      const invalid = !Number.isFinite(generatedTime) || generatedTime > now ||
        (original !== 'unavailable' && (!Number.isFinite(sample) || sample > now ||
          !Number.isFinite(interval) || interval <= 0));
      if (invalid) {
        section.dataset.state = 'unavailable';
        freshness.textContent = 'Unavailable';
        age.textContent = 'Clock or timestamp invalid';
        values.hidden = true;
        clock.hidden = false;
      } else {
        values.hidden = false;
        clock.hidden = true;
        const state = original === 'unavailable' ? 'unavailable' :
          (original === 'stale' || now - sample > 2000 * interval ? 'stale' : 'fresh');
        section.dataset.state = state;
        freshness.textContent = state.charAt(0).toUpperCase() + state.slice(1);
        if (original === 'unavailable' || !Number.isFinite(sample)) {
          age.textContent = 'No verified observation';
        } else {
          const seconds = Math.floor((now - sample) / 1000);
          age.textContent = seconds < 60 ? seconds + ' s ago' :
            seconds < 3600 ? Math.floor(seconds / 60) + ' min ago' :
              Math.floor(seconds / 3600) + ' h ago';
        }
      }
    }
  };
  update();
  window.setInterval(update, 1000);
  window.setTimeout(() => window.location.reload(), 60000);
})();
"""


def _text(value: Any) -> str:
    if value is None:
        return 'Unavailable'
    return escape(str(value), quote=True)


def _time(value: Any, *, element_id: str = '') -> str:
    if value is None:
        return 'Unavailable'
    rendered = _text(value)
    identifier = f' id="{escape(element_id)}"' if element_id else ''
    return f'<time{identifier} datetime="{rendered}" data-local data-local-only>{rendered}</time>'


def _time_local(value: Any) -> str:
    if value is None:
        return 'Unavailable'
    rendered = _text(value)
    return f'<time datetime="{rendered}" data-local data-local-only>{rendered}</time>'


def _duration(start: Any, end: Any) -> str:
    """Format a completed run duration only when both source times are valid."""
    try:
        started = datetime.fromisoformat(str(start).replace('Z', '+00:00'))
        completed = datetime.fromisoformat(str(end).replace('Z', '+00:00'))
        seconds = int((completed - started).total_seconds())
        if started.tzinfo is None or completed.tzinfo is None or seconds < 0:
            return 'Unavailable'
    except (AttributeError, TypeError, ValueError, OverflowError):
        return 'Unavailable'
    minutes, seconds = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    days, hours = divmod(hours, 24)
    parts = []
    if days:
        parts.append(f'{days}d')
    if hours or days:
        parts.append(f'{hours}h')
    if minutes or hours or days:
        parts.append(f'{minutes}m')
    parts.append(f'{seconds}s')
    return ' '.join(parts)


def _metric(label: str, value: Any, *, kind: str = '') -> str:
    classes = 'missing' if value is None else (
        'number' if isinstance(value, (int, float)) and not isinstance(value, bool) else ''
    )
    return (
        f'<div class="metric" data-kind="{escape(kind)}"><dt>{escape(label)}</dt>'
        f'<dd class="{classes}">{_text(value)}</dd></div>'
    )


def _metric_grid(data: dict, fields: tuple) -> str:
    return '<dl class="metric-grid">' + ''.join(
        _metric(label, data.get(key)) for label, key in fields
    ) + '</dl>'


def _detail(label: str, content: str) -> str:
    """Insert content already escaped by _text or _time."""
    return f'<dt>{escape(label)}</dt><dd>{content}</dd>'


def _section(name: str, title: str, source: dict, content: str, *, extra_class: str = '') -> str:
    state = source.get('status', 'unavailable')
    if state not in {'fresh', 'stale', 'unavailable'}:
        state = 'unavailable'
    sample = source.get('sampled_at')
    classes = f'card {extra_class}'.strip()
    return f'''<section class="{classes}" id="{name}" aria-labelledby="{name}-heading"
      data-source="{name}" data-state="{state}" data-original-state="{state}"
      data-sampled-at="{_text(sample) if sample else ''}" data-interval="{_text(source.get('interval_seconds'))}">
      <div class="section-head"><h2 id="{name}-heading">{escape(title)}</h2>
      <span class="card-grip" draggable="true" title="Drag to move this card">Move</span>
      <span class="freshness">{state.capitalize()}</span></div>
      <button class="card-resize" type="button" aria-label="Drag to resize this card"></button>
      <div class="clock-unavailable" hidden role="status">Unavailable: the browser clock or source timestamp is invalid.</div>
      <div class="source-values">{content}</div>
      <div class="source-meta">
        <p>Source: {_text(source.get('label'))}</p>
        <p>Last successful observation: {_time(sample)} · <span class="age" aria-live="off">{'Age calculated in browser' if sample else 'No verified observation'}</span></p>
      </div></section>'''


def _companies(data: dict) -> str:
    return (
        '<dl class="metric-grid">'
        + _metric('Monitored companies', data.get('monitored_count'))
        + '</dl><dl class="detail">'
        + _detail('Latest successful company fetch', _time(data.get('last_successful_scan')))
        + '</dl><p class="note">Company count reflects the local summary scope.</p>'
    )


def _overview(companies: dict, wrapper: dict, health: dict) -> str:
    """Compact at-a-glance status for the two primary operational agents."""
    return (
        '<dl class="metric-grid">'
        + _metric('Monitored companies', companies.get('monitored_count'))
        + _metric('Wrapper agent', wrapper.get('task_status'))
        + _metric('System health', health.get('mulelab_status'))
        + '</dl><p class="note">See the detailed Wrapper Agent and System Health cards for the full observations.</p>'
    )


def _pending_dates(data: dict) -> str:
    dates = data.get("dates", [])
    coverage = data.get("coverage")
    rows = "".join(
        f'<div class="event"><strong>{_text(item["date"])}</strong>'
        f'<span>{"≥ " if coverage == "bounded_tail" else ""}{_text(item["pending"])} pending</span></div>'
        for item in dates
    )
    return (
        '<p class="note">New Job History rows with Added to Opportunities? = Pending, '
        'grouped by First Seen calendar date in the last observed spreadsheet baseline. '
        'Jobs already rejected or accepted are excluded. Counts change when reviews or manual decisions change.</p>'
        + (f'<p class="coverage">Bounded sample: {_text(data.get("rows_observed"))} most recent row IDs. '
           'Counts are lower bounds, not complete date totals. Older rows may also match.</p>'
           if coverage == "bounded_tail" else '')
        + (rows or '<p>No verified pending-date counts.</p>')
        + '<p class="note">First Seen has no scan ID. Multiple scans on one date share these totals; '
          'the date counts cannot be allocated to individual scans. Local baseline may lag Sheets.</p>'
    )


def _job_volume(data: dict) -> str:
    return (
        '<dl class="metric-grid">'
        + _metric('Jobs processed locally (last run)', data.get('locally_processed_jobs'))
        + '</dl><dl class="detail">'
        + _detail('Saved report modified', _time(data.get('report_at')))
        + '</dl><p class="note">Inventory job entries processed by the local pipeline. '
        'May include previously known jobs or retries. Exact downloaded and newly added jobs are unavailable from this report.</p>'
    )


def _cycles(data: dict) -> str:
    identity = _text(data.get('cycle_id'))
    status = _text(data.get('cycle_status'))
    if data.get('cycle_status') == 'In Progress':
        status = {'paused': 'Paused at last observation', 'running': 'Running at last observation'}.get(
            data.get('scraper_status'), 'Unfinished · activity unverified')
    outcomes = ''.join([
        _metric('Complete', data.get('complete'), kind='complete'),
        _metric('Partial group', data.get('partial'), kind='partial'),
        _metric('Blocked / other exceptions', data.get('exceptions'), kind='exceptions'),
        _metric('Remaining at checkpoint', data.get('remaining'), kind='remaining'),
    ])
    details = ''.join([
        _detail('Company scope', _text(data.get('scope'))),
        *([_detail('Run started', _time(data.get('started_at')))]
          if data.get('cycle_status') == 'In Progress' and data.get('started_at') else []),
        *([_detail('Running for', '<span data-run-started-at="' + _text(data.get('started_at')) + '">Calculating…</span>')]
          if data.get('cycle_status') == 'In Progress' and data.get('scraper_status') == 'running' and data.get('started_at') else []),
        _detail('Observed scraper state', _text(data.get('scraper_status'))),
        _detail('Last checkpoint', _time(data.get('last_checkpoint_at'))),
        _detail('Cycle completed', _time(data.get('completed_at'))),
        _detail('Latest clean cycle', _time(data.get('last_clean_cycle_at'))),
        _detail('Observed active cycles', _text(data.get('active_cycles'))),
        _detail('Exact active workers', _text(data.get('exact_active_workers'))),
        _detail('Exact waiting queue', _text(data.get('exact_waiting_queue'))),
    ])
    runs = data.get('recent_runs', [])
    if runs:
        run_rows = (
            '<div class="run-table" role="table" aria-label="Last five scan runs">'
            '<div class="run-head" role="columnheader">Run</div>'
            '<div class="run-head" role="columnheader">Completed</div>'
            '<div class="run-head" role="columnheader">Duration</div>'
            '<div class="run-head run-number" role="columnheader">Complete</div>'
            '<div class="run-head run-number" role="columnheader">Partial</div>'
            '<div class="run-head run-number" role="columnheader">Blocked / other</div>'
            '<div class="run-head run-number" role="columnheader">Total</div>'
            + ''.join(
                '<div role="cell"><span class="cycle-id">' + _text(run['cycle_id']) + '</span></div>'
                + '<div role="cell">' + _time_local(run['completed_at']) + '</div>'
                + '<div role="cell">' + _duration(run.get('started_at'), run.get('completed_at')) + '</div>'
                + '<div class="run-number" role="cell">' + _text(run['complete']) + '</div>'
                + '<div class="run-number" role="cell">' + _text(run['partial']) + '</div>'
                + '<div class="run-number" role="cell">' + _text(run['exceptions']) + '</div>'
                + '<div class="run-number" role="cell">' + _text(run['scope']) + '</div>'
                for run in runs
            ) + '</div>'
        )
    else:
        run_rows = '<p class="note">No verified recent run history.</p>'
    return (
        f'<p class="summary"><strong>{status}</strong><span class="cycle-id">{identity}</span></p>'
        f'<dl class="metric-grid">{outcomes}</dl>'
        '<div class="cycle-layout">'
        f'<section class="cycle-group"><h3>Cycle details</h3><dl class="detail">{details}</dl></section>'
        '<section class="cycle-group"><h3>Last 5 runs</h3>' + run_rows
        + '</section></div><p class="note">Grouped local summary. Strict failed, blocked and partial subtypes require verified detail. '
        'Remaining is a persisted checkpoint count. Exact occupancy and waiting work require independent evidence. '
        'Clean cycle time does not establish full-population coverage.</p>'
    )


def _bar(counts: list[int]) -> str:
    total = sum(counts)
    if total <= 0:
        return '<div class="bar" aria-hidden="true"></div>'
    return '<div class="bar" aria-hidden="true">' + ''.join(
        f'<span class="segment-{kind}" style="width:{100 * count / total:.4f}%"></span>'
        for count, kind in zip(counts, ('complete', 'partial', 'exceptions'))
    ) + '</div>'


def _activity(data: dict, *, fixture=True) -> str:
    rows = []
    for item in data.get('history', []):
        counts = [item.get(key) for key in ('complete', 'partial', 'exceptions')]
        bar = _bar(counts) if all(type(v) is int and v >= 0 for v in counts) else ''
        label = _text(item.get('hour'))
        # Keep the date and hour visible; exact UTC timestamp remains accessible.
        if isinstance(item.get('hour'), str) and len(item['hour']) >= 13:
            label = escape(item['hour'][5:13].replace('T', ' '))
        description = (
            f"{_text(counts[0])} complete, {_text(counts[1])} partial group, "
            f"{_text(counts[2])} exceptions"
        )
        rows.append(
            f'<div class="activity-row"><span title="{_text(item.get("hour"))} UTC">{label}</span>'
            f'<div>{bar}<span>{description}</span></div><span>{_text(item.get("cycles"))} {"cycle" if item.get("cycles") == 1 else "cycles"}</span></div>'
        )
    events = ''.join(
        f'<div class="event"><strong>{_text(event.get("type"))}</strong>{_time(event.get("at"))}</div>'
        for event in data.get('events', [])
    )
    def pending_label(scan):
        if scan.get("pending_coverage") == "exact":
            return f'{_text(scan["pending_confirmed"])} newly published Pending jobs'
        if scan.get("pending_coverage") == "lower_bound":
            return (f'≥ {_text(scan["pending_confirmed"])} confirmed Pending arrivals; '
                    f'{_text(scan["pending_unsettled"])} unsettled; exact total unavailable')
        return "per-scan pending count unavailable"

    recent_scans = ''.join(
        f'<div class="event"><strong>{_time(item["completed_at"])} · {_text(item["cycle_id"])}</strong>'
        f'<span>{_text(item["cycle_status"])} · {pending_label(item)}</span></div>'
        for item in data.get("recent_scans", [])
    )
    coverage = data.get('coverage')
    coverage_note = (
        '<p class="note">Verified retained-window coverage.</p>' if coverage == 'complete' else
        '<p class="coverage">Incomplete or unavailable window coverage. Hours without observations cannot be counted as zero.</p>'
    )
    return (
        '<h3>Last six completed scans</h3><p class="note">Newly published Pending jobs are counted at publication, before later review. Historical scans without receipts are unavailable.</p>'
        + (recent_scans or '<p>No verified recent completed scans.</p>')
        + '<div class="activity-split"><div><h3>Terminal-cycle cohorts · 24 UTC hourly slots</h3>'
        '<p class="note">Bucketed by cycle completion hour (UTC); the current hour may be partial. These counts describe retained local cycle cohorts, '
        'which can include the same company in multiple cycles.</p>'
        + coverage_note
        + '<div class="legend"><span><i class="segment-complete"></i>Complete</span>'
        '<span><i class="segment-partial"></i>Partial group</span>'
        '<span><i class="segment-exceptions"></i>Exceptions</span></div>'
        + (''.join(rows) or '<p>Unavailable: no verified hourly observations.</p>')
        + ('</div><div><h3>Recent operational events</h3>'
           + (events or '<p>No verified recent event records.</p>') + '</div>' if fixture else '</div>')
        + '</div>'
    )


def _partial_scans(scans: dict | None) -> str:
    if scans is None:
        return '<p>Per-scan company details are unavailable.</p>'
    if not scans:
        return ''
    rows = []
    for cycle, groups in scans.items():
        count = sum(len(ids) for ids in groups.values())
        rows.append(f'<details><summary>{_text(cycle)} · {count} partial'
                    f'{"s" if count != 1 else ""}</summary>')
        for status, labels in (('Engineering request', PARTIAL_REQUEST_REASONS),
                               ('Investigation', PARTIAL_QUESTIONS), ('Hold', PARTIAL_HOLDS)):
            for code, label in labels.items():
                ids = groups.get(code)
                if ids:
                    rows.append(f'<p><strong>{status} · {escape(label)}</strong><br>'
                                + escape(', '.join(sorted(ids))) + '</p>')
        rows.append('</details>')
    return ('<details><summary>Current case disposition by scan</summary>'
            + ''.join(rows) + '</details>')


def _partial_intake(data: dict | None, *, preview: bool = False) -> str:
    heading = '<h3>Partial scan cases</h3>'
    if preview:
        heading += ('<p class="note"><strong>Saved scan preview — intake not yet installed.</strong> '
                    'These classifications are from the December 5 full scan and TGW replay. '
                    'They are historical, not a live investigation or engineering queue.</p>')
    if data is None:
        return heading + '<p>Partial case counts are unavailable.</p>'
    fields = (
        ('Cases', 'cases'), ('Scan occurrences', 'occurrences'),
        ('Occurrences with evidence', 'with_evidence'), ('Cases routed to engineering', 'request_cases'),
        ('Investigations', 'investigations'), ('Cases on hold', 'holds'),
        ('Distinct linked requests', 'requests'), ('Requests in saved replay' if preview else 'Current engineering requests', 'current_requests'),
        ('Requests shared by employers', 'shared_requests'),
    )
    sections = [heading, _metric_grid(data, fields)]
    for key, title, labels in (('questions', 'Open investigation questions', PARTIAL_QUESTIONS),
                               ('reasons', 'Reasons for holds', PARTIAL_HOLDS)):
        items = ''.join(_detail(label, _text(data[key][code])) for code, label in labels.items()
                        if data[key].get(code))
        if items:
            sections.append(f'<h4>{title}</h4><dl class="detail">{items}</dl>')
    sections.append('<p class="note">Each partial counts once per employer and scan. Repeat scans can '
                    'add an occurrence to an existing case. Linked requests include retained request history.</p>')
    sections.append(_partial_scans(data.get('scans')))
    return ''.join(sections)


def _wrapper(data: dict, *, fixture: bool = True, repair: dict | None = None) -> str:
    repair = repair or {}
    ordinary = (
        ('Current repair requests', 'total'), ('Eligible waiting', 'waiting'),
        ('Selected for work', 'selected'), ('Blocked', 'blocked'),
        ('Other holds', 'other_holds'), ('Awaiting live validation', 'awaiting_validation'),
        ('Live validated', 'validated'),
    )
    task_data = dict(data)
    if data.get('paused') is not None and data.get('blocked') is not None:
        task_data['other_holds'] = max(0, data['paused'] - data['blocked'])
    if repair.get('data'):
        observed = repair['data']
        for source, target in (
            ('task_queued', 'queued'), ('task_active', 'active'),
            ('task_blocked', 'blocked'), ('task_other_holds', 'other_holds'),
            ('task_awaiting_validation', 'awaiting_validation'),
        ):
            task_data[target] = observed.get(source)
    disposition = repair.get('data', {}).get('validation_dispositions')
    if disposition is not None:
        task_data['awaiting_validation'] = disposition['eligible']
    fields = (
        ('Retained task status', 'task_status'), ('Task phase', 'phase'),
        ('Jetson task queue (queued)', 'queued'), ('Active tasks', 'active'),
        ('Inference dispatching', 'inference_dispatching'),
        ('Awaiting live validation', 'awaiting_validation'), ('Blocked', 'blocked'),
        ('Other holds', 'other_holds'), ('Wrappers created', 'created'),
        ('Proven good', 'proven_good'), ('Proven bad', 'proven_bad'),
    )
    return (
        '<h3>Collector repair request queue</h3>'
        + _metric_grid(repair.get('data', {}), ordinary)
        + '<p class="note">Current source-matched requests; excludes historical task attempts. '
          'Eligibility precedes final native admission. Observation: '
        + _text(repair.get('status', 'unavailable')) + ' · ' + _time(repair.get('sampled_at')) + '</p>'
        + _partial_intake(repair.get('data', {}).get('partials') or repair.get('data', {}).get('partial_preview'),
                          preview=bool(repair.get('data', {}).get('partial_preview') is not None and
                                       repair.get('data', {}).get('partials') is None))
        + '<h3>Wrapper / Jetson task queue</h3>'
        + (_metric_grid(disposition, (
            ('Eligible for native admission check', 'eligible'),
            ('Historical special-cycle hold', 'historical_special_cycle'),
            ('Superseded task', 'superseded'),
            ('Operator-stopped task', 'operator_stopped'),
            ('Other admission hold', 'other_hold'),
        )) + '<p class="note">These are read-only admission prechecks, not permission to run.</p>'
           if disposition is not None else
           '<p class="note">Awaiting live validation is a retained task label; eligibility is unknown.</p>')
        + _metric_grid(task_data, fields)
        + '<p class="note">Proven bad is unavailable until failed live validations can be counted reliably.</p>'
        + '<p class="note">Retained task attempts, including historical holds. Queued is the task queue, '
          'not the number of model-server requests. Queue and hold counts share the ordinary-request observation above when available. Other task metrics use the card observation below. Counts in the two groups overlap; do not add them.</p>'
    )


def _health(data: dict) -> str:
    transformed = dict(data)
    for key, suffix in (('gpu_percent', '%'), ('memory_percent', '%'),
                        ('temperature_c', ' °C'), ('storage_percent', '%')):
        if data.get(key) is not None:
            transformed[key] = f'{data[key]}{suffix}'
    fields = (
        ('Collector services', 'mulelab_status'), ('Jetson Ollama route', 'jetson_status'),
        ('Ollama reachability', 'ollama_status'), ('Loaded models', 'loaded_models'),
        ('GPU load', 'gpu_percent'), ('Memory utilization', 'memory_percent'),
        ('GPU temperature', 'temperature_c'), ('Storage utilization', 'storage_percent'),
        ('Inference activity', 'inference_activity'),
    )
    return _metric_grid(transformed, fields) + '<p class="note">Hardware requires a restricted observation source. Model residency does not establish inference activity.</p>'


def _events(data: dict) -> str:
    events = "".join(
        f'<li>{_time(event["at"])} · {_text(event["type"].replace("_", " "))}</li>'
        for event in data.get("events", [])
    )
    return f'<ul>{events}</ul>' if events else '<p>No verified recent event records.</p>'


def _wrapper_services(data: dict) -> str:
    return _metric_grid(data, (("Host service", "service_status"), ("Tunnel", "tunnel_status"), ("Ollama tunnel", "ollama_tunnel_status")))


def _experience(data: dict) -> str:
    return _metric_grid(data, (("Retained experience cases", "experience_cases"),))


def render(view: dict, *, fixture: bool = True) -> str:
    """Render normalized source data as one standalone document."""
    sources = view.get('sources', {})

    def section(name: str, title: str, body) -> str:
        source = sources.get(name, {})
        return _section(name, title, source, body(source.get('data', {})))

    overview_content = _overview(
        sources.get('companies', {}).get('data', {}),
        sources.get('wrapper', {}).get('data', {}),
        sources.get('health', {}).get('data', {}),
    )
    overview_sources = [sources.get(name, {}) for name in ('wrapper', 'health')]
    overview_status = (
        'unavailable' if any(item.get('status') == 'unavailable' for item in overview_sources)
        else 'stale' if any(item.get('status') == 'stale' for item in overview_sources)
        else 'fresh'
    )
    overview_sampled_at = max((item.get('sampled_at') or '' for item in overview_sources), default='')
    sections = ('<div class="dashboard-grid" id="dashboard-cards">'
        + _section('companies', 'Overview',
                   {'status': overview_status,
                    'sampled_at': overview_sampled_at or None,
                    'interval_seconds': min((item.get('interval_seconds') or 0 for item in overview_sources), default=0),
                    'label': 'Wrapper agent and system health'},
                   overview_content, extra_class='overview-card')
        + section('cycles', 'Latest identified cycle', _cycles)
        + section('wrapper', 'Wrapper agent', lambda data: _wrapper(data, fixture=fixture, repair=sources.get('repair_queue', {})))
        + section('health', 'System health', _health)
        + section('pending_dates', 'New pending jobs by first-seen date', _pending_dates)
        + section('job_volume', 'Processed inventory volume', _job_volume)
        + section('activity', 'Activity and events' if fixture else 'Recent cycle activity', lambda data: _activity(data, fixture=fixture))
    )
    if not fixture:
        sections += section('events', 'Recent operational events', _events)
        sections += section('wrapper_services', 'Wrapper service observations', _wrapper_services)
        sections += section('experience', 'Experience library', _experience)
    sections += '</div>'
    generated = _time(view.get('generated_at'), element_id='generated-at')
    mode_label = 'Synthetic fixture preview' if fixture else 'Read-only operational observations'
    footer_label = 'Read-only fixture prototype' if fixture else 'Read-only static dashboard'
    return f'''<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; connect-src 'none'; base-uri 'none'; form-action 'none'">
<title>Job Scraper Monitor</title><style>{_STYLE}</style></head>
<body><a class="skip" href="#main">Skip to dashboard</a><header>
<span class="fixture-tag">{mode_label}</span>
<h1>Job scraper monitor</h1>
<p>Operational checkpoint, wrapper and infrastructure observations</p>
<p>Generated: {generated}</p></header>
<nav aria-label="Dashboard sections">
<a href="#companies">Overview</a><a href="#cycles">Cycle outcomes</a><a href="#pending_dates">New pending jobs</a><a href="#activity">Activity</a>
<a href="#wrapper">Wrapper</a><a href="#health">System health</a></nav>
<main id="main">{sections}</main>
<footer>{footer_label} · Page refreshes every 60 seconds. Source ages update independently.</footer>
<script>{_SCRIPT}</script></body></html>'''
