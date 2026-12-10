from datetime import datetime, timezone
from monitoring_dashboard.repair_queue_probe import classify
from monitoring_dashboard.contract import normalize
from monitoring_dashboard.render import render

NOW = datetime(2026, 12, 5, 12, tzinfo=timezone.utc)


def test_disjoint_request_counts_and_card_sources():
    rows = [{'id': str(i)} for i in range(8)]
    states = {
        '0': {'id':'pilot', 'status':'RUNNING'},
        '1': {'id':'blocked','status':'PAUSED_BLOCKED'},
        '2': {'id':'validation','status':'AWAITING_LIVE_VALIDATION'},
        '3': {'id':'held','status':'PAUSED'},
        '4': {'id':'validated','status':'LIVE_VALIDATED'},
        '5': {'id':'prepared','status':'PAUSED'},
    }
    counts = classify(None, rows, registered=lambda _, row:states.get(row['id']),
                      unused=lambda state:state['id']=='prepared',
                      resumable=lambda *_:False, prior=lambda _,row:row['id']=='6', pilot='pilot')
    assert counts == {'total':8,'waiting':2,'selected':1,'blocked':1,
                      'other_holds':2,'awaiting_validation':1,'validated':1}
    counts.update(task_queued=0,task_active=1,task_blocked=9,task_other_holds=2,task_awaiting_validation=1)
    raw={'version':1,'sources':{'repair_queue':{'status':'ok','sampled_at':NOW.isoformat(),
          'interval_seconds':60,'data':counts}}}
    view=normalize(raw,NOW)
    assert view['sources']['repair_queue']['status']=='fresh'
    html=render(view,fixture=False)
    for label in ('Collector repair request queue','Jetson task queue (queued)','Other holds','Awaiting live validation'):
        assert label in html
    raw['sources']['repair_queue']['data']['total']=9
    assert normalize(raw,NOW)['sources']['repair_queue']['status']=='unavailable'
