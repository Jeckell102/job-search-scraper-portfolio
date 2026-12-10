"""Pure evidence hashing extracted from the development coordinator."""
import hashlib
import json
import re

_VOLATILE = {'seconds', 'render_seconds', 'elapsed', 'elapsed_seconds', 'elapsed_ms',
             'duration', 'duration_seconds', 'duration_ms', 'timestamp', 'timestamps',
             'created', 'created_at', 'fetched_at', 'retrieved_at', 'execution_location'}


def manifest_digest(manifest):
    return hashlib.sha256(json.dumps(manifest, sort_keys=True).encode()).hexdigest()


def _stable(value, *, test_output=False):
    if isinstance(value, dict):
        return {k: _stable(v, test_output=test_output and k == 'output')
                for k, v in value.items() if k not in _VOLATILE}
    if isinstance(value, list):
        return [_stable(v, test_output=test_output) for v in value]
    if isinstance(value, str) and test_output:
        value = re.sub(r'\x1b\[[0-9;]*m', '', value)
        value = re.sub(r'\bin \d+(?:\.\d+)?(?:s| seconds?)\b', 'in <duration>', value)
        value = re.sub(r'(?m)^(Ran \d+ tests? in )\d+(?:\.\d+)?s$', r'\1<duration>', value)
        value = re.sub(r'(?m)^\d+(?:\.\d+)?s(\s+(?:setup|call|teardown)\s+)', r'<duration>\1', value)
    return value


def evidence_fingerprint(receipt):
    """Stable successful observations only; keep complete raw receipts separately."""
    result = receipt.get('result')
    if not isinstance(result, dict) or not result.get('ok'):
        return None
    stable = _stable(result)
    if receipt.get('name') == 'code_test' and isinstance(stable.get('result'), dict):
        value = stable['result']
        if isinstance(value.get('output'), str):
            value['output'] = _stable(value['output'], test_output=True)
    payload = {'name': receipt.get('name'), 'arguments': receipt.get('arguments', {}), 'result': stable}
    return hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
