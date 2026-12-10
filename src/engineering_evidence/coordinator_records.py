"""Offline state and assignment identity helpers extracted from the coordinator."""
import hashlib
import json


def campaign_manifest_digest(state):
    """Stable digest for the reviewed assignment entry, not runtime state."""
    entry = {key: state.get(key) for key in ('objective', 'tests', 'integration')}
    encoded = json.dumps(entry, sort_keys=True, separators=(',', ':')).encode()
    return hashlib.sha256(encoded).hexdigest()


def task_state_digest(state):
    encoded = json.dumps(state, sort_keys=True, separators=(',', ':')).encode()
    return hashlib.sha256(encoded).hexdigest()
