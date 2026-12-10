"""Separate optional browser observations from evidence eligible for repair."""
import re
from urllib.parse import urlsplit

from .partial_pagination import valid_listing_diagnostic
from .partial_wrapper_evidence import confirmed_page_example


def _strings(values, *, count, length):
    return (type(values) is list and len(values) <= count
            and all(type(value) is str and len(value) <= length for value in values))


def _generic_valid(value):
    fields = {'schema', 'company_id', 'board', 'source', 'affected_count',
              'attempted_count', 'max_attempts', 'affected_identity_sha256',
              'stop_operation', 'observations'}
    return (set(value) == fields and value['schema'] == 'partial_intake_diagnostic_v1'
            and value['source'] == value['board']
            and all(type(value[key]) is int and value[key] > 0 for key in
                    ('affected_count', 'attempted_count', 'max_attempts'))
            and value['affected_count'] == value['attempted_count']
            and isinstance(value['affected_identity_sha256'], str)
            and re.fullmatch(r'[0-9a-f]{64}', value['affected_identity_sha256'])
            and _strings(value['observations'], count=20, length=240)
            and isinstance(value['stop_operation'], str) and 0 < len(value['stop_operation']) <= 80)


def _provider_valid(value):
    fields = {'schema', 'company_id', 'configured_source', 'final_url',
              'discovered_destinations', 'public_job_link_count', 'board_host',
              'employer_scope_verified', 'stop_operation'}
    if (set(value) != fields or value['schema'] != 'provider_link_diagnostic_v1'
            or type(value['public_job_link_count']) is not int or value['public_job_link_count'] < 0
            or type(value['employer_scope_verified']) is not bool
            or not _strings(value['discovered_destinations'], count=20, length=512)
            or not isinstance(value['final_url'], str) or not 0 < len(value['final_url']) <= 512
            or not isinstance(value['stop_operation'], str) or not 0 < len(value['stop_operation']) <= 80):
        return False
    try:
        return bool(value['board_host']) and urlsplit(value['final_url']).hostname == value['board_host']
    except ValueError:
        return False


def separate_fetch_evidence(value, company, payload):
    """Validate each optional component independently. Keep only static rejection reasons."""
    if value is None:
        return None, {}
    if type(value) is not dict or not value:
        return None, {'rejected': {'case_evidence': 'invalid format'}}
    legacy = dict(value)
    diagnostics = {}
    rejected = {}
    for name, source_key, validator in (
            ('generic_partial', 'board', _generic_valid),
            ('provider_link', 'configured_source', _provider_valid)):
        if name not in legacy:
            continue
        entry = legacy.pop(name)
        reason = _binding_error(entry, company, payload, source_key)
        if reason or not validator(entry):
            rejected[name] = reason or 'invalid format'
        else:
            diagnostics[name] = entry
    if legacy:
        reason = _binding_error(legacy, company, payload, 'board')
        if reason or not (confirmed_page_example(legacy) or valid_listing_diagnostic(legacy)):
            rejected['case_evidence'] = reason or 'invalid format'
            legacy = None
    if rejected:
        diagnostics['rejected'] = rejected
    return legacy or None, diagnostics


def _binding_error(entry, company, payload, source_key):
    if type(entry) is not dict:
        return 'invalid format'
    if payload.get('inventory_status') != 'partial':
        return 'inventory is not partial'
    if entry.get('company_id') != company:
        return 'company mismatch'
    if not payload.get('source_url') or entry.get(source_key) != payload['source_url']:
        return 'source mismatch'
    return None
