"""Precedent suggestions for over-limit refrigerated net-weight review.

Signed history is the existing observation/case_verdict flow: a captured
declaration query becomes a case, and an operator closes it with a
``confirmed`` verdict.  A case whose verdict path first recorded
``needs_revision`` and only later was confirmed is a changed ruling (曾改判).

Suggestions match the cargo identity that the posting index already uses:
document line kind (舱单/箱单), normalized abbreviation, equipment (箱型)
and measurement basis (计量口径, e.g. net weight).

Each recommendation issued for a review order (复核单) is persisted as an
immutable generation.  Retrying the same order against the same rule and
incident heads returns the stored generation instead of adding a second
suggestion.  A publication update advances the rule head; the stored
generation is then reported stale and a re-request issues a new revision.
"""
import json
import sqlite3
import threading
from collections import OrderedDict

from ..codec import encode, payload_hash
from ..errors import ServiceError
from . import decisions, journal, semantics, withdrawals

USABLE = 'usable'
WARNING_ONLY = 'warning_only'

REASON_CURRENT = 'evidence_current'
REASON_DEACTIVATED = 'evidence_deactivated'
REASON_RULE_SUPERSEDED = 'rule_superseded'
REASON_WITHHELD = 'evidence_withheld'
REASON_UNRESOLVED = 'evidence_unresolved'

# Immutable recommendation generations and state-keyed live computations are
# cached in-process so a burst of 32 readbacks does not re-parse half a
# megabyte of JSON behind the GIL.  Keys include the database file and a cheap
# state fingerprint; cached objects are treated as read-only.
_RECOMMENDATION_CACHE = OrderedDict()
_LIVE_CACHE = OrderedDict()
_CACHE_LIMIT = 256
_CACHE_LOCK = threading.Lock()


def _cache_put(cache, key, value):
    cache[key] = value
    cache.move_to_end(key)
    while len(cache) > _CACHE_LIMIT:
        cache.popitem(last=False)


def _cache_get_or_load(cache, key, loader):
    value = cache.get(key)
    if value is not None:
        cache.move_to_end(key)
        return value
    with _CACHE_LOCK:
        value = cache.get(key)
        if value is None:
            value = loader()
            _cache_put(cache, key, value)
        return value


def _database_path(db):
    try:
        row = db.execute("PRAGMA database_list").fetchone()
        return row[2] if row is not None and row[2] else ':memory:'
    except sqlite3.Error:  # pragma: no cover - defensive
        return ':memory:'


def _state_fingerprint(db):
    # History tables are append-only and releases/incidents only advance their
    # heads, so counts plus head sequences fully describe the compute inputs.
    observations = db.execute('SELECT COUNT(*) AS c FROM observation').fetchone()['c']
    verdicts = db.execute('SELECT COUNT(*) AS c FROM case_verdict').fetchone()['c']
    return (journal.current(db), withdrawals.sequence(db), observations, verdicts)

ORDER_FIELDS = ('order', 'order_id', 'review_order', 'review', 'ticket', 'case', 'case_id')
ALIAS_FIELDS = ('alias', 'abbreviation', 'abbrev')
EQUIPMENT_FIELDS = ('equipment', 'box_type', 'container_type', 'container')


def setup(db):
    db.execute('''CREATE TABLE IF NOT EXISTS precedent_recommendation(
        order_id TEXT NOT NULL,
        revision INTEGER NOT NULL,
        recommendation_key TEXT NOT NULL UNIQUE,
        query_digest TEXT NOT NULL,
        criteria TEXT NOT NULL,
        rule_version INTEGER NOT NULL,
        incident_sequence INTEGER NOT NULL,
        operator TEXT NOT NULL DEFAULT '',
        snapshot TEXT NOT NULL,
        state TEXT NOT NULL DEFAULT 'active' CHECK(state IN ('active','superseded')),
        created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
        PRIMARY KEY(order_id, revision)
    ) WITHOUT ROWID''')
    db.execute('''CREATE UNIQUE INDEX IF NOT EXISTS precedent_recommendation_generation
        ON precedent_recommendation(order_id, query_digest, rule_version, incident_sequence)''')
    db.execute('CREATE INDEX IF NOT EXISTS precedent_recommendation_order '
               'ON precedent_recommendation(order_id, revision DESC)')


def order_identifier(data):
    value = None
    for field in ORDER_FIELDS:
        if data.get(field) is not None:
            value = data[field]
            break
    return journal.identifier(value, 'order')


def _field(data, fields):
    for field in fields:
        if data.get(field) is not None:
            return data[field]
    return None


def criteria_from_input(data):
    """Normalize either an interpret-style query or key-only suggestion input."""
    nested = data.get('query')
    source = nested if isinstance(nested, dict) else data
    quantity = source.get('quantity')
    if isinstance(quantity, str) and quantity.strip():
        prepared = semantics.query(source)
        return {
            'line_kind': prepared['line_kind'],
            'alias': prepared['alias'],
            'equipment': prepared['equipment'],
            'basis': prepared['basis'],
            'dimension': prepared['dimension'],
            'quantity': str(prepared['amount']),
        }
    alias_raw = _field(source, ALIAS_FIELDS)
    if not isinstance(alias_raw, str):
        raise ValueError('alias must be the cargo abbreviation, e.g. MT')
    alias = semantics.ascii_text(journal.text(alias_raw, 'alias', 14)).rstrip('.')
    if not semantics.ALIAS.fullmatch(alias):
        raise ValueError('cargo_alias_is_invalid')
    equipment = semantics.one_of(_field(source, EQUIPMENT_FIELDS), semantics.EQUIPMENT, 'equipment')
    basis = source.get('basis')
    if basis is not None:
        semantics.one_of(basis, semantics.BASIS, 'basis')
    dimension = source.get('dimension', 'weight')
    semantics.one_of(dimension, semantics.DIMENSIONS, 'dimension')
    line_kind = semantics.one_of(source.get('line_kind', 'manifest'),
                                 ('manifest', 'packing-list'), 'line_kind')
    return {'line_kind': line_kind, 'alias': alias, 'equipment': equipment,
            'basis': basis, 'dimension': dimension, 'quantity': None}


def criteria_view(criteria):
    return {key: criteria[key] for key in ('line_kind', 'alias', 'equipment',
                                           'basis', 'dimension', 'quantity')}


def _signed_rows(db):
    """Observations whose latest verdict is a confirmed sign-off."""
    return db.execute('''
        SELECT o.case_id AS case_id, o.query AS query_json,
               o.version AS captured_version, o.status AS original_outcome,
               o.evidence_digests AS evidence_digests, o.entered_at AS entered_at,
               v.ordinal AS final_ordinal, v.operator AS signed_by,
               v.note AS final_note, v.checked_version AS checked_version,
               v.checked_incidents AS checked_incidents, v.assessed_at AS signed_at
        FROM observation AS o
        JOIN case_verdict AS v
          ON v.case_id = o.case_id
         AND v.ordinal = (
             SELECT MAX(w.ordinal) FROM case_verdict AS w WHERE w.case_id = o.case_id)
        WHERE v.verdict = 'confirmed'
        ORDER BY o.case_id
    ''').fetchall()


def _matches(stored_query, criteria):
    try:
        prepared = semantics.query(stored_query)
    except (ValueError, KeyError, TypeError):
        return False
    if prepared['line_kind'] != criteria['line_kind']:
        return False
    if prepared['alias'] != criteria['alias']:
        return False
    if prepared['equipment'] != criteria['equipment']:
        return False
    if criteria['basis'] is not None and prepared['basis'] != criteria['basis']:
        return False
    return True


def _relied_record_ids(db, row, stored_query):
    try:
        digests = json.loads(row['evidence_digests'] or '{}')
    except (ValueError, TypeError):
        digests = {}
    ids = sorted(key for key in digests if isinstance(key, str))
    if ids:
        return ids
    # Directly seeded history may omit capture fingerprints: fall back to the
    # posting records under the case identity at its signed release.
    try:
        term = semantics.terms(semantics.query(stored_query))[0]
    except (ValueError, KeyError, TypeError):
        return []
    version = row['checked_version'] or row['captured_version']
    rows = db.execute('SELECT record FROM term_posting WHERE version=? AND term=?',
                      (version, term)).fetchall()
    return sorted({item['record'] for item in rows})


def _chunks(values, size):
    values = list(values)
    for start in range(0, len(values), size):
        yield values[start:start + size]


def _batch_payloads(db, record_ids, versions):
    """Load published payloads for (version, record) pairs in a few queries."""
    payloads = {}
    ids = sorted(set(record_ids))
    for version in sorted(set(versions)):
        if not version or not ids:
            continue
        for chunk in _chunks(ids, 400):
            placeholders = ','.join('?' for _ in chunk)
            rows = db.execute(
                f'SELECT record,payload FROM published_record WHERE version=? '
                f'AND record IN ({placeholders})', (version, *chunk)).fetchall()
            for row in rows:
                payloads[(version, row['record'])] = row['payload']
    return payloads


def _evidence_for(record_ids, signed_version, head_version, payloads, incidents):
    details = []
    for record_id in record_ids:
        current_payload = payloads.get((head_version, record_id))
        signed_payload = payloads.get((signed_version, record_id))
        if current_payload is None:
            state = 'deactivated'
        elif signed_payload is not None and current_payload != signed_payload:
            state = 'updated'
        else:
            state = 'active'
        notes = incidents.get(record_id, [])
        details.append({
            'id': record_id,
            'state': state,
            'signed_version': signed_version,
            'current_version': head_version,
            'blocked': any(item.effect == 'block' for item in notes),
            'warned': any(item.effect == 'warn' for item in notes),
        })
    return details


def _disposition(evidence):
    if any(item['state'] == 'deactivated' for item in evidence):
        return WARNING_ONLY, REASON_DEACTIVATED
    if any(item['state'] == 'updated' for item in evidence):
        return WARNING_ONLY, REASON_RULE_SUPERSEDED
    if any(item['blocked'] for item in evidence):
        return WARNING_ONLY, REASON_WITHHELD
    if not evidence:
        return WARNING_ONLY, REASON_UNRESOLVED
    return USABLE, REASON_CURRENT


def summarize(items):
    counts = {'signed': len(items), USABLE: 0, WARNING_ONLY: 0, 'changed': 0,
              'changed_usable': 0, 'changed_warning_only': 0,
              'deactivated': 0, 'rule_updated': 0, 'withheld': 0}
    for item in items:
        counts[item['disposition']] += 1
        if item['changed']:
            counts['changed'] += 1
            if item['usable']:
                counts['changed_usable'] += 1
            else:
                counts['changed_warning_only'] += 1
        for evidence in item['evidence']:
            if evidence['state'] == 'deactivated':
                counts['deactivated'] += 1
            elif evidence['state'] == 'updated':
                counts['rule_updated'] += 1
            if evidence['blocked']:
                counts['withheld'] += 1
    return counts


def compute_precedents(db, criteria):
    """Return matching signed cases with current evidence dispositions."""
    cache_key = (_database_path(db), payload_hash(criteria), _state_fingerprint(db))
    cached = _LIVE_CACHE.get(cache_key)
    if cached is not None:
        _LIVE_CACHE.move_to_end(cache_key)
        return cached
    head_version = journal.current(db)
    incident_sequence = withdrawals.sequence(db)
    incidents = withdrawals.active(db)
    rows = _signed_rows(db)
    matched_ids = []
    stored_by_case = {}
    relied_by_case = {}
    signed_versions = set()
    all_record_ids = set()
    for row in rows:
        try:
            stored_query = json.loads(row['query_json'])
        except (ValueError, TypeError):
            continue
        if not _matches(stored_query, criteria):
            continue
        case_id = row['case_id']
        matched_ids.append(case_id)
        stored_by_case[case_id] = (row, stored_query)
        record_ids = _relied_record_ids(db, row, stored_query)
        relied_by_case[case_id] = record_ids
        signed_version = row['checked_version'] or row['captured_version']
        signed_versions.add(signed_version)
        all_record_ids.update(record_ids)
    paths = {}
    if matched_ids:
        placeholders = ','.join('?' for _ in matched_ids)
        verdicts = db.execute(
            f'SELECT case_id, verdict FROM case_verdict '
            f'WHERE case_id IN ({placeholders}) ORDER BY case_id, ordinal', matched_ids).fetchall()
        for verdict_row in verdicts:
            paths.setdefault(verdict_row['case_id'], []).append(verdict_row['verdict'])
    payload_versions = signed_versions | {head_version}
    payloads = _batch_payloads(db, all_record_ids, payload_versions)
    items = []
    for case_id, (row, stored_query) in stored_by_case.items():
        path = paths.get(case_id, ['confirmed'])
        # The terminal verdict is confirmed by the SQL filter; an earlier
        # needs_revision means the case was a changed ruling.
        changed = 'needs_revision' in path[:-1]
        signed_version = row['checked_version'] or row['captured_version']
        evidence = _evidence_for(relied_by_case[case_id], signed_version, head_version,
                                payloads, incidents)
        disposition, reason = _disposition(evidence)
        normalized = semantics.query(stored_query)
        items.append({
            'case': case_id,
            'changed': changed,
            'reversed': changed,
            'verdict_path': path,
            'final_verdict': 'confirmed',
            'ordinal': row['final_ordinal'],
            'operator': row['signed_by'],
            'signed_at': row['signed_at'],
            'conclusion': row['original_outcome'],
            'captured_version': row['captured_version'],
            'checked_version': row['checked_version'],
            'query_summary': {
                'quantity': str(normalized['amount']),
                'alias': normalized['alias'],
                'dimension': normalized['dimension'],
                'basis': normalized['basis'],
                'equipment': normalized['equipment'],
                'line_kind': normalized['line_kind'],
            },
            'disposition': disposition,
            'ruling': disposition,
            'usable': disposition == USABLE,
            'warning': disposition == WARNING_ONLY,
            'reason': reason,
            'evidence': evidence,
        })
    # Stable composition: usable first, newest sign-off first, case id tie-break.
    items.sort(key=lambda item: item['case'])
    items.sort(key=lambda item: item['signed_at'] or '', reverse=True)
    items.sort(key=lambda item: 0 if item['usable'] else 1)
    meta = {'rule_version': head_version, 'incident_sequence': incident_sequence}
    _cache_put(_LIVE_CACHE, cache_key, (items, meta))
    return items, meta


def interpret_with_precedents(db, data):
    """Normal query entry: ordinary interpretation plus live precedent list."""
    result = decisions.live_search(db, data)
    criteria = criteria_from_input(data)
    items, meta = compute_precedents(db, criteria)
    result['precedents'] = items
    result['suggestions'] = items
    result['precedent_counts'] = summarize(items)
    result['precedent_rule_version'] = meta['rule_version']
    return result


def preview(db, data):
    """Read-only precedent computation without issuing a recommendation."""
    criteria = criteria_from_input(data)
    items, meta = compute_precedents(db, criteria)
    return {
        'criteria': criteria_view(criteria),
        **meta,
        'total_matches': len(items),
        'counts': summarize(items),
        'precedents': items,
        'suggestions': items,
    }


preview.read_only = True


def has_order(data):
    return any(data.get(field) is not None for field in ORDER_FIELDS)


def suggest_entry(db, data):
    """Alias entry point: persist an order-bound recommendation when an order
    number is supplied, otherwise return the live precedent list."""
    if has_order(data):
        return recommend(db, data)
    return preview(db, data)


def _snapshot(order, revision, operator, criteria, meta, items, *, created):
    return {
        'order': order,
        'revision': revision,
        'created': created,
        'idempotent': not created,
        'operator': operator,
        'criteria': criteria_view(criteria),
        'rule_version': meta['rule_version'],
        'incident_sequence': meta['incident_sequence'],
        'total_matches': len(items),
        'counts': summarize(items),
        'precedents': items,
        'fresh': True,
        'stale': False,
    }


def recommend(db, data):
    """Issue (or idempotently replay) the precedent recommendation for an order."""
    order = order_identifier(data)
    operator = ''
    if data.get('operator') is not None:
        operator = journal.identifier(data['operator'], 'operator')
    criteria = criteria_from_input(data)
    head_version = journal.current(db)
    incident_sequence = withdrawals.sequence(db)
    if data.get('expected_version') is not None:
        expected = journal.integer(data['expected_version'], 0, journal.MAX_SEQUENCE,
                                  'expected_version')
        if expected != head_version:
            raise ServiceError(409, 'rule_head_changed',
                               'Reload the current publication before issuing a recommendation')
    if data.get('expected_incident_sequence') is not None:
        expected_incidents = journal.integer(data['expected_incident_sequence'], 0,
                                             journal.MAX_SEQUENCE, 'expected_incident_sequence')
        if expected_incidents != incident_sequence:
            raise ServiceError(409, 'incident_head_changed',
                               'Read the latest withdrawal sequence before issuing a recommendation')
    digest = payload_hash(criteria)
    db_path = _database_path(db)
    same_generation = db.execute('''SELECT revision, snapshot FROM precedent_recommendation
        WHERE order_id=? AND query_digest=? AND rule_version=? AND incident_sequence=?
        ORDER BY revision DESC LIMIT 1''',
                                  (order, digest, head_version, incident_sequence)).fetchone()
    if same_generation is not None:
        revision = same_generation['revision']
        cache_key = (db_path, order, revision)
        raw_snapshot = same_generation['snapshot']
        canonical = _cache_get_or_load(
            _RECOMMENDATION_CACHE, cache_key, lambda: json.loads(raw_snapshot))
        view = dict(canonical)
        view.update({'created': False, 'idempotent': True, 'revision': revision})
        view['suggestions'] = canonical['precedents']
        return view
    bound = db.execute('''SELECT query_digest FROM precedent_recommendation
        WHERE order_id=? ORDER BY revision DESC LIMIT 1''', (order,)).fetchone()
    if bound is not None and bound['query_digest'] != digest:
        raise ServiceError(409, 'order_reused',
                           'Review order already binds a different cargo query')
    items, meta = compute_precedents(db, criteria)
    revision = db.execute(
        'SELECT COALESCE(MAX(revision), 0) + 1 FROM precedent_recommendation WHERE order_id=?',
        (order,)).fetchone()[0]
    if revision > 1:
        db.execute("UPDATE precedent_recommendation SET state='superseded' "
                   "WHERE order_id=? AND state='active'", (order,))
    snapshot = _snapshot(order, revision, operator, criteria, meta, items, created=True)
    db.execute('''INSERT INTO precedent_recommendation(
            order_id, revision, recommendation_key, query_digest, criteria,
            rule_version, incident_sequence, operator, snapshot, state)
        VALUES (?,?,?,?,?,?,?,?,?, 'active')''',
               (order, revision, f'{order}#{revision}', digest, encode(criteria),
                meta['rule_version'], meta['incident_sequence'], operator, encode(snapshot)))
    _cache_put(_RECOMMENDATION_CACHE, (db_path, order, revision), snapshot)
    view = dict(snapshot)
    view['suggestions'] = snapshot['precedents']
    return view


def get_recommendation(db, data):
    """Read back a issued recommendation by review order number."""
    order = order_identifier(data)
    if data.get('revision') is None:
        meta = db.execute('''SELECT revision,state,created_at,rule_version,incident_sequence
            FROM precedent_recommendation WHERE order_id=? ORDER BY revision DESC LIMIT 1''',
                          (order,)).fetchone()
    else:
        revision = journal.integer(data['revision'], 1, journal.MAX_SEQUENCE, 'revision')
        meta = db.execute('''SELECT revision,state,created_at,rule_version,incident_sequence
            FROM precedent_recommendation WHERE order_id=? AND revision=?''',
                          (order, revision)).fetchone()
    if meta is None:
        raise ServiceError(404, 'recommendation_unknown',
                           f'No precedent recommendation exists for review order {order}')
    db_path = _database_path(db)
    cache_key = (db_path, order, meta['revision'])

    def load_snapshot():
        raw = db.execute('SELECT snapshot FROM precedent_recommendation '
                         'WHERE order_id=? AND revision=?',
                         (order, meta['revision'])).fetchone()[0]
        return json.loads(raw)

    canonical = _cache_get_or_load(_RECOMMENDATION_CACHE, cache_key, load_snapshot)
    head_version = journal.current(db)
    incident_sequence = withdrawals.sequence(db)
    stale = (meta['rule_version'] != head_version
             or meta['incident_sequence'] != incident_sequence)
    view = dict(canonical)
    view.update({
        'revision': meta['revision'],
        'state': meta['state'],
        'issued_at': meta['created_at'],
        'current_rule_version': head_version,
        'current_incident_sequence': incident_sequence,
        'stale': stale,
        'fresh': not stale,
    })
    view['suggestions'] = canonical['precedents']
    return view


get_recommendation.read_only = True


def list_recommendations(db, data):
    """List issued recommendation generations, optionally scoped to one order."""
    order = data.get('order')
    if order is not None:
        order = journal.identifier(order, 'order')
    limit = journal.integer(data.get('limit', 20), 1, 100, 'limit')
    rows = db.execute('''SELECT order_id, revision, state, rule_version, incident_sequence,
            operator, created_at, snapshot FROM precedent_recommendation
            WHERE (? IS NULL OR order_id=?)
            ORDER BY order_id DESC, revision DESC LIMIT ?''', (order, order, limit + 1)).fetchall()
    recommendations = []
    for row in rows[:limit]:
        snapshot = json.loads(row['snapshot'])
        recommendations.append({
            'order': row['order_id'],
            'revision': row['revision'],
            'state': row['state'],
            'rule_version': row['rule_version'],
            'incident_sequence': row['incident_sequence'],
            'operator': row['operator'],
            'created_at': row['created_at'],
            'total_matches': snapshot.get('total_matches'),
            'counts': snapshot.get('counts'),
        })
    return {'recommendations': recommendations, 'returned': len(recommendations)}


list_recommendations.read_only = True


def seed_signed_history(db, *, total=800, target=('manifest', 'mt', 'reefer', 'net'),
                        prefix='hist', active_record='precedent-active-evidence',
                        retired_record='precedent-retired-evidence',
                        retired_count=120, reversed_count=160,
                        signed_version=1, incident_sequence=0, operator='history-clerk'):
    """Bulk-load synthetic signed cases for scale tests and benchmarks.

    Inserts observation/case_verdict rows directly so 800 cases cost a single
    transaction.  The caller is responsible for publishing the evidence
    records referenced by ``active_record``/``retired_record`` and for the
    later withdrawal publication that retires ``retired_record``.
    """
    if type(total) is not int or not 1 <= total <= 100000:
        raise ValueError('total must be an integer between 1 and 100000')
    if not 0 <= retired_count <= total or not 0 <= reversed_count <= total:
        raise ValueError('group sizes must stay within total')
    line_kind, alias, equipment, basis = target
    if reversed_count:
        if reversed_count == 1:
            reversed_indices = {0}
        else:
            reversed_indices = {
                round(i * (total - 1) / (reversed_count - 1))
                for i in range(reversed_count)}
    else:
        reversed_indices = set()
    retired_indices = set(range(total - retired_count, total)) if retired_count else set()
    seeded = []
    for index in range(total):
        case_id = f'{prefix}-{index:05d}'
        amount = 2000 + index % 4000
        query = {'quantity': f'{amount} {alias.upper()}', 'decimal_mark': '.',
                 'dimension': 'weight', 'basis': basis, 'equipment': equipment,
                 'line_kind': line_kind}
        retired = index in retired_indices
        evidence_id = retired_record if retired else active_record
        evidence_digests = encode({evidence_id: f'seed-digest-{index}'})
        db.execute('''INSERT INTO observation(case_id, query, version, signature, status,
                incident_sequence, evidence_digests) VALUES (?,?,?,?,?,?,?)''',
                   (case_id, encode(query), signed_version, f'seed-signature-{index}',
                    semantics.CONFIRMED, incident_sequence, evidence_digests))
        if index in reversed_indices:
            db.execute('''INSERT INTO case_verdict(case_id, ordinal, operator, verdict, note,
                    checked_version, checked_incidents, checked_signature)
                    VALUES (?,?,?,?,?,?,?,?)''',
                       (case_id, 1, operator, 'needs_revision',
                        'First review required supplementary evidence',
                        signed_version, incident_sequence, f'seed-revision-{index}'))
            db.execute('''INSERT INTO case_verdict(case_id, ordinal, operator, verdict, note,
                    checked_version, checked_incidents, checked_signature)
                    VALUES (?,?,?,?,?,?,?,?)''',
                       (case_id, 2, operator, 'confirmed',
                        'Supplementary evidence admitted and case signed',
                        signed_version, incident_sequence, f'seed-confirmed-{index}'))
        else:
            db.execute('''INSERT INTO case_verdict(case_id, ordinal, operator, verdict, note,
                    checked_version, checked_incidents, checked_signature)
                    VALUES (?,?,?,?,?,?,?,?)''',
                       (case_id, 1, operator, 'confirmed', 'Signed on first review',
                        signed_version, incident_sequence, f'seed-confirmed-{index}'))
        seeded.append(case_id)
    return {
        'cases': total,
        'changed': len(reversed_indices),
        'retired_evidence_cases': len(retired_indices),
        'changed_and_retired': len(reversed_indices & retired_indices),
        'case_ids': seeded,
        'reversed_case_ids': sorted(f'{prefix}-{i:05d}' for i in reversed_indices),
        'retired_case_ids': sorted(f'{prefix}-{i:05d}' for i in retired_indices),
    }
