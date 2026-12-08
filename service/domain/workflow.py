"""Wire publication, operator review and online evidence retrieval."""
from . import decisions, journal, postings, precedents, semantics, withdrawals


def configure(db):
    journal.setup(db)
    postings.setup(db)
    withdrawals.setup(db)
    decisions.setup(db)
    precedents.setup(db)


def publish(db, data):
    return journal.activate(db, data, postings.materialize)


def restore(db, data):
    return journal.activate(db, data, postings.materialize, restore=True)


ACTIONS = {
    'stage-cargo-circular': journal.stage,
    'publish-cargo-circular': publish,
    'restore-cargo-circular': restore,
    'interpret-cargo-quantity': precedents.interpret_with_precedents,
    'capture-declaration-query': decisions.capture,
    'check-reefer-payload': semantics.compare_loads,
    'show-source-rejections': journal.rejection_report,
    'publication-history': journal.history,
    'browse-publication': postings.records,
    'compare-publications': postings.difference,
    'list-search-keys': postings.key_inventory,
    'flag-evidence': withdrawals.flag,
    'clear-evidence': withdrawals.clear,
    'list-withdrawals': withdrawals.changes,
    'replay-observation': decisions.replay,
    'review-observation': decisions.review,
    'observation-timeline': decisions.timeline,
    'observation-review-queue': decisions.review_queue,
    'preview-withdrawal-impact': withdrawals.impact,
    'explain-retrieval': postings.explain_retrieval,
    # Precedent suggestions for over-limit reefer net-weight review.
    'recommend-precedents': precedents.recommend,
    'recommend-precedent': precedents.recommend,
    'suggest-precedents': precedents.suggest_entry,
    'suggest-precedent': precedents.suggest_entry,
    'precedent-suggestions': precedents.suggest_entry,
    'precedent-suggestion': precedents.suggest_entry,
    'precedent-recommendations': precedents.suggest_entry,
    'list-precedents': precedents.suggest_entry,
    'review-precedents': precedents.suggest_entry,
    'preview-precedents': precedents.preview,
    'query-precedents': precedents.preview,
    'get-precedent-recommendation': precedents.get_recommendation,
    'read-precedent-recommendation': precedents.get_recommendation,
    'precedent-recommendation': precedents.get_recommendation,
    'list-precedent-recommendations': precedents.list_recommendations,
}

# Actions whose handlers only read committed state and need no audit write
# reservation; the handlers also carry read_only markers for other callers.
READ_ACTIONS = {
    'preview-precedents',
    'query-precedents',
    'get-precedent-recommendation',
    'read-precedent-recommendation',
    'precedent-recommendation',
    'list-precedent-recommendations',
}

REPLAY_ACTIONS = set()
