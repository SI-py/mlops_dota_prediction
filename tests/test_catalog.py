"""Catalog browsing remains distinct from admission to a model session."""

from test_storage import db, frame, ingest  # noqa: F401


def test_catalog_links_supported_session_without_admitting_other_cohorts(db):  # noqa: F811
    store, _ = db
    supported = frame("catalog-ranked")
    other = frame("catalog-custom")
    other["game_mode"], other["lobby_type"] = 19, 12
    ingest(db, [supported, other])
    rows = store.catalog()
    assert len(rows) == 2
    supported_row = next(row for row in rows if row["data"]["game_mode"] == 22)
    other_row = next(row for row in rows if row["data"]["game_mode"] == 19)
    assert supported_row["analysis_session_id"]
    session = store.session(supported_row["analysis_session_id"])
    assert supported_row["identity"] == session["identity"]
    assert supported_row["source_mode"] == "LIVE_POLL"
    assert supported_row["present"] is True
    assert other_row["analysis_session_id"] is None
    assert other_row["eligibility_reason"] == "unsupported_cohort"
    assert other_row["present"] is True
    assert len(store.sessions()) == 1
