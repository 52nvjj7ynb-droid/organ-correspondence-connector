"""Behavioural pins for the correspondence-connector organ's PURE decider.

These reproduce the proven behaviour of discovery-engine's
``app/services/correspondence_ingestion.py`` classifier — the four ordered
rules (sender address/domain -> keyword -> KnownContact -> founder-personal
default), the ``dfa:skip`` privacy contract, the From-header address
extraction, the slug-resolvability fall-through, and the fail-open contract —
plus the IO-seam fetch-error and empty-state fail-safes. Vanilla pytest, stdlib
only.
"""
import importlib.util
from pathlib import Path

ROOT = Path(__file__).parent
spec = importlib.util.spec_from_file_location("organ_mod", ROOT / "organ.py")
organ = importlib.util.module_from_spec(spec)
spec.loader.exec_module(organ)


def _items(state, context=None):
    return organ.decide(state, context)["output"]["items"]


def _mailbox(emails, **extra):
    mb = {"query": "in:inbox newer_than:2d", "emails": emails}
    mb.update(extra)
    return {"mailbox": mb}


def _email(**kw):
    base = {
        "id": "msg-1", "thread_id": "t-1", "from": "a@b.com",
        "to_addresses": [], "subject": "", "body_text": "", "body_html": "",
        "date": "2026-05-30T09:00:00Z", "labels": ["INBOX"],
    }
    if "from_" in kw:
        kw["from"] = kw.pop("from_")
    base.update(kw)
    return base


# --- rule (a): sender domain / address ------------------------------------- #

def test_sender_domain_routes_to_slug():
    items = _items(_mailbox(
        [_email(from_='"Neil" <neil@av-dawson.com>')],
        known_tenant_slugs=["av-dawson"],
    ))
    assert items["count"] == 1
    row = items["rows"][0]
    assert row["rule"] == "sender"
    assert row["classified_tenant_slug"] == "av-dawson"
    assert row["classified_tenant_id"] is None
    assert row["personal"] is False


def test_sender_address_beats_domain():
    items = _items(_mailbox(
        [_email(from_="ruthgrierson@gmail.com")],
        known_tenant_slugs=["yourpropertyzone"],
    ))
    row = items["rows"][0]
    assert row["rule"] == "sender"
    assert row["classified_tenant_slug"] == "yourpropertyzone"


def test_sender_picks_first_resolvable_candidate():
    # av-dawson.com -> ("av-dawson","avdawson","av_dawson"); only the 2nd resolves.
    items = _items(_mailbox(
        [_email(from_="x@av-dawson.com")],
        known_tenant_slugs=["avdawson"],
    ))
    row = items["rows"][0]
    assert row["classified_tenant_slug"] == "avdawson"


def test_sender_unresolvable_falls_through_to_default():
    # gliderol.co.uk matched, but no candidate slug resolves -> fall through.
    items = _items(_mailbox(
        [_email(from_="ops@gliderol.co.uk", subject="hi", body_text="plain")],
        known_tenant_slugs=["yourpropertyzone"],
    ))
    row = items["rows"][0]
    assert row["rule"] == "default"
    assert row["personal"] is True
    assert row["classified_tenant_slug"] is None


def test_absent_known_slugs_routes_optimistically():
    # No known_tenant_slugs injected -> first candidate slug, spine resolves.
    items = _items(_mailbox([_email(from_="x@av-dawson.com")]))
    row = items["rows"][0]
    assert row["rule"] == "sender"
    assert row["classified_tenant_slug"] == "av-dawson"


# --- rule (b): keywords ----------------------------------------------------- #

def test_keyword_subject_match():
    items = _items(_mailbox(
        [_email(from_="random@external.com", subject="AV Dawson competency hub")],
        known_tenant_slugs=["av-dawson"],
    ))
    row = items["rows"][0]
    assert row["rule"] == "keyword"
    assert row["classified_tenant_slug"] == "av-dawson"


def test_keyword_body_match_case_insensitive():
    items = _items(_mailbox(
        [_email(from_="random@external.com", body_text="re: WHITEGATES portfolio")],
        known_tenant_slugs=["yourpropertyzone"],
    ))
    row = items["rows"][0]
    assert row["rule"] == "keyword"


def test_keyword_context_override():
    items = _items(
        _mailbox([_email(from_="lead@p.com", subject="Foundry expansion")],
                 known_tenant_slugs=["northstar"]),
        context={"keyword_rules": [[["foundry"], ["northstar"]]]},
    )
    row = items["rows"][0]
    assert row["rule"] == "keyword"
    assert row["classified_tenant_slug"] == "northstar"


# --- rule (c): known contact directory ------------------------------------- #

def test_known_contact_routes_to_ids():
    items = _items(_mailbox(
        [_email(from_="Jane <buyer@acme.com>")],
        known_contacts=[{"email_address": "buyer@acme.com", "tenant_id": 7, "project_id": 21}],
    ))
    row = items["rows"][0]
    assert row["rule"] == "known_contact"
    assert row["classified_tenant_id"] == 7
    assert row["classified_project_id"] == 21
    assert row["classified_tenant_slug"] is None
    assert row["personal"] is False


def test_known_contact_match_is_case_insensitive():
    items = _items(_mailbox(
        [_email(from_="BUYER@Acme.com")],
        known_contacts=[{"email_address": "buyer@acme.com", "tenant_id": 9, "project_id": None}],
    ))
    row = items["rows"][0]
    assert row["rule"] == "known_contact"
    assert row["classified_tenant_id"] == 9
    assert row["classified_project_id"] is None


def test_rule_priority_sender_before_known_contact():
    # Same address is both a sender-domain hit AND a known contact -> sender wins.
    items = _items(_mailbox(
        [_email(from_="neil@av-dawson.com")],
        known_tenant_slugs=["av-dawson"],
        known_contacts=[{"email_address": "neil@av-dawson.com", "tenant_id": 99, "project_id": 1}],
    ))
    row = items["rows"][0]
    assert row["rule"] == "sender"
    assert row["classified_tenant_id"] is None


# --- rule (d): founder-personal default ------------------------------------ #

def test_unmatched_is_personal_default():
    items = _items(_mailbox(
        [_email(from_="newsletter@saas.io", subject="digest", body_text="news")],
        known_tenant_slugs=["av-dawson"],
    ))
    row = items["rows"][0]
    assert row["rule"] == "default"
    assert row["personal"] is True
    assert row["classified_tenant_slug"] is None
    assert row["classified_tenant_id"] is None


# --- privacy: dfa:skip ------------------------------------------------------ #

def test_dfa_skip_dropped_entirely():
    items = _items(_mailbox(
        [_email(from_="neil@av-dawson.com", labels=["INBOX", "dfa:skip"])],
        known_tenant_slugs=["av-dawson"],
    ))
    assert items["count"] == 0
    assert items["rows"] == []


def test_dfa_skip_case_insensitive():
    items = _items(_mailbox([_email(labels=["DFA:Skip"])]))
    assert items["count"] == 0


def test_skip_label_context_override():
    items = _items(
        _mailbox([_email(labels=["INBOX", "do-not-ingest"])]),
        context={"skip_label": "do-not-ingest"},
    )
    assert items["count"] == 0


# --- dropped: no id --------------------------------------------------------- #

def test_email_without_id_is_dropped():
    items = _items(_mailbox([_email(id="")]))
    assert items["count"] == 0
    assert organ.decide(_mailbox([_email(id="")]), None)["self_metric"]["dropped_no_id"] == 1


# --- row passthrough fields ------------------------------------------------- #

def test_row_carries_email_fields():
    items = _items(_mailbox(
        [_email(id="m9", thread_id="th9", subject="Subj", body_text="Body",
                body_html="<p>Body</p>", date="2026-06-01T00:00:00Z",
                to_addresses=["x@y.com"], from_="neil@av-dawson.com")],
        known_tenant_slugs=["av-dawson"],
    ))
    row = items["rows"][0]
    assert row["gmail_message_id"] == "m9"
    assert row["gmail_thread_id"] == "th9"
    assert row["subject"] == "Subj"
    assert row["body_text"] == "Body"
    assert row["body_html"] == "<p>Body</p>"
    assert row["received_at"] == "2026-06-01T00:00:00Z"
    assert row["to_addresses"] == ["x@y.com"]
    assert row["from_address"] == "neil@av-dawson.com"
    assert row["labels"] == ["INBOX"]


# --- mixed batch + self_metric --------------------------------------------- #

def test_mixed_batch_counts():
    state = _mailbox(
        [
            _email(id="", from_="ghost@x.com"),                                  # dropped
            _email(id="a", from_="neil@av-dawson.com", subject="x"),             # sender
            _email(id="b", from_="buyer@acme.com"),                              # known_contact
            _email(id="c", from_="x@y.com", labels=["dfa:skip"]),                # skipped
            _email(id="d", from_="friend@gmail.com", subject="lunch"),           # personal
        ],
        known_tenant_slugs=["av-dawson"],
        known_contacts=[{"email_address": "buyer@acme.com", "tenant_id": 7, "project_id": 21}],
    )
    metric = organ.decide(state, None)["self_metric"]
    assert metric["emails_seen"] == 5
    assert metric["dropped_no_id"] == 1
    assert metric["skipped_label"] == 1
    assert metric["classified"] == 2
    assert metric["personal_unclassified"] == 1
    assert metric["row_count"] == 3  # sender + known_contact + personal
    assert _items(state)["count"] == 3


# --- IO-seam fail-safes ----------------------------------------------------- #

def test_fetch_error_yields_empty_table():
    items = _items({"mailbox": {"query": "q", "fetch_error": "token expired", "emails": []}})
    assert items["count"] == 0
    assert items["fetch_ok"] is False


def test_empty_state_fails_safe():
    items = _items({})
    assert items["count"] == 0
    assert items["fetch_ok"] is False
    assert organ.decide({}, None)["self_metric"]["decision_path"] == "empty_state"


def test_missing_mailbox_fails_safe():
    res = organ.decide({"something_else": 1}, None)
    assert res["output"]["items"]["count"] == 0
    assert res["self_metric"]["decision_path"] == "no_mailbox"


def test_emails_not_a_list_is_empty():
    items = _items({"mailbox": {"query": "q", "emails": "oops"}})
    assert items["count"] == 0
    assert items["fetch_ok"] is True


def test_malformed_email_entry_dropped():
    items = _items(_mailbox(["not-a-dict", _email(id="ok", from_="neil@av-dawson.com")],
                            known_tenant_slugs=["av-dawson"]))
    assert items["count"] == 1


def test_explicit_empty_known_slugs_routes_all_personal():
    # Empty list (not absent) means NO slug resolves -> everything personal.
    items = _items(_mailbox([_email(from_="neil@av-dawson.com")],
                            known_tenant_slugs=[]))
    row = items["rows"][0]
    assert row["rule"] == "default"
    assert row["personal"] is True


# --- determinism ------------------------------------------------------------ #

def test_deterministic():
    state = _mailbox([_email(from_="neil@av-dawson.com")], known_tenant_slugs=["av-dawson"])
    assert organ.decide(state, None) == organ.decide(state, None)
