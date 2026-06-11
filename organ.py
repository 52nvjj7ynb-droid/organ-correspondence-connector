#!/usr/bin/env python3
"""
Correspondence-Connector Organ — the IO seam for email/correspondence
ingestion, with a PURE decider core.

Reabsorbed from discovery-engine's ``app/services/correspondence_ingestion.py``
(Stream 13 Phase B). That module did two jobs welded together:

  1. **IO + monolith wiring** — poll the founder's Gmail inbox (Phase A
     ``gmail_inbox`` poller, falling back to ``gmail_reader``), resolve
     candidate tenant *slugs* to ids and pick a landing project via DB reads,
     dedup against the ``IngestedEmail`` ``(tenant_id, gmail_message_id)``
     unique constraint, persist each row, and run fact extraction through the
     shared synthetic-Interview path.
  2. **Pure classification** — for each fetched email, decide which tenant /
     project it belongs to by applying four ordered rules (sender address /
     domain → subject/body keywords → KnownContact directory → founder-personal
     default), honouring the ``dfa:skip`` privacy label.

This organ keeps job (2) — the proven, deterministic, network-free
*classifier* — and LEAVES job (1) (the monolith wiring) to the **adapter edge**
(the spine). See ``adapter.py`` for a reference impure edge that performs the
Gmail IO and hands the raw outcome to ``decide()``.

**Why an "IO organ" is still a pure decider.** Per CONTRACT.md, an organ is
*handed* its facts in ``state`` and never fetches them. The IO seam
(`ingest a customer's email → structured items`) is therefore split: the
adapter edge does the Gmail poll and stamps everything it fetched — the raw
emails (id/from/subject/body/labels/…) plus any transport ``fetch_error`` —
onto a single ``MailboxRef`` envelope. ``decide`` then *purely* classifies each
email into a structured row (a ``DataRows`` table). No network, no clock, no DB,
no env reads inside ``decide``.

**Slug→tenant resolution and the KnownContact directory are DB reads** in the
source. To keep ``decide`` pure while preserving the source's exact
rule-fall-through (a sender rule whose candidate slug does NOT resolve to a real
tenant falls through to the keyword rule, etc.), those DB facts are *injected*
onto the ``MailboxRef`` envelope by the adapter/spine:

  * ``known_tenant_slugs`` — the set of slugs that resolve to a live tenant.
    ``decide`` picks the first candidate slug that is a member; if a rule
    matched but none of its candidates resolve, it falls through — exactly like
    ``_resolve_tenant_id`` returning ``None``. When the field is ABSENT
    (spine didn't inject it), ``decide`` optimistically routes on the first
    candidate slug and leaves resolution to the spine.
  * ``known_contacts`` — the KnownContact directory as a list of
    ``{email_address, tenant_id, project_id}`` rows.

Faithful reproduction of the source's contract:

  * **Privacy.** A thread carrying the ``dfa:skip`` label is dropped entirely —
    never emitted as a row (the source never stores it).
  * **Founder-personal default.** No rule matched => the row is emitted with
    ``personal: true`` and no tenant — held for manual review; the spine must
    NOT fact-extract it (treat the inbox as personal until classified).
  * **Fail-open.** A classification error on one email yields a ``rule:"error"``
    personal row rather than aborting the batch.

Contract (see CONTRACT.md):

  INPUT state: {
    "mailbox": {                  # MailboxRef — the mailbox + its fetched emails
      "query": "in:inbox newer_than:2d",     # the search window the adapter used
      "fetch_error": null,                   # str if the Gmail poll failed
      "emails": [ {                          # adapter-stamped raw emails
        "id": "msg-1", "thread_id": "t-1",
        "from": "\"Neil\" <neil@av-dawson.com>",
        "to_addresses": ["founder@dataflowadvisory.com"],
        "subject": "Cobra incident debrief",
        "body_text": "...", "body_html": "<p>...</p>",
        "date": "2026-05-30T09:12:00Z",
        "labels": ["INBOX"]
      } ],
      "known_tenant_slugs": ["av-dawson", "yourpropertyzone"],  # injected DB fact
      "known_contacts": [                                       # injected DB fact
        {"email_address": "ruth@example.com", "tenant_id": 5, "project_id": 12}
      ]
    }
  }

  INPUT context (optional — organ works with context absent): {
    "sender_domain_rules":  { "av-dawson.com": ["av-dawson", ...], ... },
    "sender_address_rules": { "ruthgrierson@gmail.com": ["ypz", ...], ... },
    "keyword_rules":        [ [["av dawson", ...], ["av-dawson", ...]], ... ],
    "skip_label":           "dfa:skip"
  }

  OUTPUT: {
    "output": {
      "items": {                  # DataRows
        "rows": [ {               # one row per non-skipped fetched email
          "gmail_message_id": str, "gmail_thread_id": str|null,
          "from_address": str, "to_addresses": array,
          "subject": str, "body_text": str, "body_html": str,
          "received_at": str, "labels": array|null,
          "classified_tenant_slug": str|null,   # sender/keyword route
          "classified_tenant_id": int|null,     # known_contact route
          "classified_project_id": int|null,    # known_contact's project
          "rule": str,                          # sender|keyword|known_contact|default|error
          "personal": bool                      # true => do NOT fact-extract
        } ],
        "count": int,             # len(rows)
        "fetch_ok": bool          # false when the adapter reported fetch_error
      }
    },
    "rationale": str,
    "self_metric": { "confidence": float, "decision_path": str,
                     "emails_seen": int, "row_count": int,
                     "skipped_label": int, "classified": int,
                     "personal_unclassified": int, "dropped_no_id": int,
                     "fetch_ok": bool }
  }

The organ is pure: all inputs via JSON, no network/clock/DB/env, deterministic,
fail-safe to an empty ``DataRows`` (never a confident-wrong route) on
malformed/empty ``state``. Stdlib-only.

Note on dropped concerns vs. the source:
  * the Gmail poll (``_fetch_emails``), slug→id + project DB resolution
    (``_resolve_tenant_id`` / ``_resolve_project_id`` /
    ``_resolve_personal_holding_tenant_id``), the ``IngestedEmail`` dedup +
    persist, and the fact-extraction call (``_extract_facts``) are all IO /
    monolith wiring and live in the adapter edge / spine, NOT this organ.
"""
from __future__ import annotations

import json
import os
import sys
from typing import Any, Dict, List, Optional, Sequence, Tuple


# ---------------------------------------------------------------------------
# Classifier defaults — reabsorbed verbatim from correspondence_ingestion.py.
# These are context KNOBS (overridable), NOT ports.
# ---------------------------------------------------------------------------

# Gmail label that opts a thread OUT of ingestion entirely (privacy).
_DEFAULT_SKIP_LABEL = "dfa:skip"

# Sender-DOMAIN -> candidate tenant slugs (first that resolves wins).
_DEFAULT_SENDER_DOMAIN_RULES: Dict[str, Tuple[str, ...]] = {
    "av-dawson.com": ("av-dawson", "avdawson", "av_dawson"),
    "gliderol.co.uk": ("gliderol",),
}

# Full sender-ADDRESS -> candidate tenant slugs (shared-domain contacts).
_DEFAULT_SENDER_ADDRESS_RULES: Dict[str, Tuple[str, ...]] = {
    "ruthgrierson@gmail.com": ("yourpropertyzone", "ypz", "your-property-zone"),
}

# Keyword -> candidate tenant slugs (case-insensitive over subject + body).
_DEFAULT_KEYWORD_RULES: Tuple[Tuple[Tuple[str, ...], Tuple[str, ...]], ...] = (
    (("av dawson", "cobra incident", "competency hub"),
     ("av-dawson", "avdawson", "av_dawson")),
    (("ypz", "whitegates"),
     ("yourpropertyzone", "ypz", "your-property-zone")),
)


# ---------------------------------------------------------------------------
# Pure decider entrypoint
# ---------------------------------------------------------------------------


def decide(state: dict, context: dict | None = None) -> dict:
    """Classify a fetched MailboxRef into a DataRows table of structured items.

    Pure, deterministic, fail-safe to an empty ``DataRows`` (never a
    confident-wrong route) on malformed/empty ``state``."""
    context = context or {}

    try:
        if not isinstance(state, dict) or not state:
            return _fail_safe("No state supplied — nothing to ingest.",
                              "empty_state")

        mailbox = state.get("mailbox")
        if not isinstance(mailbox, dict):
            return _fail_safe(
                "state['mailbox'] missing or not an object — nothing to ingest.",
                "no_mailbox",
            )

        cfg = _resolve_config(context)

        # Transport failure surfaced by the adapter edge: no rows, run unhealthy.
        fetch_error = mailbox.get("fetch_error")
        if fetch_error:
            return _empty_result(
                fetch_ok=False,
                rationale=f"Mailbox fetch failed: {fetch_error}",
                decision_path="fetch_error",
                emails_seen=0,
            )

        emails = mailbox.get("emails")
        if not isinstance(emails, list):
            emails = []

        resolvable = _resolvable_slugs(mailbox.get("known_tenant_slugs"))
        contacts = _index_contacts(mailbox.get("known_contacts"))

        rows: List[Dict[str, Any]] = []
        skipped_label = 0
        classified = 0
        personal_unclassified = 0
        dropped_no_id = 0

        for email in emails:
            if not isinstance(email, dict):
                dropped_no_id += 1
                continue
            gmail_msg_id = email.get("id") or ""
            if not gmail_msg_id:
                # Source `_process_one` returns early when the id is missing.
                dropped_no_id += 1
                continue

            from_field = email.get("from", "") or ""
            subject = email.get("subject", "") or ""
            body_text = email.get("body_text", "") or ""
            labels = email.get("labels")

            classification = _classify_email(
                from_field, subject, body_text, labels,
                cfg=cfg, resolvable=resolvable, contacts=contacts,
            )

            # Privacy: dfa:skip threads are never emitted as rows.
            if classification["skipped"]:
                skipped_label += 1
                continue

            row = {
                "gmail_message_id": str(gmail_msg_id),
                "gmail_thread_id": email.get("thread_id"),
                "from_address": from_field,
                "to_addresses": email.get("to_addresses") or [],
                "subject": subject,
                "body_text": body_text,
                "body_html": email.get("body_html", "") or "",
                "received_at": email.get("date", "") or "",
                "labels": list(labels) if isinstance(labels, list) and labels else None,
                "classified_tenant_slug": classification["tenant_slug"],
                "classified_tenant_id": classification["tenant_id"],
                "classified_project_id": classification["project_id"],
                "rule": classification["rule"],
                "personal": classification["personal"],
            }
            rows.append(row)

            if classification["personal"]:
                personal_unclassified += 1
            else:
                classified += 1

        return {
            "output": {
                "items": {
                    "rows": rows,
                    "count": len(rows),
                    "fetch_ok": True,
                }
            },
            "rationale": (
                f"Ingested {len(emails)} fetched email(s): {len(rows)} row(s) "
                f"({classified} classified, {personal_unclassified} "
                f"founder-personal), {skipped_label} dfa:skip dropped, "
                f"{dropped_no_id} dropped (no id)."
            ),
            "self_metric": {
                "confidence": 1.0,
                "decision_path": "classified",
                "emails_seen": len(emails),
                "row_count": len(rows),
                "skipped_label": skipped_label,
                "classified": classified,
                "personal_unclassified": personal_unclassified,
                "dropped_no_id": dropped_no_id,
                "fetch_ok": True,
            },
        }
    except Exception as e:  # noqa: BLE001 — fail-safe to an empty table
        return _fail_safe(f"Organ error ({e}) — failing safe to an empty table.",
                          "decision_error", confidence=0.0)


# ---------------------------------------------------------------------------
# Result builders
# ---------------------------------------------------------------------------


def _empty_result(*, fetch_ok: bool, rationale: str, decision_path: str,
                  emails_seen: int, confidence: float = 1.0) -> dict:
    """A DataRows table with no rows (fetch failure / nothing to classify)."""
    return {
        "output": {
            "items": {
                "rows": [],
                "count": 0,
                "fetch_ok": fetch_ok,
            }
        },
        "rationale": rationale,
        "self_metric": {
            "confidence": confidence,
            "decision_path": decision_path,
            "emails_seen": emails_seen,
            "row_count": 0,
            "skipped_label": 0,
            "classified": 0,
            "personal_unclassified": 0,
            "dropped_no_id": 0,
            "fetch_ok": fetch_ok,
        },
    }


def _fail_safe(rationale: str, decision_path: str, *, confidence: float = 0.3) -> dict:
    """Conservative no-verdict: an empty DataRows (fetch_ok=false) rather than a
    confident-wrong route. Every output port (items) is still written."""
    return _empty_result(
        fetch_ok=False, rationale=rationale, decision_path=decision_path,
        emails_seen=0, confidence=confidence,
    )


# ---------------------------------------------------------------------------
# Config resolution — context knobs over baked-in defaults
# ---------------------------------------------------------------------------


def _resolve_config(context: Dict[str, Any]) -> Dict[str, Any]:
    """Resolve the classifier config from context overrides, falling back to the
    baked-in source defaults. Each override is shape-checked; a malformed
    override falls back to the default for that knob."""
    skip_label = context.get("skip_label")
    if not isinstance(skip_label, str) or not skip_label.strip():
        skip_label = _DEFAULT_SKIP_LABEL

    return {
        "skip_label": skip_label.strip().lower(),
        "sender_domain_rules": _coerce_slug_map(
            context.get("sender_domain_rules"), _DEFAULT_SENDER_DOMAIN_RULES),
        "sender_address_rules": _coerce_slug_map(
            context.get("sender_address_rules"), _DEFAULT_SENDER_ADDRESS_RULES),
        "keyword_rules": _coerce_keyword_rules(
            context.get("keyword_rules"), _DEFAULT_KEYWORD_RULES),
    }


def _coerce_slug_map(override: Any,
                     default: Dict[str, Tuple[str, ...]]) -> Dict[str, Tuple[str, ...]]:
    """Coerce a ``{key -> [slugs]}`` override to ``{lower_key -> (slugs,)}``,
    else the default."""
    if not isinstance(override, dict) or not override:
        return default
    resolved: Dict[str, Tuple[str, ...]] = {}
    for key, slugs in override.items():
        if not isinstance(key, str):
            continue
        if isinstance(slugs, (list, tuple)):
            vals = tuple(str(s) for s in slugs if isinstance(s, str) and s)
            if vals:
                resolved[key.lower()] = vals
    return resolved or default


def _coerce_keyword_rules(
    override: Any,
    default: Tuple[Tuple[Tuple[str, ...], Tuple[str, ...]], ...],
) -> Tuple[Tuple[Tuple[str, ...], Tuple[str, ...]], ...]:
    """Coerce a ``[[ [keywords], [slugs] ], ...]`` override to the internal
    tuple-of-(keywords, slugs) shape, else the default."""
    if not isinstance(override, (list, tuple)) or not override:
        return default
    resolved: List[Tuple[Tuple[str, ...], Tuple[str, ...]]] = []
    for rule in override:
        if not isinstance(rule, (list, tuple)) or len(rule) != 2:
            continue
        keywords, slugs = rule
        if not isinstance(keywords, (list, tuple)) or not isinstance(slugs, (list, tuple)):
            continue
        kws = tuple(str(k).lower() for k in keywords if isinstance(k, str) and k)
        sls = tuple(str(s) for s in slugs if isinstance(s, str) and s)
        if kws and sls:
            resolved.append((kws, sls))
    return tuple(resolved) or default


# ---------------------------------------------------------------------------
# Injected-DB-fact normalisers (slug-resolvability + contact directory)
# ---------------------------------------------------------------------------


def _resolvable_slugs(known_tenant_slugs: Any) -> Optional[frozenset]:
    """Build the set of slugs that resolve to a live tenant.

    ``None`` (field absent / not a list) => decide optimistically routes on the
    first candidate slug (the spine resolves). An explicit list (even empty)
    means "exactly these slugs resolve" — an empty list routes everything to the
    founder-personal default."""
    if not isinstance(known_tenant_slugs, list):
        return None
    return frozenset(s for s in known_tenant_slugs if isinstance(s, str) and s)


def _index_contacts(known_contacts: Any) -> Dict[str, Tuple[Optional[int], Optional[int]]]:
    """Index the injected KnownContact directory by lower-cased email address."""
    index: Dict[str, Tuple[Optional[int], Optional[int]]] = {}
    if not isinstance(known_contacts, list):
        return index
    for row in known_contacts:
        if not isinstance(row, dict):
            continue
        addr = row.get("email_address")
        if not isinstance(addr, str) or not addr:
            continue
        index[addr.strip().lower()] = (
            _int_or_none(row.get("tenant_id")),
            _int_or_none(row.get("project_id")),
        )
    return index


def _int_or_none(v: Any) -> Optional[int]:
    if isinstance(v, bool):
        return None
    return v if isinstance(v, int) else None


# ---------------------------------------------------------------------------
# Pure rule matchers — reabsorbed verbatim from correspondence_ingestion.py
# ---------------------------------------------------------------------------


def _extract_address(from_field: str) -> str:
    """Pull a bare lower-cased email address out of a From header.

    Handles ``"Neil McShane" <neil@av-dawson.com>`` and bare-address forms."""
    if not from_field:
        return ""
    addr = from_field.strip()
    if "<" in addr and ">" in addr:
        addr = addr[addr.rfind("<") + 1:addr.rfind(">")]
    return addr.strip().strip('"').strip().lower()


def _domain_of(address: str) -> str:
    return address.rsplit("@", 1)[-1] if "@" in address else ""


def _classify_by_sender(from_field: str, cfg: Dict[str, Any]) -> Optional[Tuple[str, ...]]:
    """Rule (a): match the sender address, then its domain. Returns the
    candidate tenant slugs, or None when no sender rule fires."""
    address = _extract_address(from_field)
    if not address:
        return None
    if address in cfg["sender_address_rules"]:
        return cfg["sender_address_rules"][address]
    domain = _domain_of(address)
    if domain in cfg["sender_domain_rules"]:
        return cfg["sender_domain_rules"][domain]
    return None


def _classify_by_keywords(subject: str, body_text: str,
                          cfg: Dict[str, Any]) -> Optional[Tuple[str, ...]]:
    """Rule (b): match keywords against subject + body. Returns the candidate
    tenant slugs of the first matching rule, or None."""
    haystack = f"{subject or ''}\n{body_text or ''}".lower()
    for keywords, slugs in cfg["keyword_rules"]:
        if any(kw in haystack for kw in keywords):
            return slugs
    return None


def _labels_skip(labels: Optional[Sequence[str]], skip_label: str) -> bool:
    """True when the privacy skip label is present (case-insensitive)."""
    if not labels or not isinstance(labels, (list, tuple)):
        return False
    return any(str(lbl).strip().lower() == skip_label for lbl in labels)


def _pick_slug(candidates: Sequence[str],
               resolvable: Optional[frozenset]) -> Optional[str]:
    """Pick the first candidate slug that resolves to a live tenant.

    ``resolvable is None`` => optimistic (first candidate; spine resolves).
    A frozenset => the first candidate that is a member, else None (fall
    through), faithfully mirroring ``_resolve_tenant_id`` returning None."""
    if not candidates:
        return None
    if resolvable is None:
        return candidates[0]
    for slug in candidates:
        if slug in resolvable:
            return slug
    return None


def _classify_email(
    from_field: str,
    subject: str,
    body_text: str,
    labels: Optional[Sequence[str]],
    *,
    cfg: Dict[str, Any],
    resolvable: Optional[frozenset],
    contacts: Dict[str, Tuple[Optional[int], Optional[int]]],
) -> Dict[str, Any]:
    """Classify one email to a target tenant/project route.

    Applies the four rules in order (sender → keyword → known_contact →
    founder-personal default). Fail-open: any unexpected error returns the
    ``error`` personal route rather than raising. A sender/keyword rule whose
    candidate slugs do not resolve falls through to the next rule."""
    try:
        if _labels_skip(labels, cfg["skip_label"]):
            return _route(skipped=True, rule="dfa:skip", personal=True)

        # (a) sender address / domain
        sender_slugs = _classify_by_sender(from_field, cfg)
        if sender_slugs:
            slug = _pick_slug(sender_slugs, resolvable)
            if slug is not None:
                return _route(tenant_slug=slug, rule="sender")

        # (b) subject / body keywords
        keyword_slugs = _classify_by_keywords(subject, body_text, cfg)
        if keyword_slugs:
            slug = _pick_slug(keyword_slugs, resolvable)
            if slug is not None:
                return _route(tenant_slug=slug, rule="keyword")

        # (c) KnownContact directory
        address = _extract_address(from_field)
        if address and address in contacts:
            tenant_id, project_id = contacts[address]
            if tenant_id is not None:
                return _route(tenant_id=tenant_id, project_id=project_id,
                              rule="known_contact")

        # (d) default — founder-personal, held for manual review
        return _route(rule="default", personal=True)
    except Exception:  # noqa: BLE001 — fail-open
        return _route(rule="error", personal=True)


def _route(*, skipped: bool = False, tenant_slug: Optional[str] = None,
           tenant_id: Optional[int] = None, project_id: Optional[int] = None,
           rule: str = "default", personal: bool = False) -> Dict[str, Any]:
    """Build a classification route dict (the per-email decision)."""
    return {
        "skipped": skipped,
        "tenant_slug": tenant_slug,
        "tenant_id": tenant_id,
        "project_id": project_id,
        "rule": rule,
        "personal": personal,
    }


# ---------------------------------------------------------------------------
# CLI entrypoint (CONTRACT.md standard shape)
# ---------------------------------------------------------------------------


def main() -> int:
    path = os.environ.get("ORGAN_INPUT")
    raw = open(path).read() if path else sys.stdin.read()
    try:
        payload = json.loads(raw)
        state = payload["state"]
    except Exception as e:  # noqa: BLE001
        print(json.dumps({"error": f"invalid input: {e}"}), file=sys.stderr)
        return 1
    print(json.dumps(decide(state, payload.get("context")), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
