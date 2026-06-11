#!/usr/bin/env python3
"""
Reference IO adapter edge for the correspondence-connector organ.

This is the IMPURE half of the IO seam — it is NOT part of the pure organ and is
NOT exercised by conformance CI (which only shadow-runs ``decide`` on committed
samples). It exists to (a) document exactly where the network/DB boundary lives
and (b) give the spine a drop-in reference for wiring ``decide()`` to a real
Gmail poll + the tenant/contact directories.

The split, restated:

    mailbox query  --(this adapter: Gmail poll + DB directory reads)-->  MailboxRef
    MailboxRef     --(organ.decide: PURE)-->  DataRows (structured items)

Everything network/DB/env lives here; ``organ.decide`` stays pure. The
``IngestedEmail`` dedup + persist, the slug→id / project resolution, and the
fact-extraction call from the discovery-engine source are left to the spine
(monolith wiring) and are deliberately absent from both this edge and the organ.

Reabsorbs the source's defensive ``_fetch_emails`` shape (prefer the Phase A
``gmail_inbox`` poller, fall back to ``gmail_reader``) but expressed as an
injected pair of fetcher callables so this edge imports neither library and the
pure path stays network-free.
"""
from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional, Sequence

from organ import decide

_DEFAULT_QUERY = "in:inbox newer_than:2d"


def fetch_mailbox(
    query: str = _DEFAULT_QUERY,
    *,
    max_emails: int = 50,
    primary_fetch: Optional[Callable[..., Sequence[dict]]] = None,
    fallback_fetch: Optional[Callable[..., Sequence[dict]]] = None,
    known_tenant_slugs: Optional[Sequence[str]] = None,
    known_contacts: Optional[Sequence[dict]] = None,
) -> Dict[str, Any]:
    """Perform the Gmail poll and build the ``MailboxRef`` envelope the pure
    organ consumes.

    ``primary_fetch`` is the Phase A ``gmail_inbox.fetch_unread_threads``-shaped
    callable; ``fallback_fetch`` is the legacy ``gmail_reader.fetch_emails``
    path. The source tries the primary first and falls back on any error. Each
    must return an iterable of dicts carrying at least
    ``id``/``from``/``subject``/``body_text``/``labels``.

    ``known_tenant_slugs`` / ``known_contacts`` are the injected DB facts (the
    spine reads them once per poll and stamps them so ``decide`` can resolve
    routes purely)."""
    ref: Dict[str, Any] = {
        "query": query,
        "known_tenant_slugs": list(known_tenant_slugs) if known_tenant_slugs is not None else None,
        "known_contacts": list(known_contacts) if known_contacts is not None else [],
    }

    emails: Optional[List[dict]] = None
    if primary_fetch is not None:
        try:
            emails = list(primary_fetch(query=query, max_results=max_emails))
        except Exception:  # noqa: BLE001 — primary absent/errored; fall back
            emails = None

    if emails is None and fallback_fetch is not None:
        try:
            emails = list(fallback_fetch(query=query, max_results=max_emails))
        except Exception as e:  # noqa: BLE001 — both paths failed
            ref["fetch_error"] = f"Mailbox poll failed: {e}"
            ref["emails"] = []
            return ref

    if emails is None:
        ref["fetch_error"] = "No Gmail fetcher available (primary + fallback both unset)"
        ref["emails"] = []
        return ref

    ref["emails"] = emails
    return ref


def ingest(
    query: str = _DEFAULT_QUERY,
    *,
    max_emails: int = 50,
    primary_fetch: Optional[Callable[..., Sequence[dict]]] = None,
    fallback_fetch: Optional[Callable[..., Sequence[dict]]] = None,
    known_tenant_slugs: Optional[Sequence[str]] = None,
    known_contacts: Optional[Sequence[dict]] = None,
    context: Optional[dict] = None,
) -> dict:
    """End-to-end seam: poll (impure) then classify (pure). Returns the organ's
    full result envelope (``output.items`` is the ``DataRows`` table)."""
    ref = fetch_mailbox(
        query, max_emails=max_emails,
        primary_fetch=primary_fetch, fallback_fetch=fallback_fetch,
        known_tenant_slugs=known_tenant_slugs, known_contacts=known_contacts,
    )
    return decide({"mailbox": ref}, context)
