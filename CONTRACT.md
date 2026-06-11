# organ-correspondence-connector — contract

An **IO-adapter organ** with a PURE decider core. It ingests a customer's
email/correspondence (a polled mailbox) and emits **structured items** — one
classified row per email, routed to the tenant/project it belongs to.

Extracted from discovery-engine's `app/services/correspondence_ingestion.py`
(Stream 13 Phase B). That module welded two jobs together; this organ keeps the
**pure classifier** and LEAVES the IO + monolith wiring to the spine:

| reabsorbed into the organ (pure) | left to the spine (IO / monolith wiring) |
|----------------------------------|------------------------------------------|
| the four ordered classification rules (sender → keyword → KnownContact → founder-personal default) | the Gmail poll (`_fetch_emails`: `gmail_inbox` → `gmail_reader` fallback) |
| `dfa:skip` privacy drop | slug→id + landing-project DB resolution (`_resolve_tenant_id` / `_resolve_project_id` / `_resolve_personal_holding_tenant_id`) |
| From-header address/domain extraction | `IngestedEmail` dedup + persist |
| slug-resolvability fall-through (purely, via injected facts) | fact extraction (`_extract_facts`, the synthetic-Interview path) |

## The IO seam

```
mailbox query  --(adapter edge: Gmail poll + DB directory reads)-->  MailboxRef
MailboxRef     --(organ.decide: PURE)-->  DataRows (structured items)
```

Per the connection standard, an organ is *handed* its facts in `state` and never
fetches them. The adapter edge (`adapter.py`, impure, **not** in CI) does the
Gmail poll and stamps the fetched emails onto a single `MailboxRef` envelope,
plus the two DB-directory facts the pure classifier needs. `decide` then purely
classifies each email into a row. No network, no DB, no clock, no env inside
`decide`.

## decide(state, context) -> envelope

### INPUT — `state`
| key | type | required | meaning |
|-----|------|----------|---------|
| `mailbox` | MailboxRef | yes | the mailbox + adapter-fetched emails + injected DB facts |

`MailboxRef` fields (read off `mailbox`, **not** separate ports):

| field | meaning |
|-------|---------|
| `query` | the Gmail search window the adapter used (forward-going; NOT bulk import) |
| `emails` | fetched raw emails: `{id, thread_id, from, to_addresses, subject, body_text, body_html, date, labels}` |
| `fetch_error` | set when the poll failed → `decide` emits an empty `DataRows` (`fetch_ok=false`) |
| `known_tenant_slugs` | injected DB fact: the slugs that resolve to a live tenant. `null`/absent → route optimistically on the first candidate slug (spine resolves). An explicit list (even empty) is authoritative: a sender/keyword rule whose candidates are all absent **falls through** — exactly like `_resolve_tenant_id` returning `None` |
| `known_contacts` | injected DB fact: the KnownContact directory, `[{email_address, tenant_id, project_id}]` |

### INPUT — `context` (all optional; these are knobs, **not** ports)
| key | type | meaning |
|-----|------|---------|
| `sender_domain_rules` | object | override `{domain -> [candidate slugs]}` |
| `sender_address_rules` | object | override `{address -> [candidate slugs]}` |
| `keyword_rules` | array | override `[[ [keywords], [candidate slugs] ], ...]` |
| `skip_label` | string | override the privacy label (default `dfa:skip`) |

The source defaults (AV Dawson / Gliderol / YPZ rules) are baked in; an absent or
malformed override falls back to the default for that knob.

### OUTPUT — `output`
| key | type | meaning |
|-----|------|---------|
| `items` | DataRows | `{rows, count, fetch_ok}` — the structured items table |

Each row in `items.rows`:

| field | meaning |
|-------|---------|
| `gmail_message_id` / `gmail_thread_id` | identity |
| `from_address`, `to_addresses`, `subject`, `body_text`, `body_html`, `received_at`, `labels` | email passthrough |
| `classified_tenant_slug` | sender/keyword route — a slug the spine resolves to a `tenant_id` |
| `classified_tenant_id` / `classified_project_id` | KnownContact route — already-resolved ids |
| `rule` | `sender` / `keyword` / `known_contact` / `default` / `error` |
| `personal` | `true` => founder-personal, held for manual review — the spine must **NOT** fact-extract it |

`dfa:skip` threads and id-less emails are **dropped** (never a row); both are
counted in `self_metric`. The envelope also carries `rationale` (string) and
`self_metric` (`{confidence, decision_path, emails_seen, row_count,
skipped_label, classified, personal_unclassified, dropped_no_id, fetch_ok}`) —
sibling keys of `output`, not ports.

## Purity guarantees
* No DB, no network, no clock, stdlib-only, deterministic.
* **Privacy contract preserved:** a `dfa:skip` thread is never emitted; an
  unclassified email is marked `personal` so the spine never fact-extracts it.
* **Fail-open / fail-safe:** a per-email classification error yields a
  `rule:"error"` personal row (never aborts the batch); a malformed/empty
  `state` or a `fetch_error` returns an empty `DataRows` (never a
  confident-wrong route). Every code path emits the single `items` output port.

## Ports & conformance
`ports.json` declares `mailbox` (in) / `items` (out), typed against the
vocabulary in `types.json` (which **proposes** the new `MailboxRef` + `DataRows`
types for upstreaming). `check_ports.py` (run in CI) asserts:
1. `ports.json` parses and has the right shape;
2. every port type exists in the vocabulary;
3. `decide()` reads exactly the declared input name (`state["mailbox"]`);
4. `decide()` writes the declared output name (`output.items`) on every
   committed sample + the skip/empty/fetch-error paths.
