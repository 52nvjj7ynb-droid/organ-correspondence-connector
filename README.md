# organ-correspondence-connector

STAGE-1 discovery-system organ (born-clean). An **IO-adapter organ** that
ingests a customer's email/correspondence into **structured items**: it polls a
mailbox (the impure adapter edge) and purely classifies each email to the
tenant/project it belongs to.

- **Ports:** `mailbox` : `MailboxRef` → `items` : `DataRows`
- **Pure core:** `decide(state, context)` in `organ.py` — no network/DB/clock/env.
- **IO seam:** `adapter.py` (reference edge, **not** in CI) does the Gmail poll
  and stamps the fetched emails + injected DB-directory facts onto the
  `MailboxRef` envelope `decide` consumes.

Reabsorbed from discovery-engine's `app/services/correspondence_ingestion.py`
(Stream 13 Phase B) — the four-rule classifier (sender → keyword → KnownContact
→ founder-personal default) and the `dfa:skip` privacy contract. The Gmail poll,
tenant/project DB resolution, `IngestedEmail` persistence, and fact extraction
are left to the spine. See [`CONTRACT.md`](CONTRACT.md).

## Run

```bash
ORGAN_INPUT=samples/sender_domain_av_dawson.json python3 organ.py   # shadow-run
python3 check_ports.py                                               # port conformance
python3 -m pytest -q                                                 # behavioural pins
```

`types.json` is a vendored snapshot of the orchestrator vocabulary plus the two
types this organ **proposes** (`MailboxRef`, `DataRows`); both must be upstreamed
into the canonical orchestrator `types.json` by the PR that lands this organ.
