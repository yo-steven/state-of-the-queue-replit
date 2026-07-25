"""
server.py

The live demo backend. Serves the frontend (templates/demo.html) and one
endpoint, GET /api/run, that actually executes this project's real
pipeline stages live -- no cached files, no sample CSV, no replay -- and
streams each real step to the browser over Server-Sent Events as it
happens. This is the thing that gets clicked in front of judges.

WHAT "LIVE" MEANS HERE, PRECISELY (read this before assuming a step is
faked): every step below calls the exact same functions already built
and live-tested earlier in this project (cross_reference.py,
dominion_scc_tracker.py, ercot_large_load_tracker.py) -- imported
directly, not shelled out to, not mocked.

PJM IS DELIBERATELY NOT PART OF THIS DEMO. An earlier version fetched
PJM's public queue live as a labeled "context, not load" stat -- its
export is confirmed generation-only (real generator interconnection
requests, not data centers, see CLAUDE.md's MAJOR UPDATE), and an even
earlier version tried classifying a live PJM sample via DeepSeek looking
for "Data Center" predictions, which was structurally close to a 0% hit
rate. Both were removed per explicit direction: repeatedly seeing PJM
data next to a data-center-focused demo read as "still using the wrong
data" even with correct labeling, so the simpler, clearer fix is not
showing it at all. The load-side data in this demo is Virginia
(Dominion/SCC docket) and Texas (ERCOT) only -- both real regulatory
sources that are specifically about large loads / data centers.

The real cross-reference candidates come from Virginia's own SCC
docket, fetched live just above that step: real filer/party names pulled
out of the case's most recent real filings (Case No. PUR-2026-00011 is
specifically "For Approval of its Large-Load Connection Queue Process
Standards," so every non-procedural party in it is a real large-load/
data-center entity by construction -- see _extract_va_candidates).
Cross-referencing is bounded to MAX_CROSS_REF_CANDIDATES names so one run
doesn't fire LIVE_DEMO_CHECKERS (8 real checkers -- see its own comment
for which 2 of cross_reference.py's 10 are excluded here and why) x many
candidates live.

Virginia and Texas steps hit a specific real, known case number /
report URL rather than self-discovering one -- this project's own
research already confirmed neither SCC nor ERCOT expose a stable
"give me the latest one" endpoint (see CLAUDE.md), so a fixed real
target is the honest equivalent of "search for the current one" for
demo purposes. Every number that comes back is real and freshly
fetched at click-time, not pre-computed.

Any step that fails live (a slow API, a timeout) yields a real error
event and the run continues to the next step -- it does not fall back
to fake data and does not crash the whole demo. That's a deliberate
choice: showing a real miss honestly is more credible than hiding it.

Run locally:
    uvicorn server:app --reload --port 8000
"""
import io
import os
import json
import asyncio
import re
import html
import requests
from datetime import date, datetime, timezone
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

import cross_reference as cr
import dominion_scc_tracker as dst
import ercot_large_load_tracker as elt

app = FastAPI()

# Scoped to the live demo only -- cross_reference.py's own ALL_CHECKERS
# still lists all 10 (puc_dockets and property_records included) and is
# left untouched, since those two are real, working capabilities once
# their registries get real entries. For THIS demo, they're excluded:
# both have empty registries as currently built (see cross_reference.py's
# own module docstring), so check_puc_dockets/check_property_records
# return hit=False unconditionally, for every possible input -- a
# guaranteed miss, not a real result, which was quietly padding the
# on-screen hit/miss count with two checkers that can never contribute a
# hit. air_permits and county_permits stay: both have real, working code
# behind them (air_permits genuinely scrapes real Virginia DEQ pages when
# state="VA"; county_permits has one real documented portal, Loudoun VA,
# though its checker function itself still always returns hit=False even
# for that one entry -- see its own code comment, it's a known "next
# step," not wired to a live source yet).
#
# Caveat worth knowing, not something this pass fixes: this demo's VA-
# derived candidates are cross-referenced with county="" state="" (that's
# all Virginia's docket filer names carry), so today air_permits and
# county_permits are ALSO guaranteed misses in practice, same as the two
# checkers being removed here -- the difference is real code that COULD
# hit given real county/state input, not registries that structurally
# never can. Passing state="VA" for these candidates (we know it) would
# give air_permits a genuine chance to hit; not done here since it wasn't
# asked for and changes checker behavior, not just which checkers run.
LIVE_DEMO_CHECKERS = [
    cr.check_sec_edgar, cr.check_ferc_elibrary, cr.check_web_news,
    cr.check_incentive_announcements, cr.check_utility_irp, cr.check_contractor_announcements,
    cr.check_air_permits, cr.check_county_permits,
]

MAX_CROSS_REF_CANDIDATES = 3  # each fires 8 real checkers live -- keep demo-paced
CACHE_PATH = Path("cached_runs/latest_run.json")  # see capture_demo_run.py / GET /api/replay
REPLAY_EVENT_DELAY = 0.35     # seconds between replayed events -- paced for readability,
                               # not a claim about real latency (real latency is preserved
                               # nowhere in a replay; the timestamp is, which is the honest part)
VA_CASE_NUMBER = "PUR-2026-00011"
TX_REPORT_URL = "https://www.ercot.com/files/docs/2026/04/01/ERCOT_LargeLoad_Update_April2026_B-C_-Hearing.pdf"
# ^ the hearing-deck variant, not the plain monthly TAC deck -- confirmed
# earlier (see ercot_large_load_tracker.py) that ONLY this variant has the
# headline queue total as real extractable text; the plain deck needs the
# Gemini vision fallback, which is slower and adds a second point of live
# failure to the critical demo path. Real, live, current report either way.


def sse(event_type: str, **payload) -> dict:
    return {"event": event_type, "data": json.dumps({"type": event_type, **payload})}


async def cross_ref_one_live(project_name, county="", state="", tow="", out=None):
    """Runs the real ALL_CHECKERS list + the real entity-clustering logic
    from cross_reference.py against one target, live, yielding an SSE
    event per checker as it completes.

    `out`, if given a list, gets the final verdict dict appended -- an
    async generator can't cleanly hand back a return value to a `yield
    from`/`async for` caller otherwise."""
    yield sse("step", label=f"Cross-referencing '{project_name}'" + (f" ({county}, {state})" if county or state else ""))
    hits = []

    async def run_checker(checker):
        try:
            return await asyncio.to_thread(checker, project_name=project_name, county=county,
                                             state=state, transmission_owner=tow)
        except Exception as e:
            return {"source": checker.__name__.replace("check_", ""), "hit": False, "error": str(e)}

    # Run all 8 checkers concurrently, not one at a time -- with up to 10
    # candidates now cross-referenced per run (5 VA + 5 TX, up from 3),
    # sequential checkers would multiply runtime past what this demo can
    # tolerate. Each checker is independent I/O (a separate real API
    # call), so real concurrency is safe here; events still stream to the
    # UI as each one finishes, via as_completed, not all at once.
    tasks = [asyncio.create_task(run_checker(c)) for c in LIVE_DEMO_CHECKERS]
    for coro in asyncio.as_completed(tasks):
        result = await coro
        hits.append(result)
        yield sse("checker", source=result.get("source", "?"), hit=bool(result.get("hit")),
                   entity=result.get("entity_name"), note=(result.get("note") or result.get("error") or "")[:140])

    named_hits = [h for h in hits if h.get("entity_name")]
    reason = None
    if named_hits:
        # Clustering can now make real live LLM calls (brand-variant /
        # parent-subsidiary judgments the cheap token check can't
        # resolve, see cross_reference.py's _llm_entities_match) -- run
        # off the event loop like every other live call in this file.
        clusters = await asyncio.to_thread(cr._cluster_named_hits, named_hits)
        # FIXED 2026-07-24 (real bug found live-testing "BKV Corporation"):
        # this used to sort by cluster size ALONE, discarding the
        # confidence-first ordering _cluster_named_hits already computed
        # internally (cross_reference.py sorts by (has_high, len) -- a
        # high-confidence cluster always outranks a bigger low-confidence
        # one there). Re-sorting by size only could un-do that: a 4-member
        # pile of scraped page titles (no high-confidence hit) would beat
        # a 1-member SEC EDGAR/FERC hit that failed the cheap token match
        # against those same titles. Confirmed live: this produced "Gulf
        # South Pipeline Company, LLC" as BKV Corporation's displayed
        # company_name instead of SEC EDGAR's real "BKV Corp" -- an
        # unrelated FERC hit won the size tiebreak over the correct
        # answer. Fixed by matching cross_reference.py's own priority:
        # confidence first, size only as the secondary tiebreaker.
        #
        # FOUND WHILE RE-TESTING THE FIX ABOVE (live, on "Amazon Data
        # Services, Inc." -- not assumed, caught by the regression
        # spot-check): confidence-first alone isn't enough either. When
        # TWO high-confidence SINGLETON clusters exist -- the correct one
        # (SEC EDGAR's real match for the searched name) and an unrelated
        # one (e.g. a FERC eLibrary full-text hit for some other case that
        # merely mentions the search term -- same known risk already
        # documented for sec_edgar/Verrus/KKR) -- both tie on (has_high,
        # size), and Python's stable sort just keeps whichever happened to
        # form first, which is arbitrary (checker completion order), not
        # correctness. Confirmed live: this displayed "Maryland Office of
        # People's Counsel" (a ferc_elibrary hit sharing zero real words
        # with "Amazon") instead of "AMAZON COM INC" for that exact
        # candidate. Fixed with a cheap, local, no-network tiebreak: how
        # many real words (after the same stopword/suffix stripping
        # _entities_match_cheap already uses) does this cluster's name
        # share with the actual project_name being searched. This doesn't
        # need a new LLM call -- it's the same normalization already used
        # everywhere else in this matching pipeline, just pointed at the
        # one string every cluster is trying to explain: the name that was
        # actually searched.
        proj_tokens = set(cr._normalize_entity(project_name).split()) - cr._ENTITY_STOPWORDS

        def _relevance(cluster):
            name_tokens = set(cr._normalize_entity(cluster[0]["entity_name"]).split()) - cr._ENTITY_STOPWORDS
            return len(proj_tokens & name_tokens)

        clusters.sort(key=lambda c: (any(h.get("entity_confidence") == "high" for h in c), _relevance(c), len(c)),
                      reverse=True)
        top = clusters[0]
        top_has_high = any(h.get("entity_confidence") == "high" for h in top)

        # FIXED 2026-07-22 (real gap found by direct testing, not just
        # reasoning about the code -- see CLAUDE.md). Two bugs, found and
        # fixed together since the first fix immediately exposed the
        # second when re-tested live:
        #
        # Bug 1: the old logic only ever checked "does another cluster
        # disagree" in the branch where the top (largest) cluster was a
        # singleton. That meant 2+ low-confidence sources agreeing with
        # EACH OTHER could silently outvote a lone high-confidence
        # dissenter -- confirmed live on "Verrus, LLC": sec_edgar found
        # "KKR Infrastructure Conglomerate LLC" (high confidence) while
        # two low-confidence Tavily sources agreed on "Verrus", and the
        # old code returned "candidate" instead of surfacing that SEC
        # EDGAR disagreed at all. Fixed: any high-confidence cluster other
        # than top now forces "conflicting", regardless of top's size.
        #
        # Bug 2 (found by testing bug 1's fix, not assumed correct): once
        # "conflicting" could fire with a low-confidence cluster still
        # sitting in `top` (top is picked by SIZE, not confidence), the
        # displayed company_name kept falling back to that low-confidence
        # cluster's first member -- observed live returning a scraped
        # marketing tagline ("Amazon.com. Spend less. Smile more.")
        # instead of SEC EDGAR's real legal name, whenever Tavily's
        # non-deterministic results happened to cluster two low-confidence
        # titles together. Fixed: the displayed name always prefers a
        # high-confidence hit, checking the disagreeing cluster too if
        # `top` itself doesn't have one -- a structured legal-record
        # source outranks a same-or-larger pile of scraped page titles.
        rival_high_clusters = [c for c in clusters[1:]
                                if any(h.get("entity_confidence") == "high" for h in c)]

        if rival_high_clusters:
            confidence = "conflicting"
            disagreement_cluster = rival_high_clusters[0]
        elif len(top) >= 2 and top_has_high:
            confidence = "verified"
            disagreement_cluster = None
        elif len(top) >= 2:
            confidence = "candidate"
            disagreement_cluster = None
        elif len(clusters) >= 2:
            confidence = "conflicting"
            disagreement_cluster = clusters[1]
        else:
            confidence = "candidate"
            disagreement_cluster = None

        primary_cluster = top
        high_hits = [h for h in top if h.get("entity_confidence") == "high"]
        if not high_hits and disagreement_cluster:
            alt_high = [h for h in disagreement_cluster if h.get("entity_confidence") == "high"]
            if alt_high:
                high_hits, primary_cluster = alt_high, disagreement_cluster
        best = high_hits[0] if high_hits else top[0]
        company_name = best["entity_name"]

        # Every outcome gets a plain-language plurality read, not just
        # conflicting ones -- per explicit direction: the original ask was
        # never "hide disagreement," it was "make every result legible on
        # its own," including a clean VERIFIED/CANDIDATE result. "N of M
        # sources agree" is computed the same way regardless of tier; a
        # named minority (with its own source names) is appended whenever
        # one exists, so genuine uncertainty stays visible rather than
        # being flattened into a single word.
        total_named = len(named_hits)
        primary_count = len(primary_cluster)
        noun = "source" if total_named == 1 else "sources"
        reason = f"{primary_count} of {total_named} {noun} agree: {company_name}."
        has_disagreement = False

        other_clusters = [c for c in clusters if c is not primary_cluster]
        if other_clusters:
            has_disagreement = True
            named_other = disagreement_cluster if disagreement_cluster in other_clusters else other_clusters[0]
            other_sources = ", ".join(h["source"] for h in named_other)
            remainder = sum(len(c) for c in other_clusters) - len(named_other)
            reason += (f" {len(named_other)} ({other_sources}) found something different — "
                       f"“{named_other[0]['entity_name']}” — flagged for review.")
            if remainder:
                # Deliberately NOT "didn't match" -- some of these were
                # actively compared and found unrelated, but others may
                # simply be past MAX_LLM_ESCALATIONS_PER_CLUSTER_CALL and
                # were never checked against the majority at all. "Remain
                # unresolved" is honest either way; "didn't match" would
                # overclaim a negative result for ones never tested.
                reason += f" ({remainder} more remain unresolved.)"

        # Softened badge wording, per explicit direction: a real 3+-way
        # disagreement doesn't have to read as an alarm ("CONFLICTING") to
        # stay honest -- the plurality answer IS still the most-found real
        # signal. The badge now leads with that answer and its fraction
        # ("Amazon — 4/6 sources"); the minority stays fully named in
        # `reason` above, not hidden, just not the headline word anymore.
        # Internal `confidence` value is unchanged (still "conflicting"),
        # so badge color/styling still visually distinguishes this from a
        # clean VERIFIED result.
        if confidence == "conflicting":
            badge_label = f"{company_name} — {primary_count}/{total_named} sources"
        else:
            badge_label = f"{confidence.upper()}: {company_name}" if company_name else confidence.upper()
    else:
        confidence = "unresolved"
        company_name = None
        reason = None
        has_disagreement = False
        badge_label = "UNRESOLVED"

    verdict = {"project_name": project_name, "county": county, "state": state,
               "confidence": confidence, "company_name": company_name, "reason": reason,
               "has_disagreement": has_disagreement, "badge_label": badge_label}
    if out is not None:
        out.append(verdict)
    yield sse("verdict", **verdict)


_CORPORATE_SUFFIX_RE = re.compile(
    r"\b(inc|incorporated|llc|l\.l\.c|corp|corporation|co|company|ltd|limited|"
    r"lp|llp|plc|devco|holding|holdings)\b", re.I)

_PERSON_NAME_RE = re.compile(r"^[A-Z][a-zA-Z'\-]+(?:\s+[A-Z]\.?)?\s+[A-Z][a-zA-Z'\-]+$")
# Matches "First Last" or "First M. Last" (e.g. "Theresa Ghiorzi", "Clarice
# M. Gardner") -- a real, distinctive shape for an individual's name.
# Deliberately checked only AFTER confirming no corporate suffix is
# present (see _looks_like_person_name), so a genuinely short real
# company name never gets misread as a person just because it's two
# capitalized words.

_NON_CORPORATE_MARKERS = (
    # Regulatory bodies / consumer-advocate offices -- real parties in
    # these dockets, but a state agency, county board, or consumer-
    # advocate office is never itself a data-center applicant.
    "virginia electric", "state corporation commission", "commission staff",
    "office of the attorney general", "division of public utility",
    "old dominion electric", "division of consumer counsel",
    "people's counsel", "public counsel", "consumer counsel",
    "board of supervisors", "council of governments",
    # Texas PUCT-specific: OPUC (Office of Public Utility Counsel, TX's
    # direct analog to "people's counsel") and "puc rules & projects"
    # (the docket-initiating placeholder entry, not a real party) --
    # confirmed real entries in PUCT Project No. 58481's actual filing
    # list, not guessed.
    "opuc", "puc rules",
    # Trade associations / advocacy coalitions -- represent an industry
    # or a cause, not a single applicant company. Confirmed against real
    # filer lists in both dockets (see CLAUDE.md): Virginia's "Data
    # Center Coalition", "Virginia's Electric Cooperatives", "Piedmont
    # Environmental Council", "Sierra Club"; Texas's "Texas Oil & Gas
    # Association", "Texas Electric Cooperatives", plus known Texas
    # energy-policy trade-association acronyms confirmed present in
    # PUCT 58481's real filer list: TCPA (Texas Competitive Power
    # Advocates), TPPA (Texas Public Power Association), TIEC (Texas
    # Industrial Energy Consumers).
    "coalition", "association", "cooperative", "chamber of commerce",
    "sierra club", "natural resources defense council", "environmental council",
    "alliance", "tcpa", "tppa", "tiec",
    # Utilities / transmission owners -- real parties commenting on rules
    # that would govern their own industry, not data-center applicants.
    # Virginia's utility is excluded above by name; Texas's major real
    # commenters in this specific docket are excluded here by name too
    # rather than a broad "utility"-shaped heuristic, since a real
    # applicant like "Rowan Digital Infrastructure" or "Wind Energy"
    # style names shouldn't be caught by an overbroad keyword.
    "oncor", "centerpoint energy", "nrg energy", "texas electric cooperatives",
    "golden spread", "texas-new mexico power", "guadalupe valley electric",
    "brazos electric power", "vistra corporate services", "electric transmission texas",
    "cross texas transmission", "lcra transmission", "wind energy transmission texas",
    # ERCOT itself -- the grid operator filing procedurally in its own
    # large-load docket, not a data-center applicant. Found live: a bare
    # "ERCOT" entry cheap-matched as a false "variant" of "ERCOT STEEL
    # MILLS" (a real, different party) during the full-docket ranking
    # sweep, since ERCOT's own name is a token-subset of that string.
    "ercot",
)


def _looks_like_person_name(name: str) -> bool:
    if _CORPORATE_SUFFIX_RE.search(name):
        return False
    return bool(_PERSON_NAME_RE.match(name.strip()))


_SEGMENT_END_SUFFIX_RE = re.compile(
    r"\b(inc|incorporated|llc|l\.l\.c|corp|corporation|ltd|limited|lp|llp|plc)\.?\s*$", re.I)
# Deliberately narrower than _CORPORATE_SUFFIX_RE above -- excludes
# "co"/"company"/"devco"/"holding"/"holdings", which show up as a
# legitimate PART of one real company's own stylized name (e.g. "Clenera
# DevCo", "Tract Holding Company I") rather than marking a standalone
# legal entity boundary. Used only to check whether a NON-FINAL
# comma-separated segment ends in an unambiguous legal-form word --the
# real signal that a string contains more than one company, not just one
# company's own ", Inc." / ", LLC" formatting.


def _looks_malformed(name: str) -> bool:
    """Catches joint-filing captions that collapse into one long string
    when split on " - " (e.g. "Amazon..., Walmart..., Google, LLC, ...,
    et al") -- confirmed real, live example from this exact docket. This
    isn't a wrong KIND of entity, it's several real company names smashed
    into one unusable candidate string -- excluded rather than parsed
    apart, since the individual names inside it already appear as their
    own separate real filings elsewhere in the docket."""
    low = name.lower()
    if "et al" in low or name.count(",") >= 3 or len(name) > 70:
        return True
    # A 2-3 party joint filing (e.g. "GOOGLE LLC, LANCIUM LLC,
    # TOTALENERGIES RENEWABLES USA") doesn't hit the thresholds above,
    # but is still several real companies smashed into one candidate
    # string -- confirmed live via the full-docket ranking sweep, where
    # this got counted as its own "company" instead of being excluded.
    # Real signal: a comma segment BEFORE the last one that itself ends
    # in a legal-form suffix means there's more than one legal entity
    # here -- a single company's own name only ever carries its suffix
    # in the FINAL segment (e.g. "Amazon Data Services, Inc.", "Tract
    # Holding Company I, LLC").
    segments = [s.strip() for s in name.split(",")]
    if len(segments) >= 2 and any(_SEGMENT_END_SUFFIX_RE.search(seg) for seg in segments[:-1]):
        return True
    return False


def _extract_va_candidates(docs_sorted, case_name):
    """Pulls every distinct real filer/party name out of Virginia's SCC
    filings, most-recent-first, THEN filters out names that could never
    verify as a specific data-center corporate applicant regardless of
    how good the entity matching is -- individual people (filing
    attorneys, e.g. "Clarice M. Gardner"), regulatory/consumer-advocate
    offices (e.g. "PEOPLE'S COUNSEL OF MARYLAND"), trade associations /
    advocacy coalitions (e.g. "Data Center Coalition"), and malformed
    multi-party captions. These are real, confirmed categories found by
    pulling this docket's actual filer list, not guessed. Document_Name
    is real, live text shaped like "Amazon Data Services, Inc. - Notice
    of ..."; the party name is everything before the first " - ".

    Returns the FULL filtered, distinct list (not capped) -- callers
    slice the page they want (e.g. the first MAX_CROSS_REF_CANDIDATES for
    the initial run, the next batch for GET /api/extend). Cheap either
    way: this is just string processing over data already fetched live,
    no extra network calls."""
    seen = []
    for d in docs_sorted:
        name = d["Document_Name"].split(" - ", 1)[0].strip()
        if len(name) < 3 or name.lower() == (case_name or "").lower():
            continue
        if any(m in name.lower() for m in _NON_CORPORATE_MARKERS):
            continue
        if _looks_like_person_name(name) or _looks_malformed(name):
            continue
        if name not in seen:
            seen.append(name)
    return seen


TX_PUCT_FILINGS_URL = "https://interchange.puc.texas.gov/Search/Filings?ControlNumber=58481"
# PUCT Project No. 58481, "Large Load Interconnection Standards" -- Texas's
# structural analog to Virginia's PUR-2026-00011: a rulemaking proceeding
# where real large-load/data-center companies participate as commenting
# parties, not a per-project application docket. Confirmed live (not
# guessed) via a direct fetch: plain server-rendered HTML, no Steel/
# browser session needed, same as Virginia's real backend once found.
_TX_ROW_RE = re.compile(
    r'itemNumber=(\d+)".*?</td>\s*<td>\s*(\d{1,2}/\d{1,2}/\d{4})\s*</td>\s*<td>\s*(.*?)\s*</td>\s*<td>\s*([A-Z]*)\s*</td>',
    re.S)


def _fetch_tx_filings():
    """Real, live fetch + parse of PUCT 58481's actual filing list --
    confirmed via direct testing that this page is plain HTML (a 200,
    not the HTTP 402 this project's own history once saw against this
    same host on a different path), so no Steel session is needed here.
    Returns (rows, total_count) where rows is [{item, date, party}, ...]
    sorted most-recent-first, and total_count is the REAL number of
    filings found on the page -- not assumed, counted from the actual
    parsed rows, same discipline as Virginia's 125."""
    resp = requests.get(TX_PUCT_FILINGS_URL, timeout=30,
                         headers={"User-Agent": "Mozilla/5.0 (research; state-of-the-queue project)"})
    resp.raise_for_status()
    matches = _TX_ROW_RE.findall(resp.text)
    rows = [{"item": int(item), "date": date, "party": html.unescape(party).strip()}
            for item, date, party, _ftype in matches]
    rows.sort(key=lambda r: (r["date"][-4:], r["date"].split("/")[0].zfill(2), r["date"].split("/")[1].zfill(2), r["item"]),
              reverse=True)
    return rows, len(rows)


def _extract_tx_candidates(rows):
    """Same filtering logic as _extract_va_candidates (see its docstring
    for the real categories excluded), applied to PUCT 58481's real party
    names instead of Virginia's Document_Name captions. Returns the FULL
    filtered, distinct list, most-recent-first -- callers slice the page
    they want."""
    seen = []
    for r in rows:
        name = r["party"]
        if len(name) < 3:
            continue
        if any(m in name.lower() for m in _NON_CORPORATE_MARKERS):
            continue
        if _looks_like_person_name(name) or _looks_malformed(name):
            continue
        if name not in seen:
            seen.append(name)
    return seen


def _filing_share(candidate_name, all_rows_or_docs, name_key):
    """How many of the docket's REAL total filings are tied to this
    resolved company -- counts raw entries whose name cheaply matches
    the candidate (handles simple aliasing, e.g. minor punctuation/
    suffix differences) against the docket's full real row list, not
    just the sampled candidates. Labeled "filing share," never "MW
    share" -- neither docket publishes individual MW figures per
    applicant, confirmed directly for both (see CLAUDE.md)."""
    count = 0
    for row in all_rows_or_docs:
        raw = row[name_key]
        raw_name = raw.split(" - ", 1)[0].strip() if name_key == "Document_Name" else raw
        if cr._entities_match_cheap(candidate_name, raw_name) or candidate_name == raw_name:
            count += 1
    return count


async def run_pipeline():
    """The actual live run. An async generator -- each yield is one real
    SSE event sent to the browser the moment that real step completes."""

    report = {"cross_ref": [], "va": {}, "tx": {}}

    # ------------------------------------------------------------- Virginia
    docs_sorted = []
    case_name = None
    yield sse("step", label="Checking Virginia SCC docket live", detail=f"Case No. {VA_CASE_NUMBER}")
    try:
        case = await asyncio.to_thread(dst.get_case, VA_CASE_NUMBER)
        case_name = case["Case_Name"]
        docs = await asyncio.to_thread(dst.get_documents, case["MATTER_NO"])
        docs_sorted = sorted(docs, key=lambda d: d["Date_Filed"], reverse=True)
        report["va"] = {"case_name": case_name, "n_documents": len(docs),
                         "most_recent": docs_sorted[0]["Document_Name"] if docs_sorted else None,
                         "most_recent_date": docs_sorted[0]["Date_Filed"][:10] if docs_sorted else None}
        yield sse("result", label=f"{len(docs)} real filings on record for {case_name}",
                   detail=f"most recent ({docs_sorted[0]['Date_Filed'][:10]}): {docs_sorted[0]['Document_Name'][:110]}" if docs_sorted else "")
    except Exception as e:
        yield sse("step_error", label=f"Virginia SCC check failed: {e}")

    # --------------------------------------------------------------- Texas
    # Headline numbers first, detail after: both VA's filing count above
    # and TX's queue total/data-center % below land on screen before the
    # slower, more granular cross-referencing sequence starts -- a viewer
    # sees the two real top-line stats immediately, then watches the
    # verification engine work through the detail. Moved here (was
    # previously after cross-referencing) per explicit direction.
    yield sse("step", label="Fetching ERCOT's Large Load Interconnection Status report live", detail=TX_REPORT_URL)
    try:
        pdf_bytes, text = await asyncio.to_thread(elt.fetch_pdf, TX_REPORT_URL)
        record = elt.parse_report(text, TX_REPORT_URL, pdf_bytes=pdf_bytes)
        report["tx"] = {k: v for k, v in record.items() if k not in ("raw_text",)}
        if record.get("total_queue_gw_approx"):
            yield sse("result", label=f"Live parse: ~{record['total_queue_gw_approx']:.0f} GW total queue, "
                                       f"~{record.get('data_center_pct', '?')}% data centers",
                       detail=f"parsed directly from the PDF fetched just now, not cached")
        else:
            yield sse("result", label="Live parse complete", detail=record.get("parse_status", ""))
    except Exception as e:
        yield sse("step_error", label=f"ERCOT fetch failed: {e}")

    # --------------------------------------------------- Texas PUCT filings
    # A second, distinct real Texas source: PUCT Project No. 58481 ("Large
    # Load Interconnection Standards") plays the same structural role for
    # Texas that Virginia's PUR-2026-00011 plays for Virginia -- a real
    # rulemaking docket where actual large-load/data-center companies
    # participate as commenting parties. Confirmed live before building
    # this: real party names ARE present (Skybox Datacenters, Rowan
    # Digital Infrastructure, Crusoe Energy Systems/Crusoe Technologies,
    # CloudHQ, Cormint Data Systems, EdgeConneX among them), and the page
    # is plain server-rendered HTML -- no Steel/browser session needed.
    tx_rows, tx_total = [], 0
    yield sse("step", label="Checking Texas PUCT filings live", detail="Project No. 58481")
    try:
        tx_rows, tx_total = await asyncio.to_thread(_fetch_tx_filings)
        report["tx_puct"] = {"n_filings": tx_total,
                              "most_recent": tx_rows[0]["party"] if tx_rows else None,
                              "most_recent_date": tx_rows[0]["date"] if tx_rows else None}
        yield sse("result", label=f"{tx_total} real filings on record for PUCT Project No. 58481",
                   detail=f"most recent ({tx_rows[0]['date']}): {tx_rows[0]['party']}" if tx_rows else "")
    except Exception as e:
        yield sse("step_error", label=f"Texas PUCT check failed: {e}")

    # ---------------------------------------------- cross-reference, live
    # Targets are real large-load filers pulled live from BOTH dockets
    # checked above -- guaranteed data-center-relevant by what each
    # docket specifically is (large-load connection queue standards, in
    # both states). 5 from each, verified against the same unchanged
    # 8-source engine, so 10 total per run. GET /api/extend below still
    # covers further VA names on demand.
    va_all = _extract_va_candidates(docs_sorted, case_name)
    va_candidates = va_all[:5]
    tx_all = _extract_tx_candidates(tx_rows)
    tx_candidates = tx_all[:5]

    for name in va_candidates:
        verdict_out = []
        async for event in cross_ref_one_live(name, out=verdict_out):
            yield event
        if verdict_out:
            v = verdict_out[0]
            v["source_state"] = "VA"
            v["filing_count"] = _filing_share(name, docs_sorted, "Document_Name")
            v["filing_total"] = len(docs_sorted)
            report["cross_ref"].append(v)

    for name in tx_candidates:
        verdict_out = []
        async for event in cross_ref_one_live(name, out=verdict_out):
            yield event
        if verdict_out:
            v = verdict_out[0]
            v["source_state"] = "TX"
            v["filing_count"] = _filing_share(name, tx_rows, "party")
            v["filing_total"] = tx_total
            report["cross_ref"].append(v)

    if not va_candidates and not tx_candidates:
        yield sse("result", label="No real filer names available to cross-reference this run",
                   detail="Neither docket check above returned usable filings live -- see the errors, if any, just above.")

    report["generated_at"] = date.today().isoformat()
    report["candidates_shown"] = len(va_candidates) + len(tx_candidates)
    report["candidates_total"] = len(va_all) + len(tx_all)
    yield sse("report", data=report)
    yield sse("done")


async def extend_pipeline(skip: int):
    """Cross-references the NEXT real batch of Virginia filer names beyond
    what a prior run (or a prior extend) already covered, live -- powers
    the "Load more real filers" button so the demo isn't hard-capped at
    MAX_CROSS_REF_CANDIDATES. Re-fetches the VA docket fresh rather than
    reusing anything from the original run: this is a separate request
    (possibly minutes later, possibly a different browser tab), and
    re-fetching is cheap (a couple real API calls, not a full pipeline
    run) -- consistent with this project's rule that every number comes
    from a live call, not a cached one carried between requests."""
    yield sse("step", label="Checking Virginia SCC docket live", detail=f"Case No. {VA_CASE_NUMBER} (for more real filers)")
    docs_sorted, case_name = [], None
    try:
        case = await asyncio.to_thread(dst.get_case, VA_CASE_NUMBER)
        case_name = case["Case_Name"]
        docs = await asyncio.to_thread(dst.get_documents, case["MATTER_NO"])
        docs_sorted = sorted(docs, key=lambda d: d["Date_Filed"], reverse=True)
        yield sse("result", label=f"{len(docs)} real filings on record for {case_name}", detail="")
    except Exception as e:
        yield sse("step_error", label=f"Virginia SCC check failed: {e}")
        yield sse("extend_result", new_cross_ref=[], candidates_total=0, has_more=False)
        return

    all_candidates = _extract_va_candidates(docs_sorted, case_name)
    batch = all_candidates[skip:skip + MAX_CROSS_REF_CANDIDATES]

    new_cross_ref = []
    for name in batch:
        verdict_out = []
        async for event in cross_ref_one_live(name, out=verdict_out):
            yield event
        if verdict_out:
            new_cross_ref.append(verdict_out[0])

    if not batch:
        yield sse("result", label="No more distinct real filer names in this docket",
                   detail=f"{len(all_candidates)} distinct real filers found total; all of them have already been shown.")

    yield sse("extend_result", new_cross_ref=new_cross_ref,
              candidates_total=len(all_candidates), has_more=(skip + len(batch)) < len(all_candidates))


@app.get("/api/run")
async def api_run():
    async def gen():
        async for event in run_pipeline():
            yield f"event: {event['event']}\ndata: {event['data']}\n\n"
    return StreamingResponse(gen(), media_type="text/event-stream",
                              headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@app.get("/api/extend")
async def api_extend(skip: int = 0):
    async def gen():
        async for event in extend_pipeline(skip):
            yield f"event: {event['event']}\ndata: {event['data']}\n\n"
    return StreamingResponse(gen(), media_type="text/event-stream",
                              headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


@app.get("/api/replay/info")
async def api_replay_info():
    if not CACHE_PATH.exists():
        return {"available": False}
    try:
        cached = json.loads(CACHE_PATH.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        return {"available": False}
    return {"available": True, "captured_at": cached.get("captured_at")}


@app.get("/api/replay")
async def api_replay():
    """Streams back the exact real event sequence saved by
    capture_demo_run.py -- same real numbers and verdicts, nothing
    recomputed, just re-paced for readability instead of live latency.
    Never claims to be a live run: the frontend labels this REPLAY with
    the real captured_at timestamp, sourced from a `meta` event sent
    first."""
    async def gen():
        if not CACHE_PATH.exists():
            yield sse_line("error", label="No saved run yet -- run capture_demo_run.py first.")
            return
        try:
            cached = json.loads(CACHE_PATH.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError) as e:
            yield sse_line("error", label=f"Saved run file unreadable: {e}")
            return
        yield sse_line("meta", captured_at=cached.get("captured_at"))
        for event in cached.get("events", []):
            await asyncio.sleep(REPLAY_EVENT_DELAY)
            yield f"event: {event['event']}\ndata: {event['data']}\n\n"
    return StreamingResponse(gen(), media_type="text/event-stream",
                              headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})


def sse_line(event_type: str, **payload) -> str:
    return f"event: {event_type}\ndata: {json.dumps({'type': event_type, **payload})}\n\n"


class ChatRequest(BaseModel):
    role: str = ""
    message: str
    history: list = []
    report: dict = {}


@app.post("/api/chat")
async def api_chat(req: ChatRequest):
    """Lets a viewer state their role (investor, policymaker, journalist,
    etc.) and ask questions about THIS run's real data -- the model is
    given the actual report fields as context and explicitly instructed
    not to invent anything beyond them. Runs on OPENAI_KEY/gpt-5.4-mini,
    same provider as the rest of this project's LLM calls as of
    2026-07-24."""
    api_key = os.environ.get("OPENAI_KEY")
    if not api_key:
        return {"error": "OPENAI_KEY not set on the server."}

    lines = []
    va = req.report.get("va") or {}
    if va.get("n_documents"):
        lines.append(f"Virginia SCC docket ({va.get('case_name', '')}): {va['n_documents']} real filings on "
                      f"record, most recent: \"{va.get('most_recent')}\" ({va.get('most_recent_date')}).")
    tx = req.report.get("tx") or {}
    if tx.get("total_queue_gw_approx"):
        lines.append(f"Texas ERCOT large-load queue: ~{tx['total_queue_gw_approx']:.0f} GW total, "
                      f"~{tx.get('data_center_pct', '?')}% of it data centers. Source: {tx.get('source_url')}.")
    for v in req.report.get("cross_ref", []) or []:
        lines.append(f"Cross-referenced real filer \"{v.get('project_name')}\": {v.get('confidence')} "
                      f"-- {v.get('company_name')}. {v.get('reason') or ''}".strip())
    context = "\n".join(lines) or "No report data is available yet -- tell the user to run the live pipeline first."

    role_line = (f'The user identifies their role as: "{req.role.strip()}." Tailor tone, depth, and which '
                 f"details you lead with to that role (e.g. an investor cares about risk/timelines, a "
                 f"policymaker cares about systemic bottlenecks, a journalist wants a plain-language, "
                 f"citable summary)." if req.role.strip() else "The user hasn't stated a role -- answer plainly.")

    system_prompt = (
        "You are a research assistant for 'State of the Queue', a tool tracking real AI data center "
        "grid interconnection data pulled live from Virginia's SCC docket and Texas's ERCOT queue. "
        f"{role_line} NEVER invent numbers, company names, or claims that aren't in the real data below "
        "-- if the data doesn't answer the question, say so plainly rather than guessing. Keep answers "
        "concise.\n\nREAL DATA FROM THE MOST RECENT RUN:\n" + context
    )

    messages = [{"role": "system", "content": system_prompt}]
    for h in (req.history or [])[-10:]:
        if h.get("role") in ("user", "assistant") and h.get("content"):
            messages.append({"role": h["role"], "content": str(h["content"])[:2000]})
    messages.append({"role": "user", "content": req.message[:2000]})

    try:
        from openai import OpenAI
        client = OpenAI(api_key=api_key)
        resp = await asyncio.to_thread(
            client.chat.completions.create,
            model="gpt-5.4-mini", messages=messages, max_completion_tokens=700,
        )
        answer = resp.choices[0].message.content or "(no response)"
    except Exception as e:
        return {"error": f"Chat request failed: {e}"}

    return {"answer": answer}


@app.get("/", response_class=HTMLResponse)
async def index():
    with open("templates/demo.html", encoding="utf-8") as f:
        return f.read()
