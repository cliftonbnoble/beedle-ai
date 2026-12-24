"use client";
import { AskAboutDecisions } from "@/components/ask-about-decisions";
import { privateWorkspace } from "@/lib/deployment";
import { useFilterLink } from "@/lib/private-reader";
import { takeSearchDraft } from "@/lib/workspace-session";
import {initialIncludeProvisional} from '@/lib/corpus-policy';
import { collectionCoverageText } from "@/lib/collection-coverage";

import { FormEvent, Suspense, memo, useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useSearchParams } from "next/navigation";
import { ArrowUpRight, ChevronDown, Search, SlidersHorizontal } from "lucide-react";
import { canonicalIndexCodeOptions, canonicalJudgeNames, type SearchResponse } from "@beedle/shared";
import { dedupeIndexCodeOptions } from "@/lib/ui-helpers";
import { ApiError, runSearch } from "@/lib/api";
import { DecisionSearchLoader } from "@/components/decision-search-loader";
import { StatusPill } from "@/components/status-pill";
import { BrowseMatches } from "./browse-matches";
import { bestDecisionScore, matchPercent } from "./match-percent";
import { passageSectionLabel } from "./ui-helpers";
import { repairDisplayText } from "./text-cleanup";
import { locateFirstHighlight, renderHighlightedSearchText } from "./highlighting";
import { JudicialEvidence } from "./judicial-evidence";
import { buildPreviewExcerpt } from "./preview-excerpt";

const SEARCH_PREVIEW_MAX_LENGTH = 1200;
// Keep the advanced filter state, URL parameters, and API payload wiring intact so these controls
// can return without a data-contract change. Judges currently prefer the simpler search surface.
const SHOW_ADVANCED_SEARCH_FILTERS = false;
const SEARCH_INDEX_CODE_OPTIONS = dedupeIndexCodeOptions(canonicalIndexCodeOptions);
const ALL_SEARCH_INDEX_CODES = SEARCH_INDEX_CODE_OPTIONS.map((option) => option.code);

const SEARCH_STARTER_QUERIES = [
  "mold in the kitchen windows",
  "rent reduction habitability",
  "owner move-in eviction",
  '"kitchen window" mold'
] as const;

// The result list shows a short preview of each decision; "full" restores the long legal preview for every row.
type PreviewMode = "short" | "full";
const PREVIEW_MODE_STORAGE_KEY = "beedle.search.previews";
const SEARCH_FORM_ID = "decision-search-form";
const NEW_TAB_HINT_ID = "search-new-tab-hint";
const HIGHLIGHT_MARK_STYLE = { background: "rgba(240, 206, 86, 0.46)", padding: "0.04rem 0.16rem", borderRadius: "0.25rem" } as const;

function firstMatchExcerpt(text: string, query: string) {
  const displayedPreview = locateFirstHighlight(text, query);
  return buildPreviewExcerpt(displayedPreview.text, displayedPreview.firstMatch);
}

function formatDecisionDate(value?: string | null) {
  if (!value) return null;
  const date = new Date(`${value}T00:00:00`);
  if (Number.isNaN(date.getTime())) return value;
  return new Intl.DateTimeFormat("en-US", {
    month: "short",
    day: "numeric",
    year: "numeric"
  }).format(date);
}

function isConclusionsSection(value?: string) {
  return /conclusions? of law|authority_discussion|analysis_reasoning|order|disposition/i.test(String(value || ""));
}

function normalizeSnippetForComparison(value: string) {
  return String(value || "")
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, " ")
    .replace(/\s+/g, " ")
    .trim();
}

function areMeaningfullyDifferentSnippets(primary: string, candidate: string) {
  const left = normalizeSnippetForComparison(primary);
  const right = normalizeSnippetForComparison(candidate);
  if (!left || !right) return false;
  if (left === right) return false;
  if (left.includes(right) || right.includes(left)) return false;
  return true;
}

type AuthorityPreviewCandidate = {
  row: SearchResponse["results"][number];
  snippet: string;
};

type DecisionSeriesFilter = "both" | "T" | "L";

function candidateKey(row: SearchResponse["results"][number]) {
  return `${row.chunkId}:${row.paragraphAnchor}`;
}

function buildEditorialPreview(primarySnippet: string, supplemental: AuthorityPreviewCandidate[]) {
  const includedKeys = new Set<string>();
  let previewText = primarySnippet.trim();

  for (const candidate of supplemental) {
    if (!candidate.snippet.trim()) continue;
    if (!areMeaningfullyDifferentSnippets(previewText, candidate.snippet)) continue;
    previewText = `${previewText} ${candidate.snippet.trim()}`.trim();
    includedKeys.add(candidateKey(candidate.row));
    if (previewText.length >= SEARCH_PREVIEW_MAX_LENGTH || includedKeys.size >= 3) break;
  }

  return { previewText, includedKeys };
}

type IndexCodeOperator = "and" | "or";

type SearchFilterState = {
  indexCodes: string[];
  indexCodeOperator: IndexCodeOperator;
  rulesSection: string;
  ordinanceSection: string;
  partyName: string;
  judgeNames: string[];
  decisionSeries: DecisionSeriesFilter;
  fromDate: string;
  toDate: string;
};

function buildSearchHref(
  query: string,
  corpusMode: "trusted_only" | "trusted_plus_provisional",
  limit: number,
  debugMode: boolean,
  filters: SearchFilterState,
  selectedDocumentId?: string
) {
  if (privateWorkspace) return "/search";
  const params = new URLSearchParams();
  params.set("query", query);
  params.set("limit", String(limit));
  params.set("corpusMode", corpusMode);
  for (const indexCode of filters.indexCodes) params.append("indexCode", indexCode);
  if (filters.indexCodes.length > 0) params.set("indexCodeOperator", filters.indexCodeOperator);
  if (filters.rulesSection) params.set("rulesSection", filters.rulesSection);
  if (filters.ordinanceSection) params.set("ordinanceSection", filters.ordinanceSection);
  if (filters.partyName) params.set("partyName", filters.partyName);
  for (const judgeName of filters.judgeNames) params.append("judgeName", judgeName);
  if (filters.decisionSeries !== "both") params.set("decisionSeries", filters.decisionSeries);
  if (filters.fromDate) params.set("fromDate", filters.fromDate);
  if (filters.toDate) params.set("toDate", filters.toDate);
  if (debugMode) params.set("debugMode", "1");
  if (selectedDocumentId) params.set("selectedDocumentId", selectedDocumentId);
  return `/search?${params.toString()}`;
}

function buildDecisionHref(documentId: string, query: string, corpusMode: "trusted_only" | "trusted_plus_provisional", limit: number, filters: SearchFilterState, filterLink: string) {
  const params = new URLSearchParams();
  if (!privateWorkspace) params.set("query", query);
  params.set("corpusMode", corpusMode);
  params.set("limit", String(limit));
  params.set("approvedOnly", corpusMode === "trusted_only" ? "1" : "0");
  params.set("selectedDocumentId", documentId);
  if (privateWorkspace && filterLink) params.set("filters",filterLink);
  for (const indexCode of filters.indexCodes) params.append("indexCode", indexCode);
  if (filters.indexCodes.length > 0) params.set("indexCodeOperator", filters.indexCodeOperator);
  if (!privateWorkspace && filters.rulesSection) params.set("rulesSection", filters.rulesSection);
  if (!privateWorkspace && filters.ordinanceSection) params.set("ordinanceSection", filters.ordinanceSection);
  if (!privateWorkspace && filters.partyName) params.set("partyName", filters.partyName);
  if (!privateWorkspace) for (const judgeName of filters.judgeNames) params.append("judgeName", judgeName);
  if (filters.decisionSeries !== "both") params.set("decisionSeries", filters.decisionSeries);
  if (filters.fromDate) params.set("fromDate", filters.fromDate);
  if (filters.toDate) params.set("toDate", filters.toDate);
  return `/search/decision/${encodeURIComponent(documentId)}?${params.toString()}`;
}

function currentLocalDateValue() {
  const now = new Date();
  const year = now.getFullYear();
  const month = String(now.getMonth() + 1).padStart(2, "0");
  const day = String(now.getDate()).padStart(2, "0");
  return `${year}-${month}-${day}`;
}

const filterFieldStyle = {
  padding: "0.55rem 0.65rem",
  borderRadius: "10px",
  border: "1px solid var(--border-strong)",
  background: "#fff",
  width: "100%"
} as const;

function badgeStyle(tone: "gold" | "blue" | "green" | "neutral") {
  if (tone === "gold") {
    return { border: "1px solid rgba(180, 132, 24, 0.3)", background: "rgba(196, 148, 28, 0.11)", color: "#755106" } as const;
  }
  if (tone === "blue") {
    return { border: "1px solid rgba(43, 63, 143, 0.22)", background: "rgba(43, 63, 143, 0.08)", color: "#1e3275" } as const;
  }
  if (tone === "green") {
    return { border: "1px solid rgba(31, 138, 91, 0.24)", background: "rgba(31, 138, 91, 0.09)", color: "#17643f" } as const;
  }
  return { border: "1px solid var(--border-strong)", background: "rgba(24, 32, 51, 0.045)", color: "var(--ink)" } as const;
}

type DecisionGroup = { documentId: string; top: SearchResponse["results"][number]; rows: SearchResponse["results"] };

/**
 * One decision in the result list. Memoized so typing in the search box does not re-render every row
 * (each row highlights up to 1,200 characters).
 */
const SearchResultRow = memo(function SearchResultRow({
  group,
  index,
  response,
  decisionHref,
  bestScore,
  isActiveReview,
  expanded,
  onTogglePreview,
  selected, onSelect
}: {
  selected:boolean;
  onSelect:(id:string)=>void;
  group: DecisionGroup;
  index: number;
  response: SearchResponse;
  decisionHref: string;
  bestScore: number;
  isActiveReview: boolean;
  expanded: boolean;
  onTogglePreview: (documentId: string, expanded: boolean) => void;
}) {
  const formattedDecisionDate = formatDecisionDate(group.top.decisionDate);
  // The API's top-level snippet is the composed display blurb (authority/fact layering,
  // and for quoted queries a guarantee that the quoted text is visible) — prefer it over
  // the raw authority passage, which is one of its inputs.
  const conclusionSnippet = repairDisplayText(
    group.top.snippet || group.top.primaryAuthorityPassage?.snippet || group.top.matchedPassage?.snippet || "",
    response.query
  );
  const authorityPreviewCandidates = group.rows
    .filter(
      (result, resultIndex) =>
        resultIndex > 0 &&
        isConclusionsSection(
          result.primaryAuthorityPassage?.sectionLabel || result.matchedPassage?.sectionLabel || result.sectionLabel || result.chunkType || ""
        )
    )
    .slice(0, 4)
    .map((result) => ({
      row: result,
      snippet: repairDisplayText(result.snippet || result.primaryAuthorityPassage?.snippet || result.matchedPassage?.snippet || "", response.query)
    }));
  const editorialPreview = buildEditorialPreview(conclusionSnippet, authorityPreviewCandidates);
  const remainingAuthorityRows = authorityPreviewCandidates
    .filter(({ row }) => !editorialPreview.includedKeys.has(candidateKey(row)))
    .map(({ row }) => row)
    .slice(0, 2);
  const queryMatch = group.top.queryMatch;
  const readerAnchor = group.top.evidenceParagraph ?? group.top.paragraphAnchor;
  const sectionLabel = passageSectionLabel([
    queryMatch && group.top.matchedPassage?.sectionLabel,
    group.top.primaryAuthorityPassage?.sectionLabel,
    group.top.matchedPassage?.sectionLabel,
    group.top.sectionLabel,
    group.top.chunkType
  ]);
  // A first highlight can precede the best cluster by several paragraphs.
  const short = queryMatch && group.top.matchedPassage?.snippet;
  const excerpt = short
    ? { text: short, shortened: repairDisplayText(short, response.query) !== editorialPreview.previewText }
    : firstMatchExcerpt(editorialPreview.previewText, response.query);
  const canExpand = excerpt.shortened || remainingAuthorityRows.length > 0;
  const showFull = expanded || !canExpand;
  const titleId = `result-title-${group.documentId}`;
  const previewId = `result-preview-${group.documentId}`;
  const match = group.top.judicialEvidence ? null : matchPercent(group.top.score, bestScore);

  return (
    <article
      id={`result-${group.documentId}`}
      className={`search-result-card${isActiveReview ? " is-active-review" : ""}`}
      aria-labelledby={titleId}
    >
      <div className="search-result-card__header">
        <span className="search-result-card__rank">
          <span className="sr-only">Result </span>
          {index + 1}
        </span>
        <div className="search-result-card__main">
          <h3 id={titleId} className="search-result-card__title">
            {group.top.title}
          </h3>
          <p className="search-result-card__meta">
            <strong>{group.top.citation}</strong> · Judge{" "}
            <strong>{group.top.authorName || "Unknown"}</strong>
            {formattedDecisionDate ? (
              <>
                {" "}· <strong>{formattedDecisionDate}</strong>
              </>
            ) : null}
            {" "}·{" "}
            {group.rows.length} matched passage{group.rows.length === 1 ? "" : "s"}
            {isActiveReview ? (
              <>
                {" "}
                <span className="search-result-pill">Currently open in the reader</span>
              </>
            ) : null}
          </p>
        </div>
        <a
          href={queryMatch && readerAnchor
            ? decisionHref + "#" + encodeURIComponent(readerAnchor)
            : decisionHref}
          target="_blank"
          rel="noopener noreferrer"
          className="button-secondary search-open-decision-btn"
          aria-describedby={`${titleId} ${NEW_TAB_HINT_ID}`}
        >
          Open Decision <ArrowUpRight size={15} aria-hidden="true" />
        </a>
      </div>
      <div id={previewId} className="search-result-card__body">
        <JudicialEvidence kind={group.top.judicialEvidence} />
        <p className="search-excerpt-box__text">
          <span className="search-excerpt-box__eyebrow">{sectionLabel}</span>
          {showFull
            ? renderHighlightedSearchText(editorialPreview.previewText, response.query, { markStyle: HIGHLIGHT_MARK_STYLE })
            : renderHighlightedSearchText(excerpt.text, response.query, { markStyle: HIGHLIGHT_MARK_STYLE })}
        </p>
        {queryMatch && queryMatch.missing.length > 0 && (
          <p className="search-result-card__missing">
            Missing from this passage · {queryMatch.missing.join(", ")}
          </p>
        )}
        {showFull && remainingAuthorityRows.length > 0 ? (
          <section className="search-additional-box" aria-label="Additional conclusions of law">
            <p className="search-additional-box__eyebrow">Additional conclusions of law</p>
            <div className="search-additional-box__list">
              {remainingAuthorityRows.map((result) => (
                <div key={`${result.chunkId}:${result.paragraphAnchor}`} className="search-additional-box__item">
                  <p className="search-additional-box__section">
                    {passageSectionLabel([
                      result.primaryAuthorityPassage?.sectionLabel,
                      result.matchedPassage?.sectionLabel,
                      result.sectionLabel,
                      result.chunkType
                    ])}
                  </p>
                  <p className="search-additional-box__text">
                    {renderHighlightedSearchText(result.snippet || result.primaryAuthorityPassage?.snippet || result.matchedPassage?.snippet || "", response.query, {
                      markStyle: HIGHLIGHT_MARK_STYLE
                    })}
                  </p>
                </div>
              ))}
            </div>
          </section>
        ) : null}
        {showFull && canExpand ? <p className="search-document-id">Document ID {group.documentId}</p> : null}
      </div>
      {privateWorkspace || canExpand || match !== null ? (
        <div className="search-result-card__footer">
          {canExpand ? (
            <button
              type="button"
              className="search-result-card__toggle"
              aria-expanded={expanded}
              aria-controls={previewId}
              aria-describedby={titleId}
              onClick={() => onTogglePreview(group.documentId, !expanded)}
            >
              {expanded ? "Show short preview" : "Show full preview"}
              <ChevronDown size={14} aria-hidden="true" />
            </button>
          ) : null}
          {privateWorkspace && <button type="button" aria-pressed={selected} aria-describedby={titleId}
            className="research-select" onClick={()=>onSelect(group.documentId)}>
            {selected?"Selected for Assistant":"Select for Assistant"}</button>}
          {match !== null && (privateWorkspace || queryMatch) ? (
            <span className="search-result-card__match" title="Compared with the highest score in these results. This does not measure accuracy.">
              {match===100 && group.top.score===bestScore ? "Top match" : match+"% relative match"}
            </span>
          ) : match !== null ? (
            <span className="search-result-card__match" title="Compared with the best match in this search">
              {match}% match
            </span>
          ) : null}
        </div>
      ) : null}
    </article>
  );
});

export default function SearchPage() {
  return (
    <Suspense fallback={<main className="page-shell"><section className="card" style={{ padding: "1.25rem" }}>Loading search…</section></main>}>
      <SearchPageInner />
    </Suspense>
  );
}

function SearchPageInner() {
  const searchParams = useSearchParams();
  const [selectedIds,setSelectedIds] = useState<string[]>([]);
  const toggleSelected=useCallback((id:string)=>setSelectedIds(current=>
    current.includes(id) ? current.filter(value=>value!==id) : current.length>=8 ? current : [...current,id]),[]);
  const activeResultDocumentId = searchParams.get("selectedDocumentId") || "";
  const initialIndexCodes = searchParams.getAll("indexCode").filter(Boolean);
  const [query, setQuery] = useState(searchParams.get("query") || "");
  useEffect(() => {
    const draft = takeSearchDraft();
    if (draft) setQuery(draft);
  }, []);
  const [includeProvisional, setIncludeProvisional] = useState(initialIncludeProvisional(searchParams.get("corpusMode")));
  const corpusMode = includeProvisional ? "trusted_plus_provisional" as const : "trusted_only" as const;
  const [limit, setLimit] = useState(Math.max(1, Math.min(25, Number(searchParams.get("limit") || "12") || 12)));
  const [indexCodes, setIndexCodes] = useState<string[]>(
    initialIndexCodes.length > 0 ? initialIndexCodes : [...ALL_SEARCH_INDEX_CODES]
  );
  const [indexCodeOperator, setIndexCodeOperator] = useState<IndexCodeOperator>(
    searchParams.get("indexCodeOperator") === "or" ? "or" : "and"
  );
  const [indexCodeFilterText, setIndexCodeFilterText] = useState("");
  const [rulesSection, setRulesSection] = useState(searchParams.get("rulesSection") || "");
  const [ordinanceSection, setOrdinanceSection] = useState(searchParams.get("ordinanceSection") || "");
  const [partyName, setPartyName] = useState(searchParams.get("partyName") || "");
  const initialJudgeNames = searchParams.getAll("judgeName").filter(Boolean);
  const [judgeNames, setJudgeNames] = useState<string[]>(
    initialJudgeNames.length > 0 ? initialJudgeNames : [...canonicalJudgeNames]
  );
  const initialDecisionSeries = searchParams.get("decisionSeries");
  const [decisionSeries, setDecisionSeries] = useState<DecisionSeriesFilter>(
    initialDecisionSeries === "T" || initialDecisionSeries === "L" ? initialDecisionSeries : "both"
  );
  const [indexFilterOpen, setIndexFilterOpen] = useState(false);
  const [judgeFilterOpen, setJudgeFilterOpen] = useState(false);
  const [fromDate, setFromDate] = useState(searchParams.get("fromDate") || "");
  const [toDate, setToDate] = useState(searchParams.get("toDate") || "");
  // A URL that already carries a query (Back to search, a refresh, a shared link) is a search to run, not a form to fill in.
  const [restoresSearchFromUrl] = useState(() => (searchParams.get("query") || "").trim().length >= 2);
  const [loading, setLoading] = useState(restoresSearchFromUrl);
  const [loadingMore, setLoadingMore] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [response, setResponse] = useState<SearchResponse | null>(null);
  const [aggregatedResults, setAggregatedResults] = useState<SearchResponse["results"]>([]);
  // On a narrow screen the filters fold away behind one button; on a wide one the rail is always open.
  const [filtersOpen, setFiltersOpen] = useState(false);
  const [previewMode, setPreviewMode] = useState<PreviewMode>("short");
  const [rowPreviewOverrides, setRowPreviewOverrides] = useState<Record<string, boolean>>({});
  const activeSearchPayload=useRef<Parameters<typeof runSearch>[0]|null>(null);
  const searchRequestRef = useRef<{ id: number; controller: AbortController | null }>({ id: 0, controller: null });
  const searchInputRef = useRef<HTMLInputElement | null>(null);
  const returnToSelectedResult = useRef(restoresSearchFromUrl && Boolean(activeResultDocumentId));
  const summaryBarRef = useRef<HTMLDivElement | null>(null);
  const resultsRegionRef = useRef<HTMLElement | null>(null);
  // Set by a search from the form, so a restore from the address (which returns to the opened decision) is left alone.
  const showResultsFromTop = useRef(false);

  const hasSearchableFilterSelection = indexCodes.length > 0 && judgeNames.length > 0;
  const canSubmit = useMemo(
    () => query.trim().length >= 2 && hasSearchableFilterSelection,
    [hasSearchableFilterSelection, query]
  );
  const groupedByDecision = useMemo(() => {
    const groups = new Map<string, SearchResponse["results"]>();
    for (const row of aggregatedResults) {
      const current = groups.get(row.documentId) || [];
      current.push(row);
      groups.set(row.documentId, current);
    }
    return Array.from(groups.entries())
      .map(([documentId, rows]) => {
        const sorted = rows.slice().sort((a, b) => b.score - a.score);
        const top = sorted[0];
        if (!top) return null;
        return { documentId, top, rows: sorted };
      })
      .filter((row): row is DecisionGroup => Boolean(row));
  }, [aggregatedResults]);
  const bestScore = useMemo(() => bestDecisionScore(groupedByDecision), [groupedByDecision]);
  const canRequestDeeperResults = Boolean(response?.hasMore && response.nextCursor);

  const activeReviewedGroup = useMemo(
    () => groupedByDecision.find((group) => group.documentId === activeResultDocumentId) || null,
    [activeResultDocumentId, groupedByDecision]
  );
  const dedupedIndexCodeOptions = SEARCH_INDEX_CODE_OPTIONS;
  const effectiveIndexCodeSelection = useMemo(
    () => (indexCodes.length > 0 && indexCodes.length < dedupedIndexCodeOptions.length ? indexCodes : []),
    [dedupedIndexCodeOptions.length, indexCodes]
  );
  const effectiveJudgeSelection = useMemo(
    () => (judgeNames.length > 0 && judgeNames.length < canonicalJudgeNames.length ? judgeNames : []),
    [judgeNames]
  );
  const filteredIndexCodeOptions = useMemo(() => {
    const filter = indexCodeFilterText.trim().toLowerCase();
    if (!filter) return dedupedIndexCodeOptions;
    return dedupedIndexCodeOptions.filter((option) =>
      [option.code, option.description, option.ordinance, option.rules].some((value) =>
        value.toLowerCase().includes(filter)
      )
    );
  }, [dedupedIndexCodeOptions, indexCodeFilterText]);
  const groupedIndexCodeOptions = useMemo(() => {
    const groups = new Map<string, Array<(typeof canonicalIndexCodeOptions)[number]>>();
    for (const option of filteredIndexCodeOptions) {
      const family = option.code.match(/^[A-Za-z]+/)?.[0] || "#";
      const current = groups.get(family) || [];
      current.push(option);
      groups.set(family, current);
    }
    return Array.from(groups.entries()).sort((a, b) => a[0].localeCompare(b[0]));
  }, [filteredIndexCodeOptions]);
  const appliedRequest=response?activeSearchPayload.current:null;
  const filterLink=useFilterLink(appliedRequest?.filters);
  const resultFilterState:SearchFilterState={
    indexCodes:appliedRequest?.filters.indexCodes||[],
    indexCodeOperator:appliedRequest?.filters.indexCodeOperator||"and",
    judgeNames:appliedRequest?.filters.judgeNames||[],
    rulesSection:appliedRequest?.filters.rulesSection||"",
    ordinanceSection:appliedRequest?.filters.ordinanceSection||"",
    partyName:appliedRequest?.filters.partyName||"",
    decisionSeries:appliedRequest?.filters.decisionSeries||"both",
    fromDate:appliedRequest?.filters.fromDate||"",
    toDate:appliedRequest?.filters.toDate||""
  };
  // The chips describe the search that produced the results on screen. The form may have moved on since.
  const summaryChips = useMemo(() => {
    if (!appliedRequest) return [];
    const { indexCodes = [], indexCodeOperator, judgeNames = [], decisionSeries, rulesSection, ordinanceSection, partyName, fromDate, toDate } = appliedRequest.filters;
    const chips: Array<{ key: string; label: string; tone: "gold" | "blue" | "green" | "neutral" }> = [];
    if (appliedRequest.query.trim()) chips.push({ key: "query", label: `Query: ${appliedRequest.query.trim()}`, tone: "gold" });
    if (judgeNames.length > 3) chips.push({ key: "judges", label: `${judgeNames.length} judges`, tone: "green" });
    else for (const judgeName of judgeNames) chips.push({ key: `judge-${judgeName}`, label: `Judge: ${judgeName}`, tone: "green" });
    const operatorLabel = indexCodeOperator === "or" ? "Any (OR)" : "All (AND)";
    if (indexCodes.length > 4) chips.push({ key: "index-codes", label: `${indexCodes.length} index codes · ${operatorLabel}`, tone: "blue" });
    else {
      if (indexCodes.length > 1) chips.push({ key: "index-operator", label: `Index codes: ${operatorLabel}`, tone: "blue" });
      for (const code of indexCodes) chips.push({ key: `index-${code}`, label: `Index: ${code}`, tone: "blue" });
    }
    if (decisionSeries) chips.push({ key: "series", label: `${decisionSeries} decisions`, tone: "neutral" });
    if (rulesSection) chips.push({ key: "rules", label: `R&R: ${rulesSection}`, tone: "blue" });
    if (ordinanceSection) chips.push({ key: "ordinance", label: `Ordinance: ${ordinanceSection}`, tone: "blue" });
    if (partyName) chips.push({ key: "party", label: `Party: ${partyName}`, tone: "neutral" });
    if (fromDate || toDate) chips.push({ key: "dates", label: `Dates: ${fromDate || "Any"} to ${toDate || "Any"}`, tone: "neutral" });
    return chips;
  }, [appliedRequest]);

  const activeFilterCount =
    (effectiveIndexCodeSelection.length > 0 ? 1 : 0) +
    (effectiveJudgeSelection.length > 0 ? 1 : 0) +
    (decisionSeries !== "both" ? 1 : 0) +
    [rulesSection, ordinanceSection, partyName, fromDate || toDate].filter(Boolean).length;
  const canResetFilters = activeFilterCount > 0 || !hasSearchableFilterSelection || indexCodeOperator !== "and";
  // Filters take effect on the next search, so the rail says when it differs from the results on screen.
  const formFilterSignature = JSON.stringify([
    effectiveIndexCodeSelection, effectiveIndexCodeSelection.length > 0 ? indexCodeOperator : "", effectiveJudgeSelection,
    decisionSeries, rulesSection, ordinanceSection, partyName, fromDate, toDate, corpusMode, limit
  ]);
  const appliedFilterSignature = appliedRequest
    ? JSON.stringify([
        resultFilterState.indexCodes, resultFilterState.indexCodes.length > 0 ? resultFilterState.indexCodeOperator : "", resultFilterState.judgeNames,
        resultFilterState.decisionSeries, resultFilterState.rulesSection, resultFilterState.ordinanceSection, resultFilterState.partyName,
        resultFilterState.fromDate, resultFilterState.toDate, appliedRequest.corpusMode, appliedRequest.limit
      ])
    : null;
  const filtersPending = appliedFilterSignature !== null && appliedFilterSignature !== formFilterSignature;

  useEffect(() => {
    // The preview length is a reading preference, so this browser remembers it.
    try {
      if (window.localStorage.getItem(PREVIEW_MODE_STORAGE_KEY) === "full") setPreviewMode("full");
    } catch {
      // Storage can be unavailable (private browsing, blocked site data); the short preview applies.
    }
  }, []);

  useEffect(() => {
    return () => {
      searchRequestRef.current.controller?.abort();
    };
  }, []);

  useEffect(() => {
    // The form state was read from the URL, so this is the same request the Search button would send.
    if (restoresSearchFromUrl && canSubmit) void submitSearch();
    else setLoading(false);
    // Runs once per page load; later searches come from the form.
  }, []);

  const hasResults = response !== null;
  useEffect(() => {
    // Result anchors must land below the sticky summary, whose height follows the active filters and the viewport.
    const bar = summaryBarRef.current;
    if (!bar || typeof ResizeObserver === "undefined") return;
    const root = document.documentElement;
    const sync = () => root.style.setProperty("--search-summary-height", `${Math.ceil(bar.getBoundingClientRect().height)}px`);
    const observer = new ResizeObserver(sync);
    observer.observe(bar);
    sync();
    return () => {
      observer.disconnect();
      root.style.removeProperty("--search-summary-height");
    };
  }, [hasResults]);

  useEffect(() => {
    if (!returnToSelectedResult.current || !response) return;
    returnToSelectedResult.current = false;
    if (activeReviewedGroup) document.getElementById(`result-${activeReviewedGroup.documentId}`)?.scrollIntoView({ block: "start" });
  }, [activeReviewedGroup, response]);

  useEffect(() => {
    if (!showResultsFromTop.current || loading) return;
    showResultsFromTop.current = false;
    // The filter rail stays in view down the list, so a search can start from there. The new results then show
    // from their top. A search from the top of the page already has them in view and does not move.
    const region = resultsRegionRef.current;
    if (response && region && region.getBoundingClientRect().top < 0) region.scrollIntoView({ block: "start" });
  }, [loading, response]);


  function toggleJudgeName(judgeName: string) {
    setJudgeNames((current) =>
      current.includes(judgeName) ? current.filter((value) => value !== judgeName) : [...current, judgeName]
    );
  }

  function toggleIndexCode(indexCode: string) {
    setIndexCodes((current) =>
      current.includes(indexCode) ? current.filter((value) => value !== indexCode) : [...current, indexCode]
    );
  }

  function toggleIndexCodeFamily(familyCodes: string[]) {
    const familyCodeSet = new Set(familyCodes);
    setIndexCodes((current) => {
      const hasEntireFamily = familyCodes.every((code) => current.includes(code));
      if (hasEntireFamily) return current.filter((code) => !familyCodeSet.has(code));
      return [...current, ...familyCodes.filter((code) => !current.includes(code))];
    });
  }

  function resetFilters() {
    setIndexCodes([...ALL_SEARCH_INDEX_CODES]);
    setIndexCodeOperator("and");
    setJudgeNames([...canonicalJudgeNames]);
    setRulesSection("");
    setOrdinanceSection("");
    setPartyName("");
    setDecisionSeries("both");
    setFromDate("");
    setToDate("");
  }

  function choosePreviewMode(mode: PreviewMode) {
    setPreviewMode(mode);
    setRowPreviewOverrides({});
    try {
      window.localStorage.setItem(PREVIEW_MODE_STORAGE_KEY, mode);
    } catch {
      // The choice still applies to this page.
    }
  }

  const toggleRowPreview = useCallback((documentId: string, expanded: boolean) => {
    setRowPreviewOverrides((current) => ({ ...current, [documentId]: expanded }));
  }, []);

  function isAbortError(error: unknown) {
    return error instanceof DOMException && error.name === "AbortError";
  }

  async function executeSearch(nextResultLimit: number, options?: { cursor?: string; append?: boolean }): Promise<"applied" | "stale"> {
    const requestId = searchRequestRef.current.id + 1;
    searchRequestRef.current.controller?.abort();
    const controller = new AbortController();
    searchRequestRef.current = { id: requestId, controller };
    const formPayload = {
      query,
      limit: nextResultLimit,
      offset:0,
      snippetMaxLength: SEARCH_PREVIEW_MAX_LENGTH,
      corpusMode,
      filters: {
        indexCodes: effectiveIndexCodeSelection.length > 0 ? effectiveIndexCodeSelection : undefined,
        indexCodeOperator: effectiveIndexCodeSelection.length > 0 ? indexCodeOperator : undefined,
        rulesSection: rulesSection || undefined,
        ordinanceSection: ordinanceSection || undefined,
        partyName: partyName || undefined,
        judgeNames: effectiveJudgeSelection.length > 0 ? effectiveJudgeSelection : undefined,
        decisionSeries: decisionSeries === "both" ? undefined : decisionSeries,
        fromDate: fromDate || undefined,
        toDate: toDate || undefined,
        approvedOnly: !includeProvisional
      }
    };

    const payload=options?.append && activeSearchPayload.current
      ? {...activeSearchPayload.current,limit:nextResultLimit,cursor:options.cursor}
      : formPayload;
    setError(null);
    let next: SearchResponse;
    try {
      next = await runSearch(payload, { signal: controller.signal });
    } catch (nextError) {
      if (isAbortError(nextError) || searchRequestRef.current.id !== requestId) return "stale";
      searchRequestRef.current = { id: requestId, controller: null };
      throw nextError;
    }
    if (searchRequestRef.current.id !== requestId) return "stale";
    if(options?.append && response && (next.rankingVersion!==response.rankingVersion || next.corpusRevision!==response.corpusRevision || next.total!==response.total || next.offset!==response.offset+response.results.length)) {
      setResponse(current=>current?{...current,hasMore:false,nextCursor:null}:current);
      throw new Error("Search results changed. Run the search again before loading another page.");
    }
    if (options?.append) {
      setAggregatedResults((current) => {
        const merged = new Map(current.map((row) => [row.documentId, row] as const));
        for (const row of next.results) merged.set(row.documentId, row);
        return Array.from(merged.values());
      });
    } else {
      activeSearchPayload.current=payload;
      setSelectedIds([]);
      setAggregatedResults(next.results);
      setRowPreviewOverrides({});
    }
    setResponse(next);
    if (searchRequestRef.current.id === requestId) {
      searchRequestRef.current = { id: requestId, controller: null };
    }
    return "applied";
  }

  async function loadMoreDecisions() {
    if (loading || loadingMore) return;
    if (!canRequestDeeperResults) return;
    setLoadingMore(true);
    try {
      const status = await executeSearch(limit, { cursor:response?.nextCursor||undefined, append: true });
      if (status === "stale") return;
    } catch (nextError) {
      if(nextError instanceof ApiError && (nextError.status===409 || nextError.status===400))setResponse(current=>current?{...current,hasMore:false,nextCursor:null}:current);
      setError(nextError instanceof Error ? nextError.message : "Unknown search failure");
    } finally {
      setLoadingMore(false);
    }
  }

  async function submitSearch() {
    setLoading(true);
    setError(null);
    try {
      const status = await executeSearch(limit);
      if (status === "stale") return;
    } catch (nextError) {
      setAggregatedResults([]);
      setResponse(null);
      setError(nextError instanceof Error ? nextError.message : "Unknown search failure");
    } finally {
      if (!searchRequestRef.current.controller) setLoading(false);
    }
  }

  async function onSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    returnToSelectedResult.current = false;
    showResultsFromTop.current = true;
    // On a narrow screen the filter panel sits above the results, so it folds away to show them.
    setFiltersOpen(false);
    window.history.replaceState(
      {},
      "",
      buildSearchHref(query, corpusMode, limit, false, {
        indexCodes: effectiveIndexCodeSelection,
        indexCodeOperator,
        rulesSection,
        ordinanceSection,
        partyName,
        judgeNames: effectiveJudgeSelection,
        decisionSeries,
        fromDate,
        toDate
      })
    );
    await submitSearch();
  }

  const resultsAnnouncement = loading
    ? "Searching decisions…"
    : response
      ? response.total === 0
        ? `No results found for “${response.query}”.`
        : `Showing ${groupedByDecision.length} of ${response.total} ranked decisions for “${response.query}”.`
      : "";

  return (
    <main className="page-shell page-search">
      <section className="page-hero">
        <div>
          <p className="page-eyebrow">Decision Retrieval</p>
          <h1 className="page-title" style={{ marginBottom: "0.25rem" }}>
            Open Search
          </h1>
          <p className="page-copy" style={{ marginTop: 0 }}>
            {response?.collectionCoverage
              ? collectionCoverageText(response.collectionCoverage)
              : "Search the decision corpus with natural language, judge filters, index codes, and cleaner result presentation."}
          </p>
        </div>
        <StatusPill label="Search ready" />
      </section>

      <form id={SEARCH_FORM_ID} onSubmit={onSubmit} className="search-workbench">
        <div className="search-query-row">
          <div className="search-input-wrap">
            <Search size={18} className="search-input-wrap__icon" aria-hidden="true" />
            <input
              ref={searchInputRef}
              value={query}
              onChange={(event) => setQuery(event.target.value)}
              placeholder="Search decisions by facts, legal issues, case number, or exact quote…"
              aria-label="Search"
              className="search-query-input"
            />
          </div>
          <button
            type="submit"
            disabled={!canSubmit || loading}
            className="button-primary search-submit-btn"
          >
            {loading ? "Searching..." : "Search"}
          </button>
        </div>

        {SHOW_ADVANCED_SEARCH_FILTERS ? (
          <div
            style={{
              display: "grid",
              gridTemplateColumns: "minmax(0, 1.2fr) minmax(0, 1.2fr) minmax(0, 1.2fr) minmax(170px, 0.7fr) minmax(170px, 0.7fr)",
              gap: "0.65rem",
              alignItems: "end"
            }}
          >
            <div style={{ display: "grid", gap: "0.3rem" }}>
              <span style={{ fontSize: "0.84rem", color: "var(--muted)" }}>R&amp;R Section</span>
              <input
                value={rulesSection}
                onChange={(event) => setRulesSection(event.target.value)}
                placeholder="R&R Section"
                style={filterFieldStyle}
              />
            </div>
            <div style={{ display: "grid", gap: "0.3rem" }}>
              <span style={{ fontSize: "0.84rem", color: "var(--muted)" }}>Ordinance section</span>
              <input
                value={ordinanceSection}
                onChange={(event) => setOrdinanceSection(event.target.value)}
                placeholder="Ordinance section"
                style={filterFieldStyle}
              />
            </div>
            <div style={{ display: "grid", gap: "0.3rem" }}>
              <span style={{ fontSize: "0.84rem", color: "var(--muted)" }}>Party name</span>
              <input
                value={partyName}
                onChange={(event) => setPartyName(event.target.value)}
                placeholder="Party name"
                style={filterFieldStyle}
              />
            </div>
            <label style={{ display: "grid", gap: "0.3rem", fontSize: "0.84rem", color: "var(--muted)" }}>
              <span>From date</span>
              <input
                type="date"
                value={fromDate}
                onChange={(event) => setFromDate(event.target.value)}
                style={{ ...filterFieldStyle, color: "inherit" }}
              />
            </label>
            <label style={{ display: "grid", gap: "0.3rem", fontSize: "0.84rem", color: "var(--muted)" }}>
              <span style={{ display: "flex", alignItems: "center", justifyContent: "space-between", gap: "0.5rem" }}>
                <span>To date</span>
                <button
                  type="button"
                  onClick={() => setToDate(currentLocalDateValue())}
                  style={{
                    borderRadius: "999px",
                    border: "1px solid var(--border)",
                    background: "transparent",
                    padding: "0.18rem 0.45rem",
                    cursor: "pointer",
                    fontSize: "0.74rem",
                    color: "var(--muted)",
                    fontWeight: 600
                  }}
                >
                  {toDate === currentLocalDateValue() ? "Today selected" : "Use today"}
                </button>
              </span>
              <input
                type="date"
                value={toDate}
                onChange={(event) => setToDate(event.target.value)}
                style={{ ...filterFieldStyle, color: "inherit" }}
              />
            </label>
          </div>
        ) : null}

        <p className="search-workbench__hint">
          Try <strong>mold in the kitchen windows</strong>. Use quotes to keep words together, as in <strong>“kitchen window” mold</strong>.
        </p>
      </form>

      <p className="sr-only" role="status">
        {resultsAnnouncement}
      </p>
      {/* Read out with each "Open Decision" link, which opens the reader in another tab. */}
      <p id={NEW_TAB_HINT_ID} hidden>
        Opens in a new tab.
      </p>

      <div className="search-layout">
        <aside className="search-filter-rail" aria-label="Search filters">
          <div className="search-filter-rail__head">
            <h2 className="search-filter-rail__title">Filters</h2>
            <button
              type="button"
              className="search-filter-rail__toggle"
              aria-expanded={filtersOpen}
              aria-controls="search-filter-panel"
              onClick={() => setFiltersOpen((current) => !current)}
            >
              <SlidersHorizontal size={16} aria-hidden="true" />
              <span>Filters</span>
              <span className="search-filter-rail__count">{activeFilterCount > 0 ? `${activeFilterCount} active` : "None active"}</span>
              <ChevronDown size={16} aria-hidden="true" className="search-filter-rail__chevron" />
            </button>
            {canResetFilters ? (
              <button type="button" className="search-filter-rail__reset" aria-label="Reset filters" onClick={resetFilters}>
                Reset
              </button>
            ) : null}
          </div>
          {/* The controls sit beside the results, outside the form element, and submit it through its id. */}
          <div id="search-filter-panel" className={`search-filter-bar${filtersOpen ? " is-open" : ""}`}>
            <div className="search-filter-card">
              <div className="search-filter-card__label">Index code filter</div>
              <div className="search-filter-card__help">
                {indexCodes.length === 0
                  ? "None selected"
                  : indexCodes.length === dedupedIndexCodeOptions.length
                    ? `All ${dedupedIndexCodeOptions.length} selected`
                    : `${indexCodes.length} selected · ${indexCodeOperator === "or" ? "Any (OR)" : "All (AND)"}`}
              </div>
              <button
                type="button"
                onClick={() => setIndexFilterOpen((current) => !current)}
                aria-expanded={indexFilterOpen}
                aria-controls="index-filter-options"
                className="search-filter-card__action"
              >
                {indexFilterOpen ? "Close index codes" : "Choose index codes"}
              </button>
              <div
                id="index-filter-options"
                className={`search-filter-card__collapse${indexFilterOpen ? " is-open" : ""}`}
                aria-hidden={!indexFilterOpen}
                inert={!indexFilterOpen}
              >
                <div className="search-filter-card__clip">
                  <div className="search-filter-card__body">
                    <div className="search-filter-card__toolbar">
                      <button
                        type="button"
                        onClick={() => setIndexCodes([...ALL_SEARCH_INDEX_CODES])}
                      >
                        Select all
                      </button>
                      <button
                        type="button"
                        onClick={() => setIndexCodes([])}
                      >
                        Clear
                      </button>
                    </div>
                    <fieldset className="search-index-operator" aria-describedby="index-operator-help">
                      <legend>Match selected codes</legend>
                      <div className={`search-series-filter__options search-index-operator__options is-${indexCodeOperator}`}>
                        {([
                          ["or", "Any (OR)"],
                          ["and", "All (AND)"]
                        ] as const).map(([value, label]) => (
                          <label key={value} className={indexCodeOperator === value ? "is-selected" : undefined}>
                            <input
                              type="radio"
                              name="index-code-operator"
                              value={value}
                              checked={indexCodeOperator === value}
                              onChange={() => setIndexCodeOperator(value)}
                            />
                            <span>{label}</span>
                          </label>
                        ))}
                      </div>
                      <p id="index-operator-help" className="search-filter-card__help">
                        {indexCodes.length === dedupedIndexCodeOptions.length
                          ? "All codes included. Clear to choose specific codes."
                          : indexCodeOperator === "or"
                            ? "Decisions matching any selected code."
                            : "Decisions matching every selected code."}
                      </p>
                    </fieldset>
                    <input
                      value={indexCodeFilterText}
                      onChange={(event) => setIndexCodeFilterText(event.target.value)}
                      aria-label="Filter index codes by code or description"
                      placeholder="Filter index codes by code or description"
                      style={{ width: "100%", marginBottom: "0.5rem", padding: "0.5rem 0.55rem", borderRadius: "8px", border: "1px solid var(--border-control)" }}
                    />
                    <div style={{ display: "grid", gap: "0.55rem", overflowY: "auto", paddingRight: "0.2rem", flex: 1, minHeight: 0 }}>
                      {groupedIndexCodeOptions.map(([family, options]) => {
                        const familyCodes = options.map((option) => option.code);
                        const selectedFamilyCount = familyCodes.filter((code) => indexCodes.includes(code)).length;
                        const isEntireFamilySelected = selectedFamilyCount === familyCodes.length;
                        return (
                          <details key={family} style={{ border: "1px solid rgba(24, 38, 56, 0.10)", borderRadius: "8px", padding: "0.35rem 0.4rem" }}>
                            <summary style={{ cursor: "pointer", fontWeight: 600 }}>
                              {family} family · {options.length} code{options.length === 1 ? "" : "s"}
                            </summary>
                            <div style={{ display: "grid", gap: "0.45rem", marginTop: "0.55rem" }}>
                              <label
                                style={{
                                  display: "flex",
                                  alignItems: "center",
                                  justifyContent: "space-between",
                                  gap: "0.65rem",
                                  padding: "0.5rem 0.55rem",
                                  borderRadius: "8px",
                                  border: "1px solid rgba(24, 38, 56, 0.10)",
                                  background: isEntireFamilySelected ? "rgba(43, 63, 143, 0.10)" : "rgba(24, 32, 51, 0.035)",
                                  cursor: "pointer"
                                }}
                              >
                                <span style={{ display: "flex", alignItems: "center", gap: "0.55rem", fontWeight: 600 }}>
                                  <input
                                    type="checkbox"
                                    checked={isEntireFamilySelected}
                                    onChange={() => toggleIndexCodeFamily(familyCodes)}
                                  />
                                  <span>Select {family} family</span>
                                </span>
                                <span style={{ fontSize: "0.78rem", color: "var(--muted)", whiteSpace: "nowrap" }}>
                                  {selectedFamilyCount} of {familyCodes.length} selected
                                </span>
                              </label>
                              {options.map((option) => {
                                const checked = indexCodes.includes(option.code);
                                return (
                                  <label
                                    key={option.code}
                                    style={{
                                      display: "grid",
                                      gap: "0.15rem",
                                      padding: "0.42rem 0.45rem",
                                      borderRadius: "8px",
                                      background: checked ? "rgba(43, 63, 143, 0.08)" : "transparent",
                                      cursor: "pointer"
                                    }}
                                  >
                                    <span style={{ display: "flex", alignItems: "center", gap: "0.55rem" }}>
                                      <input type="checkbox" checked={checked} onChange={() => toggleIndexCode(option.code)} />
                                      <strong>{option.code}</strong>
                                    </span>
                                    <span style={{ fontSize: "0.84rem" }}>{option.description}</span>
                                  </label>
                                );
                              })}
                            </div>
                          </details>
                        );
                      })}
                    </div>
                  </div>
                </div>
              </div>
            </div>
            <div className="search-filter-card">
              <div className="search-filter-card__label">Judge filter</div>
              <div className="search-filter-card__help">
                {judgeNames.length === 0
                  ? "None selected"
                  : judgeNames.length === canonicalJudgeNames.length
                    ? `All ${canonicalJudgeNames.length} selected`
                    : `${judgeNames.length} selected`}
              </div>
              <button
                type="button"
                onClick={() => setJudgeFilterOpen((current) => !current)}
                aria-expanded={judgeFilterOpen}
                aria-controls="judge-filter-options"
                className="search-filter-card__action"
              >
                {judgeFilterOpen ? "Close judges" : "Choose judges"}
              </button>
              <div
                id="judge-filter-options"
                className={`search-filter-card__collapse${judgeFilterOpen ? " is-open" : ""}`}
                aria-hidden={!judgeFilterOpen}
                inert={!judgeFilterOpen}
              >
                <div className="search-filter-card__clip">
                  <div className="search-filter-card__body">
                    <div className="search-filter-card__toolbar">
                      <button
                        type="button"
                        onClick={() => setJudgeNames([...canonicalJudgeNames])}
                      >
                        Select all
                      </button>
                      <button
                        type="button"
                        onClick={() => setJudgeNames([])}
                      >
                        Clear
                      </button>
                    </div>
                    <div style={{ display: "grid", gap: "0.35rem", flex: 1, overflowY: "auto", paddingRight: "0.2rem", minHeight: 0 }}>
                      {canonicalJudgeNames.map((judgeName) => {
                        const checked = judgeNames.includes(judgeName);
                        return (
                          <label
                            key={judgeName}
                            style={{
                              display: "flex",
                              alignItems: "center",
                              gap: "0.55rem",
                              padding: "0.34rem 0.45rem",
                              borderRadius: "8px",
                              background: checked ? "rgba(43, 63, 143, 0.08)" : "transparent",
                              cursor: "pointer"
                            }}
                          >
                            <input type="checkbox" checked={checked} onChange={() => toggleJudgeName(judgeName)} />
                            <span>{judgeName}</span>
                          </label>
                        );
                      })}
                    </div>
                  </div>
                </div>
              </div>
            </div>
            <fieldset className="search-filter-card search-series-filter">
              <legend>Decision series</legend>
              <span className="search-filter-card__help">
                {decisionSeries === "both" ? "No series restriction" : `${decisionSeries}-series only`}
              </span>
              <div className={`search-series-filter__options is-${decisionSeries.toLowerCase()}`}>
                {([
                  ["both", "Both"],
                  ["T", "T"],
                  ["L", "L"]
                ] as const).map(([value, label]) => (
                  <label key={value} className={decisionSeries === value ? "is-selected" : undefined}>
                    <input
                      type="radio"
                      name="decision-series"
                      value={value}
                      checked={decisionSeries === value}
                      onChange={() => setDecisionSeries(value)}
                    />
                    <span>{label}</span>
                  </label>
                ))}
              </div>
            </fieldset>
            <div className="search-filter-card search-filter-card--limit">
              <label htmlFor="decisions-to-display" className="search-filter-card__label">
                Decisions shown
              </label>
              <span className="search-filter-card__help">Default 12 · Max 25</span>
              <input
                id="decisions-to-display"
                form={SEARCH_FORM_ID}
                type="number"
                min={1}
                max={25}
                value={limit}
                onChange={(event) => setLimit(Math.max(1, Math.min(25, Number(event.target.value) || 12)))}
              />
            </div>
            <label className="search-provisional-toggle">
              <input type="checkbox" checked={includeProvisional} onChange={event => setIncludeProvisional(event.target.checked)} />
              <span>Include published provisional decisions</span>
            </label>

            {!hasSearchableFilterSelection ? (
              <p className="search-filter-selection-note" role="status">
                Select at least one index code and one judge to search.
              </p>
            ) : null}
            <button
              type="submit"
              form={SEARCH_FORM_ID}
              disabled={!canSubmit || loading}
              className={`button-secondary search-filter-rail__apply${filtersPending && !loading ? " is-pending" : ""}`}
            >
              {loading ? "Searching…" : "Apply filters"}
            </button>
            {/* Under the button, so the button does not move away from the pointer when the note appears. */}
            <p className="search-filter-rail__pending" role="status">
              {filtersPending && !loading ? "Filter changes apply when you search again." : ""}
            </p>
          </div>
        </aside>

        <div className="search-layout__main">
          {!loading && !response && !error ? (
            <section className="card search-ready-card">
              <div className="search-ready-card__head">
                <strong>Ready to search.</strong>
                <p>
                  Start with a natural research question, legal concept, or case citation and Beedle will rank the strongest decision matches across the corpus.
                </p>
              </div>
              <div className="search-starter-chips" role="group" aria-label="Example searches">
                <span className="search-starter-chips__label">Try:</span>
                {SEARCH_STARTER_QUERIES.map((sample) => (
                  <button
                    key={sample}
                    type="button"
                    className="search-starter-chip"
                    onClick={() => {
                      setQuery(sample);
                      searchInputRef.current?.focus();
                    }}
                  >
                    {sample}
                  </button>
                ))}
              </div>
            </section>
          ) : null}

          {loading ? <DecisionSearchLoader /> : null}

          {error ? (
            <section className="card feedback-error search-error-card" role="alert">
              <strong>Search failed:</strong> {error}
            </section>
          ) : null}

          {response ? (
            <section
              ref={resultsRegionRef}
              className={`search-results-region${loading ? " is-updating" : ""}`}
              aria-label="Search results"
              aria-busy={loading}
            >
              <div ref={summaryBarRef} className="search-summary-bar">
                <div className="search-summary-bar__top">
                  <h2 className="search-summary-bar__count">
                    {response.total === 0
                      ? "No ranked decisions"
                      : `Showing ${groupedByDecision.length} of ${response.total} ranked decision${response.total === 1 ? "" : "s"}`}
                  </h2>
                  {response.total > 0 ? (
                    <div className="search-preview-toggle" role="group" aria-label="Preview length">
                      {(["short", "full"] as const).map((mode) => (
                        <button
                          key={mode}
                          type="button"
                          aria-pressed={previewMode === mode}
                          className={previewMode === mode ? "is-selected" : undefined}
                          onClick={() => choosePreviewMode(mode)}
                        >
                          {mode === "short" ? "Short previews" : "Full previews"}
                        </button>
                      ))}
                    </div>
                  ) : null}
                </div>
                <div className="search-summary-bar__chips">
                  {summaryChips.map((chip) => (
                    <span key={chip.key} className="search-summary-chip" style={badgeStyle(chip.tone)}>
                      {chip.label}
                    </span>
                  ))}
                </div>
                {activeReviewedGroup ? (
                  <div className="search-reviewing-banner">
                    <p className="search-reviewing-banner__title">
                      <span className="search-reviewing-banner__label">Currently reviewing</span> {activeReviewedGroup.top.title}
                    </p>
                    <a href={`#result-${activeReviewedGroup.documentId}`} className="search-reviewing-banner__jump">
                      Jump back to this result
                    </a>
                  </div>
                ) : null}
              </div>
              <p className="search-results-meta">
                {privateWorkspace ? "Ranked results show the strongest matches. Scores are relative to the top result. Browse all matches to see the full set." :
                  "Counts cover the ranked candidates for this search, not every match in the corpus."}
              </p>

              {privateWorkspace && selectedIds.length>0 && <div className="research-selection">
                <span role="status">{selectedIds.length} of 8 selected{selectedIds.length===8?" · Clear a selection to add another.":""}</span>
                <AskAboutDecisions choices={selectedIds.flatMap(documentId=>{
                  const row=groupedByDecision.find(group=>group.documentId===documentId);
                  return row?[{documentId,citation:row.top.citation}]:[];
                })} trustedOnly={appliedRequest?.filters.approvedOnly}
                scope={{...resultFilterState,decisionSeries:resultFilterState.decisionSeries==="both"?undefined:resultFilterState.decisionSeries,
                  rulesSection:resultFilterState.rulesSection||undefined,ordinanceSection:resultFilterState.ordinanceSection||undefined,
                  partyName:resultFilterState.partyName||undefined,fromDate:resultFilterState.fromDate||undefined,toDate:resultFilterState.toDate||undefined,
                  indexCodeOperator:resultFilterState.indexCodes.length?resultFilterState.indexCodeOperator:undefined}}/>
                <button type="button" className="research-select" onClick={()=>setSelectedIds([])}>Clear selection</button>
              </div>}
              {appliedRequest ? (
                <BrowseMatches
                  key={JSON.stringify([response.corpusRevision, appliedRequest])}
                  input={appliedRequest}
                  decisionHref={id => buildDecisionHref(id, appliedRequest.query, appliedRequest.corpusMode, appliedRequest.limit, resultFilterState, filterLink)}
                />
              ) : null}

              {response.total === 0 ? (
                <section className="card search-empty-card">
                  <strong>No results found.</strong>
                  {privateWorkspace && canResetFilters && <button className="button-secondary" type="button" onClick={()=>{resetFilters();setFiltersOpen(true);}}>Clear filters and edit search</button>}
                  <p>
                    Try fewer words, remove the quotes, or clear a filter. Include a detail such as <strong>kitchen window</strong>.
                  </p>
                </section>
              ) : null}

              {groupedByDecision.length > 0 ? (
                <div className="search-result-list">
                  {groupedByDecision.map((group, index) => (
                    <SearchResultRow
                      key={group.documentId}
                      group={group}
                      index={index}
                      response={response}
                      decisionHref={buildDecisionHref(group.documentId, response.query, response.corpusMode, response.limit, resultFilterState, filterLink)}
                      bestScore={bestScore}
                      isActiveReview={activeResultDocumentId === group.documentId}
                      expanded={rowPreviewOverrides[group.documentId] ?? previewMode === "full"}
                      selected={selectedIds.includes(group.documentId)} onSelect={toggleSelected}
                      onTogglePreview={toggleRowPreview}
                    />
                  ))}
                </div>
              ) : null}

              {response.total > 0 ? (
                <section className="search-load-more">
                  {canRequestDeeperResults ? (
                    <button
                      type="button"
                      onClick={() => void loadMoreDecisions()}
                      disabled={loadingMore}
                      className="button-secondary search-load-more__btn"
                    >
                      {loadingMore ? "Loading more decisions..." : `Load next ${limit} decisions`}
                    </button>
                  ) : (
                    <p className="search-load-more__done">
                      {response.candidateExhausted?"You’ve reached the end of this ranked candidate set. Other corpus matches may exist.":"Run the search again to continue with the current corpus."}
                    </p>
                  )}
                </section>
              ) : null}
            </section>
          ) : null}
        </div>
      </div>
    </main>
  );
}
