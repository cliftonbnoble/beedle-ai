"use client";

import { privateWorkspace } from "@/lib/deployment";
import { useEffect, useRef, useState } from "react";
import type { BrowseSearchResponse, SearchRequest } from "@beedle/shared";
import { ApiError, runBrowseSearch } from "@/lib/api";

export function BrowseMatches({ input, decisionHref }: { input: SearchRequest; decisionHref: (id: string) => string }) {
  const [page, setPage] = useState<BrowseSearchResponse | null>(null);
  const [cursors, setCursors] = useState<Array<string | undefined>>([]);
  const [index, setIndex] = useState(0);
  const [loading, setLoading] = useState(false);
  const [error, setError] = useState("");
  const active = useRef<AbortController | null>(null);
  const firstPage = useRef<BrowseSearchResponse | null>(null);
  useEffect(() => () => active.current?.abort(), []);

  async function load(target: number, cursor?: string) {
    if (active.current) return;
    const controller = new AbortController();
    active.current = controller;
    setLoading(true);
    setError("");
    try {
      const result = await runBrowseSearch({ ...input, limit: 25, offset: 0, cursor }, controller.signal);
      if (controller.signal.aborted) return;
      if (result.offset !== 25 * target || (cursor && page &&
          (page.total !== result.total || page.corpusRevision !== result.corpusRevision))) {
        throw new Error("These results changed. Start Browse all matches again.");
      }
      if (target === 0) firstPage.current = result;
      setPage(result);
      setIndex(target);
      setCursors(previous => [...previous.slice(0, target), cursor]);
    } catch (failure) {
      if (controller.signal.aborted) return;
      if (failure instanceof ApiError && (failure.status === 400 || failure.status === 409)) {
        firstPage.current = null;
        setPage(null);
        setCursors([]);
        setIndex(0);
      }
      setError(failure instanceof Error ? failure.message : "Browse could not load. Try again.");
    } finally {
      if (active.current === controller) active.current = null;
      if (!controller.signal.aborted) setLoading(false);
    }
  }

  function previous() {
    if (index === 1 && firstPage.current) {
      setPage(firstPage.current);
      setIndex(0);
      setError("");
    } else {
      void load(index - 1, cursors[index - 1]);
    }
  }

  return (
    <section className="card browse-matches-card" aria-label="Browse all matches" aria-busy={loading}>
      <div className="browse-matches-card__bar">
        <button type="button" className="button-secondary browse-matches-card__toggle" disabled={loading} onClick={() => page ? setPage(null) : void load(0)}>
          {loading && !page ? "Finding matches…" : page ? "Close browse results" : "Browse all matches"}
        </button>
        {!page && !loading ? (
          <span className="browse-matches-card__hint">View every indexed keyword match newest first</span>
        ) : null}
      </div>
      {error ? <p role="alert" className="feedback-error" style={{ margin: "0.75rem 0 0" }}>{error}</p> : null}
      {page ? (
        <div className="browse-matches-card__body">
          <p role="status" className="browse-matches-card__status">
            {page.total
              ? `Showing ${page.offset + 1}–${page.offset + page.results.length} of ${page.total} indexed matches, newest first.`
              : "No indexed keyword matches for this search."}
          </p>
          {page.results.length ? (
            <ol start={page.offset + 1} className="browse-matches-list">
              {page.results.map(result => (
                <li key={result.documentId} className="browse-matches-list__item">
                  <a href={decisionHref(result.documentId)} {...(privateWorkspace?{target:"_blank",rel:"noopener noreferrer"}:{})} className="browse-matches-list__link">{result.title || result.citation || "View decision"}</a>
                  <span className="browse-matches-list__meta">
                    {result.citation && result.citation !== result.title ? result.citation : ""}
                    {result.citation && result.citation !== result.title && result.decisionDate ? " · " : ""}
                    {result.decisionDate ? result.decisionDate : ""}
                  </span>
                </li>
              ))}
            </ol>
          ) : null}
          {(index > 0 || page.nextCursor) ? (
            <div className="browse-matches-card__pager">
              {index > 0 ? <button type="button" className="button-secondary" disabled={loading} onClick={previous}>Previous matches</button> : null}
              {page.nextCursor ? <button type="button" className="button-secondary" disabled={loading} onClick={() => void load(index + 1, page.nextCursor ?? undefined)}>Next matches</button> : null}
            </div>
          ) : null}
        </div>
      ) : null}
    </section>
  );
}
