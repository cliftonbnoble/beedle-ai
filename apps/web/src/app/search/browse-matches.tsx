"use client";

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
    <section className="card" aria-label="Browse all matches" aria-busy={loading} style={{ padding: "1rem" }}>
      <button type="button" className="button-secondary" disabled={loading} onClick={() => page ? setPage(null) : void load(0)}>
        {loading && !page ? "Finding matches…" : page ? "Close browse results" : "Browse all matches"}
      </button>
      {error ? <p role="alert">{error}</p> : null}
      {page ? (
        <>
          <p role="status">
            {page.total
              ? `Showing ${page.offset + 1}–${page.offset + page.results.length} of ${page.total} indexed matches, newest first.`
              : "No indexed keyword matches for this search."}
          </p>
          {page.results.length ? (
            <ol start={page.offset + 1}>
              {page.results.map(result => (
                <li key={result.documentId}>
                  <a href={decisionHref(result.documentId)}>{result.title || result.citation || "View decision"}</a>
                  {result.citation && result.citation !== result.title ? ` · ${result.citation}` : ""}
                  {result.decisionDate ? ` · ${result.decisionDate}` : ""}
                  {result.corpusTier === "provisional" ? " · Provisional" : ""}
                </li>
              ))}
            </ol>
          ) : null}
          <div style={{ display: "flex", gap: "0.75rem", flexWrap: "wrap" }}>
            {index > 0 ? <button type="button" className="button-secondary" disabled={loading} onClick={previous}>Previous matches</button> : null}
            {page.nextCursor ? <button type="button" className="button-secondary" disabled={loading} onClick={() => void load(index + 1, page.nextCursor ?? undefined)}>Next matches</button> : null}
          </div>
        </>
      ) : null}
    </section>
  );
}
