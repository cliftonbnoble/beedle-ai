"use client";

import { useCallback, useEffect, useMemo, useRef, useState, type CSSProperties, type ReactNode } from "react";
import { ChevronDown, ChevronUp, List } from "lucide-react";
import { renderHighlightedSearchText } from "../../highlighting";
import {
  isNumericCell,
  isPageMarker,
  matchedPassageStops,
  orderSummary,
  type ReaderBlock,
  type ReaderItem,
  type ReaderPart
} from "@/lib/decision-reader-model";

/** Search terms inside a matched passage stand out; elsewhere they are underlined, so the passages lead the eye. */
const STRONG_MARK: CSSProperties = { background: "rgba(240, 206, 86, 0.55)", color: "inherit", padding: "0.02rem 0.12rem", borderRadius: "0.2rem" };
const QUIET_MARK: CSSProperties = { background: "transparent", color: "inherit", boxShadow: "inset 0 -0.16em 0 rgba(196, 148, 28, 0.55)", padding: 0 };
/** How far below the top of the window a passage lands, clear of the sticky bar on narrow screens. */
const LANDING_OFFSET = 96;

type Props = {
  blocks: ReaderBlock[];
  query: string;
  /** True once the search context has marked passages, which turns the other highlights down. */
  hasMatchedPassages: boolean;
};

function pageLabel(text: string) {
  return text.replace(/^[-–—\s]+|[-–—\s]+$/g, "");
}

export function DecisionReader({ blocks, query, hasMatchedPassages }: Props) {
  const highlightQuery = query.length <= 2000 ? query : "";
  const passages = useMemo(
    () => (hasMatchedPassages ? blocks.flatMap((block) => matchedPassageStops([block]).map((id) => ({ id, title: block.title }))) : []),
    [blocks, hasMatchedPassages]
  );
  const stops = useMemo(() => passages.map((passage) => passage.id), [passages]);
  const summary = useMemo(() => orderSummary(blocks), [blocks]);
  const [activeBlockId, setActiveBlockId] = useState<string | null>(blocks[0]?.id ?? null);
  const [outlineOpen, setOutlineOpen] = useState(false);
  const [matchPosition, setMatchPosition] = useState<number | null>(null);
  const [edgeNote, setEdgeNote] = useState<string | null>(null);
  const blockIds = useMemo(() => blocks.map((block) => block.id), [blocks]);
  const frame = useRef<number | null>(null);

  // The outline marks the section being read: the last one whose top has passed the landing line.
  useEffect(() => {
    const update = () => {
      frame.current = null;
      let current = blockIds[0] ?? null;
      for (const id of blockIds) {
        const element = document.getElementById(id);
        if (element && element.getBoundingClientRect().top <= LANDING_OFFSET + 8) current = id;
      }
      setActiveBlockId(current);
    };
    const onScroll = () => {
      if (frame.current === null) frame.current = window.requestAnimationFrame(update);
    };
    update();
    window.addEventListener("scroll", onScroll, { passive: true });
    window.addEventListener("resize", onScroll);
    return () => {
      window.removeEventListener("scroll", onScroll);
      window.removeEventListener("resize", onScroll);
      if (frame.current !== null) window.cancelAnimationFrame(frame.current);
    };
  }, [blockIds]);

  const goTo = useCallback((id: string) => {
    const element = document.getElementById(id);
    if (!element) return;
    element.scrollIntoView({ block: "start" });
    if (!element.hasAttribute("tabindex")) element.setAttribute("tabindex", "-1");
    element.focus({ preventScroll: true });
    window.history.replaceState(window.history.state, "", `#${encodeURIComponent(id)}`);
  }, []);

  // Steps from where the reader is, not from the last stop, so scrolling by hand and then pressing Next still works.
  const step = useCallback(
    (direction: 1 | -1) => {
      // A passage lands at its scroll margin; one sitting there now is the current one.
      const tops = stops.map((id) => {
        const element = document.getElementById(id);
        if (!element) return Number.NaN;
        return element.getBoundingClientRect().top - (Number.parseFloat(window.getComputedStyle(element).scrollMarginTop) || 0);
      });
      let target = -1;
      if (direction === 1) target = tops.findIndex((top) => top > 4);
      else for (let index = tops.length - 1; index >= 0; index -= 1) if ((tops[index] ?? Number.NaN) < -4) { target = index; break; }
      const id = stops[target];
      if (!id) {
        setEdgeNote(direction === 1 ? "No later matched passage" : "No earlier matched passage");
        return;
      }
      setEdgeNote(null);
      setMatchPosition(target);
      goTo(id);
    },
    [goTo, stops]
  );

  const renderText = (text: string, matched: boolean): ReactNode =>
    renderHighlightedSearchText(text, highlightQuery, { markStyle: !hasMatchedPassages || matched ? STRONG_MARK : QUIET_MARK });

  const renderItem = (item: ReaderItem, tableNumber: () => number) => {
    if (item.kind === "paragraph") {
      return (
        <div key={item.key} id={item.key} className={`decision-reader__paragraph-frame${item.isMatched ? " is-matched" : ""}`}>
          <p className="decision-reader__paragraph">{renderText(item.text, item.isMatched)}</p>
        </div>
      );
    }
    const number = tableNumber();
    return (
      <div key={item.key} className="decision-reader__table-frame">
        {item.foldedAnchors.map((anchor) => <span key={anchor} id={anchor} className="decision-reader__anchor" />)}
        <div className="decision-reader__table-scroll" role="group" aria-label={`Table ${number}`} tabIndex={0}>
          <table className="decision-reader__table">
            {item.headers.length > 0 ? (
              <thead>
                {item.headers.map((row) => (
                  <tr key={row.key} id={row.key} className={row.isMatched ? "is-matched" : undefined}>
                    {row.cells.map((cell, index) =>
                      cell.text ? (
                        <th key={index} scope="col" colSpan={cell.span}>{renderText(cell.text, row.isMatched)}</th>
                      ) : (
                        <td key={index} colSpan={cell.span} />
                      )
                    )}
                  </tr>
                ))}
              </thead>
            ) : null}
            <tbody>
              {item.rows.map((row) => (
                <tr key={row.key} id={row.key} className={[row.isMatched ? "is-matched" : "", row.ruled ? "is-ruled" : ""].filter(Boolean).join(" ") || undefined}>
                  {row.cells.map((cell, index) => (
                    <td key={index} colSpan={cell.span} className={isNumericCell(cell.text) ? "is-numeric" : undefined}>
                      {cell.text ? renderText(cell.text, row.isMatched) : null}
                    </td>
                  ))}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
    );
  };

  let tables = 0;
  const nextTable = () => (tables += 1);
  const renderPart = (part: ReaderPart, block: ReaderBlock) => {
    const lead = part.lead ? (
      isPageMarker(part.lead) ? (
        <p className="decision-reader__page-marker">{pageLabel(part.lead)}</p>
      ) : (
        <div className="decision-reader__paragraph-frame">
          <p className="decision-reader__paragraph">{renderText(part.lead, false)}</p>
        </div>
      )
    ) : null;
    const body = (
      <>
        {lead}
        {part.items.map((item) => renderItem(item, nextTable))}
      </>
    );
    // The first stored section is the block itself; later ones keep their own id so links to them still land.
    return part.sectionId === block.id ? (
      <div key={part.sectionId} className="decision-reader__paragraphs">{body}</div>
    ) : (
      <div key={part.sectionId} id={part.sectionId} className="decision-reader__paragraphs decision-reader__part">{body}</div>
    );
  };

  const matchStatus =
    stops.length === 0 ? null : edgeNote ? edgeNote : matchPosition === null ? `${stops.length} matched passage${stops.length === 1 ? "" : "s"}` : `Passage ${matchPosition + 1} of ${stops.length}`;

  return (
    <div className="decision-reader-layout">
      <aside className="decision-outline" aria-label="Decision outline">
        <div className="decision-outline__bar">
          <button
            type="button"
            className="button-secondary decision-outline__toggle"
            aria-expanded={outlineOpen}
            aria-controls="decision-outline-list"
            onClick={() => setOutlineOpen((open) => !open)}
          >
            <List size={15} aria-hidden="true" /> Contents
          </button>
          {stops.length > 0 ? (
            <div className="decision-outline__stepper">
              <button type="button" className="button-secondary" onClick={() => step(-1)} aria-label="Previous matched passage">
                <ChevronUp size={16} aria-hidden="true" />
              </button>
              <button type="button" className="button-secondary" onClick={() => step(1)} aria-label="Next matched passage">
                <ChevronDown size={16} aria-hidden="true" />
              </button>
              <p className="decision-outline__status" role="status">{matchStatus}</p>
            </div>
          ) : null}
        </div>
        <div id="decision-outline-list" className={`decision-outline__panel${outlineOpen ? " is-open" : ""}`}>
          <p className="decision-outline__heading" id="decision-outline-heading">Contents</p>
          <ol className="decision-outline__list" aria-labelledby="decision-outline-heading">
            {blocks.map((block) => (
              <li key={block.id}>
                <a
                  href={`#${encodeURIComponent(block.id)}`}
                  className={`decision-outline__link${block.id === activeBlockId ? " is-current" : ""}`}
                  aria-current={block.id === activeBlockId ? "location" : undefined}
                  onClick={(event) => {
                    event.preventDefault();
                    setOutlineOpen(false);
                    goTo(block.id);
                  }}
                >
                  <span>{block.title}</span>
                  {hasMatchedPassages && block.matchedCount > 0 ? (
                    <span className="decision-outline__count" aria-label={`${block.matchedCount} matched`}>{block.matchedCount}</span>
                  ) : null}
                </a>
              </li>
            ))}
          </ol>
          {passages.length > 0 ? (
            <nav aria-label="Matched passages" className="decision-outline__passages">
              <p className="decision-outline__heading">Matched passages</p>
              <ol className="decision-outline__list">
                {passages.map((passage, index) => (
                  <li key={passage.id}>
                    <a
                      href={`#${encodeURIComponent(passage.id)}`}
                      className={`decision-outline__link${matchPosition === index ? " is-current" : ""}`}
                      onClick={(event) => {
                        event.preventDefault();
                        setOutlineOpen(false);
                        setMatchPosition(index);
                        setEdgeNote(null);
                        goTo(passage.id);
                      }}
                    >
                      <span>
                        <span className="decision-outline__number">{index + 1}.</span> {passage.title}
                      </span>
                    </a>
                  </li>
                ))}
              </ol>
            </nav>
          ) : null}
        </div>
      </aside>

      <div className="decision-reader">
        {summary ? (
          <aside className="decision-order-summary" aria-labelledby="decision-order-summary-title">
            <p className="decision-order-summary__title" id="decision-order-summary-title">The order, as written</p>
            {summary.paragraphs.map((text, index) => <p key={index} className="decision-order-summary__text">{renderText(text, false)}</p>)}
            <a
              href={`#${encodeURIComponent(summary.blockId)}`}
              className="decision-order-summary__link"
              onClick={(event) => {
                event.preventDefault();
                goTo(summary.blockId);
              }}
            >
              Read the full order
            </a>
          </aside>
        ) : null}
        {blocks.map((block) =>
          block.kind === "caption" ? (
            <section key={block.id} id={block.id} className="decision-reader__caption" aria-labelledby={`${block.id}-title`}>
              <h3 id={`${block.id}-title`} className="decision-reader__caption-title">{block.title}</h3>
              {block.sectionIds.slice(1).map((sectionId) => <span key={sectionId} id={sectionId} className="decision-reader__anchor" />)}
              <div className="decision-reader__caption-lines">
                {block.lines.map((line) => (
                  <p key={line.key} id={line.key} className={`decision-reader__caption-line${line.isMatched ? " is-matched" : ""}`}>
                    {renderText(line.text, line.isMatched)}
                  </p>
                ))}
              </div>
            </section>
          ) : (
            <section
              key={block.id}
              id={block.id}
              className={`decision-reader__section${hasMatchedPassages && block.matchedCount > 0 ? " is-matched" : ""}`}
              aria-labelledby={`${block.id}-title`}
            >
              <h3 id={`${block.id}-title`} className="decision-reader__section-title">{block.title}</h3>
              {block.parts.map((part) => renderPart(part, block))}
            </section>
          )
        )}
      </div>
    </div>
  );
}
