import type { ChatMessage } from "@/components/assistant-thread-store";

type Claim = NonNullable<ChatMessage["claims"]>[number];

const responseIntroductions = new Set([
  "Generated research notes — unverified. Check each claim against its quoted passage and the original decision.",
  "Retrieved excerpts for review. Their relevance to your question has not been verified."
]);

function sourceUrl(url: string | undefined) {
  return url && /^https?:\/\//i.test(url) ? url : undefined;
}

function ClaimPassages({ claim, message, decisionHref }: {
  claim: Claim;
  message: ChatMessage;
  decisionHref: (documentId: string, anchor?: string) => string;
}) {
  if (!claim.evidence.length) return null;

  const caseNumbers = [...new Set(claim.evidence.map(span =>
    message.citations?.find(citation => citation.documentId === span.documentId)?.referenceNumber
  ).filter((number): number is number => number !== undefined))];
  const label = caseNumbers.length > 0
    ? `Quoted ${claim.evidence.length === 1 ? "passage" : "passages"} · ${caseNumbers.map(number => `Case ${number}`).join(", ")}`
    : `Quoted ${claim.evidence.length === 1 ? "passage" : "passages"}`;

  return (
    <details className="assistant-claim-passages">
      <summary>{label}</summary>
      {claim.evidence.map(span => {
        const source = message.citations?.find(citation => citation.documentId === span.documentId)
          ?? message.retrievedSources?.find(citation => citation.documentId === span.documentId);
        const original = sourceUrl(source?.sourceLink);
        return (
          <figure key={`${span.evidenceId}:${span.start}:${span.end}`}>
            <figcaption>
              {source?.referenceNumber ? `Case ${source.referenceNumber} · ` : ""}
              {source?.title ?? "Decision"} · {span.sectionLabel}
            </figcaption>
            <blockquote>{span.quote}</blockquote>
            <div>
              <a href={decisionHref(span.documentId, span.paragraphAnchor)} target="_blank" rel="noopener noreferrer">Read passage in decision</a>
              {original ? <a href={original} target="_blank" rel="noopener noreferrer">Open source document</a> : null}
            </div>
          </figure>
        );
      })}
    </details>
  );
}

export function AssistantAnswer({ message, decisionHref }: {
  message: ChatMessage;
  decisionHref: (documentId: string, anchor?: string) => string;
}) {
  const claims = message.claims ?? [];
  const citedClaims = claims.filter(claim => claim.evidence.length > 0).map(claim => {
    const marker = `[${[...new Set(claim.evidence.map(span => span.evidenceId))].join(", ")}]`;
    const lastSegment = claim.text.split("\n\n").at(-1) ?? claim.text;
    return {
      fullCited: `${claim.text} ${marker}`,
      tailCited: `${lastSegment} ${marker}`,
      marker,
      claim
    };
  });
  const shown = new Set<Claim>();

  return (
    <div className="assistant-answer">
      {message.content.split("\n\n").filter(paragraph => !responseIntroductions.has(paragraph)).map((paragraph, index) => {
        const match = citedClaims.find(entry => !shown.has(entry.claim) && (paragraph.endsWith(entry.fullCited) || paragraph.endsWith(entry.tailCited)));
        if (!match) return <div key={index} className="assistant-answer-paragraph">{paragraph}</div>;

        const { claim, fullCited, marker } = match;
        shown.add(claim);
        const cleanedText = paragraph.endsWith(fullCited)
          ? `${paragraph.slice(0, -fullCited.length)}${claim.text}`
          : paragraph.slice(0, -(marker.length + 1));
        return <div key={index} className="assistant-answer-paragraph">
          <div>{cleanedText}</div>
          <ClaimPassages claim={claim} message={message} decisionHref={decisionHref} />
        </div>;
      })}
      {claims.filter(claim => !shown.has(claim)).map(claim =>
        <ClaimPassages key={claim.id} claim={claim} message={message} decisionHref={decisionHref} />
      )}
      {message.evidenceStatus === "unverified_claims" ? (
        <small>Check the answer against the quoted passages.</small>
      ) : null}
      {message.fallbackReason && message.evidenceStatus === "retrieved_excerpts" ? (
        <small>Review the passages for relevance to your question.</small>
      ) : null}
    </div>
  );
}
