import { assistantCaseCitations } from './assistant-retrieval-plan';

const compact = (text: string) => text.replace(/\s+/gu, ' ').trim();
const earlierProceeding = /\b(?:previous|prior|earlier|earliest|former) (?:rent board )?(?:case|decision|order|ruling|proceeding)s?\b|\b(?:case|appeal|decision|order|ruling|petition) (?:in |no\.? |number |#)|\badministrative notice\b/i;
const explicitHistory = /\b(?:in|under|pursuant to) (?:an? |the )?(?:previous|prior|earlier|former) (?:rent board )?(?:case|decision|order|ruling|proceeding)\b/i;
const clippedContinuation = /^(?:additionally|furthermore|moreover|also|in addition|in that (?:case|decision|order))[, ]/i;
const currentProceeding = /^(?:(?:however|here|additionally|furthermore|moreover|in addition),?\s+)?(?:in|as to|turning to) (?:this|the present|the instant|the current) (?:case|petition|proceeding|appeal)\b/i;
const historicalContinuation = /^(?:accordingly|therefore|consequently|thus|that (?:case|decision|order)|the same (?:decision|order))[, ]|^[“">]/i;
const ownProceeding = /\b(?:in (?:this|the present|the instant|the current) (?:case|petition|proceeding|appeal)|(?:i|we|the undersigned(?: [a-z]+){0,4}) (?:hereby )?(?:find|conclude|determine|order|grant|deny|award))\b/i;

/** Match a selected excerpt against the cached source, with the surrounding paragraph still visible. */
export function assistantOwnExcerpt(chunk: string, citation: string | undefined, operativeSection: boolean) {
    const own = new Set(assistantCaseCitations(citation ?? ''));
    const paragraphs = chunk.split(/\n{2,}/u).map(compact).filter(Boolean);
    const source = paragraphs.join(' ');
    let offset = 0;
    let precedingHistory = false;
    let introducesExcerpt = false;
    const disputed = paragraphs.flatMap((paragraph, index) => {
        const start = offset;
        offset += paragraph.length + 1;
        const hasForeignCitation = assistantCaseCitations(paragraph).some(id => !own.has(id));
        // Historical attributions may be printed after the outcome statement.
        // An unanchored continuation can also be the start of a clipped chunk.
        const directlyHistorical = explicitHistory.test(paragraph) || (earlierProceeding.test(paragraph) && hasForeignCitation);
        const continuesHistory = precedingHistory && !currentProceeding.test(paragraph)
            && (introducesExcerpt || clippedContinuation.test(paragraph) || historicalContinuation.test(paragraph));
        const historical = directlyHistorical || continuesHistory;
        precedingHistory = historical;
        introducesExcerpt = historical && /:\s*$/u.test(paragraph);
        const clipped = index === 0 && !operativeSection && clippedContinuation.test(paragraph);
        return historical || clipped ? [{ start, end: offset - 1, historical }] : [];
    });
    return (excerpt: string) => {
        const quote = compact(excerpt);
        const start = source.indexOf(quote);
        if (!quote || start < 0 || source.indexOf(quote, start + 1) >= 0) return false;
        return !disputed.some(range => range.start < start + quote.length && range.end > start
            && (range.historical || !ownProceeding.test(quote)));
    };
}
