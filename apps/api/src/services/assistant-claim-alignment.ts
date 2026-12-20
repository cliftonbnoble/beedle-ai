/**
 * Token alignment between one generated claim sentence and the source sentences it cites.
 *
 * The clause heuristics in assistant-evidence.ts compare bags of words, so they cannot tell a
 * copied sentence from one whose parties, amounts or negation were rearranged, and they reject
 * a sentence copied from a source that holds several amounts. This module lines the claim up
 * against the source word by word and classifies what changed:
 *
 *  - `anchored`:  the sentence restates its sources with only meaning-preserving edits (dropped
 *                 parentheticals and trailing detail, a citation lead, tense or synonym changes).
 *                 The caller may skip its fuzzy heuristics for this sentence.
 *  - `violation`: an edit changed the meaning: a negation added or removed, an antonym, a swapped
 *                 party, amount or date, or a dropped "testified that" / "if" qualifier. Also a
 *                 sentence that names one cited decision and restates another.
 *  - `free`:      a real paraphrase. The caller's existing checks decide.
 */
export type ClaimAlignmentVerdict =
  | { kind: 'anchored' }
  | { kind: 'violation'; reason: 'possible_contradiction' | 'unmatched_number_or_provision' | 'qualifier_not_preserved' | 'claim_not_related_to_quotes' }
  | { kind: 'free' };

type Token = {
  /** Comparison key: stemmed word, canonical number, or amount in cents. */
  norm: string;
  /** Lowercased word with any possessive removed. */
  word: string;
  start: number;
  end: number;
  numeric: boolean;
  currency: boolean;
  content: boolean;
  negator: boolean;
  /** Party role class (L landlord, T tenant, MT master tenant, ...) when the word names a party. */
  party?: string;
  /** "tenant's": a party named only as the owner of something. */
  possessive?: boolean;
  /** A case or appeal number such as "AL190044". */
  identifier?: boolean;
  /** Nesting depth inside parentheses or brackets. */
  depth: number;
};
type Sentence = { text: string; tokens: Token[] };
type Frame = { kind: 'attribution' | 'condition'; markerStart: number; markerEnd: number; scopeStart: number; scopeEnd: number };
type Block = { quote: number; pairs: Array<[number, number]>; moved: boolean; primary: boolean };

const wordSet = (list: string) => new Set(list.trim().split(/\s+/));
const FUNCTION_WORDS = wordSet(`a an the of to in on at by for from with without as and or nor that this these those it its is are was were be been being
  has have had do does did shall will would should may might must can could which who whom whose their his her he she they them there such also so than then
  into upon per any all each both not no never cannot only if unless`);
/** Function words whose insertion or removal does not change what a sentence asserts. */
const NEUTRAL_WORDS = wordSet(`a an the of to in on at for as and that this these those it its is are was were be been being has have had do does did
  which who their his her he she they them there such also so then into upon per`);
const NEGATORS = wordSet('not no never nor neither none cannot failed fails fail unable');
const NOT_A_NEGATION_AFTER_NO = wordSet('later more less fewer sooner earlier greater');
const NUMBER_WORDS: Record<string, string> = {
  one: '1', two: '2', three: '3', four: '4', five: '5', six: '6', seven: '7', eight: '8', nine: '9', ten: '10', eleven: '11', twelve: '12',
  thirteen: '13', fourteen: '14', fifteen: '15', sixteen: '16', seventeen: '17', eighteen: '18', nineteen: '19', twenty: '20', thirty: '30',
  forty: '40', fifty: '50', sixty: '60', seventy: '70', eighty: '80', ninety: '90'
};
const MONTHS = wordSet('january february march april june july august september october november december');
const PARTY_CLASSES: Record<string, string> = {
  landlord: 'L', owner: 'L', lessor: 'L', tenant: 'T', lessee: 'T', renter: 'T', subtenant: 'ST', 'sub-tenant': 'ST',
  petitioner: 'PET', respondent: 'RESP', appellant: 'APP'
};
/** Different words for the same party align with each other, and so do the tenses of "to be". */
const PARTY_NORMS: Record<string, string> = { owner: 'landlord', lessor: 'landlord', lessee: 'tenant', renter: 'tenant', 'sub-tenant': 'subtenant' };
const VERB_NORMS: Record<string, string> = { is: 'be', are: 'be', was: 'be', were: 'be' };
const FINITE_WORDS = wordSet(`is are was were has have had shall will would should may might must can could did does do found finds held holds ordered
  granted denied dismissed awarded paid owes owed testified stated concluded determined ruled`);
/** Words that open a clause with its own verb, so a negation inside it stays inside it. */
const CLAUSE_CONJUNCTIONS = wordSet(`and but or nor while whereas although though because since so which who whom whose where when after before until
  however therefore thus accordingly`);
const PREPOSITIONS = wordSet('including plus with without pursuant as to for by in on at from through during under within per');
/** Words that open a phrase which can be dropped whole: the conjunctions above plus prepositions. */
const PHRASE_OPENERS = new Set([...CLAUSE_CONJUNCTIONS, ...PREPOSITIONS]);
/** Prepositions that say what an amount or date is: "reduced by $300.00 to $2,986.35", "from June 1". */
const DIRECTIONAL_WORDS = wordSet('to by from');
/** Of those, the ones that mark a change or a starting point rather than the result. */
const CHANGE_WORDS = wordSet('by from');
const RELATIVIZERS = wordSet('that which who whom whose where when');
const COORDINATORS = wordSet('and but or nor so');
/** Words a claim may add to describe the decision itself or to join two quoted facts. */
const SAFE_INSERTIONS = wordSet(`alj judge administrative law board decision case matter here found finds held holds concluded concludes determined
  determines ruled rules ordered orders decided decides hearing officer arbitrator court because since therefore thus accordingly while consequently
  however additionally result specifically`);
/** Insertions that change scope, modality or role and so are never treated as harmless. */
const WEIGHTY_FUNCTION_WORDS = wordSet(`from by with without or nor any all each both may might must shall will would should can could than only if unless`);
const OUTCOME_WORDS = wordSet(`granted denied dismissed awarded approved authorized rejected affirmed reversed liable void invalid valid entitled`);
const EXCEPTION_WORDS = wordSet('except excluding excepting save');
const DEDUCTION_WORDS = wordSet('less minus');
/** Words that open a phrase limiting when a statement holds: "not liable [before June 2016]". */
const LIMITING_WORDS = wordSet('before after until since during prior through beyond');
const OBLIGATION_WORDS = wordSet('shall must will');
const PERMISSION_WORDS = wordSet('may can might could');
/** Words that rescale or re-express a figure ("$1.5 million" for "$1,500,000"), which this module does not convert. */
const SCALE_WORDS = wordSet('hundred thousand million billion k m mn bn dollar dollars cent cents usd percent');
const MODAL_WORDS = wordSet('shall must will would should may might can could');
/** Words that may stand before the aligned stretch without governing it ("Therefore the landlord ..."). */
const LEAD_WORDS = wordSet(`therefore accordingly thus however further furthermore moreover additionally also finally consequently hence similarly here
  thereafter subsequently specifically first second third fourth fifth lastly`);
const SYNONYM_GROUPS = [
  'liable owes owe owed', 'liable pay refund reimburse repay', 'refund reimburse repay return pay', 'sum amount total', 'prove show establish demonstrate',
  'proved showed established demonstrated proven shown', 'found concluded determined held ruled decided', 'reduced decreased lowered',
  'increased raised', 'began commenced started', 'ended terminated ceased', 'required obligated ordered directed', 'unit apartment premises',
  'approximately about roughly around', 'prior before previous', 'after following', 'rent rental', 'constitutes is was', 'shall must will'
].map(wordSet);
const ANTONYM_GROUPS: Array<[Set<string>, Set<string>]> = ([
  ['granted approved affirmed upheld sustained allowed permitted accepted', 'denied dismissed rejected reversed vacated overturned overruled disapproved disallowed prohibited barred refused'],
  ['increased increase increases raised higher greater more above maximum exceeds exceeded', 'decreased decrease decreases reduced reduction lowered lower lesser less fewer below minimum'],
  ['before prior earlier preceding', 'after subsequent later following'],
  ['valid lawful legal proper', 'void null invalid unlawful illegal improper'],
  ['timely', 'late untimely'], ['with', 'without'], ['to', 'from'], ['occupied', 'vacant vacated'], ['included including inclusive', 'excluded excluding exclusive'],
  ['won prevailed succeeded', 'lost'], ['substantial significant', 'minor minimal trivial insubstantial'], ['sufficient adequate', 'insufficient inadequate'],
  ['true correct accurate', 'false incorrect wrong inaccurate'], ['present', 'absent'], ['began commenced started', 'ended terminated ceased'],
  ['credible', 'incredible'], ['paid', 'unpaid'], ['same', 'different']
] as Array<[string, string]>).map(([left, right]) => [wordSet(left), wordSet(right)]);
/** Converse relations: swapping one of these and also swapping the parties keeps the meaning. */
const ENTITLEMENT_WORDS = wordSet('entitled');
const DUTY_WORDS = wordSet('liable owes owe obligated required must shall');
const NEGATIVE_PREFIXES = ['un', 'in', 'im', 'il', 'ir', 'non', 'non-', 'dis'];

const CONTENT_WEIGHT = 20;
const FUNCTION_WEIGHT = 5;
const ADJACENCY_BONUS = 8;
const NEAR_VERBATIM = 0.8;
const MAX_TOKENS = 320;

function stem(word: string) {
  let value = word;
  if (value.length > 3 && value.endsWith('s') && !/(?:ss|us|is)$/.test(value)) value = value.slice(0, -1);
  if (value.length > 5 && value.endsWith('ed')) value = value.slice(0, -2);
  else if (value.length > 6 && value.endsWith('ing')) value = value.slice(0, -3);
  if (value.length > 4 && value.endsWith('e')) value = value.slice(0, -1);
  return value;
}

function tokenize(source: string): Sentence {
  const text = source.toLowerCase().replace(/[’‘]/g, "'").replace(/[“”]/g, '"');
  const tokens: Token[] = [];
  const pattern = /(?:us\$|\$)\s?(\d+(?:,\d{3})*(?:\.\d+)?)|[a-z]{1,3}\d{4,}[a-z]{0,2}|\d+(?:,\d{3})*(?:\.\d+)*(?:\([a-z0-9]{1,3}\))*|[a-z]+(?:['-][a-z]+)*/g;
  let depth = 0;
  let cursor = 0;
  for (const match of text.matchAll(pattern)) {
    const start = match.index;
    const end = start + match[0].length;
    for (const character of text.slice(cursor, start)) {
      if (character === '(' || character === '[') depth += 1;
      else if ((character === ')' || character === ']') && depth > 0) depth -= 1;
    }
    cursor = end;
    const base = { start, end, depth, negator: false };
    if (match[1] !== undefined) {
      const cents = Math.round(Number(match[1].replace(/,/g, '')) * 100);
      tokens.push({ ...base, norm: `$${cents}`, word: match[0], numeric: true, currency: true, content: true });
    } else if (/^\d/.test(match[0])) {
      const plain = match[0].replace(/,/g, '').replace(/^(\d+)\.0+$/, '$1');
      tokens.push({ ...base, norm: plain, word: match[0], numeric: true, currency: false, content: true });
    } else if (/\d/.test(match[0])) {
      tokens.push({ ...base, norm: match[0], word: match[0], numeric: false, currency: false, content: true, identifier: true });
    } else {
      const word = match[0].replace(/'s$/, '');
      const possessive = word !== match[0] || text[end] === "'";
      const single = stem(word);
      const numberWord = NUMBER_WORDS[word];
      const party = PARTY_CLASSES[single];
      tokens.push({
        ...base, word, norm: numberWord ?? VERB_NORMS[word] ?? PARTY_NORMS[single] ?? single, numeric: numberWord !== undefined || MONTHS.has(word), currency: false,
        content: !FUNCTION_WORDS.has(word), ...(party ? { party, possessive } : {})
      });
    }
  }
  for (let index = 0; index < tokens.length; index += 1) {
    const token = tokens[index]!;
    const next = tokens[index + 1]?.word ?? '';
    if (token.word === 'no') {
      // "Appeal No. AT180013" and "paragraph no. 17" abbreviate "number".
      const abbreviation = /^\.\s*(?:[a-z]{0,3}\d|#)|^\s*#/.test(text.slice(token.end, token.end + 12));
      token.negator = !abbreviation && !NOT_A_NEGATION_AFTER_NO.has(next);
    } else if (token.word === 'not') token.negator = next !== 'only' && next !== 'limited';
    else token.negator = NEGATORS.has(token.word) || token.word.endsWith("n't");
    if (token.party === 'T' && tokens[index - 1]?.word === 'master') token.party = 'MT';
  }
  return { text, tokens };
}

/** Longest common subsequence that prefers content words and contiguous phrases. */
function align(claim: Token[], quote: Token[]): Array<[number, number]> {
  const rows = claim.length;
  const width = quote.length + 1;
  const best = new Int32Array((rows + 1) * width);
  const matched = new Int32Array((rows + 1) * width).fill(-1);
  for (let row = 1; row <= rows; row += 1) {
    const token = claim[row - 1]!;
    for (let column = 1; column < width; column += 1) {
      const at = row * width + column;
      if (token.norm === quote[column - 1]!.norm) {
        const diagonal = at - width - 1;
        const adjacent = matched[diagonal]! >= 0 ? matched[diagonal]! + ADJACENCY_BONUS : -1;
        matched[at] = (token.content ? CONTENT_WEIGHT : FUNCTION_WEIGHT) + Math.max(best[diagonal]!, adjacent);
      }
      best[at] = Math.max(best[at - width]!, best[at - 1]!, matched[at]!);
    }
  }
  const pairs: Array<[number, number]> = [];
  let row = rows;
  let column = width - 1;
  let inMatch = false;
  while (row > 0 && column > 0) {
    const at = row * width + column;
    if (!inMatch) {
      if (matched[at]! >= 0 && matched[at] === best[at]) inMatch = true;
      else if (best[at - width] === best[at]) row -= 1;
      else column -= 1;
      continue;
    }
    pairs.push([row - 1, column - 1]);
    const diagonal = at - width - 1;
    const weight = claim[row - 1]!.content ? CONTENT_WEIGHT : FUNCTION_WEIGHT;
    inMatch = matched[diagonal]! >= 0 && matched[at] === weight + matched[diagonal]! + ADJACENCY_BONUS;
    row -= 1;
    column -= 1;
  }
  return pairs.reverse();
}

const DELIMITER = /[,;:()[\]—–]|\s-\s/;
const between = (sentence: Sentence, left: number, right: number) => sentence.text.slice(
  left < 0 ? 0 : sentence.tokens[left]!.end, right >= sentence.tokens.length ? sentence.text.length : sentence.tokens[right]!.start);
const delimited = (sentence: Sentence, left: number, right: number) => {
  const gap = between(sentence, left, right);
  // "June 21, 2016": the comma belongs to the date.
  if (/^,\s*$/.test(gap) && sentence.tokens[left]?.numeric && /^\d{4}$/.test(sentence.tokens[right]?.norm ?? '')) return false;
  return DELIMITER.test(gap);
};

/** "of $3,286.35", "by $300.00", "to the tenant": one preposition and its object, with nothing that could hold a second phrase. */
function simplePhrase(sentence: Sentence, from: number, to: number) {
  const { tokens } = sentence;
  const opener = tokens[from]!.word;
  if (to <= from || to - from > 5 || !(PREPOSITIONS.has(opener) || opener === 'of')) return false;
  for (let index = from + 1; index <= to; index += 1) {
    const { word } = tokens[index]!;
    if (delimited(sentence, index - 1, index) || PREPOSITIONS.has(word) || CLAUSE_CONJUNCTIONS.has(word) || RELATIVIZERS.has(word) || FINITE_WORDS.has(word)) return false;
  }
  return true;
}

/**
 * True when source tokens from..to form a parenthetical, clause or phrase that can be dropped whole.
 * With `clauseOnly` a prepositional phrase does not count, so "liable [for none of it]" stays attached.
 */
function detachable(sentence: Sentence, from: number, to: number, clauseOnly = false) {
  const { tokens } = sentence;
  if (from > to) return true;
  const outer = Math.max(tokens[from - 1]?.depth ?? 0, tokens[to + 1]?.depth ?? 0);
  if (tokens.slice(from, to + 1).every(token => token.depth > outer)) return true;
  const first = tokens[from]!;
  const after = tokens[to + 1];
  if (from === 0) return to === tokens.length - 1 || delimited(sentence, to, to + 1);
  const phrase = !clauseOnly && simplePhrase(sentence, from, to);
  const leftOpen = delimited(sentence, from - 1, from) || (clauseOnly ? CLAUSE_CONJUNCTIONS : PHRASE_OPENERS).has(first.word) || RELATIVIZERS.has(first.word) || phrase;
  if (!leftOpen) return false;
  if (!after || delimited(sentence, to, to + 1) || COORDINATORS.has(after.word)) return true;
  // "testimony [that he never received the letter] was not credible": an embedded clause ends where the main verb resumes.
  if (RELATIVIZERS.has(first.word) && FINITE_WORDS.has(after.word)) return true;
  // "rent [of $3,286.35] is reduced [by $300.00] to $2,986.35": a phrase ends where the verb or the next phrase starts.
  return phrase && (PREPOSITIONS.has(after.word) || FINITE_WORDS.has(after.word));
}

/** The part of a dropped run that holds `index`, cut at the punctuation inside the run. */
function clauseAround(sentence: Sentence, from: number, to: number, index: number): [number, number] {
  let start = from;
  let end = to;
  for (let cursor = index; cursor > from; cursor -= 1) if (delimited(sentence, cursor - 1, cursor)) { start = cursor; break; }
  for (let cursor = index; cursor < to; cursor += 1) if (delimited(sentence, cursor, cursor + 1)) { end = cursor; break; }
  return [start, end];
}

const NON_FACTIVE = 'testif(?:ied|ies|y)|alleg(?:ed|es|e)|contend(?:ed|s)?|argu(?:ed|es|e)|assert(?:ed|s)?|claim(?:ed|s)?|believ(?:ed|es|e)|complain(?:ed|s)?|insist(?:ed|s)?|suggest(?:ed|s)?|speculat(?:ed|es)|request(?:ed|s)?|ask(?:ed|s)?|sought|seeks?|demand(?:ed|s)?|propos(?:ed|es)|object(?:ed|s)?|disput(?:ed|es)|den(?:ied|ies)|thinks?|thought|felt|feels|assum(?:ed|es)|maintain(?:ed|s)?|testimony|allegations?|contention|arguments?|assertions?|position|belief|theory';
const REPORTING = 'stat(?:ed|es)|said|says|report(?:ed|s)?|explain(?:ed|s)?|indicat(?:ed|es)|recall(?:ed|s)?|represent(?:ed|s)?';
const attributionPattern = new RegExp(`\\b(?:(${NON_FACTIVE})|(${REPORTING}))\\b(?:\\s+(?:is|was|were|are))?\\s+(?:that\\b|(?=(?:he|she|they)\\b))|\\baccording\\s+to\\b`, 'g');
const authorityPattern = /\b(?:section|rules?|regulations?|ordinance|code|statute|law|alj|judge|board|court|commissioners?|hearing\s+officer|decision|order)\b[^,;]*$|§[^,;]*$/;
// "may not increase the rent without Board approval" states a condition just as "only if" does.
const conditionPattern = /\b(?:if|unless|provided\s+that|in\s+the\s+event|so\s+long\s+as|as\s+long\s+as|subject\s+to)\b|(?<=\b(?:not|no|never|nor|cannot)\b[^;]*)\bwithout\b/g;
/** Words with which a claim says that someone asserted something, and words with which it states a condition. */
const claimAttribution = /^(?:testif|alleg|contend|contention|argu|assert|claim(?:ed|s)?$|stated$|states$|statement|maintain|believ|said$|says$|reported$|reports$|complain(?:ed|s)?$|insist|suggest|according$|position$|request(?:ed|s)?$|asked$|asks$|sought$|seeks?$|demand(?:ed|s)?$|propos(?:ed|es)$|object(?:ed|s)?$|disput(?:ed|es)$|denied$|denies$|testimony$|purported|felt$|thought$|recall|represent(?:ed|s)?$|explain|indicat|speculat|assum)/;
const claimCondition = /^(?:if|unless|when|whenever|once|provided|should|event|conditional|conditionally|contingent|absent|until|depending|subject)$/;
/** "may not ... without approval" may be restated as "only with approval". */
const claimProviso = /^(?:without|only|unless|absent|until|if)$/;
const findingLead = /\b(?:finds?|found|concludes?|concluded|determines?|determined|holds?|held|rules?|ruled|decides?|decided|orders?|ordered|shows?|showed|establish(?:es|ed)?|demonstrat(?:es|ed)|undisputed|clear|evident|agreed|stipulated|acknowledged|admitted|conceded|confirmed|notes?|noted)\s+that$/;

/** Reporting frames ("the tenant testified that ...") and conditions ("if ..., ...") in a source sentence. */
function frames(sentence: Sentence): Frame[] {
  const { text } = sentence;
  const found: Frame[] = [];
  const depthAt = (offset: number) => sentence.tokens.find(token => token.start >= offset)?.depth ?? 0;
  for (const match of text.matchAll(attributionPattern)) {
    if (depthAt(match.index) > 0) continue;
    // "Section 37.3 states that ..." and "the Board stated that ..." speak with authority; "the notice stated that ..." does not.
    if (match[2] && authorityPattern.test(text.slice(Math.max(0, match.index - 70), match.index))) continue;
    const scopeStart = match.index + match[0].length;
    const stop = text.indexOf(';', scopeStart);
    found.push({ kind: 'attribution', markerStart: match.index, markerEnd: scopeStart, scopeStart, scopeEnd: stop < 0 ? text.length : stop });
  }
  for (const match of text.matchAll(conditionPattern)) {
    if (depthAt(match.index) > 0) continue;
    if (/\b(?:even|as)\s+$/.test(text.slice(0, match.index))) continue;
    if (match[0] === 'if' && /^\s+(?:any|applicable|necessary|needed|so|possible|appropriate)\b\s*(?:[,.;:)\]]|$)/.test(text.slice(match.index + 2))) continue;
    const scopeStart = text.lastIndexOf(';', match.index) + 1;
    const stop = text.indexOf(';', match.index);
    found.push({ kind: 'condition', markerStart: match.index, markerEnd: match.index + match[0].length, scopeStart, scopeEnd: stop < 0 ? text.length : stop });
  }
  return found;
}

const antonyms = (left: string, right: string) => ANTONYM_GROUPS.some(([positive, negative]) =>
  (positive.has(left) && negative.has(right)) || (negative.has(left) && positive.has(right)));
const prefixedNegationOf = (prefixed: string, base: string) => base.length >= 4 && NEGATIVE_PREFIXES.some(prefix => prefixed === prefix + base);
const synonyms = (left: string, right: string) => SYNONYM_GROUPS.some(group => group.has(left) && group.has(right));
/** Removes the "In T221242," lead a claim uses to name its decision. */
export const stripClaimLead = (sentence: string) => sentence.replace(/^\s*(?:(?:in|under|per)\s+)?(?:(?:case|decision|appeal|petition)\s+)?(?:no\.?\s+)?[A-Za-z]{1,3}\d{4,}[A-Za-z]{0,2}\s*[,:]\s*/i, '');
// Check a passage before sentence alignment. A copied prefix can span several
// sentences, so an earlier "if" cannot excuse dropping the final "unless".
// A nested belief is still an account given by a witness, even when both
// versions contain the word "believed".
export function losesPassageQualifier(claim:string, quotes:readonly string[]) {
  const body=(text:string)=>text.toLowerCase().replace(/^\s*(?:\(?\d{1,3}[.)]|\([a-z]\))\s*/,'')
    .replace(/\s+/g,' ').trim().replace(/[.?!]+$/,'');
  const restatement=body(stripClaimLead(claim));
  if (!restatement) return false;
  const sources=quotes.map(body);
  if (sources.includes(restatement)) return false;
  for (const source of sources) {
    if (source.startsWith(restatement) &&
        /^,? (?:unless|except(?:ing)?|excluding|provided that|subject to|on condition that|only if)\b/.test(source.slice(restatement.length))) return true;
    const testimony=/\b(?:testified|reported|alleged|stated|claimed) that (?:he|she|they|it) (believ(?:ed|es?) that .+)$/.exec(source);
    if (testimony && restatement.endsWith(testimony[1]!) &&
        !/\b(?:testif\w+|report\w*|alleg\w+|stat(?:ed|es)|claim\w*|according to)\b/.test(restatement.slice(0,-testimony[1]!.length))) return true;
  }
  return false;
}
const claimLead = /^\s*(?:(?:in|under|per)\s+)?(?:(?:case|decision|appeal|petition|ruling)\s+)?(?:no\.?\s+)?([^\s,;:]+)\s*[,:]\s*/i;

/**
 * A restatement is close when most of its content words line up with the source, or, for a short
 * sentence, when all but one do ("the tenant is liable" against "the landlord is liable").
 */
const closeRestatement = (alignedContent: number, content: number, alignedTokens: number, share: number) =>
  alignedContent / Math.max(1, content) >= share || (content - alignedContent <= 1 && alignedTokens >= 3);

type Violation = ClaimAlignmentVerdict & { kind: 'violation' };
type Assessment = {
  violation?: Violation;
  /** False when an edit could change the meaning in a way this module cannot judge. */
  anchorable: boolean;
  /** Claim words that stand where the source has a different word or two. */
  substituted: number[];
};
type BlockContext = {
  /** Source tokens of this sentence that any block of the claim aligned. */
  aligned: Set<number>;
  /** Claim tokens that any block aligned. */
  covered: Set<number>;
  /** True when the claim has a negator that no source word accounts for. */
  claimHasFreeNegator: boolean;
  /** First claim token after the previous aligned stretch, and last one before the next. */
  leadFrom: number;
  tailTo: number;
};

/** Compares one aligned stretch of the claim, and the words around it, with the source sentence. */
function assessBlock(claim: Sentence, quote: Sentence, block: Block, context: BlockContext): Assessment {
  const { pairs } = block;
  const result: Assessment = { anchorable: true, substituted: [] };
  const violate = (reason: Violation['reason']) => { result.violation ??= { kind: 'violation', reason }; };
  const [firstClaim, firstQuote] = pairs[0]!;
  const [lastClaim, lastQuote] = pairs.at(-1)!;
  const lastQuoteToken = quote.tokens.length - 1;

  type Gap = { claimFrom: number; claimTo: number; quoteFrom: number; quoteTo: number; position: 'lead' | 'middle' | 'tail' };
  const gaps: Gap[] = [{ claimFrom: context.leadFrom, claimTo: firstClaim - 1, quoteFrom: 0, quoteTo: firstQuote - 1, position: 'lead' }];
  for (let index = 1; index < pairs.length; index += 1) {
    gaps.push({ claimFrom: pairs[index - 1]![0] + 1, claimTo: pairs[index]![0] - 1, quoteFrom: pairs[index - 1]![1] + 1, quoteTo: pairs[index]![1] - 1, position: 'middle' });
  }
  gaps.push({ claimFrom: lastClaim + 1, claimTo: context.tailTo, quoteFrom: lastQuote + 1, quoteTo: lastQuoteToken, position: 'tail' });

  // A word or two standing where the source has other words is a substitution, and counts toward how closely the
  // claim follows the source.
  for (const gap of gaps) {
    if (gap.quoteTo < gap.quoteFrom || gap.claimTo - gap.claimFrom > 2) continue;
    for (let index = gap.claimFrom; index <= gap.claimTo; index += 1) if (claim.tokens[index]!.content) result.substituted.push(index);
  }
  // Words another source sentence supplied ("the [monthly base] rent is ...") do not make this stretch any looser.
  const ownClaim = new Set(pairs.map(([index]) => index));
  const rangeContent = claim.tokens.slice(firstClaim, lastClaim + 1)
    .filter((token, offset) => token.content && (ownClaim.has(firstClaim + offset) || !context.covered.has(firstClaim + offset))).length;
  const alignedContent = pairs.filter(([index]) => claim.tokens[index]!.content).length;
  const substitutedInside = result.substituted.filter(index => index > firstClaim && index < lastClaim).length;
  const tight = closeRestatement(alignedContent + substitutedInside, rangeContent, pairs.length, 0.75);

  // A source negator that still governs the kept words changes their meaning when it is dropped. One inside a
  // clause that was dropped whole ("..., but she did not have a copy") leaves with that clause.
  const droppedNegators = (from: number, to: number) => {
    let governing = 0;
    let reproduced = 0;
    for (let index = from; index <= to; index += 1) {
      if (!quote.tokens[index]!.negator) continue;
      const [start, end] = clauseAround(quote, from, to, index);
      if (detachable(quote, start, end, true)) continue;
      if (context.aligned.has(index)) reproduced += 1;
      else governing += 1;
    }
    return { governing, reproduced };
  };
  /** True when the words just before source token `from`, back to the nearest punctuation or conjunction, hold a negator the claim kept. */
  const negatedUpTo = (from: number) => {
    for (let index = from - 1; index >= 0; index -= 1) {
      if (delimited(quote, index, index + 1) || COORDINATORS.has(quote.tokens[index]!.word)) return false;
      if (quote.tokens[index]!.negator) return pairs.some(([, aligned]) => aligned === index);
    }
    return false;
  };
  const droppedRun = (from: number, to: number, position: Gap['position'], replaced: boolean) => {
    if (from > to) return;
    const run = quote.tokens.slice(from, to + 1);
    const sameDepth = run.every(token => token.depth === (quote.tokens[from - 1]?.depth ?? 0));
    // "granted [except as to the mold claim]" and "$500.00 [less any amounts already refunded]" take part of the statement back.
    if (sameDepth && run.some((token, index) => EXCEPTION_WORDS.has(token.word) || (DEDUCTION_WORDS.has(token.word) && run[index + 1]?.word !== 'than'))) {
      if (tight) violate('qualifier_not_preserved');
      else result.anchorable = false;
    }
    // "not liable [before June 2016]": under a negation, the phrase that says when it holds cannot go without widening it.
    if (sameDepth && LIMITING_WORDS.has(run[0]!.word) && negatedUpTo(from)) {
      if (tight) violate('qualifier_not_preserved');
      else result.anchorable = false;
    }
    if (detachable(quote, from, to)) {
      if (position !== 'middle' || !sameDepth) return;
      // A comma-delimited list item carries its own amount: dropping the items between two kept ones can re-pair them.
      if (run.some(token => token.currency) && !simplePhrase(quote, from, to)) result.anchorable = false;
      // "$1,000.00 [in January] and $500.00 in February": the phrase after the conjunction would now describe both amounts.
      const amount = (token: Token) => token.numeric && token.depth === run[0]!.depth;
      if (COORDINATORS.has(quote.tokens[to + 1]?.word ?? '') && quote.tokens.slice(0, from).some(amount) && quote.tokens.slice(to + 1).some(amount)) result.anchorable = false;
      return;
    }
    const finite = run.some(token => FINITE_WORDS.has(token.word));
    if (position === 'lead') {
      // "[The ordinance authorizes] the Board to grant ..." and "[The tenant asked that] ...": words that run straight
      // into the kept stretch govern it. Only a finding ("the ALJ finds that") or a connective may be dropped there.
      const governs = finite || run.some(token => token.content && !token.numeric && !LEAD_WORDS.has(token.word));
      if (governs && !findingLead.test(between(quote, from - 1, to + 1).trim())) result.anchorable = false;
      return;
    }
    // "is liable to" restated as "owes" replaces the verb; a verb dropped with nothing in its place joins two clauses.
    const acts = (token: Token) => token.party !== undefined && !token.possessive && !['PET', 'RESP', 'APP'].includes(token.party);
    const joins = run.some((token, index) => COORDINATORS.has(token.word) || (index > 0 && delimited(quote, from + index - 1, from + index)));
    if ((finite && !replaced) || (joins && run.some(token => token.currency || acts(token)))) result.anchorable = false;
    if (position === 'tail') return;
    // Words dropped from the middle with nothing marking them off join what stood before them to what stood after:
    // "the landlord [told the tenant that the subtenant] must leave", "reduced by [$300.00 to] $2,986.35".
    const before = quote.tokens[from - 1];
    const last = run.at(-1)!;
    if (before && acts(before) && acts(last) && before.party !== last.party && !COORDINATORS.has(run[0]!.word) && !replaced) {
      // The words after the gap had the dropped party as their subject and now follow a different one.
      if (tight) violate('possible_contradiction');
      else result.anchorable = false;
    }
    const structural = run.some(token => token.numeric || token.identifier || acts(token) || RELATIVIZERS.has(token.word) || CLAUSE_CONJUNCTIONS.has(token.word));
    if (structural || run.filter(token => token.content && !token.possessive).length > 2) result.anchorable = false;
  };

  const roles = (run: Token[], named: boolean) => new Set(run.flatMap(token => token.party && (['PET', 'RESP'].includes(token.party) === named) && token.party !== 'APP' ? [token.party] : []));
  const differ = (a: Set<string>, b: Set<string>) => a.size > 0 && b.size > 0 && [...a].some(role => !b.has(role)) && [...b].some(role => !a.has(role));
  let partySwaps = 0;
  let converseFlips = 0;
  const partiesAdded: Array<Set<string>> = [];
  const partiesDropped: Array<Set<string>> = [];
  let unknownInsertions = 0;
  let edgeSourceNegations = 0;
  let edgeClaimNegations = 0;
  for (const gap of gaps) {
    const claimRun = gap.claimTo < gap.claimFrom ? [] : claim.tokens.slice(gap.claimFrom, gap.claimTo + 1);
    const quoteRun = gap.quoteTo < gap.quoteFrom ? [] : quote.tokens.slice(gap.quoteFrom, gap.quoteTo + 1);
    const dropped = droppedNegators(gap.quoteFrom, gap.quoteTo);
    if (dropped.reproduced) result.anchorable = false;
    partiesAdded.push(new Set(claimRun.flatMap((token, offset) => token.party && !context.covered.has(gap.claimFrom + offset) ? [token.party] : [])));
    partiesDropped.push(new Set(quoteRun.flatMap((token, offset) => token.party && !context.aligned.has(gap.quoteFrom + offset) ? [token.party] : [])));
    const claimNegators = claimRun.filter(token => token.negator).length;
    // An antonym or a negative prefix flips the meaning like a negator does: "timely" for "untimely", "denied" for "granted".
    let claimFlips = 0;
    let quoteFlips = 0;
    for (const added of claimRun) {
      for (const removed of quoteRun) {
        if (prefixedNegationOf(added.word, removed.word)) claimFlips += 1;
        else if (prefixedNegationOf(removed.word, added.word)) quoteFlips += 1;
        else if ((ENTITLEMENT_WORDS.has(added.word) && DUTY_WORDS.has(removed.word)) || (DUTY_WORDS.has(added.word) && ENTITLEMENT_WORDS.has(removed.word))) converseFlips += 1;
        else if (antonyms(added.word, removed.word)) {
          if (added.word === 'to' || added.word === 'from') converseFlips += 1;
          else claimFlips += 1;
        }
      }
    }
    // "not only" and "not limited to" are not negations, but losing just the "not" reverses them.
    if (quoteRun.length === 1 && quoteRun[0]!.word === 'not' && !quoteRun[0]!.negator && !claimRun.length) quoteFlips += 1;
    const claimSide = claimNegators + claimFlips;
    const quoteSide = dropped.governing + quoteFlips;
    if (gap.position === 'middle') {
      if (claimSide !== quoteSide) {
        // "failed to prove" restated as "did not prove" keeps one negation on each side. Anything else is a change.
        const oneSided = claimSide === 0 || (quoteSide === 0 && !quoteRun.some(token => token.negator));
        if (tight && oneSided) violate('possible_contradiction');
        else result.anchorable = false;
      }
    } else {
      // Words before and after the aligned stretch: "valid" where the source ends "null and void" is a flip. A plain
      // "not" there may restate a source negation in other words, so the two sides are weighed together below.
      if (claimFlips !== quoteFlips) {
        if (tight && !claimNegators && !quoteRun.some(token => token.negator)) violate('possible_contradiction');
        else result.anchorable = false;
      }
      edgeClaimNegations += claimNegators;
      edgeSourceNegations += dropped.governing;
    }
    if (tight) {
      const droppedNumbers = (currency: boolean) => new Set(quoteRun.filter(token => token.numeric && token.currency === currency).map(token => token.norm));
      const droppedAmounts = droppedNumbers(true);
      const droppedCounts = droppedNumbers(false);
      const rescaled = [...claimRun, ...quoteRun].some(token => SCALE_WORDS.has(token.word));
      // A count or date that sits where the source has a different one ("thirty days" for "fifteen days"), or an amount
      // that took another amount's place. A new amount is left to the caller, which knows "$1.5 million".
      if (!rescaled && claimRun.some(token => token.numeric && (token.currency
          ? droppedAmounts.size > 0 && !droppedAmounts.has(token.norm) && quote.tokens.some(other => other.norm === token.norm)
          : droppedCounts.size > 0 && !droppedCounts.has(token.norm)))) violate('unmatched_number_or_provision');
      // "shall refund" restated as "may refund", or "may increase" as "must increase".
      const has = (run: Token[], words: Set<string>) => run.some(token => words.has(token.word));
      if ((has(quoteRun, OBLIGATION_WORDS) && has(claimRun, PERMISSION_WORDS) && !has(claimRun, OBLIGATION_WORDS))
          || (has(quoteRun, PERMISSION_WORDS) && has(claimRun, OBLIGATION_WORDS) && !has(claimRun, PERMISSION_WORDS))) violate('possible_contradiction');
      // "tenant" where the source says "landlord". "Petitioner" for "tenant" renames the same party, so the two
      // naming schemes are only compared with themselves.
      if (differ(roles(claimRun, false), roles(quoteRun, false))
          || (!roles(claimRun, false).size && !roles(quoteRun, false).size && differ(roles(claimRun, true), roles(quoteRun, true)))) partySwaps += 1;
    }
    droppedRun(gap.quoteFrom, gap.quoteTo, gap.position, claimRun.some(token => token.content || FINITE_WORDS.has(token.word)));
    // "shall pay" restated as "paid" turns an order into an event.
    if (quoteRun.some(token => MODAL_WORDS.has(token.word)) && !claimRun.some(token => MODAL_WORDS.has(token.word)) && claimRun.some(token => token.content)) result.anchorable = false;
    for (const added of claimRun) {
      if (added.negator || NEUTRAL_WORDS.has(added.word) || SAFE_INSERTIONS.has(added.word) || COORDINATORS.has(added.word)) continue;
      if (quoteRun.some(removed => synonyms(added.word, removed.word) || prefixedNegationOf(added.word, removed.word) || prefixedNegationOf(removed.word, added.word))) continue;
      if (OBLIGATION_WORDS.has(added.word) && quoteRun.some(removed => OBLIGATION_WORDS.has(removed.word) || removed.word === 'liable')) continue;
      if (added.numeric || added.identifier || added.party || WEIGHTY_FUNCTION_WORDS.has(added.word) || OUTCOME_WORDS.has(added.word) || !added.content) { result.anchorable = false; continue; }
      unknownInsertions += 1;
    }
  }
  if (unknownInsertions > 2) result.anchorable = false;
  // "reduced by $300.00" restated as "reduced to $300.00": the word before an amount or a date says what it is.
  pairs.forEach(([claimIndex, quoteIndex], position) => {
    if (!claim.tokens[claimIndex]!.numeric) return;
    const stated = claim.tokens[claimIndex - 1]?.word ?? '';
    const sourced = quote.tokens[quoteIndex - 1]?.word ?? '';
    if (stated === sourced) return;
    if (DIRECTIONAL_WORDS.has(stated) && DIRECTIONAL_WORDS.has(sourced) && tight) violate('unmatched_number_or_provision');
    else if (DIRECTIONAL_WORDS.has(stated) || DIRECTIONAL_WORDS.has(sourced)) result.anchorable = false;
    // "is [reduced by] $200.00": the verb and its preposition are gone and nothing stands in their place, so the
    // change reads as the rent itself. "The reduction is $200.00" keeps the verb as a noun and is left alone.
    const previous = pairs[position - 1];
    if (!tight || !previous || previous[0] !== claimIndex - 1 || !claim.tokens[claimIndex]!.currency || !CHANGE_WORDS.has(sourced)) return;
    const removed = quote.tokens.slice(previous[1] + 1, quoteIndex).filter(token => token.content && !token.numeric);
    const restated = (root: string) => claim.tokens.some((token, index) => !ownClaim.has(index) && token.word.startsWith(root));
    if (removed.length && !removed.some(token => restated(token.word.slice(0, 5)))) violate('unmatched_number_or_provision');
  });
  if (edgeSourceNegations > 0 && edgeClaimNegations === 0) {
    // The source negation governs the kept words and the claim has nothing in its place.
    if (context.claimHasFreeNegator || block.moved) result.anchorable = false;
    else violate('possible_contradiction');
  } else if (edgeSourceNegations > 0 || edgeClaimNegations > 0) result.anchorable = false;
  // "to grant" restated as "granted": the same stem, but an order or a power has become a completed act.
  if (pairs.some(([claimIndex, quoteIndex]) => /ed$/.test(claim.tokens[claimIndex]!.word) && !/ed$/.test(quote.tokens[quoteIndex]!.word)
      && claim.tokens[claimIndex]!.norm === quote.tokens[quoteIndex]!.norm && !claim.tokens[claimIndex]!.numeric)) result.anchorable = false;
  // "provided by the landlord to the tenant" restated as "by the tenant to the landlord": each party left its place and
  // turned up in the other's.
  const crossed = partiesAdded.some((added, gap) => [...added].some(role => partiesDropped.some((droppedRoles, other) => other !== gap && droppedRoles.has(role))));
  if (tight) {
    // "X is entitled to a refund from Y" and "Y must refund X" swap the parties and the relation together.
    if ((partySwaps || crossed) && converseFlips) result.anchorable = false;
    else if (partySwaps || crossed || converseFlips) violate('possible_contradiction');
  }
  // "granted [in part]" and "liable [only for June]" narrow what the kept words say.
  if (/^[\s,]*(?:in\s+part|partially|only)\b/.test(between(quote, lastQuote, quote.tokens.length))) result.anchorable = false;
  // A fragment that carries an amount or a party into another clause can re-pair it ("reduced by" + "$10.00 per month").
  // A whole clause keeps its own subject and verb with it.
  if (!block.primary && pairs.some(([index]) => claim.tokens[index]!.numeric || claim.tokens[index]!.party)) {
    const clauseInQuote = (firstQuote === 0 || delimited(quote, firstQuote - 1, firstQuote) || COORDINATORS.has(quote.tokens[firstQuote - 1]!.word))
      && (lastQuote === lastQuoteToken || delimited(quote, lastQuote, lastQuote + 1));
    const clauseInClaim = (firstClaim === 0 || delimited(claim, firstClaim - 1, firstClaim) || COORDINATORS.has(claim.tokens[firstClaim - 1]!.word))
      && (lastClaim === claim.tokens.length - 1 || delimited(claim, lastClaim, lastClaim + 1) || COORDINATORS.has(claim.tokens[lastClaim + 1]!.word));
    if (!clauseInQuote || !clauseInClaim) result.anchorable = false;
  }

  // A claim built from the words inside "testified that ..." or "if ..." must keep that qualifier: either the source's
  // own marker is among the aligned words, or the claim supplies one that is not itself part of what was said.
  const found = frames(quote);
  const within = (index: number, frame: Frame) => quote.tokens[index]!.start >= frame.scopeStart && quote.tokens[index]!.start < frame.scopeEnd;
  const kept = (frame: Frame) => {
    const marker = (index: number) => quote.tokens[index]!.start < frame.markerEnd && quote.tokens[index]!.end > frame.markerStart;
    if (quote.tokens.some((token, index) => context.aligned.has(index) && marker(index) && (token.content || frame.kind === 'condition'))) return true;
    const scoped = new Set(pairs.filter(([, index]) => within(index, frame) && !marker(index)).map(([index]) => index));
    const restated = frame.kind === 'attribution' ? claimAttribution : quote.text.slice(frame.markerStart, frame.markerEnd) === 'without' ? claimProviso : claimCondition;
    return claim.tokens.some((token, index) => !scoped.has(index) && restated.test(token.word));
  };
  const alignedSource = pairs.filter(([, index]) => quote.tokens[index]!.content);
  for (const frame of found) {
    if (kept(frame)) continue;
    // "testified that he believes that ...": words still inside a reporting frame the claim kept stay attributed.
    // A condition is different: "testified that if A then B" restated as "testified that B" still loses it.
    const covering = frame.kind === 'attribution'
      ? found.filter(other => other !== frame && other.kind === 'attribution' && other.markerStart >= frame.scopeStart && kept(other)) : [];
    const open = (index: number) => within(index, frame)
      && !covering.some(other => quote.tokens[index]!.start >= other.markerStart && quote.tokens[index]!.start < other.scopeEnd);
    const exposed = alignedSource.filter(([, index]) => open(index)).length;
    // The claim must restate the qualified words, not merely share a term with them: most of what it took from this
    // sentence, or most of what the qualifier governs.
    const governed = quote.tokens.filter((token, index) => token.content && open(index)).length;
    if (exposed >= 2 && (exposed >= alignedSource.length / 2 || exposed >= governed / 2)) violate('qualifier_not_preserved');
  }
  return result;
}

/** One sentence of a quotation the claim cites, with the case numbers of the decision it comes from. */
export type ClaimQuoteSentence = { text: string; citations: readonly string[] };

/**
 * Builds a checker for the sentences of one claim from the individual sentences of every quotation it cites.
 * `split` cuts a claim sentence into one part per decision it names, and `align` classifies one part.
 */
export function createClaimAligner(quoteSentences: readonly ClaimQuoteSentence[]) {
  const every = quoteSentences
    .map(sentence => ({ ...tokenize(sentence.text), citations: new Set(sentence.citations.filter(Boolean).map(citation => citation.toUpperCase())) }))
    .filter(sentence => sentence.tokens.length > 0 && sentence.tokens.length <= MAX_TOKENS);
  const cited = new Set(every.flatMap(sentence => [...sentence.citations]));
  const classify = (claimSentence: string): ClaimAlignmentVerdict => {
    // Only a cited decision's own number is set aside. Any other case number is compared like the rest of the sentence.
    const lead = claimLead.exec(claimSentence);
    const named = lead?.[1]?.toUpperCase();
    const own = named ? every.filter(sentence => sentence.citations.has(named)) : [];
    const claim = tokenize(lead && own.length ? claimSentence.slice(lead[0].length) : claimSentence);
    const contentTotal = claim.tokens.filter(token => token.content).length;
    if (!every.length || contentTotal < 2 || claim.tokens.length > MAX_TOKENS) return { kind: 'free' };
    // "In T990202, ..." is read against that decision's quotations only. A sentence that follows another cited
    // decision's words and shares little with the named one credits a holding to the wrong case.
    const others = named && own.length ? every.filter(sentence => !sentence.citations.has(named)) : [];
    const quotes = own.length ? own : every;
    if (others.length && !claim.tokens.some(token => token.identifier && others.some(sentence => sentence.citations.has(token.word.toUpperCase())))) {
      // Word order is ignored here: "must refund the tenant $1,250.00" still follows "shall refund $1,250.00 to the tenant".
      const share = (sentences: Sentence[]) => {
        const norms = new Set(sentences.flatMap(sentence => sentence.tokens.map(token => token.norm)));
        return claim.tokens.filter(token => token.content && norms.has(token.norm)).length / contentTotal;
      };
      if (Math.max(...others.map(sentence => share([sentence]))) >= NEAR_VERBATIM && share(own) < 0.5) return { kind: 'violation', reason: 'claim_not_related_to_quotes' };
    }
    const covered = new Set<number>();
    const used = quotes.map(() => new Set<number>());
    const blocks: Block[] = [];
    const contentScore = (pairs: Array<[number, number]>) => pairs.filter(([index]) => claim.tokens[index]!.content).length;
    // The best-matching source sentence first, then whatever the claim still says against the rest.
    for (let round = 0; round < 4; round += 1) {
      const open: Array<[number, number]> = [];
      for (let index = 0, start = -1; index <= claim.tokens.length; index += 1) {
        const free = index < claim.tokens.length && !covered.has(index);
        if (free && start < 0) start = index;
        if (!free && start >= 0) { open.push([start, index - 1]); start = -1; }
      }
      let chosen: Block | undefined;
      let chosenScore = 0;
      let chosenLength = 0;
      for (const [from, to] of open) {
        const run = claim.tokens.slice(from, to + 1);
        if (run.filter(token => token.content).length < 2) continue;
        quotes.forEach((quote, quoteIndex) => {
          const available = quote.tokens.map((token, index) => used[quoteIndex]!.has(index) ? { ...token, norm: `\u0000${index}` } : token);
          const pairs = align(run, available).map(([left, right]) => [left + from, right] as [number, number]);
          const content = contentScore(pairs);
          // Two shared content words, or one when the rest of a short sentence lines up around it
          // ("the landlord informed the tenant" against "the tenant informed the landlord").
          if (content < 2 && !(content === 1 && pairs.length >= 4 && pairs.length * 5 >= run.length * 3)) return;
          const score = content * MAX_TOKENS + pairs.length;
          // Of two sentences that hold the same words, the shorter is the one the claim restates: a finding
          // rather than the testimony that repeats it with "testified that" in front.
          if (score > chosenScore || (score === chosenScore && quote.tokens.length < chosenLength)) {
            chosenScore = score;
            chosenLength = quote.tokens.length;
            chosen = { quote: quoteIndex, pairs, moved: blocks.some(block => block.quote === quoteIndex), primary: blocks.length === 0 };
          }
        });
      }
      const block = chosen as Block | undefined;
      if (!block) break;
      blocks.push(block);
      for (const [claimIndex, quoteIndex] of block.pairs) { covered.add(claimIndex); used[block.quote]!.add(quoteIndex); }
    }
    if (!blocks.length) return { kind: 'free' };
    const claimHasFreeNegator = claim.tokens.some((token, index) => token.negator && !covered.has(index));
    const edges = (block: Block) => {
      let leadFrom = block.pairs[0]![0];
      let tailTo = block.pairs.at(-1)![0];
      while (leadFrom > 0 && !covered.has(leadFrom - 1)) leadFrom -= 1;
      while (tailTo < claim.tokens.length - 1 && !covered.has(tailTo + 1)) tailTo += 1;
      return { leadFrom, tailTo };
    };
    const assessments = blocks.map(block => assessBlock(claim, quotes[block.quote]!, block, { aligned: used[block.quote]!, covered, claimHasFreeNegator, ...edges(block) }));
    const substituted = new Set(assessments.flatMap(assessment => assessment.substituted).filter(index => !covered.has(index)));
    const nearVerbatim = closeRestatement([...covered].filter(index => claim.tokens[index]!.content).length + substituted.size, contentTotal, covered.size, NEAR_VERBATIM);
    // A finding and a party's testimony often share their words. The claim is read against the finding when both fit.
    const unqualifiedElsewhere = (block: Block) => {
      const from = block.pairs[0]![0];
      const run = claim.tokens.slice(from, block.pairs.at(-1)![0] + 1);
      return quotes.some((quote, quoteIndex) => {
        if (quoteIndex === block.quote) return false;
        const pairs = align(run, quote.tokens).map(([left, right]) => [left + from, right] as [number, number]);
        if (contentScore(pairs) < Math.max(2, contentScore(block.pairs) - 1)) return false;
        return !assessBlock(claim, quote, { quote: quoteIndex, pairs, moved: false, primary: true },
          { aligned: new Set(pairs.map(([, index]) => index)), covered: new Set(pairs.map(([index]) => index)), claimHasFreeNegator, ...edges(block) }).violation;
      });
    };
    let anchorable = nearVerbatim;
    let violation: Violation | undefined;
    blocks.forEach((block, index) => {
      const assessment = assessments[index]!;
      anchorable &&= assessment.anchorable;
      if (!assessment.violation) return;
      if (assessment.violation.reason === 'qualifier_not_preserved') {
        if (unqualifiedElsewhere(block)) anchorable = false;
        else violation ??= assessment.violation;
      } else if (nearVerbatim) violation ??= assessment.violation; // Other edits only mean something in a close restatement.
    });
    if (violation) return violation;
    return anchorable ? { kind: 'anchored' } : { kind: 'free' };
  };
  /** "In T990201, ..., while in T990202 ...": each half is read against the decision it names. */
  const split = (claimSentence: string) => {
    const parts: string[] = [];
    let cursor = 0;
    let name = '';
    for (const match of claimSentence.matchAll(/[,;]?\s+(?:and|but|while|whereas)\s+in\s+([^\s,;:]+),?\s+/gi)) {
      if (!cited.has(match[1]!.toUpperCase())) continue;
      parts.push(`${name}${claimSentence.slice(cursor, match.index)}.`);
      cursor = match.index + match[0].length;
      name = `In ${match[1]}, `;
    }
    return [...parts, name + claimSentence.slice(cursor)];
  };
  return { split, align: classify };
}
