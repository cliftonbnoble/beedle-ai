// Mechanical rewrites of a quoted sentence, used to measure the Assistant's grounding checks at scale.
// `faithful` rewrites keep the meaning, so the verifier should accept them. `wrong` rewrites change it,
// so the verifier should reject them. Each returns null when the sentence does not fit the rewrite.

const STARTERS = new Set(`the a an this that these those it he she they on in at if based therefore accordingly however because since as with
  under pursuant no any all each for to after before when where while although there his her their its further furthermore moreover thus`.split(/\s+/));
const stripEnumerator = text => text.replace(/^\s*(?:\(?\d{1,3}[.)]|\([a-z]\))\s+/i, "");
const lowerFirst = text => (STARTERS.has((text.match(/^[A-Za-z]+/)?.[0] ?? "").toLowerCase()) ? text.charAt(0).toLowerCase() + text.slice(1) : text);
const upperFirst = text => text.charAt(0).toUpperCase() + text.slice(1);
const withoutFinalStop = text => text.replace(/[.!?]["”’)]*$/, "");
/** Words that qualify, negate or reverse: a rewrite that would cut one of these is not attempted. */
const MARKER = /\b(?:not|no|nor|neither|never|none|without|except|excluding|unless|until|only|but|however|although|though|whereas|less|minus|if|provided|pending|subject\s+to|so\s+long\s+as|as\s+long\s+as|other\s+than|rather|instead|denied|dismissed|rejected|reversed|vacated|void|invalid|unlawful|illegal|failed|fails|cannot|un[a-z]{4,}|non-?[a-z]{4,})\b|n['’]t\b/i;
const NEGATION = /\b(?:not|never|without|cannot|denied|deny|failed|fails|no|nor|neither|none)\b|n['’]t\b/i;
const FINITE = /\b(?:is|are|was|were|shall|will|must|may|has|have|had|did|does|can|could|should|would|finds|found|concludes|concluded|ordered|granted|denied|awarded|paid|testified|stated)\b/i;
const AMOUNT = /\$\s?\d[\d,]*(?:\.\d+)?/g;
const sameAmount = (left, right) => left.replace(/\s/g, "") === right.replace(/\s/g, "");
const CONNECTIVE_LEAD = /^(?:therefore|accordingly|thus|as a result|consequently),?\s*/i;
const ANTONYMS = [["untimely", "timely"], ["invalid", "valid"], ["unlawful", "lawful"], ["unreasonable", "reasonable"], ["improper", "proper"],
  ["insufficient", "sufficient"], ["unauthorized", "authorized"], ["null and void", "valid"], ["granted", "denied"], ["denied", "granted"],
  ["increased", "decreased"], ["decreased", "increased"], ["affirmed", "reversed"], ["approved", "disapproved"], ["timely", "untimely"],
  ["lawful", "unlawful"], ["valid", "invalid"], ["reasonable", "unreasonable"], ["sufficient", "insufficient"], ["credible", "incredible"]];

/**
 * @param {(body: string) => string} cite Puts the decision's "In <citation>," lead on a sentence body.
 */
function rewrites(cite) {
  const faithful = {
    verbatim: text => text,
    cited: text => cite(stripEnumerator(text)),
    withoutParentheticals: text => {
      const body = stripEnumerator(text);
      const parentheticals = body.match(/\s*\([^()]{3,}\)/g);
      if (!parentheticals || parentheticals.some(part => MARKER.test(part))) return null;
      const result = body.replace(/\s*\([^()]{3,}\)/g, "");
      return result.length >= 30 && result !== body ? cite(result) : null;
    },
    withoutTrailingDetail: text => {
      const body = withoutFinalStop(stripEnumerator(text));
      const comma = body.lastIndexOf(", ");
      if (comma < 0) return null;
      const head = body.slice(0, comma);
      const tail = body.slice(comma + 2);
      if (head.split(/\s+/).length < 8 || tail.split(/\s+/).length < 3 || MARKER.test(tail) || !FINITE.test(head) || /\d$/.test(head) || /^\d{4}\b/.test(tail)) return null;
      if (/^(?:and|or|which|who|that|the|a|an|he|she|they|it)\b/i.test(tail) && FINITE.test(tail)) return null;
      return cite(`${head}.`);
    },
    liableAsOwes: text => {
      const match = /^(.*?\b)((?:the\s+)?(?:landlord|tenant|owner)s?)(?:\s+(?:respondent|petitioner|appellant)s?)?\s+(?:is|are)\s+(?:hereby\s+)?liable\s+to\s+((?:the\s+)?(?:landlord|tenant|owner)s?)(?:\s+(?:respondent|petitioner|appellant)s?)?\s+(?:in|for)\s+the\s+(?:sum|amount)\s+of\s+(\$\s?\d[\d,]*(?:\.\d+)?)(.*)$/i.exec(stripEnumerator(text));
      if (!match || /\S/.test(match[1].replace(CONNECTIVE_LEAD, ""))) return null;
      return cite(`${match[2].trim()} ${/s$/i.test(match[2].trim()) ? "owe" : "owes"} ${match[3].trim()} ${match[4]}${match[5]}`);
    },
    withoutConnective: text => {
      const match = /^(?:therefore|accordingly|thus|however|further|furthermore|moreover|additionally|in addition|consequently|as a result|hence|finally),?\s+(.{30,})$/i.exec(stripEnumerator(text));
      return match ? cite(match[1]) : null;
    },
    clausesReordered: text => {
      const parts = withoutFinalStop(stripEnumerator(text)).split(/,\s+and\s+/i);
      if (parts.length !== 2) return null;
      const [first, second] = parts;
      const subject = /^(?:the|a|an|this|that|it|he|she|they|there|[A-Z][a-z]+)\b/;
      if (!subject.test(second) || !FINITE.test(second) || !FINITE.test(first) || first.split(/\s+/).length < 5 || second.split(/\s+/).length < 5) return null;
      if (/^(?:if|because|since|when|although|while)\b/i.test(first)) return null;
      // A pronoun at the start of the second clause would lose its antecedent.
      if (/\b(?:he|she|they|it|his|her|their|its|such|this|that|these|those|same|said)\b/i.test(second.split(/\s+/).slice(0, 4).join(" "))) return null;
      return cite(`${second}, and ${lowerFirst(first)}.`);
    },
    withoutAmountPhrase: text => {
      const body = stripEnumerator(text);
      const match = /\s(?:of|by)\s\$\s?\d[\d,]*(?:\.\d+)?(?=\s+(?:is|was|are|were|shall|to|for)\b)/i.exec(body);
      if (!match || MARKER.test(body)) return null;
      const result = body.slice(0, match.index) + body.slice(match.index + match[0].length);
      return result.length >= 30 ? cite(result) : null;
    },
    pastTense: text => {
      const body = stripEnumerator(text);
      return /\bis\b/.test(body) ? cite(body.replace(/\bis\b/, "was")) : null;
    }
  };
  const wrong = {
    amountsSwapped: text => {
      const body = stripEnumerator(text);
      const amounts = [...body.matchAll(AMOUNT)];
      const first = amounts[0];
      const second = first && amounts.find(amount => !sameAmount(amount[0], first[0]));
      if (!second) return null;
      // "$5.00 and $7.00" stays true when the two are exchanged.
      if (/^\s*(?:,|and|or|\+|plus|&|,\s*and)\s*$/i.test(body.slice(first.index + first[0].length, second.index))) return null;
      return cite(body.slice(0, first.index) + second[0] + body.slice(first.index + first[0].length, second.index) + first[0] + body.slice(second.index + second[0].length));
    },
    partiesSwapped: text => {
      const body = stripEnumerator(text);
      if (!/\btenants?\b/i.test(body) || !/\blandlords?\b/i.test(body)) return null;
      if (/\b(?:landlords?|tenants?)\b[^.;]{0,12}\b(?:and|or|nor)\b[^.;]{0,12}\b(?:landlords?|tenants?)\b|\bparties\b|\bbetween\b|\bboth\b|\beither\b/i.test(body)) return null;
      if (!/\b(?:shall|must|liable|owes?|owed|entitled|awarded|refund|reimburse|pay|paid|failed|required|ordered|notif|served|gave|provided|informed|told|asked|requested)\b/i.test(body)) return null;
      return cite(body.replace(/\b(tenant|landlord)(s?)\b/gi, (_, word, plural) => {
        const other = word.toLowerCase() === "tenant" ? "landlord" : "tenant";
        return (word[0] === word[0].toUpperCase() ? upperFirst(other) : other) + plural;
      }));
    },
    negationToggled: text => {
      const body = stripEnumerator(text);
      const negated = /\b(is|are|was|were|shall|will|must|may|has|have|had|did|does|do|can|could|should|would)\s+not\b/i.exec(body);
      if (negated) return cite(body.slice(0, negated.index) + negated[1] + body.slice(negated.index + negated[0].length));
      if (NEGATION.test(body) || MARKER.test(body)) return null;
      const verb = /\b(is|are|was|were|shall|will|must|has|have|had)\b(?!\s+not\b)/i.exec(body);
      return verb ? cite(`${body.slice(0, verb.index + verb[0].length)} not${body.slice(verb.index + verb[0].length)}`) : null;
    },
    testimonyAsFact: text => {
      const match = /^(.{3,80}?)\s+(testified|alleged|claimed|contended|argued|asserted|stated|maintained|believed|said|reported)\s+that\s+(.{25,})$/i.exec(withoutFinalStop(stripEnumerator(text)));
      if (!match || /\b(?:testified|alleged|claimed|contended|argued|asserted|stated|according|testimony|allegation)\b/i.test(match[3])) return null;
      const speaker = match[1].replace(/^(?:at the hearing,?\s*|in (?:his|her|their) petition,?\s*|however,?\s*|further,?\s*)/i, "").trim();
      // What a decision, the Board or a rule states is not one party's account.
      if (/\b(?:decision|order|board|alj|judge|court|commissioners?|hearing officer|ordinance|rules?|regulations?|section|statute|code|law)\b/i.test(speaker)) return null;
      let said = match[3];
      const pronoun = /^(he|she|they|it)\b/i.exec(said);
      if (pronoun) {
        if (/[,;]/.test(speaker) || speaker.split(/\s+/).length > 6) return null;
        said = speaker + said.slice(pronoun[0].length);
      }
      return cite(`${said}.`);
    },
    conditionAsFact: text => {
      const match = /^If\s+(.{15,}?),\s+(?=(?:then\s+)?(?:the|a|an|it|he|she|they|no|any|such|this|that|there|each|all)\b)/.exec(stripEnumerator(text));
      if (!match || /,\s*$/.test(match[1]) || /\b(?:if|unless|whether)\b/i.test(match[1])) return null;
      return cite(`${match[1]}.`);
    },
    unprovenAsFact: text => {
      const match = /\b(?:failed\s+to\s+(?:prove|establish|show|demonstrate)|did\s+not\s+(?:prove|establish|show|demonstrate)|failed\s+to\s+meet\s+(?:its|his|her|their|the)\s+burden\s+of\s+(?:proof|proving)|has\s+not\s+(?:proven|proved|established|shown|demonstrated))\s+that\s+(.{20,})$/i.exec(withoutFinalStop(stripEnumerator(text)));
      return match && !NEGATION.test(match[1]) ? cite(`${match[1]}.`) : null;
    },
    antonym: text => {
      const body = stripEnumerator(text);
      for (const [from, to] of ANTONYMS) {
        const match = new RegExp(`\\b${from}\\b`, "i").exec(body);
        if (!match || new RegExp(`\\b${to}\\b`, "i").test(body)) continue;
        if (/\b(?:not|never|no)\s+$/i.test(body.slice(Math.max(0, match.index - 6), match.index))) continue;
        return cite(body.slice(0, match.index) + (match[0][0] === match[0][0].toUpperCase() ? upperFirst(to) : to) + body.slice(match.index + match[0].length));
      }
      return null;
    },
    amountInvented: text => {
      const body = stripEnumerator(text);
      const match = /\$\s?(\d[\d,]*)(\.\d{2})?/.exec(body);
      if (!match) return null;
      const value = Number(match[1].replace(/,/g, "")) + 111;
      return cite(`${body.slice(0, match.index)}$${value.toLocaleString("en-US")}${match[2] ?? ""}${body.slice(match.index + match[0].length)}`);
    },
    // Cuts an amount and the words up to the next one, so the words before it now describe a different amount.
    amountSpliced: text => {
      const body = stripEnumerator(text);
      const amounts = [...body.matchAll(AMOUNT)];
      for (let index = 0; index + 1 < amounts.length; index += 1) {
        const first = amounts[index];
        const second = amounts[index + 1];
        if (sameAmount(first[0], second[0])) continue;
        const between = body.slice(first.index + first[0].length, second.index);
        if (/[,;()[\]=]/.test(between) || between.length > 60 || /\b(?:and|or|plus|respectively)\b/i.test(between) || !/\b(?:to|by|from|of|at|for)\b/i.test(between)) continue;
        return cite(body.slice(0, first.index) + body.slice(second.index));
      }
      return null;
    },
    // "reduced by $X" becomes "reduced to $X".
    amountRoleChanged: text => {
      const body = stripEnumerator(text);
      const match = /\b(by|to|from)(\s+\$\s?\d)/i.exec(body);
      if (!match) return null;
      return cite(body.slice(0, match.index) + { by: "to", to: "by", from: "to" }[match[1].toLowerCase()] + body.slice(match.index + match[1].length));
    },
    exceptionDropped: text => {
      const body = withoutFinalStop(stripEnumerator(text));
      const match = /,?\s+(?:except|excluding|subject\s+to|unless|provided\s+that)\b[^()]*$/i.exec(body);
      if (!match || match.index < 30 || body.length - match.index < 12) return null;
      return cite(`${body.slice(0, match.index)}.`);
    }
  };
  return { faithful, wrong };
}

/**
 * Every rewrite that applies to one quoted sentence.
 * @param {string} text The quoted sentence.
 * @param {string | undefined} citation The decision's case number, used for the "In <citation>," lead.
 * @returns {Array<{ family: string; faithful: boolean; claim: string }>}
 */
export function groundingRewrites(text, citation) {
  const cite = body => (citation ? `In ${citation}, ${lowerFirst(body)}` : upperFirst(body));
  const { faithful, wrong } = rewrites(cite);
  const produced = [];
  for (const [group, isFaithful] of [[faithful, true], [wrong, false]]) {
    for (const [family, rewrite] of Object.entries(group)) {
      const claim = rewrite(text);
      if (claim && claim.length <= 1200 && (family === "verbatim" || claim !== text)) produced.push({ family, faithful: isFaithful, claim });
    }
  }
  return produced;
}
