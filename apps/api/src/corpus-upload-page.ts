import { corpusUploadBudget } from './services/corpus-upload-budget';

// Delivered to the browser inside the nonce-bound script element.
const uploadClient = String.raw`function(uploadEnabled, maxBytes, approvalsEnabled) {
    const form = document.querySelector('#upload-form');
    const fileInput = document.querySelector('#decision-file');
    const submit = document.querySelector('#submit-upload');
    const notice = document.querySelector('#notice');
    const receiptLink = document.querySelector('#receipt-link');
    const review = document.querySelector('#review');
    let operation;

    function item(id) { return document.getElementById(id); }
    function status(message, failed = false) {
        notice.textContent = message;
        notice.dataset.failed = String(failed);
    }
    function fetchLocal(path, options = {}) {
        return fetch(path, { ...options, redirect: 'error', credentials: 'same-origin', cache: 'no-store' });
    }
    function openReceipt(requestId) {
        receiptLink.href = '/ingest/review/' + requestId;
        receiptLink.hidden = false;
    }
    function addText(parent, tag, text) {
        const element = document.createElement(tag);
        element.textContent = text;
        parent.append(element);
    }

    function showApprovalControls(draft) {
        if (!approvalsEnabled) return;
        const approval = item('approve-draft');
        const confirm = item('confirm-review');
        const preview = item('preview-publication');
        const exportLink = item('publication-packet');
        const reviewStatus = item('approval-status');
        const path = '/ingest/requests/' + draft.requestId;
        item('approval-panel').hidden = false;
        item('review-index-codes').textContent = draft.references.indexCodes.join(', ') || 'Missing';
        item('review-rules').textContent = draft.references.rules.join(', ') || 'Missing';
        item('review-ordinance').textContent = draft.references.ordinance.join(', ') || 'Missing';
        confirm.disabled = !draft.eligibleForApproval;
        if (!draft.eligibleForApproval) {
            reviewStatus.textContent = 'Approval needs a readable draft and all three reference groups.';
        }
        const confirmation = () => ({ method: 'POST', headers: {'content-type': 'application/json', 'X-Beedle-Review': '1'},
            body: JSON.stringify({ reviewSha256: draft.reviewSha256, confirm: true }) });
        function approved() {
            reviewStatus.textContent = 'Review approval saved. This draft remains private.';
            confirm.closest('label').hidden = true;
            approval.hidden = true;
            exportLink.href = path + '/publication-packet';
            exportLink.hidden = false;
            preview.hidden = !draft.publicationPreviewAvailable;
        }
        if (draft.approval) approved();
        confirm.addEventListener('change', () => { approval.disabled = !confirm.checked; });
        approval.addEventListener('click', async () => {
            if (!confirm.checked || !draft.eligibleForApproval) return;
            approval.disabled = true;
            reviewStatus.textContent = 'Saving review approval…';
            try {
                const response = await fetchLocal(path + '/approval', confirmation());
                const result = await response.json();
                if (!response.ok || result.reviewSha256 !== draft.reviewSha256 || !result.approval)
                    throw new Error(result.error || 'Approval could not be verified. Reload to check its status.');
                approved();
            } catch (error) {
                reviewStatus.textContent = error.message || 'Reload to check whether your approval was saved.';
                approval.disabled = !confirm.checked;
            }
        });
        preview.addEventListener('click', async () => {
            preview.disabled = true;
            reviewStatus.textContent = 'Preparing the isolated candidate and checking private search…';
            try {
                const response = await fetchLocal(path + '/publication-preview', confirmation());
                const result = await response.json();
                if (response.status === 422 && Array.isArray(result.blockers)) {
                    reviewStatus.textContent = 'Candidate is blocked. ' + result.blockers.join(' ');
                    return;
                }
                if (!response.ok || result.state !== 'private_candidate_verified' || result.reviewSha256 !== draft.reviewSha256)
                    throw new Error(result.error || 'Private publication preview could not be verified.');
                reviewStatus.textContent = 'Private candidate passed approval and search checks. Public search is unchanged.';
            } catch (error) {
                reviewStatus.textContent = error.message || 'Private publication preview could not be verified.';
            } finally {
                preview.disabled = false;
            }
        });
    }

    async function showReview(requestId) {
        status('Loading the private draft…');
        try {
            const response = await fetchLocal('/ingest/requests/' + requestId + '/draft');
            if (response.status === 409) {
                const pending = await response.json();
                status(pending.state === 'processing' ? 'This upload is still processing. Refresh to check again.'
                    : 'The upload has no completed draft. Use the original upload tab to check or retry it.', true);
                return;
            }
            if (response.status === 404) { status('No draft exists for this receipt.', true); return; }
            if (!response.ok) throw new Error('The draft is unavailable. Refresh to try again.');
            const draft = await response.json();
            if (draft.requestId !== requestId || draft.publication !== 'private_draft')
                throw new Error('The draft identity could not be verified.');

            item('draft-title').textContent = draft.title;
            item('draft-metadata').textContent = [draft.citation, draft.jurisdiction, draft.decisionDate].filter(Boolean).join(' · ');
            item('original-filename').textContent = draft.original.filename;
            item('original-text').textContent = draft.original.text ?? 'A text preview is unavailable for this file. Download the original to review it.';
            const download = document.querySelector('#download-original');
            download.href = '/ingest/requests/' + requestId + '/source';
            download.download = draft.original.filename;
            const extracted = item('extracted-text');
            if (draft.extractionStatus === 'needs_review' || !draft.sections.length) {
                addText(extracted, 'p', 'No extracted draft is available. Review the original file.');
            } else {
                for (const section of draft.sections) {
                    addText(extracted, 'h3', section.heading);
                    addText(extracted, 'p', section.text);
                }
            }
            if (draft.warnings.length) {
                item('extraction-warnings').hidden = false;
                for (const warning of draft.warnings) addText(item('warning-items'), 'li', warning);
            }
            showApprovalControls(draft);
            review.hidden = false;
            document.title = 'Review private draft · Beedle';
            status('');
            item('draft-title').focus();
        } catch (error) {
            status(error instanceof Error && error.message !== 'Failed to fetch' ? error.message
                : 'The draft could not be loaded. Refresh and sign in again if prompted.', true);
        }
    }

    const draftId = /^\/ingest\/review\/([a-f0-9]{64})$/.exec(location.pathname)?.[1];
    if (draftId) { void showReview(draftId); return; }
    item('upload').hidden = false;
    if (!uploadEnabled) {
        status('Uploads are paused.', true);
        return;
    }
    submit.disabled = false;
    form.addEventListener('submit', async event => {
        event.preventDefault();
        if (submit.disabled) return;
        const file = fileInput.files?.[0];
        if (!file || !/\.(?:docx|md|markdown)$/i.test(file.name)) {
            status('Choose a Word (.docx) or Markdown file.', true);
            return;
        }
        if (file.size === 0 || file.size > maxBytes) {
            status('Choose a non-empty file of 512 KiB or less.', true);
            return;
        }
        submit.disabled = true;
        submit.textContent = 'Uploading…';
        status('Saving your file and extracting a private draft…');
        try {
            if (!operation) {
                const allocation = await fetchLocal('/ingest/upload-key');
                if (!allocation.ok) throw new Error('An upload slot is unavailable. Try again shortly.');
                const next = await allocation.json();
                if (!/^[a-f0-9]{64}$/.test(next.requestId ?? '') || typeof next.key !== 'string')
                    throw new Error('The upload slot could not be verified.');
                operation = { key: next.key, requestId: next.requestId };
            }
            const { key, requestId } = operation;
            const response = await fetchLocal('/ingest/decision-upload', { method: 'POST', body: new FormData(form),
                headers: { 'X-Beedle-Upload': '1', 'Idempotency-Key': key } });
            const result = await response.json();
            if (response.status === 201 && result.ingestionRequestId === requestId && result.searchable === false) {
                location.assign('/ingest/review/' + requestId);
                return;
            }
            if (response.status === 202 && result.requestId === requestId) {
                openReceipt(requestId);
                status('The upload is still processing. Open its receipt to check for a completed draft.');
                return;
            }
            if ([400, 413, 415, 422].includes(response.status)) {
                status(typeof result.error === 'string' ? result.error : 'The file or upload details were rejected.', true);
                return;
            }
            if (response.status === 429) throw new Error('The upload shard is busy. Keep this tab open and retry shortly.');
            if (response.status === 409) throw new Error('The upload details changed. Check the existing receipt before starting a new upload.');
            throw new Error('The upload did not return a verified receipt. Check its status before starting a new upload.');
        } catch (error) {
            if (operation) openReceipt(operation.requestId);
            status(error instanceof Error && error.message !== 'Failed to fetch' ? error.message
                : 'The connection was interrupted. Check the receipt before starting a new upload.', true);
        } finally {
            submit.disabled = false;
            submit.textContent = 'Upload private draft';
        }
    });
}`;

const pageStyles = `
    :root{font:16px/1.55 system-ui,sans-serif;color:#172b35;background:#f1f4f4;color-scheme:light}
    *{box-sizing:border-box}[hidden]{display:none!important}
    body{margin:0}header{border-bottom:1px solid #d6e0e1;background:#fff}
    nav,main{width:min(100% - 2rem,78rem);margin-inline:auto}nav{display:flex;justify-content:space-between;align-items:center;gap:1rem;padding:1rem 0}
    nav a{font-weight:700}a{color:#165f64;text-underline-offset:.23em}main{padding:clamp(1.5rem,5vw,3rem) 0 4rem}
    h1{font:650 clamp(1.9rem,4.5vw,3rem)/1.1 Georgia,serif;margin:.6rem 0 .65rem;letter-spacing:-.025em;overflow-wrap:anywhere}
    h2{font-size:1.12rem;margin:0}p{margin:0 0 1rem}.subtle{color:#465c65}
    .badge{border:1px solid #b7d9cf;border-radius:4rem;color:#195347;background:#e8f5ef;padding:.2rem .55rem;font-size:.84rem;font-weight:650}
    .card{background:white;border:1px solid #d6e0e1;border-radius:.85rem;padding:clamp(1rem,3vw,1.6rem)}
    .upload{max-width:42rem}.upload form{margin-top:1.35rem;display:grid;gap:1.05rem}.fields{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:1rem}
    label{display:grid;gap:.35rem;font-weight:650}input{max-width:100%;min-width:0;background:#fff;border:1px solid #8c9fa6;border-radius:.4rem;padding:.55rem .65rem;color:inherit;font:inherit}
    input[type=file]{padding:.65rem;font-size:.95rem}button{justify-self:start;border:0;border-radius:.45rem;background:#12575b;color:#fff;font:700 1rem system-ui,sans-serif;padding:.75rem 1rem;cursor:pointer}
    button:disabled{background:#647980;cursor:default}:focus-visible{outline:3px solid #9c4806;outline-offset:3px}
    #notice:not(:empty){margin:1rem 0;color:#124846}#notice[data-failed=true]{color:#8e2e20}
    .panes{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:1rem;margin-top:1.4rem}.paper{padding:0;min-width:0}
    .paper-header{padding:.9rem 1.15rem;border-bottom:1px solid #d6e0e1;display:flex;justify-content:space-between;align-items:start;gap:.65rem;flex-wrap:wrap}
    .paper-content{height:clamp(22rem,62vh,54rem);overflow:auto;overscroll-behavior:contain;padding:1.25rem 1.15rem;overflow-wrap:anywhere}
    .paper-content h3{font:700 1.15rem Georgia,serif;margin:0 0 .4rem}.paper-content p{white-space:pre-wrap}.paper-content p + h3{margin-top:1.5rem}
    pre{font:inherit;white-space:pre-wrap;overflow-wrap:anywhere;margin:0}small{color:#465c65;overflow-wrap:anywhere}
    details{margin:1rem 0;padding:.65rem .85rem;background:#fff7e6;border:1px solid #e2cda5;border-radius:.45rem}summary{cursor:pointer}
    #approval-panel{margin-top:1.2rem}#approval-panel dl{display:grid;grid-template-columns:max-content 1fr;gap:.25rem .9rem}dt{font-weight:700}dd{margin:0;overflow-wrap:anywhere}
    .confirmation{display:flex;align-items:start;gap:.55rem;margin:1rem 0}.confirmation input{margin-top:.35rem}.approval-actions{display:flex;align-items:center;gap:.9rem;flex-wrap:wrap}
    @media(max-width:44rem){.panes,.fields{grid-template-columns:1fr}.paper-content{height:23rem}nav{font-size:.9rem}}
`;

export function corpusUploadPage(enabled: boolean, approvalsEnabled = false): Response {
    const nonce = crypto.randomUUID();
    return new Response(`<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Private document intake · Beedle</title><style nonce="${nonce}">${pageStyles}</style></head>
<body><header><nav aria-label="Private intake"><a href="/ingest/upload">Beedle · Private intake</a><a href="/ingest/upload">Upload a document</a></nav></header>
<main><noscript><p>Turn on JavaScript to use private document intake.</p></noscript>
<section id="upload" class="card upload" hidden aria-labelledby="upload-title">
    <h1 id="upload-title">Upload a decision</h1><p class="subtle">Upload a file to compare the original with its extracted draft. The draft stays private until a separate publication is approved.</p>
    <form id="upload-form" method="post">
        <label>Original document<input type="file" id="decision-file" name="file" accept=".docx,.md,.markdown" required aria-describedby="file-limit"></label>
        <small id="file-limit">Word (.docx) or Markdown, up to 512 KiB.</small>
        <label>Decision title<input name="title" maxlength="1000" required></label>
        <div class="fields"><label>Citation or case number<input name="citation" maxlength="200" required></label>
        <label>Jurisdiction<input name="jurisdiction" maxlength="200" required></label></div>
        <label>Decision date (optional)<input type="date" name="decisionDate"></label>
        <button id="submit-upload" type="submit" disabled>Upload private draft</button>
    </form>
</section>
<p id="notice" role="status" aria-live="polite"></p><a id="receipt-link" hidden>Check upload receipt</a>
<section id="review" aria-labelledby="draft-title" hidden>
    <span class="badge">Private draft</span><h1 id="draft-title" tabindex="-1"></h1><p class="subtle" id="draft-metadata"></p>
    <details id="extraction-warnings" hidden><summary>Extraction notes</summary><ul id="warning-items"></ul></details>
    <div class="panes">
        <section class="card paper" aria-labelledby="original-heading"><div class="paper-header"><div><h2 id="original-heading">Original text</h2><small id="original-filename"></small></div><a id="download-original" download>Download original</a></div>
        <div class="paper-content" tabindex="0" aria-label="Original text preview"><pre id="original-text"></pre></div></section>
        <section class="card paper" aria-labelledby="extracted-heading"><div class="paper-header"><h2 id="extracted-heading">Extracted draft</h2></div>
        <div id="extracted-text" class="paper-content" tabindex="0" aria-label="Extracted draft text"></div></section>
    </div>
    <section id="approval-panel" class="card" aria-labelledby="approval-title" hidden>
        <h2 id="approval-title">Review approval</h2>
        <dl><dt>Index codes</dt><dd id="review-index-codes"></dd><dt>Rules</dt><dd id="review-rules"></dd>
        <dt>Ordinances</dt><dd id="review-ordinance"></dd></dl>
        <label class="confirmation"><input type="checkbox" id="confirm-review">I compared the draft with the original and confirmed these references.</label>
        <div class="approval-actions"><button id="approve-draft" type="button" disabled>Approve reviewed draft</button>
            <a id="publication-packet" download hidden>Download approved release packet</a>
            <button id="preview-publication" type="button" hidden>Test private publication</button></div>
        <p id="approval-status" role="status" aria-live="polite"></p>
    </section>
</section></main>
<script nonce="${nonce}">(${uploadClient})(${enabled}, ${corpusUploadBudget.sourceBytes}, ${approvalsEnabled})</script></body></html>`, {
        headers: {
            'content-type': 'text/html; charset=utf-8',
            'cache-control': 'private, no-store',
            'content-security-policy': `default-src 'none'; script-src 'nonce-${nonce}'; style-src 'nonce-${nonce}'; connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'`,
            'referrer-policy': 'no-referrer',
            'x-content-type-options': 'nosniff',
            'x-robots-tag': 'noindex, nofollow',
        }
    });
}
