import { corpusUploadBudget } from './services/corpus-upload-budget';
import { corpusUploadBatchClient } from './corpus-upload-batch-client';

// Delivered to the browser inside the nonce-bound script element.
const uploadClient = String.raw`function(uploadEnabled, maxBytes, approvalsEnabled, startBatch) {
    const notice = document.querySelector('#notice');
    const review = document.querySelector('#review');

    function item(id) { return document.getElementById(id); }
    function status(message, failed = false) {
        notice.textContent = message;
        notice.dataset.failed = String(failed);
    }
    function fetchLocal(path, options = {}) {
        return fetch(path, { ...options, redirect: 'error', credentials: 'same-origin', cache: 'no-store' });
    }
    async function readJsonSafe(response) {
        try { return await response.json(); } catch { return {}; }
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
                const result = await readJsonSafe(response);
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
                const result = await readJsonSafe(response);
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
                const pending = await readJsonSafe(response);
                status(pending.state === 'processing' ? 'This upload is still processing. Refresh to check again.'
                    : 'The upload has no completed draft. Use the original upload tab to check or retry it.', true);
                return;
            }
            if (response.status === 404) { status('No draft exists for this receipt.', true); return; }
            if (!response.ok) throw new Error('The draft is unavailable. Refresh to try again.');
            const draft = await readJsonSafe(response);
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
        item('upload-form').hidden = true;
        status('Uploads are paused.', true);
        return;
    }
    startBatch(maxBytes, fetchLocal, status);
}`;

const pageStyles = `
    :root{font:16px/1.55 ui-sans-serif,system-ui,-apple-system,BlinkMacSystemFont,"Segoe UI",Arial,sans-serif;color:#182033;background:#f6f4ee;color-scheme:light}
    *{box-sizing:border-box}[hidden]{display:none!important}
    body{margin:0;min-height:100vh;background:#f6f4ee}
    header{background:#121a2f}
    nav,main{width:min(100% - 2.5rem,78rem);margin-inline:auto}
    nav{display:flex;justify-content:space-between;align-items:center;gap:1rem;padding:.95rem 0}
    nav a{font-weight:700;color:rgba(255,255,255,.92);text-decoration:none;padding:.4rem .75rem;border-radius:10px;transition:background .15s ease}
    nav a:hover{background:rgba(255,255,255,.12);color:#fff}
    a{color:#2b3f8f;text-underline-offset:.23em}
    main{padding:clamp(1.75rem,4.5vw,3rem) 0 4.5rem}
    h1{font-size:clamp(1.85rem,4vw,2.65rem);font-weight:800;line-height:1.1;margin:.35rem 0 .65rem;letter-spacing:-.03em;color:#182033;overflow-wrap:anywhere}
    h2{font-size:1.08rem;font-weight:700;margin:0;color:#182033}
    p{margin:0 0 1rem;line-height:1.6}.subtle{color:#5b6478}
    .badge{display:inline-flex;align-items:center;border:1px solid rgba(31,138,91,.24);border-radius:999px;color:#17643f;background:rgba(31,138,91,.09);padding:.26rem .72rem;font-size:.78rem;font-weight:700;letter-spacing:.03em;text-transform:uppercase}
    .card{background:#fffefb;border:1px solid rgba(24,32,51,.09);border-radius:14px;padding:clamp(1.35rem,3vw,2rem)}
    .upload{max-width:64rem}.upload form{margin-top:1.5rem;display:grid;gap:1.25rem}
    .upload-list{display:grid;gap:1rem;list-style:none;padding:0;margin:0}
    .upload-list{gap:0;border-top:1px solid rgba(24,32,51,.16)}
    .upload-list li{border-bottom:1px solid rgba(24,32,51,.16);padding:.75rem 0;overflow-wrap:anywhere;display:grid;gap:.5rem}
    .upload-row-head{display:flex;align-items:baseline;justify-content:space-between;gap:.25rem 1rem;flex-wrap:wrap}
    .upload-list li h2{font-size:.95rem;color:#1e3275}
    .upload-row-status{display:flex;align-items:center;gap:.4rem .9rem;flex-wrap:wrap}
    .upload-row-status .upload-state{font-size:.84rem}
    .upload-row-status .upload-actions button,.upload-row-status .upload-actions a{padding:.3rem .7rem}
    .upload-details{display:grid;gap:.6rem;grid-template-columns:minmax(0,2fr) minmax(0,1fr) minmax(0,1.3fr) 10rem;margin:0}
    .upload-field{font-size:.78rem;gap:.25rem}
    .upload-field input{padding:.45rem .6rem;border-radius:8px;font-size:.92rem}
    .file-picker{display:flex;align-items:center;gap:.9rem;flex-wrap:wrap}
    .file-picker__button{display:inline-flex;align-items:center;min-height:2.75rem;padding:.6rem 1rem;border:1px solid rgba(24,32,51,.5);border-radius:10px;background:#fff;color:#182033;font-size:.95rem;font-weight:700;cursor:pointer}
    .file-picker__button:hover{background:rgba(43,63,143,.06)}
    .file-picker__button:focus-within{outline:3px solid #3e63dd;outline-offset:3px}
    .file-picker__input{position:absolute;width:1px;height:1px;padding:0;margin:-1px;overflow:hidden;clip:rect(0,0,0,0);white-space:nowrap;border:0}
    .file-picker__summary{color:#3d475c;font-size:.92rem;font-weight:600}
    .upload-actions{display:flex;gap:.75rem;align-items:center;flex-wrap:wrap}
    .upload-actions button{font-size:.85rem;padding:.46rem .85rem;border-radius:10px;background:rgba(24,32,51,.06);color:#182033;border:1px solid rgba(24,32,51,.12);box-shadow:none}
    .upload-actions button:hover:not(:disabled){background:rgba(43,63,143,.1);border-color:rgba(43,63,143,.24);color:#1e3275}
    .upload-actions a{font-size:.88rem;font-weight:700;padding:.46rem .9rem;border-radius:10px;background:#2b3f8f;color:#fff;text-decoration:none}
    .upload-state{margin:0;color:#5b6478;font-size:.9rem}
    label{display:grid;gap:.4rem;font-size:.88rem;font-weight:650;color:#3d475c}
    input{max-width:100%;min-width:0;background:#fff;border:1px solid rgba(24,32,51,.5);border-radius:11px;padding:.65rem .8rem;color:#182033;font:inherit;transition:border-color .15s ease,box-shadow .15s ease}
    input:focus{border-color:#3e63dd;box-shadow:0 0 0 3px rgba(62,99,221,.16)}
    input:focus:not(:focus-visible){outline:none}
    input[type=file]{padding:1.1rem 1rem;font-size:.95rem;border:2px dashed rgba(43,63,143,.24);border-radius:16px;background:rgba(43,63,143,.03);cursor:pointer}
    input[type=file]:hover{border-color:rgba(62,99,221,.45);background:rgba(43,63,143,.05)}
    button{justify-self:start;border:0;border-radius:12px;background:#2b3f8f;color:#fff;font:inherit;font-size:.96rem;font-weight:700;padding:.78rem 1.25rem;cursor:pointer;transition:transform .14s ease,box-shadow .14s ease,opacity .14s ease}
    button:hover:not(:disabled){background:#1e3275}
    button:disabled{background:#9aa3b5;box-shadow:none;cursor:default;opacity:.75}
    :focus-visible{outline:3px solid #3e63dd;outline-offset:3px}
    #notice:not(:empty){margin:1.1rem 0;padding:.85rem 1.05rem;border-radius:12px;background:rgba(43,63,143,.07);border:1px solid rgba(43,63,143,.16);color:#1e3275;font-weight:600}
    #notice[data-failed=true]{background:rgba(196,73,73,.08);border-color:rgba(196,73,73,.2);color:#8b2a2a}
    .panes{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:1.15rem;margin-top:1.5rem}.paper{padding:0;min-width:0;overflow:hidden}
    .paper-header{padding:1rem 1.25rem;border-bottom:1px solid rgba(24,32,51,.09);background:#faf8f3;display:flex;justify-content:space-between;align-items:center;gap:.75rem;flex-wrap:wrap}
    .paper-content{height:clamp(22rem,62vh,54rem);overflow:auto;overscroll-behavior:contain;padding:1.35rem 1.25rem;overflow-wrap:anywhere}
    .paper-content h3{font-size:1.05rem;font-weight:750;color:#1e3275;margin:0 0 .45rem}.paper-content p{white-space:pre-wrap;line-height:1.72}.paper-content p + h3{margin-top:1.5rem}
    pre{font:inherit;white-space:pre-wrap;overflow-wrap:anywhere;margin:0;line-height:1.68}small{color:#5b6478;overflow-wrap:anywhere;line-height:1.45}
    details{margin:1.1rem 0;padding:.8rem 1rem;background:rgba(196,148,28,.08);border:1px solid rgba(180,132,24,.28);border-radius:14px}summary{cursor:pointer;font-weight:700;color:#6f5200}
    #approval-panel{margin-top:1.35rem}#approval-panel dl{display:grid;grid-template-columns:max-content 1fr;gap:.45rem 1.15rem;margin:1rem 0}dt{font-weight:700;color:#3d475c}dd{margin:0;overflow-wrap:anywhere}
    .confirmation{display:flex;align-items:start;gap:.6rem;margin:1.15rem 0;font-weight:600;color:#182033}.confirmation input{margin-top:.25rem;width:auto}.approval-actions{display:flex;align-items:center;gap:.9rem;flex-wrap:wrap}
    @media(max-width:60rem){.upload-details{grid-template-columns:repeat(2,minmax(0,1fr))}}
    @media(max-width:44rem){.upload-details{grid-auto-flow:row dense}.upload-field--title,.upload-field--jurisdiction{grid-column:1/-1}}
    @media(max-width:44rem){.panes{grid-template-columns:1fr}.paper-content{height:23rem}nav{font-size:.9rem}}
`;

function escapeAttr(value: string) {
    return value.replace(/[&<>"']/g, (char) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[char]!));
}

export function corpusUploadPage(enabled: boolean, approvalsEnabled = false, backHref: string | null = null): Response {
    const nonce = crypto.randomUUID();
    const safeBackHref = backHref && /^https?:\/\/|^\//.test(backHref) ? escapeAttr(backHref) : null;
    const backLinkHtml = safeBackHref ? `<a href="${safeBackHref}">Back to Beedle AI</a>` : '';
    return new Response(`<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Private document intake · Beedle</title><style nonce="${nonce}">${pageStyles}</style></head>
<body><header><nav aria-label="Private intake">${backLinkHtml}<a href="/ingest/upload">Upload queue</a></nav></header>
<main><noscript><p>Turn on JavaScript to use private document intake.</p></noscript>
<section id="upload" class="card upload" hidden aria-labelledby="upload-title">
    <h1 id="upload-title">Upload decisions</h1><p class="subtle">Add the details for each file, then send the queue. Drafts stay private until a separate publication is approved.</p>
    <form id="upload-form" method="post">
        <div class="file-picker"><label class="file-picker__button">Choose original documents<input type="file" id="decision-file" class="file-picker__input" accept=".docx,.md,.markdown" multiple aria-describedby="picker-summary file-limit"></label><span id="picker-summary" class="file-picker__summary">No files in the queue</span></div>
        <small id="file-limit">Up to 10 Word (.docx) or Markdown files, 512 KiB each. Keep this tab open for receipt recovery.</small>
        <ol id="upload-items" class="upload-list" aria-label="Upload queue"></ol>
        <button id="submit-upload" type="submit" disabled>Upload ready files</button>
    </form>
</section>
<p id="notice" role="status" aria-live="polite"></p>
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
<script nonce="${nonce}">(${uploadClient})(${enabled}, ${corpusUploadBudget.sourceBytes}, ${approvalsEnabled}, (${corpusUploadBatchClient}))</script></body></html>`, {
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
