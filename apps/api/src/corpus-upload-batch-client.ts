// This runs inside the Access-protected gateway page. Keep it self-contained
// for the nonce-bound script and use the existing private intake endpoints.
export const corpusUploadBatchClient = String.raw`function(maxBytes, fetchLocal, announce) {
    const limit = 10;
    const storageKey = 'beedle-upload-queue-v1';
    const digestShape = /^[a-f0-9]{64}$/;
    const keyShape = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i;
    const fields = [
        ['title', 'Decision title', 1000],
        ['citation', 'Citation or case number', 200],
        ['jurisdiction', 'Jurisdiction', 200],
        ['decisionDate', 'Decision date (optional)', 10],
    ];
    // Every decision in the corpus so far comes from this board; the field stays editable.
    const defaultJurisdiction = 'San Francisco Rent Board';
    // Rent Board files are usually named after their case number ("T181894 Decision.docx", "L240642.md").
    const caseNumber = /(?<![A-Za-z0-9])((?:AL|[TL])\d{6})(?!\d)/i;
    function citationFromFilename(name) {
        const match = caseNumber.exec(name);
        return match ? match[1].toUpperCase() : '';
    }
    const files = new Map();
    const form = document.getElementById('upload-form');
    const picker = document.getElementById('decision-file');
    const list = document.getElementById('upload-items');
    const summary = document.getElementById('picker-summary');
    const submit = document.getElementById('submit-upload');
    let items = [];
    let busy = false;

    function save() {
        sessionStorage.setItem(storageKey, JSON.stringify(items));
    }
    function make(tag, text) {
        const node = document.createElement(tag);
        if (text) node.textContent = text;
        return node;
    }
    function change(row, state, message) {
        row.state = state;
        row.message = message;
        save();
        render();
    }
    function canSend(row) {
        return files.has(row.digest) && !['complete', 'conflict', 'rejected'].includes(row.state);
    }
    function remove(row) {
        if (row.slot && row.state !== 'complete' && !window.confirm(
            'Remove this file from the queue? Any receipt or draft already saved will remain private in Beedle.')) return;
        files.delete(row.digest);
        items = items.filter(candidate => candidate !== row);
        save();
    }
    function rowControls(row) {
        const container = make('li');
        const head = make('div');
        head.className = 'upload-row-head';
        const name = make('h2', row.filename);
        const details = make('div');
        details.className = 'upload-details';
        for (const [key, title, size] of fields) {
            const label = make('label', title);
            label.className = 'upload-field upload-field--' + key;
            const input = make('input');
            input.name = key;
            input.type = key === 'decisionDate' ? 'date' : 'text';
            input.value = row[key];
            input.maxLength = size;
            if (key !== 'decisionDate') input.setAttribute('aria-required', 'true');
            input.disabled = busy || Boolean(row.slot);
            input.addEventListener('input', () => {
                row[key] = input.value;
                try { save(); } catch { announce('The browser could not keep the upload queue in this tab.', true); }
            });
            label.append(input);
            details.append(label);
        }
        const state = make('p', row.message);
        state.className = 'upload-state';
        if (row.state !== 'complete' && !files.has(row.digest) && !['rejected', 'conflict'].includes(row.state)) {
            state.append(make('small', ' Reselect this original to resume sending.'));
        }
        const actions = make('div');
        actions.className = 'upload-actions';
        if (row.state === 'complete') {
            const review = make('a', 'Review draft');
            review.href = '/ingest/review/' + row.slot.requestId;
            review.target = '_blank';
            review.rel = 'noopener';
            actions.append(review);
        } else if (row.slot) {
            const check = make('button', 'Check receipt');
            check.type = 'button';
            check.disabled = busy;
            check.addEventListener('click', () => void run(async () => {
                await readReceipt(row);
                announce('Receipt checked for ' + row.filename + '.');
            }));
            actions.append(check);
        }
        const dismiss = make('button', 'Remove from queue');
        dismiss.type = 'button';
        dismiss.disabled = busy;
        dismiss.addEventListener('click', () => void run(() => remove(row)));
        actions.append(dismiss);
        const status = make('div');
        status.className = 'upload-row-status';
        status.append(state, actions);
        head.append(name, status);
        container.append(head, details);
        return container;
    }
    function render() {
        list.replaceChildren(...items.map(rowControls));
        // The browser's own picker resets to "No file chosen" after each choice, so the queue states its size here.
        summary.textContent = items.length ? items.length + (items.length === 1 ? ' file' : ' files') + ' in the queue' : 'No files in the queue';
        picker.disabled = busy;
        submit.disabled = busy || !items.some(canSend);
    }
    async function run(action) {
        if (busy) return;
        busy = true;
        render();
        try {
            await action();
        } catch {
            announce('The queue could not continue. Check your connection, sign-in, and this tab’s storage before retrying.', true);
        } finally {
            busy = false;
            render();
        }
    }
    function read(path, options) {
        return fetchLocal(path, { signal: AbortSignal.timeout(15000), ...options });
    }
    async function readJsonSafe(response) {
        try { return await response.json(); } catch { return null; }
    }
    async function addFiles(selected) {
        if (selected.length > limit) {
            announce('Choose up to 10 files at a time.', true);
            return;
        }
        const messages = [];
        for (const file of selected) {
            if (!/\.(?:docx|md|markdown)$/i.test(file.name) || !file.size || file.size > maxBytes) {
                messages.push(file.name + ' must be a non-empty Word or Markdown file up to 512 KiB.');
                continue;
            }
            const bytes = new Uint8Array(await crypto.subtle.digest('SHA-256', await file.arrayBuffer()));
            const digest = Array.from(bytes, value => value.toString(16).padStart(2, '0')).join('');
            const existing = items.find(row => row.digest === digest);
            if (existing) {
                if (canSend(existing) || ['complete', 'conflict', 'rejected'].includes(existing.state)) {
                    messages.push(file.name + ' is already in this queue.');
                } else {
                    files.set(digest, file);
                }
                continue;
            }
            if (items.length === limit) {
                messages.push('The queue holds 10 files. Remove finished items to add more.');
                break;
            }
            items.push({ digest, filename: file.name, mime: file.type || 'application/octet-stream',
                title: file.name.replace(/\.[^.]+$/, '').slice(0, 1000), citation: citationFromFilename(file.name),
                jurisdiction: defaultJurisdiction,
                decisionDate: '', state: 'queued', slot: null,
                message: caseNumber.test(file.name) ? 'Details filled from the file name. Check them before sending.' : 'Add the citation or case number.' });
            files.set(digest, file);
        }
        save();
        announce(messages.length ? messages.join(' ') : items.length + ' files in the queue.', messages.length > 0);
    }
    function matchedResult(row, result) {
        return result?.ingestionRequestId === row.slot.requestId && result.searchable === false &&
            ['extracted', 'needs_review'].includes(result.extractionStatus);
    }
    function complete(row, result) {
        files.delete(row.digest);
        row.needsExtraction = result.extractionStatus === 'needs_review';
        change(row, 'complete', row.needsExtraction
            ? 'Original saved. Extraction needs manual review.' : 'Private draft ready for review.');
    }
    async function readReceipt(row) {
        const reply = await read('/ingest/requests/' + row.slot.requestId);
        if (reply.status === 404) {
            if (['conflict', 'rejected'].includes(row.state)) return false;
            change(row, 'retryable', 'No receipt yet. You can send this file with its original upload key.');
            return true;
        }
        if (!reply.ok) throw new Error('Receipt unavailable');
        const receipt = await readJsonSafe(reply);
        if (!receipt || receipt.requestId !== row.slot.requestId) throw new Error('Receipt identity mismatch');
        if (receipt.state === 'complete' && matchedResult(row, receipt.result)) {
            complete(row, receipt.result);
        } else if (receipt.state === 'processing') {
            change(row, 'pending', 'Processing. Check this receipt again shortly.');
        } else if (receipt.state === 'retryable') {
            if (['conflict', 'rejected'].includes(row.state)) return false;
            change(row, 'retryable', 'Ready to retry with the same upload key.');
            return true;
        } else if (receipt.state === 'conflict') {
            change(row, 'conflict', 'This receipt has a conflict. Review the original upload before sending again.');
        } else {
            throw new Error('Unexpected receipt');
        }
        return false;
    }
    async function send(row) {
        if (row.slot) {
            if (!await readReceipt(row)) return;
        } else {
            const allocation = await read('/ingest/upload-key');
            if (!allocation.ok) throw new Error('Upload slot unavailable');
            const allocated = await readJsonSafe(allocation);
            const { key, requestId } = allocated || {};
            if (!keyShape.test(key || '') || !digestShape.test(requestId || '')) throw new Error('Invalid upload identity');
            row.slot = { key, requestId };
            save();
        }
        const body = new FormData();
        for (const [key] of fields) body.set(key, row[key]);
        body.set('file', files.get(row.digest), row.filename);
        body.set('mimeType', row.mime);
        change(row, 'pending', 'Uploading and extracting a private draft…');
        for (let attempt = 0; attempt < 2; attempt++) {
            const response = await fetchLocal('/ingest/decision-upload', { method: 'POST', body,
                signal: AbortSignal.timeout(60000), headers: { 'X-Beedle-Upload': '1', 'Idempotency-Key': row.slot.key } });
            if (response.status === 429) {
                const seconds = Number(response.headers.get('Retry-After'));
                if (attempt === 0 && Number.isFinite(seconds) && seconds > 0 && seconds <= 30) {
                    await response.body?.cancel();
                    change(row, 'pending', 'The intake shard is busy. Retrying this file shortly…');
                    await new Promise(resolve => setTimeout(resolve, seconds * 1000));
                    if (await readReceipt(row)) continue;
                    return;
                }
                await response.body?.cancel();
                change(row, 'retryable', 'Intake is busy. Use Upload ready files to retry.');
                return;
            }
            const result = await readJsonSafe(response);
            if (response.status === 201 && result && matchedResult(row, result)) {
                complete(row, result);
            } else if (response.status === 202 && result && result.requestId === row.slot.requestId) {
                change(row, 'pending', 'Processing. Check this receipt again shortly.');
            } else if (response.status === 409) {
                change(row, 'conflict', 'The upload conflicts with this receipt. Check the original upload.');
            } else if ([400, 413, 415, 422].includes(response.status)) {
                if (result && result.code === 'pre_admission_rejected' && typeof result.error === 'string' && result.error.trim()) {
                    // Confirmed pre-admission validation rejection: release the slot so the operator
                    // can edit the metadata fields inline and resubmit with a fresh upload key.
                    row.slot = null;
                    change(row, 'queued', result.error.slice(0, 300));
                } else {
                    // Ambiguous or unreadable 4xx response: keep the receipt key so the operator
                    // can reconcile whether the server admitted the upload before allocating another.
                    change(row, 'pending', 'Upload validation outcome could not be confirmed. Check this receipt before retrying.');
                }
            } else {
                throw new Error('Upload outcome uncertain');
            }
            return;
        }
    }
    try {
        const restored = JSON.parse(sessionStorage.getItem(storageKey) || '[]');
        if (Array.isArray(restored)) items = restored.slice(0, limit).filter(row =>
            row && digestShape.test(row.digest) && typeof row.filename === 'string' && typeof row.mime === 'string' &&
            fields.every(([key]) => typeof row[key] === 'string') && typeof row.message === 'string' &&
            (row.slot === null || (keyShape.test(row.slot?.key) && digestShape.test(row.slot?.requestId))) &&
            (row.state !== 'complete' || row.slot));
        for (const row of items) {
            if (row.state === 'pending') row.message = 'Check the receipt for the last upload attempt.';
        }
    } catch {
        announce('The browser could not reload the receipts saved in this tab.', true);
    }
    picker.addEventListener('change', () => {
        const selected = Array.from(picker.files || []);
        picker.value = '';
        void run(() => addFiles(selected));
    });
    form.addEventListener('submit', event => {
        event.preventDefault();
        void run(async () => {
            if ((await read('/ingest/session')).status !== 204) throw new Error('Session unavailable');
            for (const row of items.filter(canSend)) {
                if (!row.title.trim() || !row.citation.trim() || !row.jurisdiction.trim()) {
                    change(row, 'queued', 'Enter a title, citation, and jurisdiction.');
                    continue;
                }
                announce('Processing ' + row.filename + '…');
                try {
                    await send(row);
                } catch {
                    change(row, row.slot ? 'pending' : 'queued', row.slot
                        ? 'The upload could not be confirmed. Check its receipt before retrying.'
                        : 'Could not reserve an upload slot. Try again after checking your connection.');
                }
            }
            const completeCount = items.filter(row => row.state === 'complete').length;
            const extractionCount = items.filter(row => row.needsExtraction).length;
            const hasIncomplete = completeCount < items.length;
            announce(completeCount + ' of ' + items.length + ' private drafts saved.' +
                (extractionCount ? ' ' + extractionCount + ' need manual extraction review.' : ''), hasIncomplete);
        });
    });
    render();
}`;
