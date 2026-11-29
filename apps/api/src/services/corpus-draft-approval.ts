import { RequestConflictError, RequestValidationError, ServiceUnavailableError, readJson } from '../lib/http';
import type { CorpusUploadDraft } from './corpus-upload-review';

export interface DraftApproval {
    approvedAt: string;
    reviewer: string;
}

export function canApprove(draft: CorpusUploadDraft) {
    const { extractionStatus, original, references } = draft.snapshot;
    return extractionStatus === 'extracted' && original.text !== null && Object.values(references).every(group => group.length > 0);
}

export async function readDraftApproval(db: D1Database, draft: CorpusUploadDraft) {
    const { requestId, reviewSha256, revision } = draft.snapshot;
    return db.prepare(`SELECT approved_at AS approvedAt, reviewer FROM corpus_draft_approvals
        WHERE request_id=? AND review_sha256=? AND document_revision=? AND source_sha256=? AND source_version=?`)
        .bind(requestId, reviewSha256, revision, draft.sourceSha256, draft.sourceVersion).first<DraftApproval>();
}

export async function verifyReviewConfirmation(request: Request, draft: CorpusUploadDraft) {
    const value = await readJson(request, { maxBytes: 512 });
    if (!value || typeof value !== 'object' || Object.keys(value).length !== 2 ||
        Reflect.get(value, 'confirm') !== true || typeof Reflect.get(value, 'reviewSha256') !== 'string')
        throw new RequestValidationError('Confirm the reviewed draft and references first');
    if (Reflect.get(value, 'reviewSha256') !== draft.snapshot.reviewSha256)
        throw new RequestConflictError('This draft changed. Reload and compare the current draft before approving it');
}

export async function approveCorpusDraft(db: D1Database, draft: CorpusUploadDraft, reviewer: string) {
    if (!canApprove(draft)) throw new RequestValidationError('The draft needs a readable extraction and all three reference groups before approval');
    if (!reviewer || reviewer.length > 254) throw new RequestValidationError('The signed-in reviewer is unavailable');
    if (!draft.sourceVersion) throw new ServiceUnavailableError('The original source version is unavailable');
    const { requestId, reviewSha256, revision, documentId } = draft.snapshot;
    const prior = await readDraftApproval(db, draft);
    if (prior) return prior;
    const result = await db.prepare(`INSERT INTO corpus_draft_approvals
        (request_id,review_sha256,document_revision,source_sha256,source_version,reviewer,approved_at)
        SELECT r.request_id,?,d.document_revision,r.source_sha256,?,?,?
        FROM ingestion_requests r JOIN documents d ON d.id=r.document_id
        WHERE r.request_id=? AND r.state='complete' AND r.source_sha256=? AND d.id=?
        AND d.document_revision=? AND d.ingestion_state='ready' AND d.approved_at IS NULL
        AND d.searchable_at IS NULL AND d.published_revision IS NULL AND d.rejected_at IS NULL
        ON CONFLICT(request_id,review_sha256) DO NOTHING`)
        .bind(reviewSha256, draft.sourceVersion, reviewer, new Date().toISOString(), requestId,
            draft.sourceSha256, documentId, revision).run();
    if (!result.success) throw new ServiceUnavailableError('The draft approval could not be recorded');
    const recorded = await readDraftApproval(db, draft);
    if (!recorded) throw new RequestConflictError('The draft changed before approval was recorded');
    return recorded;
}

export function publicationPacket(draft: CorpusUploadDraft, approval: DraftApproval, partitionIndex: number) {
    const { requestId, documentId, title, citation, jurisdiction, decisionDate, revision, reviewSha256, contentSha256,
        references, original } = draft.snapshot;
    return { schemaVersion: 1, requestId, documentId, title, citation, jurisdiction, decisionDate, revision, partitionIndex,
        reviewSha256, contentSha256, references, source: { filename: original.filename, format: original.format,
            bytes: draft.bytes.byteLength, sha256: draft.sourceSha256, version: draft.sourceVersion, download: original.download },
        approval, publicReleaseRequired: true };
}
