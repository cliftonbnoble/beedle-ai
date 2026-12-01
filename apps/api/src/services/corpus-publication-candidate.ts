import { parseCorpusPartitionManifest } from '../../scripts/lib/corpus-partition-contract.mjs';
import { corpusUploadStorageGuardBytes, parseCorpusUploadTargets } from '../../scripts/lib/corpus-upload-targets.mjs';
import { sha256Bytes } from '../lib/digests';
import { RequestConflictError, ServiceUnavailableError } from '../lib/http';
import type { Env } from '../lib/types';
import { updateIngestionMetadata } from './admin-ingestion';
import { approveDocumentRevision } from './approval';
import { readDraftApproval } from './corpus-draft-approval';
import { loadCorpusUploadDraft, type CorpusUploadDraft } from './corpus-upload-review';
import { ingestDocumentBytes } from './ingest';
import { ingestionRequestId, readIngestionStatus } from './ingestion-requests';
import { trustedDocumentSql } from './publication-policy';
import { indexedLexicalSearch } from './search-indexed-lexical';
import { sourceContentTypes } from './source-format';

async function deterministicKey(value: string) {
    const hex = await sha256Bytes(new TextEncoder().encode(value));
    return `${hex.slice(0,8)}-${hex.slice(8,12)}-4${hex.slice(13,16)}-8${hex.slice(17,20)}-${hex.slice(20,32)}`;
}

async function candidateEnvironment(env: Env, intake: Env) {
    const db = env.CORPUS_PUBLICATION_CANDIDATE_DB;
    const id = env.CORPUS_PUBLICATION_CANDIDATE_ID;
    if (env.APP_ENV !== 'preview' || !db || !id || db === intake.DB || db === env.DB || db === env.CORPUS_COORDINATOR_DB)
        throw new ServiceUnavailableError('The private publication candidate is unavailable');
    const manifest = parseCorpusPartitionManifest(env.CORPUS_PARTITIONS_JSON ?? '');
    if (manifest.version !== 2) throw new ServiceUnavailableError('The published resource manifest is unavailable');
    const intakeTargets = parseCorpusUploadTargets(env.CORPUS_UPLOAD_TARGETS_JSON, manifest, env.APP_ENV);
    if (manifest.partitions.some(partition => partition.resourceId === id) ||
        [...intakeTargets.values()].some(target => target.resourceId === id))
        throw new ServiceUnavailableError('The publication candidate overlaps another storage role');
    const marker = await db.prepare('SELECT resource_id AS id FROM corpus_publication_candidate WHERE singleton=1').all<{id:string}>();
    if (!marker.success || marker.results.length !== 1 || marker.results[0]?.id !== id ||
        !(marker.meta.size_after > 0 && marker.meta.size_after < corpusUploadStorageGuardBytes))
        throw new ServiceUnavailableError('The private candidate identity or size could not be verified');
    const target:Env={ ...intake, DB: db, CORPUS_PARTITIONS_JSON: undefined, CORPUS_COORDINATOR_DB: undefined };
    return { target, resourceId:id };
}

function readCandidateDocument(target:Env, documentId:string) {
    return target.DB.prepare(`SELECT ${trustedDocumentSql()} AS trusted,
        d.source_r2_key AS sourceKey,d.document_revision AS documentRevision FROM documents d WHERE d.id=?`)
        .bind(documentId).first<{trusted:number;sourceKey:string;documentRevision:number}>();
}

export async function preparePrivatePublication(env: Env, intake: Env, draft: CorpusUploadDraft) {
    const approval = await readDraftApproval(intake.DB, draft);
    if (!approval) throw new RequestConflictError('Approve this exact reviewed draft before preparing a publication preview');
    const {target,resourceId} = await candidateEnvironment(env, intake);
    const { documentId, requestId, title, citation, jurisdiction, decisionDate, original, references, reviewSha256 } = draft.snapshot;
    const key = await deterministicKey(`private-publication/${requestId}`);
    const candidateRequestId = await ingestionRequestId('decision_docx', key, 'corpus-intake');
    const marker = await target.DB.prepare(`SELECT review_sha256 AS digest, candidate_request_id AS requestId, source_sha256 AS sourceSha
        FROM corpus_publication_rehearsals WHERE document_id=?`).bind(documentId).first<{digest:string;requestId:string;sourceSha:string}>();
    if (marker && (marker.digest !== reviewSha256 || marker.requestId !== candidateRequestId || marker.sourceSha !== draft.sourceSha256))
        throw new RequestConflictError('A different review already owns this private candidate document');

    const state = await readCandidateDocument(target,documentId);
    if (state?.trusted && !marker) throw new RequestConflictError('The candidate already contains a different publication');
    let documentRevision=state?.documentRevision;
    if (!state?.trusted) {
        await ingestDocumentBytes(target, { idempotencyKey: key, title, citation, jurisdiction, decisionDate: decisionDate ?? undefined,
            fileType: 'decision_docx', performVectorUpsert: false,
            sourceFile: { filename: original.filename, mimeType: sourceContentTypes[original.format] } }, draft.bytes,
        { requestId: candidateRequestId, documentId, storageGuardBytes: corpusUploadStorageGuardBytes });
        const receipt = await readIngestionStatus(target, candidateRequestId);
        if (!receipt) throw new ServiceUnavailableError('The private candidate receipt is missing');
        const copied = await loadCorpusUploadDraft(target, receipt);
        if (copied.snapshot.contentSha256 !== draft.snapshot.contentSha256)
            throw new RequestConflictError('The candidate extraction differs from the approved draft');
        await target.DB.prepare(`INSERT INTO corpus_publication_rehearsals
            (document_id,review_sha256,candidate_request_id,source_sha256) VALUES(?,?,?,?) ON CONFLICT(document_id) DO NOTHING`)
            .bind(documentId, reviewSha256, candidateRequestId, draft.sourceSha256).run();
        const claimed = await target.DB.prepare(`SELECT review_sha256 AS digest FROM corpus_publication_rehearsals
            WHERE document_id=?`).bind(documentId).first<{digest:string}>();
        if (claimed?.digest !== reviewSha256) throw new RequestConflictError('The candidate review changed during preparation');

        const confirmed = await target.DB.prepare('SELECT qc_required_confirmed AS value FROM documents WHERE id=?')
            .bind(documentId).first<{value:number}>();
        if (!confirmed?.value) {
            await updateIngestionMetadata(target, documentId, { expectedRevision: copied.snapshot.revision,
                mutationId: await deterministicKey(`publication-metadata/${reviewSha256}`), confirm_required_metadata: true,
                index_codes: references.indexCodes, rules_sections: references.rules, ordinance_sections: references.ordinance });
        }
        const revision = await target.DB.prepare('SELECT document_revision AS revision FROM documents WHERE id=?')
            .bind(documentId).first<{revision:number}>();
        if (!revision) throw new ServiceUnavailableError('Candidate document revision is missing');
        documentRevision=revision.revision;
        const result = await approveDocumentRevision(target, documentId, documentRevision);
        if (!result.approved) {
            const current = await readCandidateDocument(target,documentId);
            if (!current?.trusted || current.documentRevision!==documentRevision)
                return { state: 'blocked' as const, blockers: result.readiness?.nextActions ?? [result.reason] };
        }
    }

    const terms = [citation, title].filter(value => value.trim().length >= 3);
    if (!terms.length) throw new ServiceUnavailableError('The review has no searchable title or citation');
    const matches = await indexedLexicalSearch(target, `WHERE ${trustedDocumentSql()}`, [], terms, 5, [documentId]);
    if (!matches.some(row => row.documentId === documentId && row.isTrustedTier === 1))
        throw new ServiceUnavailableError('The published candidate did not pass its private search check');

    const sourceKey=`ingestion/${candidateRequestId}/source`;
    const copied=await target.SOURCE_BUCKET.get(sourceKey);
    if (!copied || copied.size!==draft.bytes.byteLength || !copied.version || copied.version.length>512)
        throw new ServiceUnavailableError('The private candidate original is unavailable');
    const bytes=new Uint8Array(await copied.arrayBuffer());
    if (bytes.byteLength!==copied.size || await sha256Bytes(bytes)!==draft.sourceSha256)
        throw new ServiceUnavailableError('The private candidate original could not be verified');
    const verified=await readCandidateDocument(target,documentId);
    if (!verified?.trusted || verified.documentRevision!==documentRevision || verified.sourceKey!==sourceKey)
        throw new RequestConflictError('The private candidate changed during verification');

    return { state: 'private_candidate_verified' as const, reviewSha256, publicReleaseRequired: true,
        copyEvidence:{resourceId,documentId,documentRevision:verified.documentRevision,reviewSha256,
            contentSha256:draft.snapshot.contentSha256,sourceSha256:draft.sourceSha256,sourceVersion:copied.version} };
}
