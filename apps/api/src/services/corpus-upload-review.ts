import { sha256Bytes } from '../lib/digests';
import { RequestConflictError, ServiceUnavailableError } from '../lib/http';
import type { Env } from '../lib/types';
import { corpusUploadBudget } from './corpus-upload-budget';
import type { readIngestionStatus } from './ingestion-requests';
import { extractDocxText, ExtractionReviewRequired } from './text-extraction';

export type UploadReceipt = NonNullable<Awaited<ReturnType<typeof readIngestionStatus>>>;

interface DraftRow {
    title: string;
    citation: string;
    jurisdiction: string;
    decisionDate: string | null;
    metadata: string;
    revision: number;
    indexCodes: string;
    rules: string;
    ordinance: string;
}

interface SectionRow {
    heading: string;
    text: string;
}

export function corpusUploadOriginalFormat(metadata: string): { filename: string; format: 'markdown' | 'docx' } {
    const parsed: unknown = JSON.parse(metadata);
    const value = parsed && typeof parsed === 'object' ? parsed : {};
    const filename: unknown = Reflect.get(value, 'originalFilename');
    const extraction: unknown = Reflect.get(value, 'extraction');
    const format: unknown = extraction && typeof extraction === 'object' && Reflect.get(extraction, 'format');
    if (typeof filename !== 'string' || (format !== 'markdown' && format !== 'docx'))
        throw new ServiceUnavailableError('The original file information is unavailable');
    return { filename, format };
}

export async function loadCorpusUploadDraft(target: Env, receipt: UploadReceipt) {
    if (receipt.state !== 'complete' || !receipt.result)
        throw new RequestConflictError('The upload has no completed draft');
    if (receipt.result.searchable || !receipt.result.sourceIdentity)
        throw new ServiceUnavailableError('The private draft identity could not be verified');

    const [document, sections] = await Promise.all([
        target.DB.prepare(`SELECT title, citation, jurisdiction, decision_date AS decisionDate, metadata_json AS metadata,
            document_revision AS revision,index_codes_json AS indexCodes,rules_sections_json AS rules,ordinance_sections_json AS ordinance
            FROM documents WHERE id = ? AND source_r2_key = ? AND file_type = 'decision_docx'
            AND ingestion_state IN ('ready', 'needs_review') AND approved_at IS NULL
            AND searchable_at IS NULL AND published_revision IS NULL`).bind(receipt.documentId, `ingestion/${receipt.requestId}/source`).first<DraftRow>(),
        target.DB.prepare(`SELECT heading, section_text AS text FROM document_sections
            WHERE document_id = ? ORDER BY section_order, id LIMIT ?`).bind(receipt.documentId, corpusUploadBudget.sections + 1).all<SectionRow>()
    ]);
    if (!sections.success || !document || sections.results.length > corpusUploadBudget.sections)
        throw new ServiceUnavailableError('The private draft could not be verified');
    const draftSections = sections.results;
    const encoder = new TextEncoder();
    const textBytes = draftSections.reduce((total, section) => total + encoder.encode(section.heading).byteLength
        + encoder.encode(section.text).byteLength, 0);
    // Storage adds two newlines between consecutive paragraphs in each section.
    if (textBytes > corpusUploadBudget.extractedBytes + 2 * corpusUploadBudget.paragraphs ||
        (receipt.result.extractionStatus === 'extracted' && !draftSections.length))
        throw new ServiceUnavailableError('The extracted draft could not be verified');

    const { filename, format } = corpusUploadOriginalFormat(document.metadata);
    const sourceLink = `/ingest/requests/${receipt.requestId}/source`;
    const source = await target.SOURCE_BUCKET.get(`ingestion/${receipt.requestId}/source`);
    if (!source || !Number.isSafeInteger(source.size) || source.size <= 0 || source.size > corpusUploadBudget.sourceBytes)
        throw new ServiceUnavailableError('The original file is unavailable');
    const bytes = new Uint8Array(await source.arrayBuffer());
    if (bytes.byteLength !== source.size || await sha256Bytes(bytes) !== receipt.result.sourceIdentity.sha256)
        throw new ServiceUnavailableError('The original file could not be verified');

    let originalText: string | null = null;
    try {
        originalText = format === 'markdown' ? new TextDecoder('utf-8', { fatal: true, ignoreBOM: false }).decode(bytes)
            : extractDocxText(bytes).join('\n\n');
    } catch (error) {
        if (!(error instanceof ExtractionReviewRequired || error instanceof TypeError)) throw error;
    }
    function references(text: string): string[] {
        const data: unknown = JSON.parse(text);
        if (!Array.isArray(data) || !data.every((value): value is string => typeof value === 'string'))
            throw new ServiceUnavailableError('The draft references could not be verified');
        return data;
    }
    const { title, citation, jurisdiction, decisionDate, revision } = document;
    const sourceSha256 = receipt.result.sourceIdentity.sha256;
    const extracted = { title, citation, jurisdiction, decisionDate, sections: draftSections,
        extractionStatus: receipt.result.extractionStatus, warnings: receipt.result.warnings,
        references: { indexCodes: references(document.indexCodes), rules: references(document.rules), ordinance: references(document.ordinance) } };
    const contentSha256 = await sha256Bytes(encoder.encode(JSON.stringify([1, receipt.documentId, sourceSha256, filename, format, extracted])));
    const reviewSha256 = await sha256Bytes(encoder.encode(JSON.stringify([1, receipt.requestId, revision, source.version, contentSha256])));
    const snapshot = { requestId: receipt.requestId, documentId: receipt.documentId, ...extracted, revision, reviewSha256, contentSha256,
        original: { filename, format, text: originalText, download: sourceLink }, publication: 'private_draft' as const };
    return { snapshot, sourceSha256, sourceVersion: source.version, bytes };
}

export type CorpusUploadDraft = Awaited<ReturnType<typeof loadCorpusUploadDraft>>;
