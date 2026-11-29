import { RequestValidationError } from '../lib/http';
import type { AuthoredSection } from '../lib/types';

export const corpusUploadBudget = {
    sourceBytes: 512 * 1024,
    extractedBytes: 512 * 1024,
    sections: 128,
    paragraphs: 2300,
    chunks: 512,
    statements: 3200,
    batchStatements: 24,
} as const;

export function requireBoundedIntakeText(sections: AuthoredSection[]) {
    if (sections.length > corpusUploadBudget.sections)
        throw new RequestValidationError('The upload contains too many sections for private intake');
    const utf8 = new TextEncoder();
    let paragraphs = 0;
    let bytes = 0;
    for (const section of sections) {
        paragraphs += section.paragraphs.length;
        if (paragraphs > corpusUploadBudget.paragraphs)
            throw new RequestValidationError('The upload contains too many paragraphs for private intake');
        bytes += utf8.encode(section.heading).byteLength;
        for (const paragraph of section.paragraphs) {
            bytes += utf8.encode(paragraph.text).byteLength;
            if (bytes > corpusUploadBudget.extractedBytes)
                throw new RequestValidationError('The extracted text exceeds the private intake size limit');
        }
    }
}
