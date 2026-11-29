-- Apply only to an isolated private candidate database, never a published shard.
CREATE TABLE corpus_publication_candidate (
    singleton INTEGER PRIMARY KEY CHECK (singleton=1),
    resource_id TEXT NOT NULL CHECK (length(resource_id)=36)
);
CREATE TABLE corpus_publication_rehearsals (
    document_id TEXT PRIMARY KEY REFERENCES documents(id),
    review_sha256 TEXT NOT NULL CHECK (length(review_sha256)=64),
    candidate_request_id TEXT NOT NULL REFERENCES ingestion_requests(request_id),
    source_sha256 TEXT NOT NULL CHECK (length(source_sha256)=64)
);
CREATE TRIGGER corpus_publication_candidate_immutable BEFORE UPDATE ON corpus_publication_candidate
BEGIN SELECT RAISE(ABORT, 'publication_candidate_immutable'); END;
CREATE TRIGGER corpus_publication_candidate_retained BEFORE DELETE ON corpus_publication_candidate
BEGIN SELECT RAISE(ABORT, 'publication_candidate_retained'); END;
CREATE TRIGGER corpus_publication_rehearsal_immutable BEFORE UPDATE ON corpus_publication_rehearsals
BEGIN SELECT RAISE(ABORT, 'publication_rehearsal_immutable'); END;
CREATE TRIGGER corpus_publication_rehearsal_retained BEFORE DELETE ON corpus_publication_rehearsals
BEGIN SELECT RAISE(ABORT, 'publication_rehearsal_retained'); END;
