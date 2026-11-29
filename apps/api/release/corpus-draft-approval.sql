-- Apply only to private intake and private publication rehearsal databases.
CREATE TABLE corpus_draft_approvals (
    request_id TEXT NOT NULL REFERENCES ingestion_requests(request_id),
    review_sha256 TEXT NOT NULL CHECK (length(review_sha256) = 64),
    document_revision INTEGER NOT NULL CHECK (document_revision > 0),
    source_sha256 TEXT NOT NULL CHECK (length(source_sha256) = 64),
    source_version TEXT NOT NULL CHECK (length(source_version) > 0),
    reviewer TEXT NOT NULL CHECK (length(reviewer) BETWEEN 3 AND 254),
    approved_at TEXT NOT NULL,
    PRIMARY KEY (request_id, review_sha256)
);
CREATE TRIGGER corpus_draft_approval_update_guard BEFORE UPDATE ON corpus_draft_approvals
BEGIN SELECT RAISE(ABORT, 'draft_approval_immutable'); END;
CREATE TRIGGER corpus_draft_approval_delete_guard BEFORE DELETE ON corpus_draft_approvals
BEGIN SELECT RAISE(ABORT, 'draft_approval_retained'); END;
