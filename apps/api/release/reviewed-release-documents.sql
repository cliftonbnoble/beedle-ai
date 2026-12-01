-- Install on private replacement shards before they are sealed.
CREATE TABLE beedle_reviewed_release_documents (
  document_id TEXT PRIMARY KEY NOT NULL REFERENCES documents(id),
  document_revision INTEGER NOT NULL CHECK (document_revision>0),
  review_sha256 TEXT NOT NULL CHECK (length(review_sha256)=64),
  source_sha256 TEXT NOT NULL CHECK (length(source_sha256)=64),
  owner_id TEXT NOT NULL CHECK (length(owner_id)=36),
  plan_sha256 TEXT NOT NULL CHECK (length(plan_sha256)=64)
);
CREATE TRIGGER beedle_reviewed_release_documents_open BEFORE INSERT ON beedle_reviewed_release_documents
WHEN NOT EXISTS (SELECT 1 FROM beedle_restore_owner WHERE singleton=1 AND phase IN ('seeded','building','indexing','ready','verifying'))
  OR EXISTS (SELECT 1 FROM beedle_reviewed_release_documents WHERE document_id=NEW.document_id)
BEGIN SELECT RAISE(ABORT, 'reviewed_release_documents_not_open'); END;
CREATE TRIGGER beedle_reviewed_release_documents_immutable BEFORE UPDATE ON beedle_reviewed_release_documents
BEGIN SELECT RAISE(ABORT, 'reviewed_release_documents_immutable'); END;
CREATE TRIGGER beedle_reviewed_release_documents_retained BEFORE DELETE ON beedle_reviewed_release_documents
BEGIN SELECT RAISE(ABORT, 'reviewed_release_documents_retained'); END;
