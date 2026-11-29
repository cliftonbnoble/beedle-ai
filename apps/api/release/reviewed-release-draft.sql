-- Install on the private replacement shard before sealing it. Inherited shards
-- and public databases keep their existing schema and seals.
CREATE TABLE beedle_reviewed_release_draft (
  singleton INTEGER PRIMARY KEY CHECK (singleton=1),
  document_id TEXT NOT NULL REFERENCES documents(id),
  document_revision INTEGER NOT NULL CHECK (document_revision>0),
  review_sha256 TEXT NOT NULL CHECK (length(review_sha256)=64),
  source_sha256 TEXT NOT NULL CHECK (length(source_sha256)=64),
  owner_id TEXT NOT NULL CHECK (length(owner_id)=36),
  plan_sha256 TEXT NOT NULL CHECK (length(plan_sha256)=64)
);
CREATE TRIGGER beedle_reviewed_release_draft_immutable BEFORE UPDATE ON beedle_reviewed_release_draft
BEGIN SELECT RAISE(ABORT, 'reviewed_release_draft_immutable'); END;
CREATE TRIGGER beedle_reviewed_release_draft_retained BEFORE DELETE ON beedle_reviewed_release_draft
BEGIN SELECT RAISE(ABORT, 'reviewed_release_draft_retained'); END;
