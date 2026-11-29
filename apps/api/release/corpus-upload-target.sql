-- Apply only to a dedicated intake D1. Insert the reviewed physical UUID and
-- its assigned partition before binding this database to CorpusUploadIntake.
CREATE TABLE corpus_upload_target (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    partition_index INTEGER NOT NULL CHECK (partition_index BETWEEN 0 AND 31),
    resource_id TEXT NOT NULL CHECK (length(resource_id) = 36)
);
CREATE TRIGGER corpus_upload_target_immutable
BEFORE UPDATE ON corpus_upload_target
BEGIN
    SELECT RAISE(ABORT, 'corpus_upload_target_immutable');
END;
CREATE TRIGGER corpus_upload_target_retained
BEFORE DELETE ON corpus_upload_target
BEGIN
    SELECT RAISE(ABORT, 'corpus_upload_target_immutable');
END;
