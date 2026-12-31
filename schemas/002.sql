-- Contract revision 1.1: add the final `withheld` delivery state.
-- SQLite cannot alter a CHECK constraint, so the deliveries table is rebuilt
-- in the caller's transaction. Every row, its seq and the AUTOINCREMENT
-- high-water mark are preserved; no receipt is rewritten or backfilled.
-- Nothing references deliveries, so dropping it cascades nowhere.
CREATE TABLE deliveries_v2 (
    seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT NOT NULL UNIQUE,
    producer TEXT NOT NULL, incident TEXT NOT NULL, scope TEXT NOT NULL,
    adapter TEXT NOT NULL, created_at INTEGER NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('pending','uncertain','delivered','failed','withheld')),
    projection TEXT NOT NULL, request TEXT, claimed_by TEXT, claimed_at INTEGER, receipt TEXT,
    FOREIGN KEY(producer,incident) REFERENCES incidents(producer,incident) ON DELETE CASCADE
);
INSERT INTO deliveries_v2(seq,id,producer,incident,scope,adapter,created_at,state,projection,request,claimed_by,claimed_at,receipt)
    SELECT seq,id,producer,incident,scope,adapter,created_at,state,projection,request,claimed_by,claimed_at,receipt
    FROM deliveries ORDER BY seq;
-- Carry the original high-water mark (it can exceed MAX(seq) after pruning).
DELETE FROM sqlite_sequence WHERE name='deliveries_v2';
UPDATE sqlite_sequence SET name='deliveries_v2' WHERE name='deliveries';
DROP TABLE deliveries;
ALTER TABLE deliveries_v2 RENAME TO deliveries;
CREATE INDEX deliveries_scope_adapter_seq ON deliveries(scope,adapter,seq);
PRAGMA user_version=2;
