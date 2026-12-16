-- ESD NEW TOOL ONLY. Run on a test copy first; never automatically on startup.
-- Check existing indexes and free disk before maintenance.
PRAGMA index_list('SyncQueue');
EXPLAIN QUERY PLAN SELECT Id, TableName, Operation, CreationTime, IsSynced
FROM SyncQueue WHERE IsSynced = 0 ORDER BY CreationTime, Id LIMIT 100;
-- Optional maintenance, requires explicit approval and downtime for writers:
-- CREATE INDEX IF NOT EXISTS IX_ESDNEW_SyncQueue_Pending ON SyncQueue(CreationTime, Id) WHERE IsSynced = 0;
-- Rollback (only if this index was created by this change):
-- DROP INDEX IF EXISTS IX_ESDNEW_SyncQueue_Pending;
