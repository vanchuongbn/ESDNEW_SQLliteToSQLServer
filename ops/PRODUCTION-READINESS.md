# ESD NEW TOOL — acceptance gates

Do not use ESD OLD or a production database for initial tests. Use an isolated SQLite file and dedicated test SQL Server database with the actual destination schema.

| Test | Expected |
|---|---|
| Empty queue | No inserts; process remains responsive |
| 250 valid pending records | All 250 marked synced after destination insert |
| Duplicate destination Id | Existing row preserved; queue marked synced per baseline |
| Invalid JSON or missing Id | Record remains pending; later valid rows processed |
| Payload over 16 MiB | Remains pending; warning emitted |
| SQL connection unavailable | Stop batch, back off, do not mark pending rows |
| SQL restored | Resume and drain queue |
| Stop after SQL insert before SQLite update | Restart retries Id check without inserting a second row in single-worker scenario |
| Two NEW instances on same machine/path | Second instance exits 3 |
| Memory limit reached | Exit 4; supervisor retries with bounded backoff |
| Ctrl+C | Current operation finishes; no new records started |
| 100,000+ representative rows | Record private memory, throughput, pending count and SQL row count over time |

Check uniqueness of queue Id, non-null CreationTime, destination Id uniqueness, and whether other writers target the same destination. The existing IF NOT EXISTS check is not a cross-worker atomic guarantee. No production schema changes are authorized by this document.

## Release
Run Publish-ESDNEW.ps1 with a separate output root. Verify manifest. Copy approved configuration locally into the new version directory; never commit credentials. Stop only the existing NEW worker and supervisor, confirm no duplicate process, preserve old binaries/configuration, start the new version using Start-ESDNEW.ps1. Observe heartbeat, backlog, private memory and destination counts. Roll back by stopping NEW and restarting the preserved previous version with its matching configuration. Never revert or delete SQLite/WAL as part of binary rollback.

Supervisor currently restarts on exit codes 1 and 4; it is not a hung-process watchdog. Tests must be recorded before go-live.
