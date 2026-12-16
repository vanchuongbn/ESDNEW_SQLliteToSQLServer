"""Synthetic SQLite SQL regression; no production config or SQL Server access."""
import sqlite3
from contextlib import closing
import tempfile
from pathlib import Path

with tempfile.TemporaryDirectory(prefix="esdnew-test-") as directory:
    with closing(sqlite3.connect(str(Path(directory) / "test.sqlite"))) as db:
        db.execute("CREATE TABLE SyncQueue(Id TEXT PRIMARY KEY, TableName TEXT, Operation TEXT, Payload TEXT, CreationTime TEXT, IsSynced INTEGER)")
        db.executemany("INSERT INTO SyncQueue VALUES (?, 'Test', 'Insert', '{}', ?, 0)", ((f"{i:08d}", f"2026-01-01 00:00:{i//10000:02d}") for i in range(100000)))
        db.execute("CREATE INDEX IX_pending ON SyncQueue(CreationTime, Id) WHERE IsSynced=0")
        cursor = None
        seen = 0
        while True:
            base = "SELECT CreationTime, Id FROM SyncQueue WHERE IsSynced=0"
            rows = db.execute(base + (" AND (CreationTime, Id) > (?, ?)" if cursor else "") + " ORDER BY CreationTime, Id LIMIT 100", cursor or ()).fetchall()
            if not rows:
                break
            assert len(rows) <= 100
            assert cursor is None or rows[0] > cursor
            cursor = rows[-1]
            seen += len(rows)
        assert seen == 100000, seen
        db.execute("UPDATE SyncQueue SET Payload=zeroblob(16777217) WHERE Id='00000000'")
        result = db.execute("SELECT CASE WHEN length(CAST(Payload AS BLOB)) <= ? THEN Payload ELSE NULL END FROM SyncQueue WHERE Id=? AND IsSynced=0", (16777216, "00000000")).fetchone()
        assert result == (None,)
        assert db.execute("SELECT COUNT(*) FROM SyncQueue WHERE IsSynced=0").fetchone()[0] == 100000
print("PASS: 100000 rows, bounded paging, oversized payload retained; SQLite closed and temporary directory removed")
