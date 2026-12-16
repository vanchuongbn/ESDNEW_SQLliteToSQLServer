using Microsoft.Data.SqlClient;
using Microsoft.Data.Sqlite;
using SyncQueueSQLliteToSQLServer.Models;
using System.Data;
using System.Globalization;
using System.Text.Json;

namespace SyncQueueSQLliteToSQLServer.Services
{
    public class SyncService
    {
        private readonly string _sqliteConnStr;
        private readonly string _sqlServerConnStr;

        public SyncService(string sqliteConnStr, string sqlServerConnStr)
        {
            _sqliteConnStr = sqliteConnStr;
            _sqlServerConnStr = sqlServerConnStr;
        }

        private const int BatchSize = 100;
        private const int MaxPayloadBytes = 16 * 1024 * 1024;
        private const long DefaultPrivateLimitMiB = 1024;
        private static readonly long PrivateLimitMiB = ReadMemoryLimit();

        private static long ReadMemoryLimit()
        {
            var raw = Environment.GetEnvironmentVariable("ESDNEW_PRIVATE_LIMIT_MIB");
            return long.TryParse(raw, out long value) && value >= 256 && value <= 32768 ? value : DefaultPrivateLimitMiB;
        }

        private static bool MemoryLimitReached()
        {
            using var process = System.Diagnostics.Process.GetCurrentProcess();
            if (process.PrivateMemorySize64 < PrivateLimitMiB * 1048576L) return false;
            Environment.ExitCode = 4;
            Console.Error.WriteLine($"[MEMORY GUARD] PrivateMiB={process.PrivateMemorySize64 / 1048576}; LimitMiB={PrivateLimitMiB}; stopping between records.");
            return true;
        }

        public void StartSyncLoop(int intervalSeconds, CancellationToken cancellationToken = default)
        {
            intervalSeconds = Math.Clamp(intervalSeconds, 1, 3600);
            Console.WriteLine($"[INFO] Sync started. Interval: {intervalSeconds}s, batch: {BatchSize}");
            string? lastTime = null;
            string? lastId = null;
            int failureDelay = Math.Min(300, intervalSeconds);
            var heartbeat = System.Diagnostics.Stopwatch.StartNew();
            string? progressFile = Environment.GetEnvironmentVariable("ESDNEW_PROGRESS_FILE");
            void Progress()
            {
                if (string.IsNullOrEmpty(progressFile)) return;
                // Supervisor supplies an isolated per-launch file; update only from the worker thread.
                File.WriteAllText(progressFile, DateTime.UtcNow.ToString("O", CultureInfo.InvariantCulture));
            }
            void Wait(int seconds)
            {
                var remaining = TimeSpan.FromSeconds(seconds);
                while (remaining > TimeSpan.Zero && !cancellationToken.IsCancellationRequested)
                {
                    Progress();
                    var slice = remaining > TimeSpan.FromSeconds(15) ? TimeSpan.FromSeconds(15) : remaining;
                    if (cancellationToken.WaitHandle.WaitOne(slice)) break;
                    remaining -= slice;
                }
            }
            long totalSynced = 0;
            long totalFailed = 0;
            var backlogTimer = System.Diagnostics.Stopwatch.StartNew();

            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    Progress();
                    if (MemoryLimitReached()) return;
                    if (heartbeat.Elapsed >= TimeSpan.FromMinutes(1))
                    {
                        using var process = System.Diagnostics.Process.GetCurrentProcess();
                        Console.WriteLine($"[HEARTBEAT] Synced={totalSynced}; FailedAttempts={totalFailed}; WorkingSetMiB={process.WorkingSet64 / 1048576}; PrivateMiB={process.PrivateMemorySize64 / 1048576}; ManagedMiB={GC.GetTotalMemory(false) / 1048576}");
                        heartbeat.Restart();
                    }
                    if (backlogTimer.Elapsed >= TimeSpan.FromMinutes(5))
                    {
                        ReportBacklog();
                        backlogTimer.Restart();
                    }
                    var pending = GetPendingSyncItems(lastTime, lastId);
                    if (pending.Count == 0)
                    {
                        lastTime = null;
                        lastId = null;
                        failureDelay = Math.Min(300, intervalSeconds);
                        Wait(intervalSeconds);
                        continue;
                    }

                    int failed = 0;
                    int synced = 0;
                    bool sqlUnavailable = false;
                    foreach (var item in pending)
                    {
                        if (cancellationToken.IsCancellationRequested) break;
                        Progress();
                        if (MemoryLimitReached()) return;
                        if (TryLoadPayload(item))
                        {
                            try
                            {
                                if (TrySyncToSqlServer(item, out sqlUnavailable))
                                {
                                    MarkAsSynced(item.Id);
                                    synced++;
                                }
                                else
                                {
                                    failed++;
                                }
                            }
                            finally
                            {
                                item.Payload = string.Empty;
                            }
                        }
                        else
                        {
                            failed++;
                        }
                        // Stop this batch on connectivity failure; retry the same cursor after backoff.
                        if (sqlUnavailable) break;
                        // Other failed entries remain pending and are retried on the next sweep.
                        lastTime = item.CreationTime;
                        lastId = item.Id;
                    }
                    totalSynced += synced;
                    totalFailed += failed;
                    Console.WriteLine($"[BATCH] Synced={synced}; Pending retry={failed}; TotalSynced={totalSynced}");
                    if (failed > 0)
                    {
                        Wait(failureDelay);
                        failureDelay = Math.Min(300, Math.Max(1, failureDelay) * 2);
                    }
                    else
                    {
                        failureDelay = Math.Min(300, intervalSeconds);
                        cancellationToken.WaitHandle.WaitOne(100);
                    }
                }
                catch (OutOfMemoryException)
                {
                    // Do not repeatedly attempt allocations in an exhausted process.
                    Environment.ExitCode = 1;
                    Console.Error.WriteLine("[FATAL] Out of memory. Sync stopped; unconfirmed entries remain pending.");
                    return;
                }
                catch (Exception ex)
                {
                    Console.Error.WriteLine($"[ERROR] {ex.GetType().Name}: {ex.Message}");
                    totalFailed++;
                    Wait(failureDelay);
                    failureDelay = Math.Min(300, Math.Max(1, failureDelay) * 2);
                }
            }
        }

        private void ReportBacklog()
        {
            // Bounded count: avoid a full COUNT(*) on a large production queue.
            try
            {
                using var conn = new SqliteConnection(_sqliteConnStr);
                conn.Open();
                using var cmd = new SqliteCommand("SELECT COUNT(*) FROM (SELECT 1 FROM SyncQueue WHERE IsSynced = 0 LIMIT 10001)", conn);
                cmd.CommandTimeout = 5;
                long count = Convert.ToInt64(cmd.ExecuteScalar(), CultureInfo.InvariantCulture);
                Console.WriteLine(count > 10000 ? "[BACKLOG] Pending>=10001" : $"[BACKLOG] Pending={count}");
            }
            catch (SqliteException ex)
            {
                Console.Error.WriteLine($"[BACKLOG WARN] SQLiteCode={ex.SqliteErrorCode}");
            }
        }

        private List<SyncQueueEntry> GetPendingSyncItems(string? lastTime, string? lastId)
        {
            var list = new List<SyncQueueEntry>(BatchSize);
            using var conn = new SqliteConnection(_sqliteConnStr);
            conn.Open();
            using (var temp = new SqliteCommand("PRAGMA temp_store = FILE;", conn))
                temp.ExecuteNonQuery();

            // Page metadata only; large JSON values are never collected in the list.
            string query = lastTime is null
                ? @"SELECT Id, TableName, Operation, CreationTime, IsSynced FROM SyncQueue
                    WHERE IsSynced = 0 ORDER BY CreationTime, Id LIMIT @batchSize"
                : @"SELECT Id, TableName, Operation, CreationTime, IsSynced FROM SyncQueue
                    WHERE IsSynced = 0 AND (CreationTime, Id) > (@lastTime, @lastId)
                    ORDER BY CreationTime, Id LIMIT @batchSize";
            using var cmd = new SqliteCommand(query, conn);
            if (lastTime is not null)
            {
                cmd.Parameters.AddWithValue("@lastTime", lastTime);
                cmd.Parameters.AddWithValue("@lastId", (object?)lastId ?? DBNull.Value);
            }
            cmd.Parameters.AddWithValue("@batchSize", BatchSize);
            using var reader = cmd.ExecuteReader();
            while (reader.Read())
            {
                list.Add(new SyncQueueEntry
                {
                    Id = reader.GetString(0),
                    TableName = reader.GetString(1),
                    OperationType = reader.GetString(2),
                    Payload = string.Empty,
                    CreationTime = reader.GetString(3),
                    IsSynced = reader.GetInt32(4)
                });
            }
            return list;
        }

        private bool TryLoadPayload(SyncQueueEntry item)
        {
            using var conn = new SqliteConnection(_sqliteConnStr);
            conn.Open();
            // The byte limit is evaluated by SQLite before returning the value to .NET.
            const string query = @"SELECT CASE WHEN length(CAST(Payload AS BLOB)) <= @maxBytes
                THEN Payload ELSE NULL END
                FROM SyncQueue WHERE Id = @id AND IsSynced = 0";
            using var cmd = new SqliteCommand(query, conn);
            cmd.Parameters.AddWithValue("@id", item.Id);
            cmd.Parameters.AddWithValue("@maxBytes", MaxPayloadBytes);
            using var reader = cmd.ExecuteReader();
            if (!reader.Read())
                return false;
            if (reader.IsDBNull(0))
            {
                Console.Error.WriteLine($"[WARN] Queue Id={item.Id}: empty or oversized payload; left pending for review.");
                return false;
            }
            item.Payload = reader.GetString(0);
            return true;
        }

        private bool TrySyncToSqlServer(SyncQueueEntry item, out bool sqlUnavailable)
        {
            sqlUnavailable = false;
            bool connected = false;
            object? payloadId = null;
            string operation = (item.OperationType ?? string.Empty).Trim().ToUpperInvariant();

            try
            {
                using var document = JsonDocument.Parse(item.Payload);
                var data = document.RootElement;
                if (data.ValueKind != JsonValueKind.Object)
                    throw new InvalidDataException("Queue payload must be a JSON object.");

                var columnNames = new List<string>();
                var paramNames = new List<string>();
                var parameters = new List<SqlParameter>();
                var assignments = new List<string>();
                var seenColumns = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

                foreach (var prop in data.EnumerateObject())
                {
                    if (!seenColumns.Add(prop.Name))
                        throw new InvalidDataException($"Duplicate payload column: {prop.Name}");

                    string column = prop.Name.Equals("Id", StringComparison.OrdinalIgnoreCase)
                        ? "[Id]"
                        : QuoteIdentifier(prop.Name);
                    string paramName = prop.Name.Equals("Id", StringComparison.OrdinalIgnoreCase)
                        ? "@Id"
                        : $"@p{parameters.Count}";

                    columnNames.Add(column);
                    paramNames.Add(paramName);
                    if (!prop.Name.Equals("Id", StringComparison.OrdinalIgnoreCase))
                        assignments.Add($"{column} = {paramName}");

                    object value;
                    SqlDbType sqlDbType = SqlDbType.NVarChar;

                    switch (prop.Value.ValueKind)
                    {
                        case JsonValueKind.Number:
                            if (prop.Value.TryGetInt32(out int intVal))
                            {
                                value = intVal;
                                sqlDbType = SqlDbType.Int;
                            }
                            else if (prop.Value.TryGetInt64(out long longVal))
                            {
                                value = longVal;
                                sqlDbType = SqlDbType.BigInt;
                            }
                            else if (prop.Value.TryGetDecimal(out decimal decimalVal))
                            {
                                value = decimalVal;
                                sqlDbType = SqlDbType.Decimal;
                            }
                            else if (prop.Value.TryGetDouble(out double dblVal))
                            {
                                value = dblVal;
                                sqlDbType = SqlDbType.Float;
                            }
                            else
                            {
                                throw new InvalidDataException($"Unsupported numeric value for column {prop.Name}.");
                            }
                            break;

                        case JsonValueKind.True:
                        case JsonValueKind.False:
                            value = prop.Value.GetBoolean();
                            sqlDbType = SqlDbType.Bit;
                            break;

                        case JsonValueKind.String:
                            string? strVal = prop.Value.GetString();
                            value = strVal ?? (object)DBNull.Value;

                            if (!string.IsNullOrEmpty(strVal) &&
                                (prop.Name.Contains("time", StringComparison.OrdinalIgnoreCase) ||
                                 prop.Name.Contains("date", StringComparison.OrdinalIgnoreCase)))
                            {
                                if (!DateTime.TryParse(
                                    strVal,
                                    CultureInfo.InvariantCulture,
                                    DateTimeStyles.AllowWhiteSpaces | DateTimeStyles.AssumeLocal,
                                    out DateTime dtVal))
                                {
                                    throw new InvalidDataException($"Invalid date/time value in column {prop.Name}; queue retained.");
                                }

                                // SQL Server datetime starts at 1753-01-01. Never coerce sentinel dates
                                // such as 0001-01-01 into a different business date.
                                if (dtVal < System.Data.SqlTypes.SqlDateTime.MinValue.Value ||
                                    dtVal > System.Data.SqlTypes.SqlDateTime.MaxValue.Value)
                                {
                                    throw new InvalidDataException($"Date/time out of SQL Server datetime range in column {prop.Name}; queue retained.");
                                }

                                value = dtVal;
                                sqlDbType = SqlDbType.DateTime;
                            }
                            break;

                        case JsonValueKind.Null:
                        case JsonValueKind.Undefined:
                            value = DBNull.Value;
                            break;

                        default:
                            value = prop.Value.ToString();
                            sqlDbType = SqlDbType.NVarChar;
                            break;
                    }

                    var parameter = new SqlParameter(paramName, sqlDbType)
                    {
                        Value = value ?? DBNull.Value
                    };
                    parameters.Add(parameter);

                    if (prop.Name.Equals("Id", StringComparison.OrdinalIgnoreCase))
                        payloadId = value;
                }

                if (payloadId is null || payloadId == DBNull.Value)
                    throw new InvalidDataException("Payload must contain a non-null Id.");

                string targetTable = QuoteTableIdentifier(item.TableName);
                string commandText;

                switch (operation)
                {
                    case "INSERT":
                        commandText = $@"
                            IF NOT EXISTS (SELECT 1 FROM {targetTable} WHERE [Id] = @Id)
                            BEGIN
                                INSERT INTO {targetTable} ({string.Join(",", columnNames)})
                                VALUES ({string.Join(",", paramNames)})
                            END";
                        break;

                    case "UPDATE":
                        if (assignments.Count == 0)
                            throw new InvalidDataException("UPDATE payload must contain at least one column besides Id.");
                        commandText = $@"
                            SET NOCOUNT ON;
                            IF NOT EXISTS (SELECT 1 FROM {targetTable} WHERE [Id] = @Id)
                            BEGIN
                                RAISERROR('UPDATE target row not found; queue retained.', 16, 1);
                                RETURN;
                            END;
                            UPDATE {targetTable}
                            SET {string.Join(",", assignments)}
                            WHERE [Id] = @Id;
                            IF @@ROWCOUNT = 0
                            BEGIN
                                RAISERROR('UPDATE target row disappeared; queue retained.', 16, 1);
                                RETURN;
                            END;";
                        break;

                    case "DELETE":
                        commandText = $"DELETE FROM {targetTable} WHERE [Id] = @Id;";
                        break;

                    default:
                        throw new InvalidDataException($"Unsupported queue operation '{item.OperationType}'; expected INSERT, UPDATE or DELETE.");
                }

                using var conn = new SqlConnection(_sqlServerConnStr);
                conn.Open();
                connected = true;

                using var cmd = new SqlCommand(commandText, conn);
                cmd.CommandTimeout = 30;
                cmd.Parameters.AddRange(parameters.ToArray());
                cmd.ExecuteNonQuery();

                if (operation == "DELETE")
                    Console.WriteLine($"[SQL DELETE] Queue Id={item.Id}; target Id={payloadId}; delete is idempotent.");
                else if (operation == "UPDATE")
                    Console.WriteLine($"[SQL UPDATE] Queue Id={item.Id}; target Id={payloadId}; updated.");
                else if (operation == "INSERT")
                    Console.WriteLine($"[SQL INSERT] Queue Id={item.Id}; target Id={payloadId}; inserted or already present.");

                return true;
            }
            catch (OutOfMemoryException)
            {
                throw;
            }
            catch (SqlException ex)
            {
                sqlUnavailable = !connected || ex.Class >= 20 || ex.Number is -2 or 53 or 64 or 233 or 10053 or 10054 or 10060;

                // Only INSERT is idempotently acknowledged by an existing target Id.
                // Never use this shortcut for UPDATE: a duplicate EsdNo on another Id must stay pending.
                if (operation == "INSERT" && connected && ex.Number is 2601 or 2627 &&
                    payloadId is not null && payloadId != DBNull.Value)
                {
                    try
                    {
                        if (TargetRowExists(item.TableName, payloadId))
                        {
                            Console.WriteLine($"[SQL DUPLICATE] Queue Id={item.Id}; target Id already exists; acknowledging idempotent INSERT replay.");
                            return true;
                        }
                    }
                    catch (Exception verifyEx)
                    {
                        Console.Error.WriteLine($"[DUPLICATE VERIFY ERROR] Queue Id={item.Id}; Type={verifyEx.GetType().Name}");
                    }
                }

                Console.Error.WriteLine($"[SQL ERROR] Queue Id={item.Id}; Operation={operation}; Number={ex.Number}; Class={ex.Class}; State={ex.State}; Procedure={ex.Procedure}; Line={ex.LineNumber}; ConnectivityOrTimeout={sqlUnavailable}; Detail={SafeSqlMessage(ex.Message)}");
                return false;
            }
            catch (InvalidDataException ex)
            {
                Console.Error.WriteLine($"[VALIDATION ERROR] Queue Id={item.Id}; Operation={operation}; Detail={SafeSqlMessage(ex.Message)}");
                return false;
            }
            catch (Exception ex)
            {
                sqlUnavailable = !connected;
                Console.Error.WriteLine($"[SYNC ERROR] Queue Id={item.Id}; Operation={operation}; Type={ex.GetType().Name}; Detail={SafeSqlMessage(ex.Message)}");
                return false;
            }
        }

        private bool TargetRowExists(string tableName, object idValue)
        {
            using var conn = new SqlConnection(_sqlServerConnStr);
            conn.Open();
            string table = QuoteTableIdentifier(tableName);
            using var cmd = new SqlCommand($"SELECT CASE WHEN EXISTS (SELECT 1 FROM {table} WHERE [Id] = @Id) THEN 1 ELSE 0 END", conn);
            cmd.CommandTimeout = 10;
            cmd.Parameters.AddWithValue("@Id", idValue);
            return Convert.ToInt32(cmd.ExecuteScalar(), CultureInfo.InvariantCulture) == 1;
        }

        private static string SafeSqlMessage(string message)
        {
            // SQL Server 2627/2601 messages can include actual duplicate key values.
            string safe = System.Text.RegularExpressions.Regex.Replace(
                message ?? string.Empty,
                @"The duplicate key value is \([^\r\n]*?\)\.",
                "The duplicate key value is [REDACTED].",
                System.Text.RegularExpressions.RegexOptions.IgnoreCase);
            return safe.Length <= 400 ? safe : safe.Substring(0, 400);
        }

        private static string QuoteTableIdentifier(string name)
        {
            if (string.IsNullOrWhiteSpace(name))
                throw new InvalidDataException("Invalid SQL table name.");

            var parts = name.Split('.');
            if (parts.Length < 1 || parts.Length > 2 || parts.Any(string.IsNullOrWhiteSpace))
                throw new InvalidDataException("Invalid SQL table name; only Table or Schema.Table is allowed.");

            return string.Join(".", parts.Select(QuoteIdentifier));
        }

        private static string QuoteIdentifier(string name)
        {
            if (string.IsNullOrWhiteSpace(name) || name.Length > 128)
                throw new InvalidDataException("Invalid SQL identifier.");
            return "[" + name.Replace("]", "]]") + "]";
        }

        private void MarkAsSynced(string id)
        {
            using var conn = new SqliteConnection(_sqliteConnStr);
            conn.Open();

            const string sql = "UPDATE SyncQueue SET IsSynced = 1 WHERE Id = @id AND IsSynced = 0";
            using var cmd = new SqliteCommand(sql, conn);
            cmd.Parameters.AddWithValue("@id", id);
            cmd.ExecuteNonQuery();
        }
    }
}

