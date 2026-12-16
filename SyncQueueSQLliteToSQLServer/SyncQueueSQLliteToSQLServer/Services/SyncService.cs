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
            try
            {
                using var conn = new SqlConnection(_sqlServerConnStr);
                conn.Open();
                connected = true;

                using var document = JsonDocument.Parse(item.Payload);
                var data = document.RootElement;

                var columnNames = new List<string>();
                var paramNames = new List<string>();
                var parameters = new List<SqlParameter>();

                foreach (var prop in data.EnumerateObject())
                {
                    string column = QuoteIdentifier(prop.Name);
                    string paramName = prop.Name == "Id" ? "@Id" : $"@p{parameters.Count}";

                    columnNames.Add(column);
                    paramNames.Add(paramName);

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
                            else if (prop.Value.TryGetDouble(out double dblVal))
                            {
                                value = dblVal;
                                sqlDbType = SqlDbType.Float;
                            }
                            else
                            {
                                value = DBNull.Value;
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
                                (prop.Name.ToLower().Contains("time") || prop.Name.ToLower().Contains("date")))
                            {
                                string rawStr = strVal;
                                int dotIndex = rawStr.IndexOf('.');
                                if (dotIndex > 0)
                                {
                                    rawStr = rawStr.Substring(0, dotIndex);
                                }

                                string[] formats =
                                {
                                    "yyyy-MM-dd HH:mm:ss",
                                    "yyyy-MM-ddTHH:mm:ss"
                                };

                                if (DateTime.TryParseExact(rawStr, formats, CultureInfo.InvariantCulture, DateTimeStyles.AssumeLocal, out DateTime dtVal))
                                {
                                    value = dtVal;
                                    sqlDbType = SqlDbType.DateTime;
                                    // Preserve existing datetime conversion without verbose logging.
                                }
                                else
                                {
                                    // Preserve original string when datetime parsing fails.
                                }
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

                    if (prop.Name == "Id")
                    {
                        payloadId = value;
                    }
                }

                if (payloadId is null || payloadId == DBNull.Value)
                    throw new InvalidDataException("Payload must contain a non-null Id.");
                string targetTable = QuoteIdentifier(item.TableName);

                string safeInsert = $@"
                IF NOT EXISTS (SELECT 1 FROM {targetTable} WHERE Id = @Id)
                BEGIN
                    INSERT INTO {targetTable} ({string.Join(",", columnNames)})
                    VALUES ({string.Join(",", paramNames)})
                END";

                using var cmd = new SqlCommand(safeInsert, conn);
                cmd.CommandTimeout = 30;
                cmd.Parameters.AddRange(parameters.ToArray());
                cmd.ExecuteNonQuery();

                return true;
            }
            catch (OutOfMemoryException)
            {
                throw;
            }
            catch (SqlException ex)
            {
                sqlUnavailable = !connected || ex.Class >= 20 || ex.Number is -2 or 53 or 64 or 233 or 10053 or 10054 or 10060;

                // A duplicate is acknowledged only when this exact payload Id is already in the target.
                // A collision on another UNIQUE key remains pending for investigation.
                if (connected && ex.Number is 2601 or 2627 && payloadId is not null && payloadId != DBNull.Value)
                {
                    try
                    {
                        if (TargetRowExists(item.TableName, payloadId))
                        {
                            Console.WriteLine($"[SQL DUPLICATE] Queue Id={item.Id}; target Id already exists; acknowledging idempotent replay.");
                            return true;
                        }
                    }
                    catch (Exception verifyEx)
                    {
                        Console.Error.WriteLine($"[DUPLICATE VERIFY ERROR] Queue Id={item.Id}; Type={verifyEx.GetType().Name}");
                    }
                }

                Console.Error.WriteLine($"[SQL ERROR] Queue Id={item.Id}; Number={ex.Number}; Class={ex.Class}; State={ex.State}; Procedure={ex.Procedure}; Line={ex.LineNumber}; ConnectivityOrTimeout={sqlUnavailable}; Detail={SafeSqlMessage(ex.Message)}");
                return false;
            }
            catch (Exception ex)
            {
                sqlUnavailable = !connected;
                Console.Error.WriteLine($"[SYNC ERROR] Queue Id={item.Id}; Type={ex.GetType().Name}; Detail={SafeSqlMessage(ex.Message)}");
                return false;
            }
        }

        private bool TargetRowExists(string tableName, object idValue)
        {
            using var conn = new SqlConnection(_sqlServerConnStr);
            conn.Open();
            string table = QuoteIdentifier(tableName);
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

