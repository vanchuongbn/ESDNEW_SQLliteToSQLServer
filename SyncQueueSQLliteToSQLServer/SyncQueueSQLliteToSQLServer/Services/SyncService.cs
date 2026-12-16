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

        public void StartSyncLoop(int intervalSeconds)
        {
            intervalSeconds = Math.Clamp(intervalSeconds, 1, 3600);
            Console.WriteLine($"[INFO] Sync started. Interval: {intervalSeconds}s, batch: {BatchSize}");
            string? lastTime = null;
            string? lastId = null;
            int failureDelay = intervalSeconds;

            while (true)
            {
                try
                {
                    var pending = GetPendingSyncItems(lastTime, lastId);
                    if (pending.Count == 0)
                    {
                        lastTime = null;
                        lastId = null;
                        failureDelay = intervalSeconds;
                        Thread.Sleep(TimeSpan.FromSeconds(intervalSeconds));
                        continue;
                    }

                    int failed = 0;
                    int synced = 0;
                    foreach (var item in pending)
                    {
                        if (TryLoadPayload(item))
                        {
                            try
                            {
                                if (TrySyncToSqlServer(item))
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
                        // Failed entries remain pending and are retried on the next sweep.
                        lastTime = item.CreationTime;
                        lastId = item.Id;
                    }
                    Console.WriteLine($"[BATCH] Synced={synced}; Pending retry={failed}");
                    if (failed > 0)
                    {
                        Thread.Sleep(TimeSpan.FromSeconds(failureDelay));
                        failureDelay = Math.Min(300, Math.Max(1, failureDelay) * 2);
                    }
                    else
                    {
                        failureDelay = intervalSeconds;
                        Thread.Sleep(100);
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
                    Thread.Sleep(TimeSpan.FromSeconds(failureDelay));
                    failureDelay = Math.Min(300, Math.Max(1, failureDelay) * 2);
                }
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
            const string query = @"SELECT Id, TableName, Operation, CreationTime, IsSynced
                FROM SyncQueue WHERE IsSynced = 0
                AND (@lastTime IS NULL OR CreationTime > @lastTime
                    OR (CreationTime = @lastTime AND Id > @lastId))
                ORDER BY CreationTime, Id LIMIT @batchSize";
            using var cmd = new SqliteCommand(query, conn);
            cmd.Parameters.AddWithValue("@lastTime", (object?)lastTime ?? DBNull.Value);
            cmd.Parameters.AddWithValue("@lastId", (object?)lastId ?? DBNull.Value);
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

        private bool TrySyncToSqlServer(SyncQueueEntry item)
        {
            try
            {
                using var conn = new SqlConnection(_sqlServerConnStr);
                conn.Open();

                using var document = JsonDocument.Parse(item.Payload);
                var data = document.RootElement;

                var columnNames = new List<string>();
                var paramNames = new List<string>();
                var parameters = new List<SqlParameter>();

                object idValue = null;

                foreach (var prop in data.EnumerateObject())
                {
                    string column = $"[{prop.Name}]";
                    string paramName = $"@{prop.Name}";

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
                            string strVal = prop.Value.GetString();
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
                        idValue = value;
                    }
                }

                if (!parameters.Any(p => p.ParameterName == "@Id") && idValue != null)
                {
                    parameters.Add(new SqlParameter("@Id", idValue));
                }

                string safeInsert = $@"
                IF NOT EXISTS (SELECT 1 FROM [{item.TableName}] WHERE Id = @Id)
                BEGIN
                    INSERT INTO [{item.TableName}] ({string.Join(",", columnNames)})
                    VALUES ({string.Join(",", paramNames)})
                END";

                using var cmd = new SqlCommand(safeInsert, conn);
                cmd.Parameters.AddRange(parameters.ToArray());
                cmd.ExecuteNonQuery();

                return true;
            }
            catch (OutOfMemoryException)
            {
                throw;
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"[SYNC ERROR] Queue Id={item.Id}; {ex.GetType().Name}: {ex.Message}");
                return false;
            }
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

