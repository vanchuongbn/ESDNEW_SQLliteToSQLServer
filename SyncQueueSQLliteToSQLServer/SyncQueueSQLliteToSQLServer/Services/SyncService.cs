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

        public void StartSyncLoop(int intervalSeconds)
        {
            Console.WriteLine($"[INFO] Sync started. Interval: {intervalSeconds}s");

            while (true)
            {
                try
                {
                    var pending = GetPendingSyncItems();

                    foreach (var item in pending)
                    {
                        Console.WriteLine($"[SYNC] {item.TableName} - {item.OperationType}");

                        if (TrySyncToSqlServer(item))
                        {
                            MarkAsSynced(item.Id);
                        }
                    }
                }
                catch (Exception ex)
                {
                    Console.WriteLine("[ERROR] " + ex.Message);
                }

                Thread.Sleep(intervalSeconds * 1000);
            }
        }

        private List<SyncQueueEntry> GetPendingSyncItems()
        {
            var list = new List<SyncQueueEntry>();

            using var conn = new SqliteConnection(_sqliteConnStr);
            conn.Open();

            string query = @"SELECT Id, TableName, Operation, Payload, CreationTime, IsSynced
                             FROM SyncQueue WHERE IsSynced = 0 ORDER BY CreationTime";

            using var cmd = new SqliteCommand(query, conn);
            using var reader = cmd.ExecuteReader();
            while (reader.Read())
            {
                list.Add(new SyncQueueEntry
                {
                    Id = reader.GetString(0),
                    TableName = reader.GetString(1),
                    OperationType = reader.GetString(2),
                    Payload = reader.GetString(3),
                    CreationTime = reader.GetString(4),
                    IsSynced = reader.GetInt32(5)
                });
            }

            return list;
        }

        private bool TrySyncToSqlServer(SyncQueueEntry item)
        {
            try
            {
                using var conn = new SqlConnection(_sqlServerConnStr);
                conn.Open();

                File.AppendAllText("log.txt", $"[PAYLOAD RAW] {item.Payload}{Environment.NewLine}");

                var data = JsonDocument.Parse(item.Payload).RootElement;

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
                                    Console.WriteLine($"[DATETIME FIXED] Parsed: {dtVal:yyyy-MM-dd HH:mm:ss}");
                                }
                                else
                                {
                                    Console.WriteLine($"[WARN] Không parse được datetime: {strVal}");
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

                Console.WriteLine("[SQL] " + safeInsert);
                foreach (var p in parameters)
                {
                    Console.WriteLine($"  >> {p.ParameterName} = {p.Value} ({p.SqlDbType})");
                }

                using var cmd = new SqlCommand(safeInsert, conn);
                cmd.Parameters.AddRange(parameters.ToArray());
                cmd.ExecuteNonQuery();

                return true;
            }
            catch (Exception ex)
            {
                Console.WriteLine("[SYNC ERROR] " + ex.Message);
                File.AppendAllText("log.txt", $"[SYNC ERROR] {ex.Message}{Environment.NewLine}");
                return false;
            }
        }

        private void MarkAsSynced(string id)
        {
            using var conn = new SqliteConnection(_sqliteConnStr);
            conn.Open();

            string sql = $"UPDATE SyncQueue SET IsSynced = 1 WHERE Id = '{id}'";
            using var cmd = new SqliteCommand(sql, conn);
            cmd.ExecuteNonQuery();
        }
    }
}

