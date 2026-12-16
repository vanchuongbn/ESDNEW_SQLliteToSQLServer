using Microsoft.Extensions.Configuration;
using Microsoft.Data.Sqlite;
using Microsoft.Data.SqlClient;
using SQLitePCL;
using SyncQueueSQLliteToSQLServer.Services;
using System.Security.Cryptography;
using System.Text;

class Program
{
    static int Main()
    {
        try
        {
            Batteries.Init();
            // Retain the existing working-directory configuration convention.
            var config = new ConfigurationBuilder()
                .AddJsonFile("appsettings.json", optional: false)
                .Build();

            var sqliteConn = config.GetConnectionString("SQLite");
            var sqlServerConn = config.GetConnectionString("SqlServer");
            if (string.IsNullOrWhiteSpace(sqliteConn) || string.IsNullOrWhiteSpace(sqlServerConn))
            {
                Console.Error.WriteLine("[CONFIG ERROR] Both SQLite and SqlServer connection strings are required.");
                return 2;
            }

            var sqlite = new SqliteConnectionStringBuilder(sqliteConn);
            var sql = new SqlConnectionStringBuilder(sqlServerConn);
            if (string.IsNullOrWhiteSpace(sqlite.DataSource) || string.IsNullOrWhiteSpace(sql.DataSource))
            {
                Console.Error.WriteLine("[CONFIG ERROR] Missing data source.");
                return 2;
            }
            int interval = config.GetValue<int>("PollingIntervalSeconds");
            if (interval < 1 || interval > 3600)
            {
                Console.Error.WriteLine("[CONFIG ERROR] PollingIntervalSeconds must be between 1 and 3600.");
                return 2;
            }

            // Dedicated NEW tool lock, scoped to the canonical SQLite file path.
            string databasePath = Path.GetFullPath(sqlite.DataSource);
            if (!File.Exists(databasePath))
            {
                Console.Error.WriteLine("[CONFIG ERROR] SQLite source file not found. No database was created.");
                return 2;
            }
            sqlite.DataSource = databasePath;
            sqlite.Mode = SqliteOpenMode.ReadWrite;
            string lockKey = Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(databasePath.ToUpperInvariant())));
            using var mutex = new Mutex(false, @"Global\ESDNEW_SyncTool_" + lockKey);
            bool acquired;
            try { acquired = mutex.WaitOne(0); }
            catch (AbandonedMutexException) { acquired = true; }
            if (!acquired)
            {
                Console.Error.WriteLine("[STARTUP] Another ESD NEW instance owns this SQLite source.");
                return 3;
            }

            try
            {
                using var cancellation = new CancellationTokenSource();
                ConsoleCancelEventHandler handler = (_, e) =>
                {
                    e.Cancel = true;
                    cancellation.Cancel();
                };
                Console.CancelKeyPress += handler;
                try
                {
                    Console.WriteLine($"[STARTUP] ESD NEW; Architecture={(Environment.Is64BitProcess ? "x64" : "x86")}");
                    var service = new SyncService(sqlite.ConnectionString, sql.ConnectionString);
                    service.StartSyncLoop(interval, cancellation.Token);
                    return Environment.ExitCode;
                }
                finally { Console.CancelKeyPress -= handler; }
            }
            finally { mutex.ReleaseMutex(); }
        }
        catch (Exception ex)
        {
            // Do not print connection strings or configuration contents.
            Console.Error.WriteLine($"[FATAL STARTUP] {ex.GetType().Name}");
            return 1;
        }
    }
}
