// See https://aka.ms/new-console-template for more information
using Microsoft.Extensions.Configuration;
using SQLitePCL;
using SyncQueueSQLliteToSQLServer.Services;


class Program
{
    static void Main()
    {
        Batteries.Init();  // Khởi tạo provider cho SQLite
        var config = new ConfigurationBuilder()
            .AddJsonFile("appsettings.json", optional: false)
            .Build();

        var sqliteConn = config.GetConnectionString("SQLite");
        var sqlServerConn = config.GetConnectionString("SqlServer");
        int interval = config.GetValue<int>("PollingIntervalSeconds");

        var service = new SyncService(sqliteConn, sqlServerConn);
        service.StartSyncLoop(interval);
    }
}
