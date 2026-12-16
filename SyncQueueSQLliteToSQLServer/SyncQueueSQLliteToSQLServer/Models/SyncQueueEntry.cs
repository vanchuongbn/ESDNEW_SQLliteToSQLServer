using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace SyncQueueSQLliteToSQLServer.Models
{
    public class SyncQueueEntry
    {
        public string Id { get; set; } = "";
        public string TableName { get; set; } = "";
        public string OperationType { get; set; } = "";
        public string Payload { get; set; } = "";
        public string CreationTime { get; set; } = "";
        public int IsSynced { get; set; }
    }
}
