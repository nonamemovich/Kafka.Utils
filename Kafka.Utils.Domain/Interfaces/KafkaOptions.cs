using System;
using System.Collections.Generic;
using System.Text;
using Confluent.Kafka;

namespace Kafka.Utils.Domain.Interfaces
{
    public class KafkaOptions
    {
        public const string SectionName = "KafkaOptions";

        public string BootstrapServers {get; set; } = "localhost:9092";
        public string GroupId {get; set; } = "support-bot";
        public AutoOffsetReset AutoOffsetReset { get; set; } = AutoOffsetReset.Earliest;
        public bool EnableAutoCommit = true;
    }
}
