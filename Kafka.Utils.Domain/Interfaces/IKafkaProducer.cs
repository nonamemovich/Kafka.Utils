using System;
using System.Collections.Generic;
using System.Text;

namespace Kafka.Utils.Domain.Interfaces
{
    public interface IKafkaProducer
    {
        Task produce(string topic, string messsage, CancellationToken stoppingToken);
    }
}
