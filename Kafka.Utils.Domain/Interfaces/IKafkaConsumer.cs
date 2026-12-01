using System;
using System.Collections.Generic;
using System.Text;

namespace Kafka.Utils.Domain.Interfaces
{
    public interface IKafkaConsumer
    {
        /// <summary>
        ///  Считывает сообщение из топика
        /// </summary>
        /// <param name="topic"></param>
        /// <returns></returns>
        public Task consumeAsync(CancellationToken stoppingToken);
    }
}
