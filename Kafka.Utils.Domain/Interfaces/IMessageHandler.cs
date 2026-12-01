using System;
using System.Collections.Generic;
using System.Text;

namespace Kafka.Utils.Domain.Interfaces
{
    public interface IMessageHandler<DTO>
    {
        Task HandleAsync(DTO message);
    }
}
