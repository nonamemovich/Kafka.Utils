using System;
using System.Collections.Generic;
using System.Text;

namespace Kafka.Utils.Domain.Exceptions
{
    public class InfraException : Exception
    {
        public InfraException(string message)
            : base(message)
        {
        }
    }
}
