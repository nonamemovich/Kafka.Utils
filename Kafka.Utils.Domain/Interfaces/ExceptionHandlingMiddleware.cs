using System;
using System.Collections.Generic;
using System.Text;

namespace Kafka.Utils.Domain.Interfaces
{
    public interface ExceptionHandlingMiddleware
    {
        /// <summary>
        /// 
        /// </summary>
        /// <param name="exception"></param>
        public void LogException(Exception exception);
    }
}
