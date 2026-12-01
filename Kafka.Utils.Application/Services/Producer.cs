using Confluent.Kafka;
using Kafka.Utils.Domain.Interfaces;
using Microsoft.Extensions.Logging;
namespace Kafka.Utils.Application.Services
{
    public class Producer : IKafkaProducer
    {
        private IProducer<Null, string> _producer;
        private readonly ExceptionHandlingMiddleware _exceptionMiddleware;
        private readonly ILogger<Producer> _logger;

        public Producer(KafkaOptions options, ExceptionHandlingMiddleware exceptionMiddleware, ILogger<Producer>  logger)
        {
            _producer = new ProducerBuilder<Null, string>(new ProducerConfig
                {
                    BootstrapServers = options.BootstrapServers
                })
                .Build();

            _exceptionMiddleware = exceptionMiddleware;
            _logger = logger;
        }
        public async Task produce(string topic, string messsage, CancellationToken stoppingToken)
        {
            try
            {
                await _producer.ProduceAsync(
                    topic,
                    new Message<Null, string>
                    {
                        Value = messsage
                    },
                    stoppingToken); 

                _logger.LogInformation($"Сообщение отправилось в топик {topic}");
            }
            catch (OperationCanceledException)
            {
                _logger.LogInformation($"отправка в топик {topic} прервана по токену отмены.");
            }
            catch (ProduceException<Null, string> ex)
            {
                _logger.LogError($"Produce error: {ex.Error.Reason}");
                _exceptionMiddleware.LogException(ex);
            }
            catch (Exception e)
            {
                _exceptionMiddleware.LogException(e);
            }

        }
    }
}
