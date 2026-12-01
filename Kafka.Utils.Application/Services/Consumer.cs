using Confluent.Kafka;
using Kafka.Utils.Domain.Exceptions;
using Kafka.Utils.Domain.Interfaces;
using System.Text.Json;
using Microsoft.Extensions.Logging;

namespace Kafka.Utils.Application.Services
{
    public class Consumer<DTO> : IKafkaConsumer
    {
        private readonly IConsumer<string, string> _consumer;
        private readonly ExceptionHandlingMiddleware _exceptionMiddleware;

        private readonly IMessageHandler<DTO> _messageHandler;

        private readonly ILogger<Consumer<DTO>> _logger;

        private KafkaOptions _options;
        /// <summary>
        /// 
        /// </summary>
        /// <param name="topic"></param>
        /// <param name="options"></param>
        public Consumer( string topic, KafkaOptions options,
            ExceptionHandlingMiddleware exceptionMiddleware,
            IMessageHandler<DTO> messageHandler,
            ILogger<Consumer<DTO>> logger)
        {
            _consumer = (IConsumer<string, string>?)new ConsumerBuilder<Ignore, string>(
                new ConsumerConfig {
                    BootstrapServers = options.BootstrapServers,
                    GroupId = options.GroupId,
                    AutoOffsetReset = options.AutoOffsetReset,
                    EnableAutoCommit = options.EnableAutoCommit
                })
            .Build();

            if (_consumer != null) {
                _consumer.Subscribe(topic);

                _logger.LogInformation($"Консюмер подписан на топик {topic}");
            }
            else
            {
                throw new Exception("Ошибка создания консьюмера. _consumer is null");
            }

            _exceptionMiddleware = exceptionMiddleware;
            _messageHandler      = messageHandler;
            _logger              = logger;
            _options             = options; 
        }

        public async Task consumeAsync(CancellationToken stoppingToken)
        {
            DTO? result = default(DTO);

            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var consumeResult = _consumer.Consume(stoppingToken);

                    result = await DeserializeMessage(consumeResult);

                    if (!_options.EnableAutoCommit)
                        _consumer.Commit(consumeResult);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
                catch (ConsumeException ex)
                {
                    _logger.LogError($"Kafka error: {ex.Error.Reason}");
                    _exceptionMiddleware.LogException(ex);
                }
                catch (KafkaException ex)
                {
                    _logger.LogError($"Kafka error: {ex.Error.Reason}");
                    _exceptionMiddleware.LogException(ex);
                }
                catch (Exception ex)
                {
                    _exceptionMiddleware.LogException(ex);
                }


                if (result != null)
                    await _messageHandler.HandleAsync(result);
            }
        }

        public async Task<DTO> DeserializeMessage(ConsumeResult<string, string> consumeResult)
        {
            DTO? result;

            if (consumeResult.Message.Value is null)
            {
                throw new Exception("Пустое сообщение.");
            }

            try
            {
                result = JsonSerializer.Deserialize<DTO>(consumeResult.Message.Value);
            }
            catch (Exception ex)
            {
                var errorMessage = string.Format("Ошибка десериализации {0}", ex.Message);
                throw new FlowException(errorMessage);
            }

            return result;
        }
    }
}
