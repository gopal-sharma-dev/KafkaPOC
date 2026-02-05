using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace Consumer
{
    public class Worker : BackgroundService
    {
        private readonly ILogger<Worker> _logger;
        private readonly IConfiguration _configuration;
        private IConsumer<string, string>? _consumer;
        private readonly KafkaConfigs _kafkaConfigs;
        public Worker(ILogger<Worker> logger, IConfiguration configuration, IOptions<KafkaConfigs> kafkaConfigs)
        {
            _logger = logger;
            _configuration = configuration;
            _kafkaConfigs = kafkaConfigs.Value;
        }
        public override Task StartAsync(CancellationToken cancellationToken)
        {
            var consumerConfig = new ConsumerConfig
            {
                BootstrapServers = _kafkaConfigs.BootstrapServers,
                GroupId = _kafkaConfigs.GroupId,
                AutoOffsetReset = _kafkaConfigs.AutoOffsetReset,
                EnableAutoCommit = _kafkaConfigs.EnableAutoCommit,
                MaxPollIntervalMs = _kafkaConfigs.MaxPollIntervalMs,
                SessionTimeoutMs = _kafkaConfigs.SessionTimeoutMs,
                HeartbeatIntervalMs = _kafkaConfigs.HeartbeatIntervalMs,
                //TODO: MaxPollRecords = _kafkaConfigs.MaxPollRecords
            };

            _consumer = new ConsumerBuilder<string, string>(consumerConfig)
                .SetErrorHandler((c, e) =>
                {
                    _logger.LogError("Error: {reason}", e.Reason);
                })
                .SetPartitionsAssignedHandler((c, partitions) =>
                {
                    _logger.LogInformation("Partitions assigned: [{partitions}]", string.Join(", ", partitions));
                })
                .SetPartitionsRevokedHandler((c, partitions) =>
                {
                    _logger.LogInformation("Partitions revoked: [{partitions}]", string.Join(", ", partitions));
                })
                .Build();

            _consumer.Subscribe(_kafkaConfigs.Topic);
            _logger.LogInformation("Kafka consumer started and subscribed to topic {topic}", _kafkaConfigs.Topic);
            return base.StartAsync(cancellationToken);
        }
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            if (_consumer == null)
            {
                _logger.LogInformation("Consumer is not initialized properly. Exiting...");
                return;
            }

            if (_logger.IsEnabled(LogLevel.Information))
            {
                _logger.LogInformation("Worker running at: {time}", DateTimeOffset.Now);
            }

            while (!stoppingToken.IsCancellationRequested)
            {


                var cr = _consumer.Consume(stoppingToken);

                if (_logger.IsEnabled(LogLevel.Information))
                {
                    _logger.LogInformation("Consumed {Key} from Partition {Partition}@{Offset}", cr.Message.Key, cr.Partition, cr.Offset);
                }

                await ConsumeMessage(cr.Message, stoppingToken);

                _consumer.Commit(cr);
                await Task.Delay(10, stoppingToken);
            }
        }

        private async Task ConsumeMessage(Message<string, string> msg, CancellationToken token)
        {

            await Task.Delay(10, token);

            _logger.LogInformation("Processed message: {Value}", msg.Value);
        }
    }
}