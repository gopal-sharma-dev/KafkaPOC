using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace Producer
{
    public class Worker : BackgroundService
    {
        private readonly ILogger<Worker> _logger;
        private readonly KafkaProducerConfigs _kafkaProducerConfigs;
        private IProducer<string, string>? _producer;
        public Worker(ILogger<Worker> logger, IOptions<KafkaProducerConfigs> kafkaProducerConfigs)
        {
            _logger = logger;
            _kafkaProducerConfigs = kafkaProducerConfigs.Value;
        }

        public override Task StartAsync(CancellationToken cancellationToken)
        {
            var producerConfig = new ProducerConfig
            {
                Acks = Acks.All,
                BootstrapServers = _kafkaProducerConfigs.BootstrapServers,
                ClientId = _kafkaProducerConfigs.ClientId
            };

            //TODO: Add different handlers
            _producer = new ProducerBuilder<string, string>(producerConfig).Build();
            _logger.LogInformation("Kafka producer started");
            return base.StartAsync(cancellationToken);
        }
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            _logger.LogInformation("Worker running at: {time}", DateTimeOffset.Now);

            if (_producer == null)
            {
                _logger.LogError("Producer is not initialized");
                return;
            }

            var counter = 1;
            while (!stoppingToken.IsCancellationRequested)
            {
                var message = new Message<string, string>
                {
                    Key = $"key-{counter}",
                    Value = $"Worker Message {counter} @ {DateTimeOffset.Now}"
                };
                try
                {
                    var response = await _producer.ProduceAsync(_kafkaProducerConfigs.Topic, message, stoppingToken);

                    Log.OrderProduced(_logger, message.Key, response.Partition.Value, response.Offset.Value);
                }
                catch (ProduceException<string, string> ex)
                {
                    _logger.LogError(ex, ex.Message);
                }
                counter++;
                await Task.Delay(10, stoppingToken);
            }
        }
    }
}
