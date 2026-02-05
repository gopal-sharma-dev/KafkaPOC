using Confluent.Kafka;

namespace Producer
{
    public class Worker : BackgroundService
    {
        private readonly ILogger<Worker> _logger;
        private readonly IConfiguration _configuration;
        private IProducer<string, string>? _producer;
        private string _topic = string.Empty;
        public Worker(ILogger<Worker> logger, IConfiguration configuration)
        {
            _logger = logger;
            _configuration = configuration;
        }

        public override Task StartAsync(CancellationToken cancellationToken)
        {
            var bootstrapServers = _configuration.GetSection("Kafka:BootstrapServers").Value;
            _topic = _configuration.GetSection("Kafka:Topic").Value ?? string.Empty;
            var clientId = _configuration.GetValue<string>("Kafka:ClientId");

            var kafkaConfig = _configuration.GetSection("Kafka");

            var producerConfig = new ProducerConfig
            {
                Acks = Acks.All,
                BootstrapServers = bootstrapServers,
                ClientId = clientId
            };

            //TODO: Add different handlers
            _producer = new ProducerBuilder<string, string>(producerConfig).Build();
            _logger.LogInformation("Kafka producer started");
            return base.StartAsync(cancellationToken);
        }
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            if (_logger.IsEnabled(LogLevel.Information))
            {
                _logger.LogInformation("Worker running at: {time}", DateTimeOffset.Now);
            }

            if (_producer == null || _topic == null)
            {
                _logger.LogError("Producer is not initialized OR topic is null");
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
                    var response = await _producer.ProduceAsync(_topic, message, stoppingToken);

                    if (_logger.IsEnabled(LogLevel.Information))
                    {
                        _logger.LogInformation("Produced {key} to {partition}@{offset}", message.Key, response.Partition, response.Offset);
                    }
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
