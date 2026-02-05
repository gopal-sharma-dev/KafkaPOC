using Confluent.Kafka;
using Microsoft.Extensions.Options;

namespace Consumer;

public class Worker : BackgroundService
{
    private readonly ILogger<Worker> _logger;
    private IConsumer<string, string>? _consumer;
    private readonly KafkaConfigs _kafkaConfigs;
    public Worker(ILogger<Worker> logger, IOptions<KafkaConfigs> kafkaConfigs)
    {
        _logger = logger;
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

        var dlqProducer = CreateProducer();
        int maxPollRecords = _kafkaConfigs.MaxPollRecords;
        int maxRetryAttempts = _kafkaConfigs.RetryCount;
        var batch = new List<ConsumeResult<string, string>>(maxPollRecords);

        while (!stoppingToken.IsCancellationRequested)
        {

            try
            {
                await FetchInBatch(maxPollRecords, batch, stoppingToken);

                if (batch.Count == 0)
                {
                    await Task.Delay(100, stoppingToken);
                    continue;
                }

                _consumer.Pause(_consumer.Assignment);
                await ConsumewithHeartBeat(dlqProducer, maxRetryAttempts, batch, stoppingToken);
            }

            catch (OperationCanceledException)
            {
                _logger.LogInformation("Operation cancelled. Exiting...");
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Unexpected error: {message}", ex.Message);
                throw;
            }
            finally
            {
                batch.Clear();
                _consumer.Resume(_consumer.Assignment);
            }
        }
    }

    private async Task ConsumewithHeartBeat(IProducer<string, string> dlqProducer, int maxRetryAttempts, List<ConsumeResult<string, string>> batch, CancellationToken stoppingToken)
    {
        foreach (var cr in batch)
        {
            var success = await ConsumeMessageWithRetry(cr, maxRetryAttempts, stoppingToken);
            if (!success)
            {
                await SendToDlqAsync(dlqProducer, cr);
            }
            _consumer!.Commit(cr);
        }
    }

    private async Task FetchInBatch(int maxPollRecords, List<ConsumeResult<string, string>> batch, CancellationToken stoppingToken)
    {
        var maxWaitTime = TimeSpan.FromSeconds(1);
        var batchStartTime = DateTime.UtcNow;
        while (batch.Count < maxPollRecords && (DateTime.UtcNow - batchStartTime) <= maxWaitTime && !stoppingToken.IsCancellationRequested)
        {
            try
            {
                var cr = _consumer!.Consume(TimeSpan.FromMilliseconds(200));
                if (cr == null)
                {
                    await Task.Delay(50, stoppingToken);
                    continue;
                }
                batch.Add(cr);
            }

            catch (ConsumeException ex)
            {
                _logger.LogError(ex, "Error consuming message: {reason}", ex.Error.Reason);
            }
        }
    }

    private async Task SendToDlqAsync(IProducer<string, string> dlqProducer, ConsumeResult<string, string> cr)
    {
        _logger.LogError("Max retry attempts reached for message {Key}. Sending to DLQ.", cr.Message.Key);

        try
        {
            var response = await dlqProducer.ProduceAsync(_kafkaConfigs.DlqTopic, new Message<string, string>
            {
                Key = cr.Message.Key,
                Value = cr.Message.Value
            });
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to send message {Key} to DLQ: {reason}", cr.Message.Key, ex.Message);
        }
    }

    private async Task<bool> ConsumeMessageWithRetry(ConsumeResult<string, string> msg, int maxRetryCount, CancellationToken token)
    {
        for (int i = 0; i < maxRetryCount; i++)
        {
            try
            {
                await ConsumeMessageAsync(msg.Message, token);
                Log.OrderConsumed(_logger, msg.Message.Key, msg.Partition.Value, msg.Offset.Value);
                return true;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Error processing message {Key}. Attempt {Attempt} of {MaxAttempts}", msg.Message.Key, i + 1, maxRetryCount);
            }
        }
        return false;
    }

    private async Task ConsumeMessageAsync(Message<string, string> msg, CancellationToken token)
    {
        await Task.Delay(10, token);
        _logger.LogInformation("Processed message: {Value}", msg.Value);
    }

    private IProducer<string, string> CreateProducer() => new ProducerBuilder<string, string>(new ProducerConfig
    {
        Acks = Acks.All,
        BootstrapServers = _kafkaConfigs.BootstrapServers,
    }).Build();
}