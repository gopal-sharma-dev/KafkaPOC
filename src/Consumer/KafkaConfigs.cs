using Confluent.Kafka;

namespace Consumer;

public class KafkaConfigs
{
    public required string BootstrapServers { get; set; }
    public required string Topic { get; set; }
    public required string GroupId { get; set; }
    public int MaxPollIntervalMs { get; set; } = 300_000;
    public int SessionTimeoutMs { get; set; } = 10_000;
    public int HeartbeatIntervalMs { get; set; } = 3_000;
    public AutoOffsetReset AutoOffsetReset { get; set; } = AutoOffsetReset.Earliest;
    public bool EnableAutoCommit { get; set; } = false;
    public int MaxPollRecords { get; set; } = 50;
    public int RetryCount { get; set; } = 3;
    private string? _dlqTopic;

    public string DlqTopic
    {
        get => _dlqTopic ?? $"{Topic}-dlq";
        set => _dlqTopic = value;
    }
}
