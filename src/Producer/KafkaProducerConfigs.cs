namespace Producer;

public class KafkaProducerConfigs
{
    public required string BootstrapServers { get; set; }
    public required string Topic { get; set; }
    public required string ClientId { get; set; }
}
