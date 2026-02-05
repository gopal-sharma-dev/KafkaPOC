namespace Producer;

public static partial class Log
{
    [LoggerMessage(EventId = 1, Level = LogLevel.Information, Message = "Produced {key} to {partition}@{offset}")]
    public static partial void OrderProduced(this ILogger logger, string key, int partition, long offset);
}
