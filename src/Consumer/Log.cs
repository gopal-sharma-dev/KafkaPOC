namespace Consumer;

public static partial class Log
{
    [LoggerMessage(EventId = 1, Level = LogLevel.Information, Message = "Consumed {key} from {partition}@{offset}")]
    public static partial void OrderConsumed(this ILogger logger, string key, int partition, long offset);
}
