using Producer;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.Configure<KafkaProducerConfigs>(builder.Configuration.GetSection("Kafka"));
builder.Services.AddHostedService<Worker>();

var host = builder.Build();
host.Run();
