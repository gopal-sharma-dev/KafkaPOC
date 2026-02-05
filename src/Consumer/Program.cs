using Consumer;

var builder = Host.CreateApplicationBuilder(args);
builder.Services.Configure<KafkaConfigs>(builder.Configuration.GetSection("kafka"));
builder.Services.AddHostedService<Worker>();

var host = builder.Build();
host.Run();
