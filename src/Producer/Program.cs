using Microsoft.Extensions.DependencyInjection;
using KafkaFlow.Producers;
using KafkaFlow.Serializer;
using KafkaFlow;
using Producer;

var services = new ServiceCollection();

const string topicName = "sample-topic";
string[] brokers = ["172.20.39.210:9092", "172.20.39.210:9093", "172.20.39.210:9094"];
const string producerName = "sample-producer";

services.AddKafka(
    kafka => kafka
        .UseConsoleLog()
        .AddCluster(
            cluster => cluster
                .WithBrokers(brokers)
                .CreateTopicIfNotExists(topicName, 1, 1)
                .AddProducer(
                    producerName,
                    producer => producer
                        .WithAcks(Acks.Leader)
                        .AddMiddlewares(m =>
                            m.AddSerializer<JsonCoreSerializer>()))));

var serviceProvider = services.BuildServiceProvider();

var producer = serviceProvider
    .GetRequiredService<IProducerAccessor>()
    .GetProducer(producerName);


var isParallel = true;

if (isParallel)
{
    Console.WriteLine("Message sent start!");
    
    List<Task> tasks = new();

    foreach (var i in Enumerable.Range(0, 30))
    {
        tasks.Add(producer.ProduceAsync(topicName,
                            null,
                            new HelloMessage { Text = "Hello!" }));
    }

    await Task.WhenAll(tasks);
}
else
{
    Console.WriteLine("Message sent start!");

    await producer.ProduceAsync(topicName,
                                null,
                                new HelloMessage { Text = "Hello!" });
}

Console.WriteLine("Message sent!");
