using RabbitMQ.Client;
using System.Text;

var factory = new ConnectionFactory
{
    HostName = "localhost",
    UserName = "guest",
    Password = "guest",
    Port = 5672,
    ClientProvidedName = "HeadersProducer"
};

using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync(new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true));

// Declare exchange
string exchangeName = "HeadersExchange";
await channel.ExchangeDeclareAsync(exchangeName, ExchangeType.Headers, durable: true, autoDelete: false);

// Publishing message with headers
var headers1 = new Dictionary<string, object?>
{
    {"format", "pdf"},
    {"type", "report"}
};

await PublishMessage("Pdf Report", headers1);

var headers2 = new Dictionary<string, object?>
{
    {"format", "pdf"},
    {"type", "invoice"}
};
await PublishMessage("Pdf Invoice", headers2);

var headers3 = new Dictionary<string, object?>
{
    {"format", "xml"},
    {"type", "report"}
};
await PublishMessage("Xml Report", headers3);

var headers4 = new Dictionary<string, object?>
{
    {"format", "xml"},
    {"type", "invoice"}
};
await PublishMessage("Xml Invoice", headers4);


async Task PublishMessage(string message, Dictionary<string, object?> headers) 
{
    var body = Encoding.UTF8.GetBytes(message);
    await channel.BasicPublishAsync(exchangeName, routingKey: string.Empty, body: body, mandatory: true,
        basicProperties: new BasicProperties
        {
            Persistent = true,
            Headers = headers
        });
    Console.WriteLine($"Message Sent - {message}");
}