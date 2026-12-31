using RabbitMQ.Client;
using System.Text;

var factory = new ConnectionFactory
{
    HostName = "localhost",
    UserName = "guest",
    Password = "guest",
    ClientProvidedName = "FanoutProducer"
};

// Creating connection and channel
using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync(new CreateChannelOptions(
    publisherConfirmationsEnabled: true,
    publisherConfirmationTrackingEnabled: true
    ));

// Define exchangkey
string exchangeName = "FanoutExchange";

// Declare and bind
await channel.ExchangeDeclareAsync(exchangeName, ExchangeType.Fanout, durable: true);

// Publish message
for (int i = 0; i < 50; i++)
{
    string message = $"RabbitMq Fanout Exchange - Message {i}";
    var body = Encoding.UTF8.GetBytes(message);
    await channel.BasicPublishAsync(exchange: exchangeName,
        routingKey: string.Empty,
        body: body,
        mandatory: true,
        basicProperties: new BasicProperties
        {
            Persistent = true
        });
    Console.WriteLine($"Message {i} sent");
}