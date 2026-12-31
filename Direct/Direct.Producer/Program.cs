using RabbitMQ.Client;
using System.Text;

var factory = new ConnectionFactory
{
    HostName = "localhost",
    UserName = "guest",
    Password = "guest",
    ClientProvidedName = "DirectProducer"
};

// Creating connection and channel
using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync(new CreateChannelOptions(
    publisherConfirmationsEnabled: true,
    publisherConfirmationTrackingEnabled: true
    ));

// Define exchange, queue and routingKey
string exchangeName = "DirectExchange";
string emailQueue = "EmailQueue";
string emailRoutingKey = "direct-email";
string billingQueue = "BillingQueue";
string billingRoutingKey = "direct-billing";


// Declare and bind
await channel.ExchangeDeclareAsync(exchangeName, ExchangeType.Direct, durable: true);
await channel.QueueDeclareAsync(emailQueue, exclusive: false, autoDelete: false, durable: true, arguments: null);
await channel.QueueBindAsync(emailQueue, exchangeName, emailRoutingKey);
await channel.QueueDeclareAsync(billingQueue, exclusive: false, autoDelete: false, durable: true, arguments: null);
await channel.QueueBindAsync(billingQueue, exchangeName, billingRoutingKey);

// Publish message for email
for (int i = 0; i < 50; i++)
{
    string message = $"RabbitMq Direct Exchange for Email - Message {i}";
    var body = Encoding.UTF8.GetBytes(message);
    await channel.BasicPublishAsync(exchange: exchangeName,
        routingKey: emailRoutingKey,
        body: body,
        mandatory: true,
        basicProperties: new BasicProperties
        {
            Persistent = true
        });
    Console.WriteLine($"Email Message {i} sent");
}

// Publish message for billing
for (int i = 0; i < 50; i++)
{
    string message = $"RabbitMq Direct Exchange for Billing - Message {i}";
    var body = Encoding.UTF8.GetBytes(message);
    await channel.BasicPublishAsync(exchange: exchangeName,
        routingKey: billingRoutingKey,
        body: body,
        mandatory: true,
        basicProperties: new BasicProperties
        {
            Persistent = true
        });
    Console.WriteLine($"Billing Message {i} sent");
}

