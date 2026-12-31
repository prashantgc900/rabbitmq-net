using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Text;

var factory = new ConnectionFactory
{
    HostName = "localhost",
    UserName = "guest",
    Password = "guest",
    Port = 5672,
    ClientProvidedName = "HeadersPdfReportConsumer"
};

using var connection = await factory.CreateConnectionAsync();
using var channel = await connection.CreateChannelAsync();

// Declare exchange and queue
string exchangeName = "HeadersExchange";
string queueName = "PdfReportQueue";
await channel.ExchangeDeclareAsync(exchangeName, ExchangeType.Headers, durable: true, autoDelete: false);
await channel.QueueDeclareAsync(queueName, exclusive: false, durable: true, autoDelete: false, arguments: null);

// Bind Queue
var bindingArgs = new Dictionary<string, object?>
{
    {"x-match", "all"},
    {"format", "pdf"},
    {"type", "report"}
};

await channel.QueueBindAsync(queueName, exchangeName, routingKey: string.Empty, arguments: bindingArgs);

// Consume Message
var consumer = new AsyncEventingBasicConsumer(channel);
consumer.ReceivedAsync += async (senders, args) =>
{
    var body = args.Body.ToArray();
    var message = Encoding.UTF8.GetString(body);
    Console.WriteLine($"Received message - {message}");

    await channel.BasicAckAsync(args.DeliveryTag, multiple: false);
};

var consumerTag = await channel.BasicConsumeAsync(queueName, autoAck: false, consumer);
Console.WriteLine("Press Enter to stop.");
Console.ReadLine();
await channel.BasicCancelAsync(consumerTag);
