using Common;
using Confluent.Kafka;
using System.Globalization;

namespace ControlProducer;

internal class Program
{
    static void Main(string[] args)
    {
        var command = Enum.Parse<ControlCommandType>(args[0], ignoreCase: true);
        var number = int.Parse(args[1], CultureInfo.InvariantCulture);
        var value = ControlCommand.ToProduce(command, number);

        var settings = new Settings();
        var config = new ProducerConfig
        {
            BootstrapServers = settings.BootstrapServers,
            Acks = Acks.All
        };

        using var producer = new ProducerBuilder<string, string>(config).Build();

        try
        {
            var topic = settings.ControlTopic;
            var msg = new Message<string, string>
            {
                Key = number.ToString(CultureInfo.InvariantCulture),
                Value = value
            };
            producer.Produce(topic, msg);
            producer.Flush();
            Console.WriteLine($"[Sent]: '{value}'");
        }
        catch (ProduceException<Null, string> e)
        {
            Console.WriteLine($"[Error]: {e.Error.Reason}");
        }
    }
}
