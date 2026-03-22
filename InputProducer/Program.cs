using Common;
using Confluent.Kafka;
using System.Globalization;

namespace InputProducer;

internal class Program
{
    static async Task Main(string[] args)
    {
        int delay;
        if (args.Length < 1)
            delay = 2000;
        else
            delay = int.Parse(args[0], CultureInfo.InvariantCulture);
        Console.WriteLine($"Run producer with delay {delay}ms. Press Ctrl-C to exit.");

        using var cts = new CancellationTokenSource();
        Console.CancelKeyPress += (_, e) =>
        {
            Console.WriteLine("Cancel signal received. Shutting down...");
            e.Cancel = true;
            cts.Cancel();
        };

        var settings = new Settings();
        var config = new ProducerConfig
        {
            BootstrapServers = settings.BootstrapServers
        };

        var rnd = new Random();

        await Task.Run(async () =>
        {
            using var producer = new ProducerBuilder<string, string>(config).Build();
            var topic = settings.ExternalTopic;

            while (!cts.IsCancellationRequested)
            {
                try
                {
                    var number = rnd.Next(0, 100);
                    var value = number.ToString(CultureInfo.InvariantCulture);
                    var msg = new Message<string, string>
                    {
                        Key = number.ToString(CultureInfo.InvariantCulture),
                        Value = value
                    };
                    await producer.ProduceAsync(topic, msg, cts.Token);
                    Console.WriteLine($"[Sent]: {value}");
                    await Task.Delay(delay, cts.Token);
                }
                catch (OperationCanceledException)
                {
                }
            }
        }, cts.Token);
    }
}
