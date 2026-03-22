using Common;
using Confluent.Kafka;
using System.Globalization;
using System.Threading.Channels;

namespace Accumulator;

internal class Program
{
    private static readonly Channel<int> _channel = Channel.CreateUnbounded<int>();
    private static readonly TimeSpan _timeout = TimeSpan.FromSeconds(1);
    private const int BatchSize = 100;

    static async Task Main(string[] args)
    {
        Console.WriteLine($"Run accumulator. Press Ctrl-C to exit.");

        using var cts = new CancellationTokenSource();
        Console.CancelKeyPress += (_, e) =>
        {
            Console.WriteLine("Cancel signal received. Shutting down...");
            e.Cancel = true;
            cts.Cancel();
        };

        var t1 = Task.Run(() => ConsumeExternal(cts.Token), cts.Token);
        var t2 = Task.Run(() => Batch(cts.Token), cts.Token);
        await Task.WhenAll(t1, t2);
    }

    private static void ConsumeExternal(CancellationToken ct)
    {
        var settings = new Settings();
        var config = new ConsumerConfig
        {
            BootstrapServers = settings.BootstrapServers,
            GroupId = settings.ExternalGroupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
        };

        using var consumer = new ConsumerBuilder<Ignore, string>(config).Build();
        consumer.Subscribe(settings.ExternalTopic);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                var result = consumer.Consume(ct);
                if (int.TryParse(result.Message.Value, out int val))
                {
                    _channel.Writer.TryWrite(val);
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
        finally
        {
            consumer.Close();
        }
    }

    private static async Task Batch(CancellationToken ct)
    {
        var settings = new Settings();
        var config = new ProducerConfig
        {
            BootstrapServers = settings.BootstrapServers
        };

        using var producer = new ProducerBuilder<string, string>(config).Build();

        var currentBatch = new List<int>(BatchSize);
        while (!ct.IsCancellationRequested)
        {
            try
            {
                using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
                timeoutCts.CancelAfter(_timeout);

                if (await _channel.Reader.WaitToReadAsync(timeoutCts.Token))
                {
                    if (_channel.Reader.TryRead(out int item))
                    {
                        currentBatch.Add(item);

                        if (currentBatch.Count >= BatchSize)
                        {
                            await SendBatch(producer, settings, currentBatch, ct);
                            currentBatch.Clear();
                        }
                    }
                }
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                if (currentBatch.Count > 0)
                {
                    await SendBatch(producer, settings, currentBatch, ct);
                    currentBatch.Clear();
                }
            }
        }
    }

    private static async Task SendBatch(
        IProducer<string, string> producer,
        Settings settings,
        List<int> batch,
        CancellationToken ct)
    {
        var topic = settings.InternalTopic;
        var gs = batch
            .GroupBy(b => b)
            .Select(g => new { Key = g.Key, Value = string.Join(',', g) })
            .OrderBy(s => s.Key);

        foreach (var g in gs)
        {
            var msg = new Message<string, string>
            {
                Key = g.Key.ToString(CultureInfo.InvariantCulture),
                Value = g.Value,
            };

            await producer.ProduceAsync(topic, msg, ct);
            Console.WriteLine($"[Sent]: {g.Value}");
        }
    }
}
