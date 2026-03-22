using System.Globalization;
using Common;
using Confluent.Kafka;

internal class Program
{
    static async Task Main(string[] args)
    {
        var settings = new Settings();
        var id = Guid.NewGuid().ToString().Substring(0, 8);
        var lockList = new LockList<int>();

        Console.WriteLine($"Run consumer {id}. Press Ctrl-C to exit.");

        using var cts = new CancellationTokenSource();
        Console.CancelKeyPress += (_, e) =>
        {
            Console.WriteLine("Cancel signal received. Shutting down...");
            e.Cancel = true;
            cts.Cancel();
        };

        var c1 = Task.Run(() => ConsumeInternal(settings, lockList, cts.Token), cts.Token);
        var c2 = Task.Run(() => ConsumeControl(id, settings, lockList, cts.Token), cts.Token);

        await Task.WhenAll(c1, c2);
    }

    private static void ConsumeInternal(
        Settings settings, LockList<int> lockList, CancellationToken ct)
    {
        var cfg = new ConsumerConfig
        {
            BootstrapServers = settings.BootstrapServers,
            GroupId = settings.ExternalGroupId,
            AutoOffsetReset = AutoOffsetReset.Earliest,
        };

        using var consumer = new ConsumerBuilder<string, string>(cfg).Build();
        consumer.Subscribe(settings.InternalTopic);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                var result = consumer.Consume(ct);
                var key = int.Parse(result.Message.Key, CultureInfo.InvariantCulture);
                if (lockList.IsLocked(key))
                {
                    Console.WriteLine($"!!! [Locked]: by {key}");
                    continue;
                }

                Console.WriteLine($"[Number]: {result.Message.Value}");
                Task.Delay(500, ct);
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

    private static void ConsumeControl(
        string id, Settings settings, LockList<int> lockList, CancellationToken ct)
    {
        var cfg = new ConsumerConfig
        {
            BootstrapServers = settings.BootstrapServers,
            GroupId = settings.ControlGroupId + "." + id,
            AutoOffsetReset = AutoOffsetReset.Latest,
        };

        using var consumer = new ConsumerBuilder<string, string>(cfg).Build();
        consumer.Subscribe(settings.ControlTopic);

        try
        {
            while (!ct.IsCancellationRequested)
            {
                var result = consumer.Consume(ct);
                var msg = ControlCommand.ToConsume(result.Message.Value);

                Console.WriteLine($"[Command]: {msg}");
                if (msg.Type == ControlCommandType.Stop)
                {
                    lockList.Add(msg.Number);
                }

                if (msg.Type == ControlCommandType.Start)
                {
                    lockList.Remove(msg.Number);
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
}

public class LockList<T>
{
    private readonly object _lock = new object();
    private readonly HashSet<T> _set = new HashSet<T>();

    public void Add(T value)
    {
        lock (_lock)
        {
            _set.Add(value);
        }
    }

    public bool IsLocked(T value)
    {
        lock (_lock)
        {
            return _set.Contains(value);
        }
    }

    public void Remove(T value)
    {
        _set.Remove(value);
    }
}
