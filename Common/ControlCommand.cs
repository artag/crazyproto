using Confluent.Kafka;
using System.Text.Json;

namespace Common;

public record ControlCommand(
    ControlCommandType Type,
    int Number)
{
    private static readonly JsonSerializerOptions _options =
        new JsonSerializerOptions(JsonSerializerDefaults.Web);

    public static string ToProduce(ControlCommandType type, int number) =>
        JsonSerializer.Serialize(new ControlCommand(type, number), _options);

    public static ControlCommand ToConsume(string msg) =>
        JsonSerializer.Deserialize<ControlCommand>(msg, _options)!;
};
