using Confluent.Kafka;

namespace Common;

public record Settings(
    string BootstrapServers = "localhost:9092",
    string ExternalTopic = "ExternalTopic",
    string InternalTopic = "InternalTopic",
    string ControlTopic = "ControlTopic",
    string ExternalGroupId = "External.Group",
    string InternalGroupId = "Internal.Group",
    string ControlGroupId = "Control.Group");
