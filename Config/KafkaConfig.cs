namespace TelemetryDeviceV1.Config
{
    public class KafkaConfig
    {
        public string BootstrapServers { get; set; } = string.Empty;

        // Live topic (read by THP, LTS and MongoConsumer)
        public string TopicName { get; set; } = string.Empty;

        // Import topic (read by MongoConsumer only)
        public string ImportTopicName { get; set; } = string.Empty;
    }
}
