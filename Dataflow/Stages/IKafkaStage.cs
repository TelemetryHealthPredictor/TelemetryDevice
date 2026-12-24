namespace TelemetryDeviceV1.Dataflow.Stages
{
    public interface IKafkaStage
    {
        public void Transmit<T>(string topic, T message);

        public void FlushProducer();

        public void FlushAll();

        public long FailedImportDeliveries { get; }
    }
}
