namespace TelemetryDeviceV1.ICD
{
    public interface IIcdDeserializer
    {
        public Dictionary<byte, List<IcdParameter>> CorrelatorGroups { get; }
    }
}
