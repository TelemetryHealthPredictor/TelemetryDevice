namespace TelemetryDeviceV1.Dataflow
{
    public enum PipelineMode
    {
        // Sniffed UDP packets → TelemetryFrame on the live topic
        Live,

        // Packets read from an uploaded Pcap → ImportTelemetryFrame on the import topic
        Import
    }
}
