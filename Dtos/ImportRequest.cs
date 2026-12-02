namespace TelemetryDeviceV1.Dtos
{
    /// <summary>
    /// Body of POST /TD/import, sent as multipart/form-data:
    /// a "File" part with the Pcap and an "IsNormal" text part ("true" / "false").
    /// </summary>
    public class ImportRequest
    {
        public IFormFile File { get; set; } = default!;

        public bool IsNormal { get; set; }
    }
}
