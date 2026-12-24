using SharpPcap.LibPcap;

namespace TelemetryDeviceV1.Sniffing.Helpers
{
    public interface ICaptureDeviceService
    {
        public string DeviceFilter { get; }

        public LibPcapLiveDevice Device { get; }
    }
}
