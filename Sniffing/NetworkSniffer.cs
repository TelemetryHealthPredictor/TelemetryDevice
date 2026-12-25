using SharpPcap;
using SharpPcap.LibPcap;
using TelemetryDeviceV1.Dataflow.Abstractions;
using TelemetryDeviceV1.Sniffing.Helpers;

namespace TelemetryDeviceV1.Sniffing
{
    public class NetworkSniffer : INetworkSniffer
    {
        private readonly IPacketHandler _packetHandler;
        private readonly ICaptureDeviceService _deviceService;
        private readonly ILogger<NetworkSniffer> _logger;

        public NetworkSniffer(IPacketHandler packetHandler, ICaptureDeviceService deviceService, ILogger<NetworkSniffer> logger)
        {
            _packetHandler = packetHandler;
            _deviceService = deviceService;
            _logger = logger;
        }

        public void BeginCapture(CancellationToken token)
        {
            LibPcapLiveDevice device = _deviceService.Device;
            device.OnPacketArrival += OnArrival;

            token.Register(() =>
            {
                device.StopCapture();
                device.OnPacketArrival -= OnArrival;
                device.Close();
                _packetHandler.Complete();
            });

            device.Open(DeviceModes.Promiscuous);

            device.Filter = _deviceService.DeviceFilter;

            device.StartCapture();
        }

        private void OnArrival(object sender, PacketCapture e)
        {
            try
            {
                _packetHandler.HandlePacket(e.GetPacket());
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Captured packet skipped");
            }
        }
    }
}
