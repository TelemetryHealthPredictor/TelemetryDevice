using PacketDotNet;
using SharpPcap;
using TelemetryDeviceV1.Deserialization;
namespace TelemetryDeviceV1.Dataflow.Stages
{
    public class BuilderStage : IBuilderStage
    {
        private static readonly int syncBytesCount = IcdConstants.SyncBytes.Length;

        private readonly ILogger<BuilderStage> _logger;

        public BuilderStage(ILogger<BuilderStage> logger)
        {
            _logger = logger;
        }

        public byte[] Build(RawCapture capture)
        {
            try
            {
                return ExtractTelemetry(capture);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Packet skipped: it could not be parsed");
                return null!;
            }
        }

        private static byte[] ExtractTelemetry(RawCapture capture)
        {
            Packet packet = Packet.ParsePacket(capture.LinkLayerType, capture.Data);

            UdpPacket udp = packet.Extract<UdpPacket>();

            if (udp == null || udp.PayloadData == null || udp.PayloadData.Length < syncBytesCount)
            {
                return null!;
            }

            for (int i = 0; i < syncBytesCount; i++)
            {
                if (IcdConstants.SyncBytes[i] != udp.PayloadData[i])
                {
                    return null!;
                }
            }
            return udp.PayloadData.Skip(syncBytesCount).ToArray();
        }
    }
}
