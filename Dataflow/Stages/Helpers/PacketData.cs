using Confluent.Kafka;
using ParameterDataLib;
using TelemetryDeviceV1.ICD;
using TelemetryDeviceV1.ICD.Enums;

namespace TelemetryDeviceV1.Dataflow.Stages.Helpers
{
    public class PacketData
    {
        // Header after the sync bytes: flight ID (8, long) | timestamp (8, ulong ms) | correlator (1)
        private const int flightIdPosition = 0;
        private const int timestampPosition = 8;
        private const int correlatorBytePosition = 16;
        private const int dataStartByte = 17;


        private byte[] _data;

        private ulong _timestampMS;

        public long FlightId { get; private set; }

        public byte CorrelatorByte { get; private set; }

        public PacketData(IEnumerable<byte> data)
        {
            byte[] dataArr = data.ToArray();

            _data = dataArr[dataStartByte..];

            FlightId = BitConverter.ToInt64(dataArr, flightIdPosition);

            _timestampMS = BitConverter.ToUInt64(dataArr, timestampPosition);

            CorrelatorByte = dataArr[correlatorBytePosition];
        }

        public ParameterData GetParameterData(IcdParameter icdParam)
        {
            byte[] valueArr = _data.Skip(icdParam.Offset).Take(icdParam.Size).ToArray();

            double value;

            if (icdParam.Type == ParameterDataType.Float64)
            {
                value = BitMaskService.GetFloat64(valueArr, icdParam.BitMask);
            }
            else
            {
                value = BitMaskService.GetInt32(valueArr, icdParam.BitMask, icdParam.Type);
            }

            return new ParameterData()
            {
                Name = icdParam.Name,
                Units = icdParam.Unit,
                Value = value,
                TimestampMS = _timestampMS
            };
        }
    }
}
