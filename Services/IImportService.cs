using TelemetryDeviceV1.Dtos;

namespace TelemetryDeviceV1.Services
{
    public interface IImportService
    {
        public Task EnqueueAsync(ImportRequest request, CancellationToken ct = default);
    }
}
