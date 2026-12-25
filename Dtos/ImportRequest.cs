using Microsoft.AspNetCore.Mvc.ModelBinding;

namespace TelemetryDeviceV1.Dtos
{
    public class ImportRequest
    {
        [BindRequired]
        public IFormFile File { get; set; } = default!;

        [BindRequired]
        public required bool IsNormal { get; set; }
    }
}
