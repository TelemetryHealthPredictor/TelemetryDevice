namespace TelemetryDeviceV1.Services
{
    public interface IImportFileStorage
    {
        public Task<string> SaveCopyAsync(IFormFile file, CancellationToken ct = default);

        public void Delete(string path);
    }
}
