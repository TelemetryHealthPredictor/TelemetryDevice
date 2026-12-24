namespace TelemetryDeviceV1.Services
{
    public class ImportFileStorage : IImportFileStorage
    {
        private readonly string _folder = Path.Combine(Path.GetTempPath(), "TelemetryDeviceImports");

        private readonly ILogger<ImportFileStorage> _logger;

        public ImportFileStorage(ILogger<ImportFileStorage> logger)
        {
            _logger = logger;

            ClearLeftovers();
        }

        public async Task<string> SaveCopyAsync(IFormFile file, CancellationToken ct = default)
        {
            string path = Path.Combine(_folder, $"{Guid.NewGuid():N}.pcap");

            try
            {
                await using FileStream stream = new(path, FileMode.CreateNew, FileAccess.Write);
                await file.CopyToAsync(stream, ct);
            }
            catch
            {
                Delete(path);
                throw;
            }

            return path;
        }

        public void Delete(string path)
        {
            try
            {
                File.Delete(path);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                _logger.LogWarning(ex, "Could not delete import copy '{Path}'", path);
            }
        }

        private void ClearLeftovers()
        {
            try
            {
                if (Directory.Exists(_folder))
                {
                    Directory.Delete(_folder, recursive: true);
                }
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                _logger.LogWarning(ex, "Could not clear import folder '{Folder}'", _folder);
            }

            Directory.CreateDirectory(_folder);
        }
    }
}
