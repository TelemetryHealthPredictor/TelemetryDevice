using System.Collections.Concurrent;
using TelemetryDeviceV1.Logging;

namespace TelemetryDeviceV1.Services
{
    public class ImportFileStorage
    {
        private readonly string _folder = Path.Combine(Path.GetTempPath(), "TelemetryDeviceImports");

        // Copies that exist right now (path → unused value; ConcurrentDictionary used as a set)
        private readonly ConcurrentDictionary<string, byte> _openFiles = new();

        private readonly ILoggerTD _logger;

        public IReadOnlyCollection<string> OpenFiles => _openFiles.Keys.ToArray();

        public ImportFileStorage(ConsoleLogger logger)
        {
            _logger = logger;

            ClearLeftovers();
        }

        public async Task<string> SaveCopyAsync(IFormFile file, CancellationToken ct = default)
        {
            string path = Path.Combine(_folder, $"{Guid.NewGuid():N}.pcap");

            _openFiles.TryAdd(path, 0);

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
                _logger.Log($"Could not delete import copy '{path}': {ex.Message}");
            }
            finally
            {
                _openFiles.TryRemove(path, out _);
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
                _logger.Log($"Could not clear import folder '{_folder}': {ex.Message}");
            }

            Directory.CreateDirectory(_folder);
        }
    }
}
