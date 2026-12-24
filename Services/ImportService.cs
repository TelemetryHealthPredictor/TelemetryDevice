using System.Threading.Channels;
using ParameterDataLib.Enums;
using SharpPcap;
using SharpPcap.LibPcap;
using TelemetryDeviceV1.Dataflow;
using TelemetryDeviceV1.Dtos;

namespace TelemetryDeviceV1.Services
{
    public class ImportService : IImportService
    {
        private record ImportJob(string Path, FlightValidity Validity, string OriginalName);

        private readonly IPipelineBuilder _pipelineBuilder;
        private readonly IImportFileStorage _storage;
        private readonly ILogger<ImportService> _logger;

        private readonly Channel<ImportJob> _queue =
            Channel.CreateUnbounded<ImportJob>(new UnboundedChannelOptions { SingleReader = true });

        private readonly Task _processing;

        public ImportService(IPipelineBuilder pipelineBuilder, IImportFileStorage storage, ILogger<ImportService> logger)
        {
            _pipelineBuilder = pipelineBuilder;
            _storage = storage;
            _logger = logger;

            _processing = Task.Run(ProcessQueueAsync);
        }

        public async Task EnqueueAsync(ImportRequest request, CancellationToken ct = default)
        {
            string path = await _storage.SaveCopyAsync(request.File, ct);

            if (!IsReadablePcap(path))
            {
                _storage.Delete(path);
                throw new InvalidDataException($"'{request.File.FileName}' is not a readable Pcap file.");
            }

            FlightValidity validity = request.IsNormal ? FlightValidity.Valid : FlightValidity.Invalid;

            ImportJob job = new(path, validity, request.File.FileName);

            _queue.Writer.TryWrite(job);

            _logger.LogInformation("Import queued: '{File}' (validity = {Validity})", job.OriginalName, job.Validity);
        }

        private async Task ProcessQueueAsync()
        {
            await foreach (ImportJob job in _queue.Reader.ReadAllAsync())
            {
                try
                {
                    await ImportFileAsync(job);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Import failed: '{File}'", job.OriginalName);
                }
            }
        }

        private async Task ImportFileAsync(ImportJob job)
        {
            Pipeline pipeline = _pipelineBuilder.Build(PipelineMode.Import, job.Validity);
            int packetCount = 0;
            long failuresBefore = pipeline.FailedImportDeliveries;

            _logger.LogInformation("Import started: '{File}'", job.OriginalName);

            try
            {
                using (CaptureFileReaderDevice device = new(job.Path))
                {
                    device.Open();

                    while (ReadNextPacket(device) is RawCapture packet)
                    {
                        await pipeline.SendPacketAsync(packet);
                        packetCount++;
                    }

                    device.Close();
                }

                pipeline.Complete();
            }
            catch (Exception ex)
            {
                pipeline.Fault(ex);
                throw;
            }
            finally
            {
                _storage.Delete(job.Path);
            }

            await pipeline.Completion;

            pipeline.FlushAll();

            long failures = pipeline.FailedImportDeliveries - failuresBefore;

            _logger.LogInformation(
                "Import finished: '{File}', {PacketCount} packets read, {Failures} delivery failures",
                job.OriginalName, packetCount, failures);
        }

        private RawCapture? ReadNextPacket(CaptureFileReaderDevice device)
        {
            GetPacketStatus status = device.GetNextPacket(out PacketCapture capture);

            if (status == GetPacketStatus.Error)
            {
                _logger.LogError("Pcap reading stopped early: {Reason}", device.LastError);
            }

            return status == GetPacketStatus.PacketRead ? capture.GetPacket() : null;
        }

        private bool IsReadablePcap(string path)
        {
            try
            {
                using CaptureFileReaderDevice device = new(path);
                device.Open();
                device.Close();
                return true;
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Uploaded file failed the Pcap check");
                return false;
            }
        }
    }
}
