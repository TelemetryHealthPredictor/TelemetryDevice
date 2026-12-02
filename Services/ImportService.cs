using System.Threading.Channels;
using ParameterDataLib.Enums;
using SharpPcap;
using SharpPcap.LibPcap;
using TelemetryDeviceV1.Dataflow;
using TelemetryDeviceV1.Dtos;
using TelemetryDeviceV1.Logging;

namespace TelemetryDeviceV1.Services
{
    public class ImportService
    {
        private record ImportJob(string Path, FlightValidity Validity, string OriginalName);

        private readonly PipelineBuilder _pipelineBuilder;
        private readonly ImportFileStorage _storage;
        private readonly ILoggerTD _logger;

        private readonly Channel<ImportJob> _queue =
            Channel.CreateUnbounded<ImportJob>(new UnboundedChannelOptions { SingleReader = true });

        private readonly Task _processing;

        public ImportService(PipelineBuilder pipelineBuilder, ImportFileStorage storage, ConsoleLogger logger)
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

            // The endpoint takes a bool; from here on it's a FlightValidity
            FlightValidity validity = request.IsNormal ? FlightValidity.Valid : FlightValidity.Invalid;

            ImportJob job = new(path, validity, request.File.FileName);

            // Unbounded channel: TryWrite only fails if the writer was completed, which never happens here
            if (!_queue.Writer.TryWrite(job))
            {
                _storage.Delete(path);
                throw new InvalidOperationException("The import queue is closed.");
            }

            _logger.Log($"Import queued: '{job.OriginalName}' (validity = {job.Validity})");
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
                    // Nothing awaits this loop, so a failed file is logged and the next one continues
                    _logger.Log($"Import failed: '{job.OriginalName}': {ex.Message}");
                }
            }
        }

        private async Task ImportFileAsync(ImportJob job)
        {
            Pipeline pipeline = _pipelineBuilder.Build(PipelineMode.Import, job.Validity);
            int packetCount = 0;
            long failuresBefore = pipeline.FailedDeliveries;

            _logger.Log($"Import started: '{job.OriginalName}'");

            try
            {
                using (CaptureFileReaderDevice device = new(job.Path))
                {
                    device.Open();

                    // No fixed delay between packets (the original timestamps are inside each packet's header),
                    // but SendPacketAsync waits whenever the pipeline is full, i.e. whenever Kafka is behind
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
                // Every packet is in the pipeline (or it faulted), so the copy isn't needed anymore
                _storage.Delete(job.Path);
            }

            await pipeline.Completion;

            // Completion only means every message was handed to the producer; wait until Kafka confirmed or failed each one
            pipeline.FlushAll();

            long failures = pipeline.FailedDeliveries - failuresBefore;

            _logger.Log($"Import finished: '{job.OriginalName}', {packetCount} packets read, {failures} delivery failures");
        }

        // A sync helper, because PacketCapture is a ref struct and can't be kept across an await
        private static RawCapture? ReadNextPacket(CaptureFileReaderDevice device)
        {
            return device.GetNextPacket(out PacketCapture capture) == GetPacketStatus.PacketRead
                ? capture.GetPacket()
                : null;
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
                _logger.Log($"Uploaded file failed the Pcap check: {ex.Message}");
                return false;
            }
        }
    }
}
