using System.Collections.Concurrent;
using System.Net.Http.Json;
using System.Text.Json;
using System.Threading.Channels;

namespace OllamaRail
{
    public enum JobStatus { Queued, Running, Succeeded, Failed, Canceled }

    public sealed class OllamaJobRequest
    {
        public string Model { get; set; } = "llama3.1:8b";
        public string Prompt { get; set; } = "";
        public bool   Stream { get; set; } = false; // v0 posts with stream=false
    }

    public sealed class OllamaJobResult
    {
        public string Output { get; set; } = "";
        public string? ErrorMessage { get; set; }
        public JobStatus FinalStatus { get; set; } = JobStatus.Succeeded;
    }

    internal sealed class QueuedJob
    {
        public Guid Id { get; init; }
        public OllamaJobRequest Request { get; init; } = default!;
        public TaskCompletionSource<OllamaJobResult> Tcs { get; init; } = default!;
        public CancellationTokenSource LinkedCts { get; init; } = default!;
    }

    public sealed class OllamaRailService : IDisposable
    {
        private readonly HttpClient _http;
        private readonly Channel<QueuedJob> _channel;
        private readonly ConcurrentDictionary<Guid, JobStatus> _status = new();
        private readonly ConcurrentDictionary<Guid, QueuedJob> _jobs = new();
        private readonly CancellationTokenSource _shutdown = new();
        private readonly object _stateLock = new();

        private volatile bool _isRunningWorker;
        private volatile bool _isBusy;
        private int _queuedCount;

        public bool IsBusy => _isBusy;
        public bool IsQueued => _isBusy || _queuedCount > 0;
        public int  QueueLength => Math.Max(_queuedCount, 0);

        public OllamaRailService(string baseUri = "http://localhost:11434", bool autoStart = true)
        {
            _http = new HttpClient { BaseAddress = new Uri(baseUri) };
            _channel = Channel.CreateUnbounded<QueuedJob>(new UnboundedChannelOptions
            {
                SingleReader = true,
                SingleWriter = false
            });

            if (autoStart) Start();
        }

        public void Start()
        {
            lock (_stateLock)
            {
                if (_isRunningWorker) return;
                _isRunningWorker = true;
                _ = Task.Run(WorkerLoop);
            }
        }

        public (Guid id, Task<OllamaJobResult> waiter) Enqueue(OllamaJobRequest request, CancellationToken ct = default)
        {
            if (request is null) throw new ArgumentNullException(nameof(request));
            if (string.IsNullOrWhiteSpace(request.Prompt)) throw new ArgumentException("Prompt cannot be empty.", nameof(request));

            var id = Guid.NewGuid();
            var tcs = new TaskCompletionSource<OllamaJobResult>(TaskCreationOptions.RunContinuationsAsynchronously);
            var linked = CancellationTokenSource.CreateLinkedTokenSource(ct, _shutdown.Token);

            var job = new QueuedJob
            {
                Id = id,
                Request = request,
                Tcs = tcs,
                LinkedCts = linked
            };

            _status[id] = JobStatus.Queued;
            _jobs[id] = job;
            Interlocked.Increment(ref _queuedCount);

            if (!_channel.Writer.TryWrite(job))
            {
                // Fallback to async write if the fast path failed
                _ = _channel.Writer.WriteAsync(job);
            }

            return (id, tcs.Task);
        }

        public JobStatus GetStatus(Guid id)
        {
            return _status.TryGetValue(id, out var s) ? s : JobStatus.Failed;
        }

        public bool TryCancel(Guid id)
        {
            if (!_jobs.TryGetValue(id, out var job)) return false;

            // If still queued, mark canceled and complete
            if (_status.TryGetValue(id, out var st) && st == JobStatus.Queued)
            {
                _status[id] = JobStatus.Canceled;
                job.Tcs.TrySetResult(new OllamaJobResult
                {
                    Output = "",
                    ErrorMessage = "Canceled before running.",
                    FinalStatus = JobStatus.Canceled
                });
                _jobs.TryRemove(id, out _);
                return true;
            }

            // If running, best-effort: signal cancellation; we'll observe in worker
            job.LinkedCts.Cancel();
            return true;
        }

        public async Task<OllamaJobResult> AwaitResultAsync(Guid id, TimeSpan? timeout = null, CancellationToken ct = default)
        {
            if (!_jobs.TryGetValue(id, out var job))
            {
                // It may already be completed & removed; try to wait on a cached TCS is impossible,
                // so just spin until status is terminal or timeout hits.
                var end = timeout.HasValue ? DateTime.UtcNow + timeout.Value : (DateTime?)null;

                while (true)
                {
                    var s = GetStatus(id);
                    if (s is JobStatus.Succeeded or JobStatus.Failed or JobStatus.Canceled)
                    {
                        // We don’t have the payload anymore; return a minimal result
                        return new OllamaJobResult
                        {
                            Output = "",
                            ErrorMessage = s == JobStatus.Succeeded ? null : s.ToString(),
                            FinalStatus = s
                        };
                    }
                    if (ct.IsCancellationRequested) throw new OperationCanceledException(ct);
                    if (end.HasValue && DateTime.UtcNow > end.Value) throw new TimeoutException();

                    await Task.Delay(50, ct);
                }
            }

            var waitTask = job.Tcs.Task;

            if (timeout is null)
            {
                return await waitTask.WaitAsync(ct);
            }

            using var cts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            cts.CancelAfter(timeout.Value);
            return await waitTask.WaitAsync(cts.Token);
        }

        private async Task WorkerLoop()
        {
            try
            {
                while (await _channel.Reader.WaitToReadAsync(_shutdown.Token))
                {
                    while (_channel.Reader.TryRead(out var job))
                    {
                        Interlocked.Decrement(ref _queuedCount);
                        _status[job.Id] = JobStatus.Running;

                        _isBusy = true;
                        OllamaJobResult result;
                        try
                        {
                            result = await ExecuteOllamaGenerate(job, job.LinkedCts.Token);
                            _status[job.Id] = result.FinalStatus;
                        }
                        catch (OperationCanceledException)
                        {
                            result = new OllamaJobResult
                            {
                                Output = "",
                                ErrorMessage = "Canceled while running.",
                                FinalStatus = JobStatus.Canceled
                            };
                            _status[job.Id] = JobStatus.Canceled;
                        }
                        catch (Exception ex)
                        {
                            result = new OllamaJobResult
                            {
                                Output = "",
                                ErrorMessage = ex.Message,
                                FinalStatus = JobStatus.Failed
                            };
                            _status[job.Id] = JobStatus.Failed;
                        }
                        finally
                        {
                            _isBusy = false;
                        }

                        job.Tcs.TrySetResult(result);
                        _jobs.TryRemove(job.Id, out _);
                    }
                }
            }
            catch (OperationCanceledException)
            {
                // shutting down
            }
        }

        private sealed record GenerateRequest(string model, string prompt, bool stream = false);
        private sealed record GenerateResponse(string? response);

        private async Task<OllamaJobResult> ExecuteOllamaGenerate(QueuedJob job, CancellationToken ct)
        {
            // NOTE: v0: stream=false only, hitting /api/generate
            var payload = new GenerateRequest(job.Request.Model, job.Request.Prompt, stream: job.Request.Stream);

            using var req = new HttpRequestMessage(HttpMethod.Post, "/api/generate")
            {
                Content = JsonContent.Create(payload, options: new JsonSerializerOptions
                {
                    PropertyNamingPolicy = JsonNamingPolicy.CamelCase
                })
            };

            using var res = await _http.SendAsync(req, HttpCompletionOption.ResponseHeadersRead, ct);

            if (!res.IsSuccessStatusCode)
            {
                var err = await res.Content.ReadAsStringAsync(ct);
                return new OllamaJobResult
                {
                    Output = "",
                    ErrorMessage = $"HTTP {(int)res.StatusCode}: {err}",
                    FinalStatus = JobStatus.Failed
                };
            }

            // Ollama /api/generate returns JSON lines or a final JSON depending on version/options.
            // For simplicity, try parse as JSON with "response" field; otherwise return raw text.
            var text = await res.Content.ReadAsStringAsync(ct).ConfigureAwait(false);

            try
            {
                // Some Ollama builds return a single JSON object with "response"
                var parsed = JsonSerializer.Deserialize<GenerateResponse>(text, new JsonSerializerOptions
                {
                    PropertyNamingPolicy = JsonNamingPolicy.CamelCase
                });

                var output = parsed?.response ?? text;
                return new OllamaJobResult
                {
                    Output = output,
                    FinalStatus = JobStatus.Succeeded
                };
            }
            catch
            {
                // Return raw text if not JSON
                return new OllamaJobResult
                {
                    Output = text,
                    FinalStatus = JobStatus.Succeeded
                };
            }
        }

        public void Dispose()
        {
            _shutdown.Cancel();
            _http.Dispose();
            _shutdown.Dispose();
        }
    }
}
