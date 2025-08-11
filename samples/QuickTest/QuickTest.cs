using OllamaRail;

// Make sure Ollama is running locally (default http://localhost:11434)
// e.g. `ollama run llama3.1:8b` at least once to pull the model.

var rail = new OllamaRailService(
    baseUri: "http://localhost:11434",
    autoStart: true
);

Console.WriteLine($"IsQueued (start): {rail.IsQueued}");

// Enqueue a few jobs quickly to test queuing behavior
var (id1, _) = rail.Enqueue(new OllamaJobRequest {
    Model = "llama3.1:8b",
    Prompt = "Say 'Job 1 started'. Then answer in one short sentence: what is a queue?",
    Stream = false
});

var (id2, _) = rail.Enqueue(new OllamaJobRequest {
    Model = "llama3.1:8b",
    Prompt = "Say 'Job 2 started'. Then in one short sentence: what is backpressure?",
    Stream = false
});

var (id3, _) = rail.Enqueue(new OllamaJobRequest {
    Model = "llama3.1:8b",
    Prompt = "Say 'Job 3 started'. Then in one short sentence: what is idempotency?",
    Stream = false
});

// Observe queue state
Console.WriteLine($"IsBusy: {rail.IsBusy}, IsQueued: {rail.IsQueued}, QueueLength: {rail.QueueLength}");
Console.WriteLine($"id1 status: {rail.GetStatus(id1)}");
Console.WriteLine($"id2 status: {rail.GetStatus(id2)}");
Console.WriteLine($"id3 status: {rail.GetStatus(id3)}");

// Await results (with a generous timeout)
var r1 = await rail.AwaitResultAsync(id1, TimeSpan.FromMinutes(2));
Console.WriteLine($"\n[Job1] Status={r1.FinalStatus}\nOutput:\n{r1.Output}");

var r2 = await rail.AwaitResultAsync(id2, TimeSpan.FromMinutes(2));
Console.WriteLine($"\n[Job2] Status={r2.FinalStatus}\nOutput:\n{r2.Output}");

var r3 = await rail.AwaitResultAsync(id3, TimeSpan.FromMinutes(2));
Console.WriteLine($"\n[Job3] Status={r3.FinalStatus}\nOutput:\n{r3.Output}");

Console.WriteLine($"\nIsBusy: {rail.IsBusy}, IsQueued: {rail.IsQueued}, QueueLength: {rail.QueueLength}");
Console.WriteLine("Done.");
