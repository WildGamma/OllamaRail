# OllamaRail

A minimal **queue** for the Ollama API so concurrent prompts don’t get ignored.  
OllamaRail accepts multiple requests, **queues** them, **runs one at a time**, and exposes **simple status** you can query from your app.

> Goal: Be tiny, dependency-light, and easy to embed in .NET apps. (Other language adapters later.)

---

## What it does (today)

- ✅ In-memory **queue** (FIFO)
- ✅ **Single-worker** dispatcher so Ollama only receives one prompt at a time
- ✅ **Status tracking** per request (`Queued`, `Running`, `Succeeded`, `Failed`, `Canceled`)
- ✅ Global flags: `IsBusy`, `IsQueued`, `QueueLength`
- ✅ Await results with `AwaitResultAsync(id)` or poll `GetStatus(id)`
- ✅ Simple, single-file drop-in

> Default Ollama endpoint: `http://localhost:11434` (`/api/generate`)

---

## Quick start

1) Add `OllamaRail.cs` to your project (any .NET 8+ app is fine).

2) Initialize and enqueue:

```csharp
var rail = new OllamaRail.OllamaRailService(
    baseUri: "http://localhost:11434", // default port for Ollama
    autoStart: true                     // starts the background worker
);

// Enqueue a prompt
var (id, _) = rail.Enqueue(new OllamaRail.OllamaJobRequest {
    Model = "llama3.1:8b",
    Prompt = "Explain priority queues in two sentences.",
    Stream = false
});

// (Option A) Await the result
var result = await rail.AwaitResultAsync(id, TimeSpan.FromSeconds(60));
Console.WriteLine(result.Output);

// (Option B) Poll status
var status = rail.GetStatus(id);
Console.WriteLine(status); // Queued | Running | Succeeded | Failed | Canceled

