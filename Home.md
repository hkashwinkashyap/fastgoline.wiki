# 🧠 fastgoline – High-Performance Go Data Pipelines

**FastGoLine** is a high-performance, type-safe, goroutine-optimized pipeline library written in Go. It allows you to compose reusable stages to process data streams in a safe and scalable way, and also run multiple pipelines in parallel.

## ✨ Features

* ✅ **Generic Type Support** – Use Go generics to create type-safe pipelines.
* 🔁 **Stage Reusability** – Build once, reuse everywhere. Stages are composable and shareable.
* ⛓️ **Pipeline Composition** – Chain multiple stages to perform transformations.
* 🛡️ **Deadlock-Safe** – Designed to prevent common goroutine and channel pitfalls.
* 🚀 **Multi-Pipeline Execution** – Run multiple pipelines concurrently with isolated or shared logic.
* 🆑 **UUID-based Identification** – Each pipeline and stage has a unique UUID for traceability.

## 📦 Installation

To install the library:

```bash
go get github.com/hkashwinkashyap/fastgoline
```

### Pipeline

A pipeline is a sequence of connected stages that transform input data to output data concurrently.

### Stage

A stage is a unit of work that performs a transformation. You can build a stage using:

* `NewStageFunction`: For simple, single-value transformations (e.g., scaling, normalization).
* `StageTransformFunction`: For complex transformations that may need full control over input/output channels (e.g., aggregation).

```go
// Stage represents a single stage in the pipeline.
type Stage[T any] struct {
	Id                string
	TransformFunction StageTransformFunction[T]
}
```

## 🧾 License

Licensed under the [[MIT License](https://github.com/hkashwinkashyap/fastgoline/LICENSE)](../LICENSE).