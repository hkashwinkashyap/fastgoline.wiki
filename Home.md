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

## 🚀 Quickstart Example

Here’s how to define and run **two concurrent pipelines** using reusable transformation logic.

### 🔧 Imports

```go
import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	fglstage "github.com/hkashwinkashyap/fastgoline/fgl/stage"
	fglpipeline "github.com/hkashwinkashyap/fastgoline/fgl/pipeline"
)
```

### 🛠️ Stage Definitions

```go
// For advanced transformations (e.g., aggregation, filtering)
total := fglstage.StageTransformFunction[float64](func(ctx context.Context, in <-chan float64, out chan<- float64) error {
	var total float64
	for value := range in {
		total += value
	}
	out <- math.Floor(total*100) / 100
	return nil
})

// For simpler, stateless transformations
multiplyBy2 := fglstage.NewStageFunction[float64](func(value float64) float64 {
	return value * 2
})

percentage := fglstage.NewStageFunction[float64](func(value float64) float64 {
	return value / 100
})
```

> ℹ️ Use `NewStageFunction` for single-value operations like normalization or activation.
> Use `StageTransformFunction` when you need access to all input values (e.g., sum, avg, filtering).

### 🧵 Pipeline Construction

```go
in := make(chan float64)
out := make(chan float64, 3)

in2 := make(chan float64)
out2 := make(chan float64, 3)

pipeline1 := fglpipeline.NewPipeline[float64](in, out)
pipeline2 := fglpipeline.NewPipeline[float64](in2, out2)

// Attach stages
pipeline1.AddStage(multiplyBy2)
pipeline1.AddStage(fglstage.NewStage[float64](total))
pipeline1.AddStage(percentage)

pipeline2.AddStage(multiplyBy2)
pipeline2.AddStage(fglstage.NewStage[float64](total))
```

### ⛖️ Running Pipelines Concurrently

```go
job := fglpipeline.PipelineJob[float64]{}
job.AddPipeline(pipeline1)
job.AddPipeline(pipeline2)

job.RunPipelinesInParallel(context.Background())

// Feed input and handle output concurrently
```

### 🧵 Complete Execution Example

```go
package main

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	fglstage "github.com/hkashwinkashyap/fastgoline/fgl/stage"

	fglpipeline "github.com/hkashwinkashyap/fastgoline/fgl/pipeline"
)

func main() {
	// Channels for pipeline 1
	in := make(chan float64)
	out := make(chan float64, 3)

	pipeline1 := fglpipeline.NewPipeline[float64](in, out)

	// Channels for pipeline 2
	in2 := make(chan float64)
	out2 := make(chan float64, 3)

	pipeline2 := fglpipeline.NewPipeline[float64](in2, out2)

	// Define reusable stage using StageTransformFunction
	// This is used when you want full control over input and output channels,
	// such as for aggregations (sum, average, filtering, etc.)
	total := fglstage.StageTransformFunction[float64](func(ctx context.Context, in <-chan float64, out chan<- float64) error {
		var total float64
		for value := range in {
			total += value
		}
		out <- math.Floor(total*100) / 100
		return nil
	})

	// For simpler transformations (like activation functions or single-value transforms),
	// you can use NewStageFunction which abstracts channel handling.
	// These are suitable for stateless functions like scaling, normalization, etc.
	multiplyBy2 := fglstage.NewStageFunction[float64](func(value float64) float64 {
		return value * 2
	})

	percentage := fglstage.NewStageFunction[float64](func(value float64) float64 {
		return value / 100
	})

	// Add stages to each pipeline
	pipeline1.AddStage(multiplyBy2)
	pipeline1.AddStage(fglstage.NewStage[float64](total))
	pipeline1.AddStage(percentage)

	pipeline2.AddStage(multiplyBy2)
	pipeline2.AddStage(fglstage.NewStage[float64](total))

	// Run pipelines concurrently
	job := fglpipeline.PipelineJob[float64]{}

	job.AddPipeline(pipeline1)
	job.AddPipeline(pipeline2)

	startTime := time.Now().UTC()
	fmt.Printf("Starting pipelines at %s\n", startTime)

	// Launch all pipelines
	job.RunPipelinesInParallel(context.Background())

	// Pass in the input to the channels
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		intialValue := 10.0

		// Send input values to pipeline1
		for i := 0; i < 10000000; i++ {
			in <- intialValue * 10.0
			intialValue += 1.0
		}

		close(in)
	}()

	go func() {
		intialValue := 10.0

		// Send input values to pipeline2
		for i := 0; i < 1000000; i++ {
			in2 <- intialValue / 10.0
			intialValue -= 10.0
		}

		close(in2)
	}()

	go func() {
		for result := range out {
			fmt.Printf("Final result (pipeline1): %v\n", result)
		}

		wg.Done()
	}()

	go func() {
		for result := range out2 {
			fmt.Printf("Final result (pipeline2): %v\n", result)
		}

		wg.Done()
	}()

	wg.Wait()
}
```

## 🧪 Example Output

```txt
Starting pipelines at 2025-06-23 18:41:59.260922 +0000 UTC
Running 2 pipelines in parallel...
Starting pipeline fe49c132-4916-499d-909f-91772917caab at 2025-06-23 18:41:59.261018 +0000 UTC
Starting pipeline 55a50a03-2300-454f-bb5e-97142b9a92b0 at 2025-06-23 18:41:59.261024 +0000 UTC
Finished Pipeline fe49c132-4916-499d-909f-91772917caab in 230 ms
Final result (pipeline2): -9.99997e+11
Finished Pipeline 55a50a03-2300-454f-bb5e-97142b9a92b0 in 2783 ms
Final result (pipeline1): 1.0000019e+13
```

## 🧠 Concepts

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