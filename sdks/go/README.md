# Go SDK

Go 1.22 or newer, no dependencies.

```sh
go get github.com/lightkeel/lightkeel/sdks/go@v0.6.0
```

```go
client := lightkeel.NewClient("http://localhost:8080") // lightkeel.WithToken("...") if the server has one
// With standbys, all addresses: lightkeel.NewClient("http://orch-a:8080,http://orch-b:8080")

worker := lightkeel.NewWorker(client, "orders")
worker.On("load", func(ctx context.Context, e *lightkeel.Execution) (any, error) {
	var in struct{ OrderID string }
	if err := e.Input(&in); err != nil {
		return nil, err
	}
	return orders.Load(ctx, in.OrderID)
})
go worker.Run(ctx) // until ctx ends

task, err := client.Run(ctx, lightkeel.Request{
	Queue:   "orders",
	Payload: map[string]string{"OrderID": "o-123"},
	Plan:    lightkeel.Sequence(lightkeel.Block("load"), lightkeel.Block("price")),
})
```

A complete program is in [`examples/hello`](examples/hello/main.go).
[What all SDKs have in common](../README.md)
