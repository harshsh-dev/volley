# Go SDK

Go 1.22 or newer, no dependencies.

```sh
go get github.com/harshsh-dev/volley/sdks/go@v0.5.0
```

```go
client := volley.NewClient("http://localhost:8080") // volley.WithToken("...") if the server has one
// With standbys, all addresses: volley.NewClient("http://orch-a:8080,http://orch-b:8080")

worker := volley.NewWorker(client, "orders")
worker.On("load", func(ctx context.Context, e *volley.Execution) (any, error) {
	var in struct{ OrderID string }
	if err := e.Input(&in); err != nil {
		return nil, err
	}
	return orders.Load(ctx, in.OrderID)
})
go worker.Run(ctx) // until ctx ends

task, err := client.Run(ctx, volley.Request{
	Queue:   "orders",
	Payload: map[string]string{"OrderID": "o-123"},
	Plan:    volley.Sequence(volley.Block("load"), volley.Block("price")),
})
```

A complete program is in [`examples/hello`](examples/hello/main.go).
[What all SDKs have in common](../README.md)
