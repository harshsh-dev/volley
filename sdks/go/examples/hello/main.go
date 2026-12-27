// One worker and one workflow of two blocks. Start an orchestrator, then run it.
package main

import (
	"context"
	"fmt"
	"log"

	lightkeel "github.com/lightkeel/lightkeel/sdks/go"
)

type person struct{ Name string }

func main() {
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	client := lightkeel.ClientFromEnv() // ORCH_URL and API_TOKEN

	worker := lightkeel.NewWorker(client, "greetings")
	worker.On("load", func(ctx context.Context, e *lightkeel.Execution) (any, error) {
		var p person
		err := e.Input(&p)
		return p, err
	})
	worker.On("greet", func(ctx context.Context, e *lightkeel.Execution) (any, error) {
		var p person
		err := e.Result("load", &p)
		return "Hello, " + p.Name + "!", err
	})
	go worker.Run(ctx)

	task, err := client.Run(ctx, lightkeel.Request{
		Queue:   "greetings",
		Payload: person{"Ada"},
		Plan:    lightkeel.Sequence(lightkeel.Block("load"), lightkeel.Block("greet")),
	})
	if err != nil {
		log.Fatal(err)
	}
	var greeting string
	if err := task.BlockResult("greet", &greeting); err != nil {
		log.Fatal(err)
	}
	fmt.Println(greeting)
}
