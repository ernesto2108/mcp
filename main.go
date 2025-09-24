package main

import (
	"context"
	"log"
	"os/exec"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

func main() {
	ctx := context.Background()

	client := mcp.NewClient(
		&mcp.Implementation{
			Name:    "mcp-rest",
			Version: "1.0.0",
		},
		nil,
	)

	transport := &mcp.CommandTransport{
		Command: exec.Command("gomcp"),
	}

	session, err := client.Connect(ctx, transport, nil)
	if err != nil {
		log.Fatal(err)
	}
	defer session.Close()

	params := &mcp.CallToolParams{
		Name:      "test",
		Arguments: map[string]any{"name": "world"},
	}
	res, err := session.CallTool(ctx, params)
	if err != nil {
		log.Fatal(err)
	}

	if res.IsError {
		log.Fatal("tool failed")
	}

	for _, r := range res.Content {
		log.Print(r.(*mcp.TextContent).Text)
	}
}
