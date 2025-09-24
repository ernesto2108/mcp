package main

import (
	"context"
	"log"

	"github.com/modelcontextprotocol/go-sdk/mcp"
)

type Input struct {
	Name string `json:"name" jsonschema:"the name of the input"`
}

type Output struct {
	Name string `json:"name" jsonschema:"the name of the output"`
}

func SayHi(ctx context.Context, request *mcp.CallToolRequest, input Input) (*mcp.CallToolResult, Output, error) {
	return nil, Output{Name: "hi" + input.Name}, nil
}

func main() {
	server := mcp.NewServer(
		&mcp.Implementation{
			Name:    "test",
			Version: "1.0.0",
		},
		nil,
	)

	mcp.AddTool(
		server,
		&mcp.Tool{Name: "test", Description: "hello word"},
		SayHi,
	)

	if err := server.Run(context.Background(), &mcp.StdioTransport{}); err != nil {
		log.Fatal(err)
	}
}
