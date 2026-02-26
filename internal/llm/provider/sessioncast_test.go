package provider

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	sessioncast "github.com/sessioncast/sessioncast-go"

	"github.com/gorilla/websocket"
	"github.com/opencode-ai/opencode/internal/llm/models"
	"github.com/opencode-ai/opencode/internal/message"
)

// mockRelayServer simulates a SessionCast relay for provider testing.
func mockRelayServer(t *testing.T) *httptest.Server {
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}

	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()

		for {
			_, data, err := conn.ReadMessage()
			if err != nil {
				return
			}

			var msg sessioncast.Message
			json.Unmarshal(data, &msg)

			switch msg.Type {
			case "register":
				if msg.RequiredCapabilities != "" {
					resp := sessioncast.Message{
						Type: "capability_result",
						Meta: &sessioncast.MessageMeta{
							Granted: msg.RequiredCapabilities,
						},
					}
					conn.WriteJSON(resp)
				}

			case "ping":
				conn.WriteJSON(sessioncast.Message{Type: "pong"})

			case "llm_chat":
				requestID := ""
				if msg.Meta != nil {
					requestID = msg.Meta.RequestID
				}

				chatResp := sessioncast.LlmChatResponse{
					ID:    "test-resp-1",
					Model: "mock-model",
					Choices: []sessioncast.Choice{
						{
							Index: 0,
							Message: sessioncast.ChatMessage{
								Role:    "assistant",
								Content: "This is a test response from SessionCast provider.",
							},
							FinishReason: "stop",
						},
					},
					Usage: &sessioncast.Usage{
						PromptTokens:     20,
						CompletionTokens: 10,
						TotalTokens:      30,
					},
				}
				respJSON, _ := json.Marshal(chatResp)

				conn.WriteJSON(sessioncast.Message{
					Type: "api_response",
					Meta: &sessioncast.MessageMeta{
						RequestID: requestID,
						Payload:   string(respJSON),
					},
				})
			}
		}
	}))
}

func TestSessionCastProviderSend(t *testing.T) {
	server := mockRelayServer(t)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	provider, err := NewProvider(models.ProviderSessionCast,
		WithModel(models.SupportedModels[models.SessionCastDefault]),
		WithMaxTokens(8192),
		WithSystemMessage("You are a helpful assistant."),
		WithSessionCastOptions(
			WithSessionCastRelayURL(wsURL),
			WithSessionCastToken("test-token"),
			WithSessionCastMachineID("test-machine"),
		),
	)
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	messages := []message.Message{
		{
			Role: message.User,
			Parts: []message.ContentPart{
				message.TextContent{Text: "Hello, test!"},
			},
		},
	}

	resp, err := provider.SendMessages(ctx, messages, nil)
	if err != nil {
		t.Fatalf("SendMessages: %v", err)
	}

	t.Logf("response content: %q", resp.Content)
	if resp.Content != "This is a test response from SessionCast provider." {
		t.Errorf("unexpected content: %q", resp.Content)
	}
	if resp.Usage.InputTokens != 20 {
		t.Errorf("expected 20 input tokens, got %d", resp.Usage.InputTokens)
	}
	if resp.Usage.OutputTokens != 10 {
		t.Errorf("expected 10 output tokens, got %d", resp.Usage.OutputTokens)
	}
}

func TestSessionCastProviderStream(t *testing.T) {
	server := mockRelayServer(t)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	provider, err := NewProvider(models.ProviderSessionCast,
		WithModel(models.SupportedModels[models.SessionCastDefault]),
		WithMaxTokens(8192),
		WithSessionCastOptions(
			WithSessionCastRelayURL(wsURL),
			WithSessionCastToken("test-token"),
			WithSessionCastMachineID("test-machine"),
		),
	)
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	messages := []message.Message{
		{
			Role: message.User,
			Parts: []message.ContentPart{
				message.TextContent{Text: "Hello, stream test!"},
			},
		},
	}

	eventChan := provider.StreamResponse(ctx, messages, nil)

	var events []ProviderEvent
	for event := range eventChan {
		events = append(events, event)
		t.Logf("event: type=%s", event.Type)
	}

	// Expected: ContentStart, ContentDelta, ContentStop, Complete
	if len(events) < 4 {
		t.Fatalf("expected at least 4 events, got %d", len(events))
	}

	if events[0].Type != EventContentStart {
		t.Errorf("event[0] expected %s, got %s", EventContentStart, events[0].Type)
	}
	if events[1].Type != EventContentDelta {
		t.Errorf("event[1] expected %s, got %s", EventContentDelta, events[1].Type)
	}
	if events[1].Content != "This is a test response from SessionCast provider." {
		t.Errorf("unexpected delta content: %q", events[1].Content)
	}
	if events[2].Type != EventContentStop {
		t.Errorf("event[2] expected %s, got %s", EventContentStop, events[2].Type)
	}
	if events[3].Type != EventComplete {
		t.Errorf("event[3] expected %s, got %s", EventComplete, events[3].Type)
	}
	if events[3].Response == nil {
		t.Error("complete event should have response")
	}
}

func TestSessionCastProviderMessageConversion(t *testing.T) {
	server := mockRelayServer(t)
	defer server.Close()

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")

	provider, err := NewProvider(models.ProviderSessionCast,
		WithModel(models.SupportedModels[models.SessionCastDefault]),
		WithMaxTokens(8192),
		WithSessionCastOptions(
			WithSessionCastRelayURL(wsURL),
			WithSessionCastToken("test-token"),
			WithSessionCastMachineID("test-machine"),
		),
	)
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Multi-turn conversation with tool calls
	messages := []message.Message{
		{
			Role: message.User,
			Parts: []message.ContentPart{
				message.TextContent{Text: "List files in /tmp"},
			},
		},
		{
			Role: message.Assistant,
			Parts: []message.ContentPart{
				message.TextContent{Text: "I'll list the files for you."},
				message.ToolCall{
					ID:    "call_1",
					Name:  "bash",
					Input: `{"command": "ls /tmp"}`,
				},
			},
		},
		{
			Role: message.Tool,
			Parts: []message.ContentPart{
				message.ToolResult{
					ToolCallID: "call_1",
					Name:       "bash",
					Content:    "file1.txt\nfile2.txt",
				},
			},
		},
		{
			Role: message.User,
			Parts: []message.ContentPart{
				message.TextContent{Text: "Now delete them"},
			},
		},
	}

	resp, err := provider.SendMessages(ctx, messages, nil)
	if err != nil {
		t.Fatalf("SendMessages: %v", err)
	}

	if resp.Content == "" {
		t.Error("expected non-empty response")
	}
	fmt.Printf("Multi-turn response: %q\n", resp.Content)
}
