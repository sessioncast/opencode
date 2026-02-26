//go:build integration

package provider

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/opencode-ai/opencode/internal/llm/models"
	"github.com/opencode-ai/opencode/internal/message"
)

// Run with: go test -tags integration -v -run TestSessionCastIntegration -timeout 180s
// Requires env vars: SESSIONCAST_RELAY_URL, SESSIONCAST_TOKEN
// Requires: relay server + CLI agent running

func TestSessionCastIntegrationSend(t *testing.T) {
	relayURL := os.Getenv("SESSIONCAST_RELAY_URL")
	token := os.Getenv("SESSIONCAST_TOKEN")
	if relayURL == "" || token == "" {
		t.Skip("SESSIONCAST_RELAY_URL and SESSIONCAST_TOKEN required")
	}

	provider, err := NewProvider(models.ProviderSessionCast,
		WithModel(models.SupportedModels[models.SessionCastDefault]),
		WithMaxTokens(1024),
		WithSessionCastOptions(
			WithSessionCastRelayURL(relayURL),
			WithSessionCastToken(token),
		),
	)
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	messages := []message.Message{
		{
			Role: message.User,
			Parts: []message.ContentPart{
				message.TextContent{Text: "Say exactly: hello-opencode-sessioncast-test"},
			},
		},
	}

	resp, err := provider.SendMessages(ctx, messages, nil)
	if err != nil {
		t.Fatalf("SendMessages: %v", err)
	}

	t.Logf("content: %q", resp.Content)
	t.Logf("usage: input=%d, output=%d", resp.Usage.InputTokens, resp.Usage.OutputTokens)

	if resp.Content == "" {
		t.Error("expected non-empty response")
	}
}

func TestSessionCastIntegrationStream(t *testing.T) {
	relayURL := os.Getenv("SESSIONCAST_RELAY_URL")
	token := os.Getenv("SESSIONCAST_TOKEN")
	if relayURL == "" || token == "" {
		t.Skip("SESSIONCAST_RELAY_URL and SESSIONCAST_TOKEN required")
	}

	provider, err := NewProvider(models.ProviderSessionCast,
		WithModel(models.SupportedModels[models.SessionCastDefault]),
		WithMaxTokens(1024),
		WithSessionCastOptions(
			WithSessionCastRelayURL(relayURL),
			WithSessionCastToken(token),
		),
	)
	if err != nil {
		t.Fatalf("NewProvider: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	messages := []message.Message{
		{
			Role: message.User,
			Parts: []message.ContentPart{
				message.TextContent{Text: "Say exactly: hello-opencode-stream-test"},
			},
		},
	}

	eventChan := provider.StreamResponse(ctx, messages, nil)

	var events []ProviderEvent
	for event := range eventChan {
		events = append(events, event)
		t.Logf("event: type=%s", event.Type)
		if event.Type == EventContentDelta {
			t.Logf("  content: %q", event.Content)
		}
		if event.Type == EventError {
			t.Fatalf("stream error: %v", event.Error)
		}
	}

	if len(events) < 4 {
		t.Fatalf("expected at least 4 events, got %d", len(events))
	}

	// Check event sequence
	if events[0].Type != EventContentStart {
		t.Errorf("event[0] expected content_start, got %s", events[0].Type)
	}
	if events[1].Type != EventContentDelta {
		t.Errorf("event[1] expected content_delta, got %s", events[1].Type)
	}
	if events[len(events)-1].Type != EventComplete {
		t.Errorf("last event expected complete, got %s", events[len(events)-1].Type)
	}
	if events[len(events)-1].Response == nil {
		t.Error("complete event should have response")
	} else {
		t.Logf("final response: %q", events[len(events)-1].Response.Content)
	}
}
