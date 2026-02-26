package provider

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	sessioncast "github.com/sessioncast/sessioncast-go"

	toolsPkg "github.com/opencode-ai/opencode/internal/llm/tools"
	"github.com/opencode-ai/opencode/internal/message"
)

type sessioncastOptions struct {
	relayURL  string
	token     string
	machineID string
}

type SessionCastOption func(*sessioncastOptions)

func WithSessionCastRelayURL(url string) SessionCastOption {
	return func(o *sessioncastOptions) { o.relayURL = url }
}

func WithSessionCastToken(token string) SessionCastOption {
	return func(o *sessioncastOptions) { o.token = token }
}

func WithSessionCastMachineID(id string) SessionCastOption {
	return func(o *sessioncastOptions) { o.machineID = id }
}

type sessioncastClient struct {
	providerOptions providerClientOptions
	options         sessioncastOptions
	scClient        *sessioncast.Client
	connected       bool
}

type SessionCastClient = ProviderClient

func newSessionCastClient(opts providerClientOptions) SessionCastClient {
	scOpts := sessioncastOptions{}
	for _, o := range opts.sessioncastOptions {
		o(&scOpts)
	}

	// Fall back to environment variables
	if scOpts.relayURL == "" {
		scOpts.relayURL = os.Getenv("SESSIONCAST_RELAY_URL")
	}
	if scOpts.token == "" {
		scOpts.token = os.Getenv("SESSIONCAST_TOKEN")
	}
	if scOpts.machineID == "" {
		scOpts.machineID = os.Getenv("SESSIONCAST_MACHINE_ID")
	}

	client := sessioncast.NewClient(
		sessioncast.WithRelayURL(scOpts.relayURL),
		sessioncast.WithToken(scOpts.token),
		sessioncast.WithMachineID(scOpts.machineID),
		sessioncast.WithRequiredCapabilities("llm_chat"),
		sessioncast.WithRequestTimeout(120*time.Second),
	)

	return &sessioncastClient{
		providerOptions: opts,
		options:         scOpts,
		scClient:        client,
	}
}

func (s *sessioncastClient) ensureConnected(ctx context.Context) error {
	if s.connected {
		return nil
	}
	if err := s.scClient.Connect(ctx); err != nil {
		return fmt.Errorf("sessioncast connect: %w", err)
	}
	s.connected = true
	return nil
}

// convertMessages transforms OpenCode messages into SessionCast ChatMessages.
func (s *sessioncastClient) convertMessages(messages []message.Message) []sessioncast.ChatMessage {
	var chatMsgs []sessioncast.ChatMessage

	for _, msg := range messages {
		switch msg.Role {
		case message.User:
			content := msg.Content().String()
			if content != "" {
				chatMsgs = append(chatMsgs, sessioncast.ChatMessage{
					Role:    "user",
					Content: content,
				})
			}

		case message.Assistant:
			content := msg.Content().String()
			toolCalls := msg.ToolCalls()

			if len(toolCalls) > 0 {
				// Include tool calls as JSON in assistant content
				type toolCallInfo struct {
					ID    string `json:"id"`
					Name  string `json:"name"`
					Input string `json:"input"`
				}
				var calls []toolCallInfo
				for _, tc := range toolCalls {
					calls = append(calls, toolCallInfo{
						ID:    tc.ID,
						Name:  tc.Name,
						Input: tc.Input,
					})
				}
				callsJSON, _ := json.Marshal(calls)
				if content != "" {
					content += "\n\n[Tool Calls]\n" + string(callsJSON)
				} else {
					content = "[Tool Calls]\n" + string(callsJSON)
				}
			}

			if content != "" {
				chatMsgs = append(chatMsgs, sessioncast.ChatMessage{
					Role:    "assistant",
					Content: content,
				})
			}

		case message.Tool:
			// Include tool results as user messages for context
			results := msg.ToolResults()
			var parts []string
			for _, r := range results {
				parts = append(parts, fmt.Sprintf("[Tool Result: %s]\n%s", r.Name, r.Content))
			}
			if len(parts) > 0 {
				chatMsgs = append(chatMsgs, sessioncast.ChatMessage{
					Role:    "user",
					Content: strings.Join(parts, "\n\n"),
				})
			}
		}
	}

	return chatMsgs
}

func (s *sessioncastClient) send(ctx context.Context, messages []message.Message, tools []toolsPkg.BaseTool) (*ProviderResponse, error) {
	if err := s.ensureConnected(ctx); err != nil {
		return nil, err
	}

	chatMsgs := s.convertMessages(messages)
	if len(chatMsgs) == 0 {
		return nil, fmt.Errorf("no messages to send")
	}

	req := &sessioncast.LlmChatRequest{
		Model:     s.providerOptions.model.APIModel,
		Messages:  chatMsgs,
		MaxTokens: int(s.providerOptions.maxTokens),
		Stream:    false,
	}

	resp, err := s.scClient.LlmChat(ctx, req)
	if err != nil {
		return nil, fmt.Errorf("sessioncast llm_chat: %w", err)
	}

	content := ""
	if len(resp.Choices) > 0 {
		content = resp.Choices[0].Message.Content
	}

	usage := TokenUsage{}
	if resp.Usage != nil {
		usage.InputTokens = int64(resp.Usage.PromptTokens)
		usage.OutputTokens = int64(resp.Usage.CompletionTokens)
	}

	finishReason := message.FinishReasonEndTurn
	if len(resp.Choices) > 0 {
		switch resp.Choices[0].FinishReason {
		case "stop":
			finishReason = message.FinishReasonEndTurn
		case "length":
			finishReason = message.FinishReasonMaxTokens
		}
	}

	return &ProviderResponse{
		Content:      content,
		Usage:        usage,
		FinishReason: finishReason,
	}, nil
}

func (s *sessioncastClient) stream(ctx context.Context, messages []message.Message, tools []toolsPkg.BaseTool) <-chan ProviderEvent {
	eventChan := make(chan ProviderEvent)

	go func() {
		defer close(eventChan)

		// SessionCast llmChat is synchronous — we simulate streaming events
		resp, err := s.send(ctx, messages, tools)
		if err != nil {
			eventChan <- ProviderEvent{Type: EventError, Error: err}
			return
		}

		// Emit event sequence: ContentStart → ContentDelta → ContentStop → Complete
		eventChan <- ProviderEvent{Type: EventContentStart}

		eventChan <- ProviderEvent{
			Type:    EventContentDelta,
			Content: resp.Content,
		}

		eventChan <- ProviderEvent{Type: EventContentStop}

		eventChan <- ProviderEvent{
			Type:     EventComplete,
			Response: resp,
		}
	}()

	return eventChan
}
