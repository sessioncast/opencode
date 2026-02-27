package models

import "os"

const (
	ProviderSessionCast ModelProvider = "sessioncast"

	SessionCastDefault ModelID = "sessioncast/default"
)

func sessionCastAPIModel() string {
	if m := os.Getenv("SESSIONCAST_MODEL"); m != "" {
		return m
	}
	return "claude-code"
}

var SessionCastModels = map[ModelID]Model{
	SessionCastDefault: {
		ID:               SessionCastDefault,
		Name:             "SessionCast (Local Agent)",
		Provider:         ProviderSessionCast,
		APIModel:         sessionCastAPIModel(),
		ContextWindow:    200000,
		DefaultMaxTokens: 8192,
		CanReason:        true,
	},
}
