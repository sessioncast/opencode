package models

const (
	ProviderSessionCast ModelProvider = "sessioncast"

	SessionCastDefault ModelID = "sessioncast/default"
)

var SessionCastModels = map[ModelID]Model{
	SessionCastDefault: {
		ID:               SessionCastDefault,
		Name:             "SessionCast (Local Agent)",
		Provider:         ProviderSessionCast,
		APIModel:         "default",
		ContextWindow:    200000,
		DefaultMaxTokens: 8192,
		CanReason:        true,
	},
}
