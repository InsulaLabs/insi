package models

import pkgmodels "github.com/InsulaLabs/insi/pkg/models"

type ApiKeyCreateRequest struct {
	KeyName string `json:"key_name"`
}

type ApiKeyDeleteRequest struct {
	Key string `json:"key"`
}

type TokenData struct {
	Entity        string `json:"e,omitempty"`
	DataScopeUUID string `json:"ds"`
	KeyUUID       string `json:"k"`
	IsAlias       bool   `json:"is_alias,omitempty"`
	Token         string `json:"-"` // The raw token string
}

type SetLimitsRequest struct {
	ApiKey string            `json:"api_key"`
	Limits *pkgmodels.Limits `json:"limits"`
}

type GetLimitsRequest struct {
	ApiKey string `json:"api_key"`
}

// Deletes the alias - the authenticaor token to access must NOT be the alias and MUST be the entity-root key (not the system root key)
type DeleteAliasRequest struct {
	Alias string `json:"alias"` // The encrypted api key that acts as an alias to the root api key
}
