package models

import pkgmodels "github.com/InsulaLabs/insi/pkg/models"

type InsightRequestEntity struct {
	RootApiKey string `json:"root_api_key"`
}

type InsightResponseEntity struct {
	Entity pkgmodels.Entity `json:"entity"`
}

type InsightRequestEntities struct {
	Offset int `json:"offset"`
	Limit  int `json:"limit"`
}

type InsightResponseEntities struct {
	Entities []pkgmodels.Entity `json:"entities"`
}

type InsightRequestEntityByAlias struct {
	Alias string `json:"alias"`
}

type InsightResponseEntityByAlias struct {
	Entity pkgmodels.Entity `json:"entity"`
}
