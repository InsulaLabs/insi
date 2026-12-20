package extension

import (
	"net/http"

	"github.com/InsulaLabs/insi/pkg/models"
)

type Access bool

const (
	AccessAny  Access = false
	AccessRoot Access = true
)

type EntityInsight interface {
	GetEntity(rootApiKey string) (models.Entity, error)
	GetEntities(offset, limit int) ([]models.Entity, error)
	GetEntityByAlias(alias string) (models.Entity, error)
	GetEntityByDataScopeUUID(dataScopeUUID string) (models.Entity, error)
	GetEntityByKeyUUID(keyUUID string) (models.Entity, error)
}

type Panel interface {
	ValidateToken(r *http.Request, access Access) bool
	PublicIPFilter() func(next http.Handler) http.Handler
	NodeID() string
	NodeName() string
	InstallDir() string
}

type Extension interface {
	ReceiveInsightInterface(insight EntityInsight)
	BindPublicRoutes(mux *http.ServeMux)
	BindPrivateRoutes(mux *http.ServeMux)
	OnReady(panel Panel)
}

type Module interface {
	Name() string
	Version() string
	Description() string
	Extension
}
