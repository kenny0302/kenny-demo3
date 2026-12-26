package inmem_test

import (
	"testing"

	"github.com/kenny0302/plaza/services/timeline-svc/internal/inmem"
	"github.com/kenny0302/plaza/services/timeline-svc/internal/storetest"
	"github.com/kenny0302/plaza/services/timeline-svc/internal/usecase"
)

func TestStore(t *testing.T) {
	storetest.Run(t, func(*testing.T) usecase.Store { return inmem.NewStore(storetest.HomeCap) })
}
