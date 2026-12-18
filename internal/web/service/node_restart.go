package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/TingChieh/FluxPanel/internal/web/runtime"

	"gorm.io/gorm"
)

func (s *NodeService) restartTarget(id int) (*runtime.Remote, error) {
	if id <= 0 {
		return nil, fmt.Errorf("invalid node ID")
	}
	node, err := s.GetById(id)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, fmt.Errorf("node not found")
	}
	if err != nil {
		return nil, err
	}
	if !node.Enable {
		return nil, fmt.Errorf("node is disabled")
	}
	mgr := runtime.GetManager()
	if mgr == nil {
		return nil, fmt.Errorf("runtime manager unavailable")
	}
	// An older heartbeat can repopulate the cache after a node edit.
	return mgr.RemoteFor(node)
}

func (s *NodeService) RestartXray(ctx context.Context, id int) error {
	remote, err := s.restartTarget(id)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return remote.RestartXray(ctx)
}

func (s *NodeService) RestartPanel(ctx context.Context, id int) error {
	remote, err := s.restartTarget(id)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return remote.RestartPanel(ctx)
}
