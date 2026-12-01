package multipart

import (
	"context"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
)

type uploadTargetKey struct{}

// An upload session continues using the mount chosen at init, including
// when its logical path is served by a group of balanced mounts.
type uploadTarget struct {
	storage   driver.Driver
	mountPath string
	actualDir string
}

func (t *uploadTarget) checkMounted() error {
	if active, err := op.GetStorageByMountPath(t.mountPath); err != nil || active != t.storage {
		return errs.StorageNotFound
	}
	return nil
}

func admitUploadTargets(ctx context.Context, targets ...*uploadTarget) error {
	var mounts []driver.Driver
	for _, target := range targets {
		if target != nil {
			mounts = append(mounts, target.storage)
		}
	}
	if err := op.AdmitFileAPIMounts(ctx, mounts...); err != nil {
		return err
	}
	for _, target := range targets {
		if target != nil {
			if err := target.checkMounted(); err != nil {
				return err
			}
		}
	}
	return nil
}
