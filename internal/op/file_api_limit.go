package op

import (
	"context"
	"errors"
	"math"
	"sync"
	"sync/atomic"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/fileapilimit"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
)

var (
	fileAPILimits = fileapilimit.New()
	fileAPIMounts sync.Map // driver instance -> fileAPIMount
)

type fileAPIMount struct {
	id      uint
	path    string
	storage driver.Driver
}

// Each of these drivers uses limit_rate as requests per second in its limiter.
// Read the stored field at mount publication so requests only see the rate and
// never have to read or cache the driver's other configuration.
func fileAPIQPS(storage model.Storage) float64 {
	switch storage.Driver {
	case "115 Cloud", "115 Open", "115 Share", "Doubao", "MediaFire":
	default:
		return 0
	}
	var addition struct {
		LimitRate float64 `json:"limit_rate"`
	}
	if err := utils.Json.UnmarshalFromString(storage.Addition, &addition); err != nil ||
		!(addition.LimitRate > 0) || math.IsInf(addition.LimitRate, 0) {
		return 0
	}
	return addition.LimitRate
}

func publishFileAPIMount(storage model.Storage, d driver.Driver) {
	if prev, ok := storagesMap.Load(storage.MountPath); ok && prev != d {
		if value, ok := fileAPIMounts.LoadAndDelete(prev); ok {
			if old := value.(fileAPIMount); old.id != storage.ID {
				fileAPILimits.Unmount(old.id)
			}
		}
	}
	qps := fileAPIQPS(storage)
	fileAPILimits.SetRate(storage.ID, qps)
	if qps > 0 {
		fileAPIMounts.Store(d, fileAPIMount{id: storage.ID, path: storage.MountPath, storage: d})
	} else {
		fileAPIMounts.Delete(d)
	}
	storagesMap.Store(storage.MountPath, d)
}

func unmountFileAPI(storageID uint, d driver.Driver) {
	fileAPILimits.Unmount(storageID)
	fileAPIMounts.Delete(d)
}

type fileAPIKey struct{}

type fileAPIRequest struct {
	ctx    context.Context
	closed atomic.Bool

	admission *FileAPIAdmission
	pathsMu   sync.Mutex
	paths     map[string]fileAPIPath
}

// FileAPIAdmission records which mounts have admitted one HTTP request,
// including mounts selected later by its upload pipeline.
type FileAPIAdmission struct {
	turn     chan struct{}
	admitted map[uint]bool
}

type fileAPIPath struct {
	storage    driver.Driver
	mountPath  string
	actualPath string
	err        error
}

// FileAPIRequest scopes quota admission to a single authenticated file request.
// The returned pair can be added through the existing Gin context helper.
func FileAPIRequest(ctx context.Context) (any, any, func()) {
	r, finish := newFileAPIRequest(ctx, &FileAPIAdmission{turn: make(chan struct{}, 1)})
	return fileAPIKey{}, r, finish
}

func newFileAPIRequest(ctx context.Context, admission *FileAPIAdmission) (*fileAPIRequest, func()) {
	waitCtx, cancel := context.WithCancel(ctx)
	r := &fileAPIRequest{ctx: waitCtx, admission: admission}
	return r, func() {
		r.closed.Store(true)
		cancel()
	}
}

// CaptureFileAPIAdmission lets the upload pipeline share the request's
// admission state after the HTTP handler returns.
func CaptureFileAPIAdmission(ctx context.Context) *FileAPIAdmission {
	if r := currentFileAPIRequest(ctx); r != nil {
		return r.admission
	}
	return nil
}

// WithContext binds the admission state to the upload's own lifetime without
// retaining the HTTP request or recharging mounts already admitted.
func (a *FileAPIAdmission) WithContext(ctx context.Context) (context.Context, func()) {
	if a == nil {
		return ctx, func() {}
	}
	r, finish := newFileAPIRequest(ctx, a)
	return context.WithValue(ctx, fileAPIKey{}, r), finish
}

func currentFileAPIRequest(ctx context.Context) *fileAPIRequest {
	if ctx != nil {
		r, _ := ctx.Value(fileAPIKey{}).(*fileAPIRequest)
		if r != nil && !r.closed.Load() {
			return r
		}
	}
	return nil
}

// ResolveFileAPIPath uses the normal longest-match and balance selection.
// Reusing the result within the HTTP request lets admission and execution use
// the same driver, including when a handler does a preflight check.
func ResolveFileAPIPath(ctx context.Context, rawPath string) (driver.Driver, string, error) {
	r := currentFileAPIRequest(ctx)
	if r == nil {
		return GetStorageAndActualPath(rawPath)
	}
	path := utils.FixAndCleanPath(rawPath)
	r.pathsMu.Lock()
	defer r.pathsMu.Unlock()
	if found, ok := r.paths[path]; ok {
		if found.err != nil {
			return nil, "", found.err
		}
		if active, ok := storagesMap.Load(found.mountPath); !ok || active != found.storage {
			return nil, "", errs.StorageNotFound
		}
		return found.storage, found.actualPath, nil
	}
	d, actualPath, err := GetStorageAndActualPath(path)
	if r.paths == nil {
		r.paths = make(map[string]fileAPIPath)
	}
	resolved := fileAPIPath{storage: d, actualPath: actualPath, err: err}
	if err == nil {
		resolved.mountPath = d.GetStorage().MountPath
	}
	r.paths[path] = resolved
	return d, actualPath, err
}

// AdmitFileAPIPaths is used when an endpoint knows its targets before the
// first driver call. Purely virtual paths are handled by the original code.
func AdmitFileAPIPaths(ctx context.Context, paths ...string) error {
	if currentFileAPIRequest(ctx) == nil {
		return nil
	}
	mounts := make([]driver.Driver, 0, len(paths))
	for _, path := range paths {
		if path == "" {
			continue
		}
		if d, _, err := ResolveFileAPIPath(ctx, path); err == nil {
			mounts = append(mounts, d)
		}
	}
	return AdmitFileAPIMounts(ctx, mounts...)
}

// AdmitFileAPIMounts charges each resolved mount at most once per request.
func AdmitFileAPIMounts(ctx context.Context, mounts ...driver.Driver) error {
	r := currentFileAPIRequest(ctx)
	if r == nil {
		return nil
	}
	if err := r.ctx.Err(); err != nil {
		return err
	}
	waitCtx, cancel := context.WithCancelCause(ctx)
	stop := context.AfterFunc(r.ctx, func() { cancel(r.ctx.Err()) })
	defer stop()
	defer cancel(nil)
	admission := r.admission
	select {
	case admission.turn <- struct{}{}:
		defer func() { <-admission.turn }()
	case <-waitCtx.Done():
		return context.Cause(waitCtx)
	}
	if err := r.ctx.Err(); err != nil {
		return err
	}
	if err := context.Cause(waitCtx); err != nil {
		return err
	}
	var ids []uint
	var pending []fileAPIMount
	for _, d := range mounts {
		if d == nil {
			continue
		}
		if v, ok := fileAPIMounts.Load(d); ok {
			m := v.(fileAPIMount)
			if !admission.admitted[m.id] {
				ids = append(ids, m.id)
				pending = append(pending, m)
			}
		}
	}
	if len(pending) == 0 {
		return nil
	}
	if err := fileAPILimits.Wait(waitCtx, ids...); err != nil {
		if cause := context.Cause(waitCtx); cause != nil {
			return cause
		}
		if errors.Is(err, fileapilimit.ErrUnmounted) {
			return errs.StorageNotFound
		}
		return err
	}
	if admission.admitted == nil {
		admission.admitted = make(map[uint]bool)
	}
	for _, m := range pending {
		if active, ok := storagesMap.Load(m.path); !ok || active != m.storage {
			return errs.StorageNotFound
		}
		admission.admitted[m.id] = true
	}
	if err := r.ctx.Err(); err != nil {
		return err
	}
	return context.Cause(waitCtx)
}
