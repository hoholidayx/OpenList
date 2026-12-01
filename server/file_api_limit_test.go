package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "github.com/OpenListTeam/OpenList/v4/drivers/alias"
	"github.com/OpenListTeam/OpenList/v4/drivers/local"
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/fs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/server/common"
	"github.com/OpenListTeam/tache"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type quotaTestAddition struct {
	local.Addition
	LimitRate float64 `json:"limit_rate"`
}

// Use the 115 Open configuration shape with a local filesystem backend.
type quotaTestDriver struct {
	local.Local
	addition   quotaTestAddition
	putStarted chan<- time.Time
}

func (d *quotaTestDriver) Config() driver.Config {
	config := d.Local.Config()
	config.Name = "115 Open"
	return config
}

func (d *quotaTestDriver) GetAddition() driver.Additional { return &d.addition }

func (d *quotaTestDriver) Init(ctx context.Context) error {
	d.Local.Addition = d.addition.Addition
	return d.Local.Init(ctx)
}

func (d *quotaTestDriver) Put(ctx context.Context, dstDir model.Obj, file model.FileStreamer, up driver.UpdateProgress) error {
	if d.putStarted != nil {
		d.putStarted <- time.Now()
	}
	return d.Local.Put(ctx, dstDir, file, up)
}

type quotaTestResponse struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    struct {
		RawURL  string `json:"raw_url"`
		Content []struct {
			Name         string          `json:"name"`
			MountDetails json.RawMessage `json:"mount_details"`
		} `json:"content"`
	} `json:"data"`
}

func serveQuotaTestJSON(t *testing.T, router http.Handler, req *http.Request, want int) quotaTestResponse {
	t.Helper()
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	var resp quotaTestResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("%s: HTTP %d, %v", req.URL.Path, rec.Code, err)
	}
	if rec.Code != http.StatusOK || resp.Code != want {
		t.Fatalf("%s: HTTP %d, code %d, message %q, wanted code %d", req.URL.Path, rec.Code, resp.Code, resp.Message, want)
	}
	return resp
}

type quotaTestBody struct {
	*strings.Reader
	read bool
}

func (b *quotaTestBody) Read(p []byte) (int, error) {
	b.read = true
	return b.Reader.Read(p)
}

func newQuotaTestRouter(t *testing.T) *gin.Engine {
	t.Helper()
	config, siteURL, loaded, secret, mode := conf.Conf, conf.URL, conf.StoragesLoaded, common.SecretKey, gin.Mode()
	t.Cleanup(func() {
		conf.Conf, conf.URL, conf.StoragesLoaded, common.SecretKey = config, siteURL, loaded, secret
		gin.SetMode(mode)
	})
	gin.SetMode(gin.TestMode)
	conf.Conf = conf.DefaultConfig(t.TempDir())
	if err := os.MkdirAll(conf.Conf.TempDir, 0o700); err != nil {
		t.Fatal(err)
	}
	conf.Conf.DistDir = t.TempDir()
	if err := os.WriteFile(filepath.Join(conf.Conf.DistDir, "index.html"), []byte("<!doctype html>"), 0o600); err != nil {
		t.Fatal(err)
	}
	conf.URL = &url.URL{}
	conf.StoragesLoaded = true
	database, err := gorm.Open(sqlite.Open(conf.Conf.Database.DBFile), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		t.Fatal(err)
	}
	db.Init(database)
	sqlDB, err := database.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })
	op.RegisterDriver(func() driver.Driver { return &quotaTestDriver{} })
	router := gin.New()
	Init(router)
	return router
}

func createQuotaTestStorage(t *testing.T, storage model.Storage) {
	t.Helper()
	id, err := op.CreateStorage(t.Context(), storage)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := op.DeleteStorageById(context.Background(), id); err != nil {
			t.Error(err)
		}
	})
}

func newQuotaTestUser(t *testing.T, name string, permission int32) (*model.User, string) {
	t.Helper()
	user := &model.User{Username: name, BasePath: "/", Role: model.GENERAL, Permission: permission}
	if err := op.CreateUser(user); err != nil {
		t.Fatal(err)
	}
	token, err := common.GenerateToken(user)
	if err != nil {
		t.Fatal(err)
	}
	return user, token
}

func quotaTestFileRequest(ctx context.Context, token, route, path string) *http.Request {
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/fs/"+route, strings.NewReader(fmt.Sprintf(`{"path":%q}`, path)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", token)
	return req
}

func TestFileAPIMountQuotaOnRouter(t *testing.T) {
	router := newQuotaTestRouter(t)
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "sample.txt"), []byte("sample"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, mount := range []struct {
		path  string
		extra string
	}{{"/limited", `,"limit_rate":2`}, {"/unlimited", ""}} {
		createQuotaTestStorage(t, model.Storage{
			Driver: "115 Open", MountPath: mount.path, Proxy: model.Proxy{WebProxy: true},
			Addition: fmt.Sprintf(`{"root_folder_path":%q%s}`, root, mount.extra),
		})
	}
	_, firstToken := newQuotaTestUser(t, "quota-first", 1<<3)
	_, secondToken := newQuotaTestUser(t, "quota-second", 1<<3)
	get := func(ctx context.Context, token, path string, code int) quotaTestResponse {
		return serveQuotaTestJSON(t, router, quotaTestFileRequest(ctx, token, "get", path), code)
	}
	file := "/limited/sample.txt"
	get(t.Context(), "invalid-token", file, 401)
	short, cancelShort := context.WithTimeout(t.Context(), 175*time.Millisecond)
	defer cancelShort()
	firstStart := time.Now()
	get(short, firstToken, file, 200)
	get(short, secondToken, "/unlimited/sample.txt", 200)
	get(short, secondToken, "/unlimited/sample.txt", 200)

	resp := get(t.Context(), secondToken, file, 200)
	if elapsed := time.Since(firstStart); elapsed < 500*time.Millisecond {
		t.Fatalf("a second account bypassed the mount quota after %s", elapsed)
	}
	playURL, err := url.Parse(resp.Data.RawURL)
	if err != nil || !strings.HasPrefix(playURL.Path, "/p/") {
		t.Fatalf("expected a /p URL, got %q", resp.Data.RawURL)
	}
	play := httptest.NewRequest(http.MethodGet, playURL.RequestURI(), nil)
	play.Header.Set("Range", "bytes=0-0")
	start := time.Now()
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, play)
	if rec.Code != http.StatusPartialContent || rec.Body.String() != "s" || time.Since(start) < 400*time.Millisecond {
		t.Fatalf("expected queued range playback, got HTTP %d, %q, elapsed %s", rec.Code, rec.Body.String(), time.Since(start))
	}

	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	body := &quotaTestBody{Reader: strings.NewReader("discard")}
	upload := httptest.NewRequestWithContext(ctx, http.MethodPut, "/api/fs/put", body)
	upload.Header.Set("Authorization", secondToken)
	upload.Header.Set("File-Path", "/limited/cancelled.txt")
	upload.ContentLength = int64(body.Len())
	resp = serveQuotaTestJSON(t, router, upload, 500)
	if !strings.Contains(resp.Message, context.DeadlineExceeded.Error()) || body.read {
		t.Fatalf("queued upload read its body or returned the wrong error: %t, %q", body.read, resp.Message)
	}
	if _, err := os.Stat(filepath.Join(root, "cancelled.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cancelled upload touched its destination: %v", err)
	}
}

func TestFileAPIDetailsUseOnlyVisibleMounts(t *testing.T) {
	router := newQuotaTestRouter(t)
	owner, ownerToken := newQuotaTestUser(t, "details-owner", 1)
	_, viewerToken := newQuotaTestUser(t, "details-viewer", 0)
	for _, name := range []string{"restricted", "hidden", "visible"} {
		createQuotaTestStorage(t, model.Storage{
			Driver: "115 Open", MountPath: "/quota-" + name,
			Addition: fmt.Sprintf(`{"root_folder_path":%q,"limit_rate":0.25}`, t.TempDir()),
		})
	}
	for _, meta := range []*model.Meta{
		{Path: "/", Hide: "^quota-hidden$"},
		{Path: "/quota-restricted", ReadUsers: []uint{owner.ID}},
	} {
		if err := op.CreateMeta(meta); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := op.DeleteMetaById(meta.ID); err != nil {
				t.Error(err)
			}
		})
	}
	result := serveQuotaTestJSON(t, router, quotaTestFileRequest(t.Context(), viewerToken, "list", "/"), 200)
	foundDetails := false
	for _, entry := range result.Data.Content {
		if entry.Name == "quota-restricted" || entry.Name == "quota-hidden" {
			t.Fatalf("list returned a hidden mount: %s", entry.Name)
		}
		if entry.Name == "quota-visible" && len(entry.MountDetails) != 0 {
			foundDetails = true
		}
	}
	if !foundDetails {
		t.Fatal("list lost the visible mount's details")
	}
	// Both mounts that were absent from the list must retain their first slot.
	for _, path := range []string{"/quota-restricted", "/quota-hidden"} {
		ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
		serveQuotaTestJSON(t, router, quotaTestFileRequest(ctx, ownerToken, "get", path), 200)
		cancel()
	}
}

func TestFileAPIAliasUploadTaskWaitsForItsBackingMount(t *testing.T) {
	router := newQuotaTestRouter(t)
	_, token := newQuotaTestUser(t, "alias-upload-user", 1<<3)
	root := t.TempDir()
	createQuotaTestStorage(t, model.Storage{
		Driver: "115 Open", MountPath: "/upload-backing",
		Addition: fmt.Sprintf(`{"root_folder_path":%q,"limit_rate":1}`, root),
	})
	createQuotaTestStorage(t, model.Storage{
		Driver: "Alias", MountPath: "/upload-alias",
		Addition: `{"paths":"/upload-backing","put_conflict_policy":"first"}`,
	})
	backing, err := op.GetStorageByMountPath("/upload-backing")
	if err != nil {
		t.Fatal(err)
	}
	writeStarted := make(chan time.Time, 1)
	backing.(*quotaTestDriver).putStarted = writeStarted
	oldManager := fs.UploadTaskManager
	manager := tache.NewManager[*fs.UploadTask](tache.WithWorks(1), tache.WithMaxRetry(0))
	fs.UploadTaskManager = manager
	t.Cleanup(func() {
		manager.CancelAll()
		manager.Wait()
		fs.UploadTaskManager = oldManager
	})

	start := time.Now()
	serveQuotaTestJSON(t, router, quotaTestFileRequest(t.Context(), token, "get", "/upload-backing"), 200)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodPut, "/api/fs/put", strings.NewReader("synthetic upload"))
	req.Header.Set("File-Path", "/upload-alias/sample.txt")
	req.Header.Set("Authorization", token)
	req.Header.Set("As-Task", "true")
	serveQuotaTestJSON(t, router, req, 200)
	cancel()
	select {
	case written := <-writeStarted:
		if elapsed := written.Sub(start); elapsed < time.Second {
			t.Fatalf("background upload bypassed its backing mount after %s", elapsed)
		}
	case <-time.After(4 * time.Second):
		t.Fatalf("background upload never reached its backing mount: %v", manager.GetAll())
	}
	manager.Wait()
	if data, err := os.ReadFile(filepath.Join(root, "sample.txt")); err != nil || string(data) != "synthetic upload" {
		t.Fatalf("backing mount did not receive the upload: %q, %v", data, err)
	}
}
