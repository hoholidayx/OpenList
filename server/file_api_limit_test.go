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

	"github.com/OpenListTeam/OpenList/v4/drivers/local"
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/server/common"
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
	addition quotaTestAddition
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

type quotaTestResponse struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    struct {
		RawURL string `json:"raw_url"`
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

func TestFileAPIMountQuotaOnRouter(t *testing.T) {
	config, siteURL, loaded, secret, mode := conf.Conf, conf.URL, conf.StoragesLoaded, common.SecretKey, gin.Mode()
	t.Cleanup(func() {
		conf.Conf, conf.URL, conf.StoragesLoaded, common.SecretKey = config, siteURL, loaded, secret
		gin.SetMode(mode)
	})
	gin.SetMode(gin.TestMode)
	conf.Conf = conf.DefaultConfig(t.TempDir())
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
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "sample.txt"), []byte("sample"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, mount := range []struct {
		path  string
		extra string
	}{{"/limited", `,"limit_rate":2`}, {"/unlimited", ""}} {
		id, err := op.CreateStorage(t.Context(), model.Storage{
			Driver: "115 Open", MountPath: mount.path, Proxy: model.Proxy{WebProxy: true},
			Addition: fmt.Sprintf(`{"root_folder_path":%q%s}`, root, mount.extra),
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := op.DeleteStorageById(context.Background(), id); err != nil {
				t.Error(err)
			}
		})
	}
	router := gin.New()
	Init(router)
	newToken := func(name string) string {
		user := &model.User{Username: name, BasePath: "/", Role: model.GENERAL, Permission: 1 << 3}
		if err := op.CreateUser(user); err != nil {
			t.Fatal(err)
		}
		token, err := common.GenerateToken(user)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	firstToken, secondToken := newToken("quota-first"), newToken("quota-second")
	get := func(ctx context.Context, token, path string, code int) quotaTestResponse {
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/fs/get", strings.NewReader(fmt.Sprintf(`{"path":%q}`, path)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", token)
		return serveQuotaTestJSON(t, router, req, code)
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
