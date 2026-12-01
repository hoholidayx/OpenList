package webdav

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
)

func TestGetMapsMissingPathToObjectNotFound(t *testing.T) {
	d, cleanup := newTestDriver(t, nil)
	defer cleanup()

	_, err := d.Get(context.Background(), "/missing")
	if !errs.IsObjectNotFound(err) {
		t.Fatalf("expected object not found, got %v", err)
	}
}

func TestGetWebDAVName(t *testing.T) {
	tests := []struct {
		name, path, href, properties, wantName string
		isDir                                  bool
	}{
		{
			name:       "missing display name for file",
			path:       "/share/冷读 100%.txt",
			href:       "/share/%E5%86%B7%E8%AF%BB%20100%25.txt",
			properties: `<d:getcontentlength>1024</d:getcontentlength>`,
			wantName:   "冷读 100%.txt",
		},
		{
			name:       "missing display name for collection",
			path:       "/share/test folder",
			href:       "https://dav.example/share/test%20folder/?view=1",
			properties: `<d:resourcetype><d:collection/></d:resourcetype>`,
			wantName:   "test folder",
			isDir:      true,
		},
		{
			name:       "provided display name",
			path:       "/share/file.txt",
			href:       "/share/file.txt",
			properties: `<d:displayname>Custom label</d:displayname>`,
			wantName:   "Custom label",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, cleanup := newTestDriver(t, func(w http.ResponseWriter, r *http.Request) bool {
				if r.Method != "PROPFIND" || r.URL.Path != tt.path || r.Header.Get("Depth") != "0" {
					return false
				}
				w.Header().Set("Content-Type", "application/xml; charset=utf-8")
				w.WriteHeader(http.StatusMultiStatus)
				_, _ = fmt.Fprintf(w, `<d:multistatus xmlns:d="DAV:"><d:response>
<d:href>%s</d:href><d:propstat><d:prop>%s</d:prop><d:status>HTTP/1.1 200 OK</d:status>
</d:propstat></d:response></d:multistatus>`, tt.href, tt.properties)
				return true
			})
			defer cleanup()

			obj, err := d.Get(context.Background(), tt.path)
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			if obj.GetName() != tt.wantName || obj.IsDir() != tt.isDir {
				t.Fatalf("Get returned name %q, directory %t; want %q, %t",
					obj.GetName(), obj.IsDir(), tt.wantName, tt.isDir)
			}
		})
	}
}

func TestMakeDirAfterMissingWebDAVStat(t *testing.T) {
	var mkcolCount atomic.Int32
	d, cleanup := newTestDriver(t, func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method == "MKCOL" && (r.URL.Path == "/new" || r.URL.Path == "/new/") {
			mkcolCount.Add(1)
			w.WriteHeader(http.StatusCreated)
			return true
		}
		return false
	})
	defer cleanup()

	if err := op.MakeDir(context.Background(), d, "/new"); err != nil {
		t.Fatalf("MakeDir failed: %v", err)
	}
	if got := mkcolCount.Load(); got != 1 {
		t.Fatalf("expected one MKCOL request, got %d", got)
	}
}

// TestGetRetriesCollectionWithTrailingSlash covers servers that return
// 200 HTML for a slash-less collection PROPFIND. RFC 4918 Section 5.2
// recommends using the trailing-slash for all collection URLs.
func TestGetRetriesCollectionWithTrailingSlash(t *testing.T) {
	collectionXML := func(href string) string {
		return `<?xml version="1.0" encoding="utf-8"?>
<d:multistatus xmlns:d="DAV:">
  <d:response>
    <d:href>` + href + `</d:href>
    <d:propstat>
      <d:prop>
        <d:displayname>share</d:displayname>
        <d:resourcetype><d:collection/></d:resourcetype>
      </d:prop>
      <d:status>HTTP/1.1 200 OK</d:status>
    </d:propstat>
  </d:response>
</d:multistatus>`
	}
	d, cleanup := newTestDriver(t, func(w http.ResponseWriter, r *http.Request) bool {
		if r.Method != "PROPFIND" {
			return false
		}
		switch r.URL.Path {
		case "/share":
			// The quirky server: no 207 without the trailing slash.
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("<html>not a multistatus</html>"))
			return true
		case "/share/":
			w.Header().Set("Content-Type", "application/xml; charset=utf-8")
			w.WriteHeader(http.StatusMultiStatus)
			_, _ = w.Write([]byte(collectionXML("/share/")))
			return true
		}
		return false
	})
	defer cleanup()

	obj, err := d.Get(context.Background(), "/share")
	if err != nil {
		t.Fatalf("Get on a collection whose slash-less PROPFIND 200s must succeed via the trailing-slash retry: %v", err)
	}
	if !obj.IsDir() {
		t.Fatalf("expected a folder, got file %q", obj.GetName())
	}
}

func newTestDriver(t *testing.T, extra func(http.ResponseWriter, *http.Request) bool) (*WebDav, func()) {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if extra != nil && extra(w, r) {
			return
		}
		switch r.Method {
		case "PROPFIND":
			if r.URL.Path == "/" {
				w.Header().Set("Content-Type", "application/xml; charset=utf-8")
				w.WriteHeader(http.StatusMultiStatus)
				_, _ = w.Write([]byte(`<?xml version="1.0" encoding="utf-8"?>
<d:multistatus xmlns:d="DAV:">
  <d:response>
    <d:href>/</d:href>
    <d:propstat>
      <d:prop>
        <d:displayname>/</d:displayname>
        <d:resourcetype><d:collection/></d:resourcetype>
      </d:prop>
      <d:status>HTTP/1.1 200 OK</d:status>
    </d:propstat>
  </d:response>
</d:multistatus>`))
				return
			}
			http.NotFound(w, r)
		case "MKCOL":
			w.WriteHeader(http.StatusConflict)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))

	d := &WebDav{Addition: Addition{Address: srv.URL, RootPath: driver.RootPath{RootFolderPath: "/"}}}
	if err := d.Init(context.Background()); err != nil {
		srv.Close()
		t.Fatalf("init driver: %v", err)
	}
	return d, func() {
		_ = d.Drop(context.Background())
		srv.Close()
	}
}
