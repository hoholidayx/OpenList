package op

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
)

func TestFileAPIQPSReadsOnlyExplicitDriverRates(t *testing.T) {
	tests := []struct {
		driver   string
		addition string
		want     float64
	}{
		{"115 Open", `{"limit_rate":0.5}`, 0.5},
		{"115 Cloud", `{"limit_rate":1}`, 1},
		{"115 Share", `{"limit_rate":2}`, 2},
		{"Doubao", `{"limit_rate":5}`, 5},
		{"MediaFire", `{"limit_rate":3}`, 3},
		{"115 Open", `{}`, 0},
		{"115 Open", `{"limit_rate":0}`, 0},
		{"115 Open", `{"limit_rate":-1}`, 0},
		{"115 Open", `{"limit_rate":1e999}`, 0},
		{"WebDav", `{"limit_rate":1}`, 0},
	}
	for _, tc := range tests {
		storage := model.Storage{Driver: tc.driver, Addition: tc.addition}
		if got := fileAPIQPS(storage); got != tc.want {
			t.Errorf("%s %s: got %g, want %g", tc.driver, tc.addition, got, tc.want)
		}
	}
}

type quotaTestMount struct{ driver.Driver }

func mountTestFileAPIQuota(t *testing.T, id uint) driver.Driver {
	t.Helper()
	storage := model.Storage{
		ID: id, MountPath: fmt.Sprintf("/test-file-api-quota-%d", id),
		Driver: "115 Open", Addition: `{"limit_rate":1}`,
	}
	d := &quotaTestMount{}
	publishFileAPIMount(storage, d)
	t.Cleanup(func() {
		storagesMap.Delete(storage.MountPath)
		unmountFileAPI(storage.ID, d)
	})
	return d
}

func testFileAPIContext(ctx context.Context) (context.Context, func()) {
	key, value, finish := FileAPIRequest(ctx)
	return context.WithValue(ctx, key, value), finish
}

func TestFileAPIAdmissionHonorsOperationDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mount := mountTestFileAPIQuota(t, 109998)
		initial, finish := testFileAPIContext(t.Context())
		defer finish()
		if err := AdmitFileAPIMounts(initial, mount); err != nil {
			t.Fatal(err)
		}

		request, finish := testFileAPIContext(t.Context())
		defer finish()
		operation, stop := context.WithTimeout(request, 200*time.Millisecond)
		defer stop()
		waiting := make(chan error, 1)
		go func() { waiting <- AdmitFileAPIMounts(operation, mount) }()
		synctest.Wait()

		// Another operation must also time out while the first one holds
		// the request's admission state.
		second, stopSecond := context.WithTimeout(request, 100*time.Millisecond)
		defer stopSecond()
		if err := AdmitFileAPIMounts(second, mount); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("waiting for the request's admission state: got %v", err)
		}
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		select {
		case err := <-waiting:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("waiting for the mount: got %v", err)
			}
		default:
			t.Fatal("mount admission still queued after the operation deadline")
		}
	})
}

func TestDeferredUploadSharesAdmissionAcrossContexts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		direct := mountTestFileAPIQuota(t, 109989)
		backing := mountTestFileAPIQuota(t, 109990)
		request, finish := testFileAPIContext(t.Context())
		defer finish()
		if err := AdmitFileAPIMounts(request, direct); err != nil {
			t.Fatal(err)
		}
		other, finishOther := testFileAPIContext(t.Context())
		defer finishOther()
		if err := AdmitFileAPIMounts(other, backing); err != nil {
			t.Fatal(err)
		}
		admission := CaptureFileAPIAdmission(request)
		finish()
		work, finishWork := admission.WithContext(t.Context())
		defer finishWork()
		start := time.Now()
		if err := AdmitFileAPIMounts(work, direct); err != nil {
			t.Fatal(err)
		}
		if elapsed := time.Since(start); elapsed != 0 {
			t.Fatalf("worker charged a mount already admitted with the request: %v", elapsed)
		}
		if err := AdmitFileAPIMounts(work, backing); err != nil {
			t.Fatal(err)
		}
		if elapsed := time.Since(start); elapsed != time.Second {
			t.Fatalf("worker did not queue for its newly selected mount: %v", elapsed)
		}
	})
}
