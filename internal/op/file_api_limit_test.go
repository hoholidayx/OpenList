package op

import (
	"testing"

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
