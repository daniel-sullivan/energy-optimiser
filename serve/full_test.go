package serve

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"energy-optimiser/config"

	"github.com/stretchr/testify/assert"
)

func TestChargeToFullButton(t *testing.T) {
	full := false
	s := New(fakeProvider{full: &full}, &config.Config{})
	s.loc = time.UTC
	page := func() string {
		w := httptest.NewRecorder()
		s.handleDashboard(w, httptest.NewRequest(http.MethodGet, "/", nil))
		return w.Body.String()
	}
	press := func(on string) int {
		r := httptest.NewRequest(http.MethodPost, "/charge-to-full", strings.NewReader("on="+on))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		w := httptest.NewRecorder()
		s.handleFull(w, r)
		return w.Code
	}
	assert.Contains(t, page(), ">Charge to full</button>")
	assert.Equal(t, http.StatusNoContent, press("1"))
	assert.True(t, full)
	assert.Contains(t, page(), ">Stop charging to full</button>")
	assert.Contains(t, page(), "Charging to full</div>")
	assert.Equal(t, http.StatusBadRequest, press("yes"))
	assert.True(t, full)
	assert.Equal(t, http.StatusNoContent, press("0"))
	assert.False(t, full)
}
