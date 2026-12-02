package v1alpha1

import (
	"os"
	"path/filepath"
	"regexp"
	"testing"
)

// kubectl renders a date printer column as elapsed time since the value, so a
// column over a future time (next run) prints <invalid>. Those must be strings.
func TestNextPrinterColumnsAreNotDates(t *testing.T) {
	for _, f := range []string{"chain_types.go", "trigger_types.go"} {
		src, err := os.ReadFile(filepath.Join(f))
		if err != nil {
			t.Fatal(err)
		}
		if regexp.MustCompile(`printcolumn:.*type=date,JSONPath=` + "`" + `\.status\.nextScheduledAt`).Match(src) {
			t.Errorf("%s: nextScheduledAt printer column must be type=string, not date", f)
		}
	}
}
