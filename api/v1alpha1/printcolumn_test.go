package v1alpha1

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"testing"
)

// kubectl renders a date printer column as elapsed time since the value, so a
// column over a future time (next run, expiry, deadline) prints <invalid>.
// Those must be strings. Only these fields always hold a past time.
var pastTimeColumnPaths = []string{
	".metadata.creationTimestamp",
	".status.lastScheduledAt",
	".status.lastFiredAt",
}

var (
	printColumnMarker = regexp.MustCompile(`(?m)^\s*//\s*\+kubebuilder:printcolumn:.*$`)
	dateColumnType    = regexp.MustCompile(`[:,]type="?date"?(,|\s*$)`)
	columnName        = regexp.MustCompile(`[:,]name=(?:"([^"]*)"|([^,\s]*))`)
	columnPath        = regexp.MustCompile("[:,]JSONPath=(?:`([^`]*)`|\"([^\"]*)\"|([^,\\s]*))")
)

// futureDateColumns returns the names of the type=date printer columns in src
// whose JSONPath is not a known past-time field.
func futureDateColumns(src string) []string {
	// group returns the capture group that matched, whichever quoting was used.
	group := func(re *regexp.Regexp, s string) string {
		m := re.FindStringSubmatch(s)
		for i := 1; i < len(m); i++ {
			if m[i] != "" {
				return m[i]
			}
		}
		return ""
	}
	var bad []string
	for _, marker := range printColumnMarker.FindAllString(src, -1) {
		if dateColumnType.MatchString(marker) && !slices.Contains(pastTimeColumnPaths, group(columnPath, marker)) {
			bad = append(bad, group(columnName, marker))
		}
	}
	return bad
}

func TestNextPrinterColumnsAreNotDates(t *testing.T) {
	files, err := filepath.Glob("*_types.go")
	if err != nil {
		t.Fatal(err)
	}
	if len(files) == 0 {
		t.Fatal("no *_types.go file found")
	}
	for _, f := range files {
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range futureDateColumns(string(src)) {
			t.Errorf("%s: printer column %q is type=date over a field that is not a known past time; "+
				"a future-time column must be type=string", f, name)
		}
	}
}

func TestFutureDateColumns(t *testing.T) {
	const marker = "// +kubebuilder:printcolumn:"
	for _, tc := range []struct {
		name string
		src  string
		want []string
	}{
		{
			name: "past-time dates and a future-time string pass",
			src: marker + "name=\"Age\",type=date,JSONPath=`.metadata.creationTimestamp`\n" +
				marker + "name=\"Last Scheduled\",type=date,JSONPath=`.status.lastScheduledAt`,priority=1\n" +
				marker + "name=\"Last Fired\",type=date,JSONPath=`.status.lastFiredAt`\n" +
				marker + "name=\"Next\",type=string,JSONPath=`.status.nextScheduledAt`\n",
		},
		{
			name: "date over the next run",
			src:  marker + "name=\"Next\",type=date,JSONPath=`.status.nextScheduledAt`\n",
			want: []string{"Next"},
		},
		{
			name: "date over another future time, attributes reordered and quoted",
			src:  marker + "JSONPath=\".status.expiresAt\",name=\"Expires\",type=\"date\"\n",
			want: []string{"Expires"},
		},
		{
			name: "path that only starts like an allowed one",
			src:  marker + "name=Deadline,type=date,JSONPath=`.status.lastFiredAtDeadline`\n",
			want: []string{"Deadline"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := futureDateColumns(tc.src); !slices.Equal(got, tc.want) {
				t.Errorf("futureDateColumns = %q, want %q", got, tc.want)
			}
		})
	}
}
