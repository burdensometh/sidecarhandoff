package runtime

import "testing"

func TestWorkloadMatchesIndependentReference(t *testing.T) {
	r, err := RunPlanningWorkload(40, 20)
	if err != nil {
		t.Fatal(err)
	}
	if !r.Equal || r.Containers != 800 {
		t.Fatal(r)
	}
}
