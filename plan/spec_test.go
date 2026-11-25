package plan

import (
	"strings"
	"testing"
	"time"
)

func testSpec() Spec {
	return Spec{UID: "p", Generation: 1, Name: "demo", TerminationBudget: time.Second, Containers: []Container{{Name: "i1", Role: RoleInit, Command: []string{"true"}}, {Name: "proxy", Role: RoleNativeSidecar, Command: []string{"sleep", "1"}, DependsOn: []string{"i1"}}, {Name: "i2", Role: RoleInit, Command: []string{"true"}, DependsOn: []string{"proxy"}}, {Name: "app", Role: RoleApp, Command: []string{"true"}, DependsOn: []string{"i2", "proxy"}}, {Name: "logs", Role: RoleSidecar, Command: []string{"sleep", "1"}, DependsOn: []string{"i2"}}}}
}

func TestWavesModelNativeSidecarGate(t *testing.T) {
	s := testSpec()
	if err := Validate(s); err != nil {
		t.Fatal(err)
	}
	waves, err := Waves(s)
	if err != nil {
		t.Fatal(err)
	}
	want := [][]string{{"i1"}, {"proxy"}, {"i2"}, {"app", "logs"}}
	if len(waves) != len(want) {
		t.Fatalf("waves=%v", waves)
	}
	for i := range want {
		if strings.Join(waves[i].Containers, ",") != strings.Join(want[i], ",") {
			t.Fatalf("wave %d=%v", i, waves[i].Containers)
		}
	}
}
func TestValidateRejectsCycleAndRoleErrors(t *testing.T) {
	s := testSpec()
	s.Containers[0].DependsOn = []string{"app"}
	s.Containers[0].Restart = RestartAlways
	err := Validate(s)
	if err == nil {
		t.Fatal("expected error")
	}
	for _, part := range []string{"classic init", "dependency cycle"} {
		if !strings.Contains(err.Error(), part) {
			t.Errorf("missing %q in %v", part, err)
		}
	}
}
func TestDigestIgnoresDeclarationOrder(t *testing.T) {
	a := testSpec()
	b := testSpec()
	b.Containers[3].DependsOn = []string{"proxy", "i2"}
	b.Containers[0], b.Containers[4] = b.Containers[4], b.Containers[0]
	da, _ := a.Digest()
	db, _ := b.Digest()
	if da != db {
		t.Fatalf("digest differs %s %s", da, db)
	}
}
func TestJSONDurationsAndUnknownField(t *testing.T) {
	raw := `{"uid":"p","generation":1,"name":"n","termination_budget":"2s","containers":[{"name":"app","role":"app","command":["true"]}]}`
	s, err := Decode(strings.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if s.TerminationBudget != 2*time.Second {
		t.Fatal(s.TerminationBudget)
	}
	_, err = Decode(strings.NewReader(strings.TrimSuffix(raw, "}") + `,"mystery":1}`))
	if err == nil {
		t.Fatal("unknown field accepted")
	}
}
func TestDependantsTransitive(t *testing.T) {
	got, err := Dependants(testSpec(), "proxy")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, ",") != "app,i2,logs" {
		t.Fatal(got)
	}
}
func TestParseCommand(t *testing.T) {
	got, err := ParseCommand(`run "two words" 'three words' escaped\ value`)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(got, "|") != "run|two words|three words|escaped value" {
		t.Fatal(got)
	}
	if _, err = ParseCommand(`run "oops`); err == nil {
		t.Fatal("unterminated quote accepted")
	}
}
