package plan

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func prepSpec() Spec {
	return Spec{
		UID: "p", Generation: 1, Name: "n", TerminationBudget: time.Second,
		Containers: []Container{
			{Name: "prepare", Role: RoleInit, Command: []string{"true"}},
			{Name: "app", Role: RoleApp, Command: []string{"app"}, Preparation: &Preparation{
				Cache: &CacheScheme{Path: "cache/prepare.json"},
				Init:  "prepare",
				TTL:   time.Minute,
			}},
		},
	}
}

func TestPreparationSpecAccepted(t *testing.T) {
	s := prepSpec()
	if err := Validate(s); err != nil {
		t.Fatal(err)
	}
}

func TestPreparationValidation(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(s *Spec)
		want   string
	}{
		{"missing cache", func(s *Spec) { s.Containers[1].Preparation.Cache = nil }, "cache path"},
		{"empty cache path", func(s *Spec) { s.Containers[1].Preparation.Cache.Path = " " }, "cache path"},
		{"missing init", func(s *Spec) { s.Containers[1].Preparation.Init = "" }, "requires an init"},
		{"unknown init", func(s *Spec) { s.Containers[1].Preparation.Init = "ghost" }, "missing init ghost"},
		{"init target not classic init", func(s *Spec) {
			s.Containers = append(s.Containers, Container{Name: "helper", Role: RoleSidecar, Command: []string{"h"}})
			s.Containers[1].Preparation.Init = "helper"
		}, "not a classic init"},
		{"depends_on duplicates preparation", func(s *Spec) { s.Containers[1].DependsOn = []string{"prepare"} }, "both depends on and prepares via prepare"},
		{"negative ttl", func(s *Spec) { s.Containers[1].Preparation.TTL = -time.Second }, "negative ttl"},
		{"init cannot consume preparation", func(s *Spec) {
			s.Containers[0].Preparation = &Preparation{Cache: &CacheScheme{Path: "c"}, Init: "prepare"}
		}, "cannot declare a preparation"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := prepSpec()
			tc.mutate(&s)
			err := Validate(s)
			if err == nil {
				t.Fatalf("expected validation error containing %q", tc.want)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not contain %q", err.Error(), tc.want)
			}
		})
	}
}

func TestPreparationJSONRoundTrip(t *testing.T) {
	s := prepSpec()
	var buf bytes.Buffer
	if err := Encode(&buf, s); err != nil {
		t.Fatal(err)
	}
	back, err := Decode(&buf)
	if err != nil {
		t.Fatal(err)
	}
	prep := back.Containers[1].Preparation
	if prep == nil {
		t.Fatal("preparation lost in round trip")
	}
	if prep.Cache == nil || prep.Cache.Path != "cache/prepare.json" {
		t.Fatalf("cache scheme = %+v", prep.Cache)
	}
	if prep.Init != "prepare" || prep.TTL != time.Minute {
		t.Fatalf("preparation = %+v", prep)
	}
	before, err := s.Digest()
	if err != nil {
		t.Fatal(err)
	}
	after, err := back.Digest()
	if err != nil {
		t.Fatal(err)
	}
	if before != after {
		t.Fatalf("digest changed across round trip: %s != %s", before, after)
	}
}

func TestPreparationCloneIsDeep(t *testing.T) {
	s := prepSpec()
	clone := s.Clone()
	clone.Containers[1].Preparation.Cache.Path = "other"
	if s.Containers[1].Preparation.Cache.Path != "cache/prepare.json" {
		t.Fatal("clone aliases preparation cache")
	}
}

func TestDiffFlagsPreparationChange(t *testing.T) {
	oldSpec := prepSpec()
	newSpec := prepSpec()
	newSpec.Generation = 2
	newSpec.Containers[1].Preparation.TTL = 2 * time.Minute
	rev, err := Diff(oldSpec, newSpec)
	if err != nil {
		t.Fatal(err)
	}
	ch, ok := rev.ChangeFor("app")
	if !ok {
		t.Fatal("no change recorded for app")
	}
	found := false
	for _, k := range ch.Kinds {
		if k == ChangePreparation {
			found = true
		}
	}
	if !found {
		t.Fatalf("kinds = %v", ch.Kinds)
	}
	if !ch.Disruptive {
		t.Fatal("preparation change should be disruptive")
	}
}
