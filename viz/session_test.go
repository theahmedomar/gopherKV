package viz

import (
	"reflect"
	"testing"
	"time"
)

func leader(s *Session) string {
	for _, n := range s.View().Nodes {
		if n.Up && n.Role == "Leader" {
			return n.ID
		}
	}
	return ""
}

func TestRewindRebuildsTheSameMoment(t *testing.T) {
	s := NewSession(5, 7)
	s.Advance(time.Second)
	first := leader(s)
	if err := s.Propose(first, "city", "Cairo"); err != nil {
		t.Fatal(err)
	}
	s.Advance(300 * time.Millisecond)
	s.Crash(first)
	s.Advance(700 * time.Millisecond)
	s.Partition([]string{"node-1", "node-2"})
	s.Advance(500 * time.Millisecond)

	s.View()
	want := s.View()
	s.Advance(time.Millisecond)
	s.Heal()
	s.Restart(first)
	s.Advance(3 * time.Second)

	s.Rewind(2500 * time.Millisecond)
	if got := s.View(); !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %+v\nwant %+v", got, want)
	}

	s.Rewind(1100 * time.Millisecond)
	if leader(s) != first {
		t.Fatal("rewinding past the crash did not undo it")
	}
	s.Advance(3 * time.Second)
	if leader(s) != first {
		t.Fatal("a forgotten action ran again")
	}
}

// The page's split-vote walkthrough depends on this seed.
func TestSplitVoteSeed(t *testing.T) {
	s := NewSession(5, SplitVoteSeed)
	var won int64
	votes := map[string]bool{}
	for range 2000 {
		s.Advance(time.Millisecond)
		for _, e := range s.View().Events {
			if e.Kind == "election-started" && e.Term == 1 {
				votes[e.Node] = true
			}
			if e.Kind == "leader-elected" && won == 0 {
				won = e.Term
			}
		}
	}
	if len(votes) < 2 || won < 2 {
		t.Fatalf("seed %d: %d candidates in term 1, first win in term %d", SplitVoteSeed, len(votes), won)
	}
}
