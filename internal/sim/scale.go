package sim

import (
	"cmp"
	"fmt"
	"regexp"
	"slices"
	"strconv"
)

// Group returns the nodes named <prefix><number>, lowest number first.
func (l *Lab) Group(prefix string) []Node {
	re := regexp.MustCompile("^" + regexp.QuoteMeta(prefix) + `(\d+)$`)
	num := func(id string) int { n, _ := strconv.Atoi(re.FindStringSubmatch(id)[1]); return n }
	var out []Node
	for _, n := range l.State().Nodes {
		if re.MatchString(n.ID) {
			out = append(out, n)
		}
	}
	slices.SortFunc(out, func(a, b Node) int { return cmp.Compare(num(a.ID), num(b.ID)) })
	return out
}

// ScaleGroup grows or shrinks the group of nodes named <prefix><number> to count members.
// New members copy the lowest-numbered member's settings and its edges in and out, without
// faults: a new server starts on healthy links. Shrinking deletes the highest-numbered members
// and keeps their data volumes.
func (l *Lab) ScaleGroup(prefix string, count int) error {
	if count < 1 || count > 50 {
		return fmt.Errorf("a group needs 1-50 members")
	}
	members := l.Group(prefix)
	if len(members) == 0 {
		return fmt.Errorf("no nodes named %s1, %s2, ...", prefix, prefix)
	}
	first, last := members[0], members[len(members)-1]
	var in, out []string
	for _, e := range l.State().Edges {
		if e.To == first.ID {
			in = append(in, e.From)
		}
		if e.From == first.ID {
			out = append(out, e.To)
		}
	}
	nextNum, _ := strconv.Atoi(last.ID[len(prefix):])
	step := 110.0 // vertical gap between new members
	if len(members) > 1 && last.Y != members[len(members)-2].Y {
		step = last.Y - members[len(members)-2].Y
	}
	for i := len(members); i < count; i++ {
		nextNum++
		n := first
		n.ID = prefix + strconv.Itoa(nextNum)
		n.Y = last.Y + step*float64(i-len(members)+1)
		n.X = last.X
		if err := l.AddNode(n); err != nil {
			return err
		}
		for _, from := range in {
			if err := l.AddEdge(from, n.ID); err != nil {
				return err
			}
		}
		for _, to := range out {
			if err := l.AddEdge(n.ID, to); err != nil {
				return err
			}
		}
	}
	for i := len(members) - 1; i >= count; i-- {
		if err := l.DeleteNode(members[i].ID, false); err != nil {
			return err
		}
	}
	return nil
}
