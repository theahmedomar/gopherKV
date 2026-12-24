//go:build js

package main

import (
	"encoding/json"
	"syscall/js"
	"time"

	"gopherKV/viz"
)

func main() {
	s := viz.NewSession(5, 1)

	ids := func(v js.Value) []string {
		out := make([]string, v.Length())
		for i := range out {
			out[i] = v.Index(i).String()
		}
		return out
	}
	ms := func(v js.Value) time.Duration { return time.Duration(v.Float() * float64(time.Millisecond)) }

	api := map[string]func(a []js.Value) any{
		"start":   func(a []js.Value) any { s = viz.NewSession(a[0].Int(), int64(a[1].Int())); return nil },
		"advance": func(a []js.Value) any { s.Advance(ms(a[0])); return nil },
		"rewind":  func(a []js.Value) any { s.Rewind(ms(a[0])); return nil },
		"crash":   func(a []js.Value) any { s.Crash(a[0].String()); return nil },
		"restart": func(a []js.Value) any { s.Restart(a[0].String()); return nil },
		"split":   func(a []js.Value) any { s.Partition(ids(a[0]), ids(a[1])); return nil },
		"heal":    func(a []js.Value) any { s.Heal(); return nil },
		"write": func(a []js.Value) any {
			return s.Propose(a[0].String(), a[1].String(), a[2].String()) == nil
		},
		"view": func(a []js.Value) any {
			raw, err := json.Marshal(s.View())
			if err != nil {
				panic(err)
			}
			return string(raw)
		},
	}

	cluster := js.Global().Get("Object").New()
	for name, fn := range api {
		cluster.Set(name, js.FuncOf(func(_ js.Value, args []js.Value) any { return fn(args) }))
	}
	js.Global().Set("cluster", cluster)
	js.Global().Call("clusterReady")
	select {}
}
