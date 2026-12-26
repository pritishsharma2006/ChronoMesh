// Added to the worker package only by the isolated profiling overlay.
package main

import (
	"os"
	"runtime"
	"runtime/pprof"
)

func profileWorker() func() {
	file, err := os.Create("/results/worker-cpu.pprof")
	if err != nil {
		panic(err)
	}
	if err := pprof.StartCPUProfile(file); err != nil {
		panic(err)
	}
	runtime.SetMutexProfileFraction(10)
	runtime.SetBlockProfileRate(100000)
	return func() {
		pprof.StopCPUProfile()
		if err := file.Close(); err != nil {
			panic(err)
		}
		for _, kind := range []string{"heap", "allocs", "block", "mutex"} {
			f, err := os.Create("/results/worker-" + kind + ".pprof")
			if err != nil {
				panic(err)
			}
			if err := pprof.Lookup(kind).WriteTo(f, 0); err != nil {
				panic(err)
			}
			if err := f.Close(); err != nil {
				panic(err)
			}
		}
	}
}
