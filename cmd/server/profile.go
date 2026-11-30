package main

import (
	"errors"
	"fmt"
	"os"
	"runtime"
	"runtime/pprof"
)

func startProfiles(cpuPath, heapPath string) (func() error, error) {
	var cpu, heap *os.File
	cleanup := func(file *os.File) {
		if file != nil {
			_ = file.Close()
			_ = os.Remove(file.Name())
		}
	}
	if cpuPath != "" {
		var err error
		cpu, err = os.OpenFile(cpuPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return nil, fmt.Errorf("open CPU profile: %w", err)
		}
	}
	if heapPath != "" {
		var err error
		heap, err = os.OpenFile(heapPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			cleanup(cpu)
			return nil, fmt.Errorf("open heap profile: %w", err)
		}
	}
	if cpu != nil {
		if err := pprof.StartCPUProfile(cpu); err != nil {
			cleanup(heap)
			cleanup(cpu)
			return nil, fmt.Errorf("start CPU profile: %w", err)
		}
	}
	return func() error {
		var err error
		if cpu != nil {
			pprof.StopCPUProfile()
			err = cpu.Close()
		}
		if heap != nil {
			runtime.GC()
			err = errors.Join(err, pprof.WriteHeapProfile(heap), heap.Close())
		}
		return err
	}, nil
}
