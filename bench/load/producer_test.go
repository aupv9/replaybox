package main

import "testing"

// The expected values come from PartitionHasher of Namastack Outbox 2.1.0.
func TestPartitionsMatchNamastack(t *testing.T) {
	for key, want := range map[string]uint32{
		"order:0": 204, "order:1": 147, "order:12": 220, "order:123": 176, "order:1000": 91, "a": 178,
	} {
		if got := murmur3(key) & 0x7fffffff % 256; got != want {
			t.Errorf("%s: partition %d, want %d", key, got, want)
		}
	}
}
