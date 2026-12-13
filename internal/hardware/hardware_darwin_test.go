package hardware

import "testing"

func TestDarwinMeasurementsAreAvailable(t *testing.T) {
	info, err := Detect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(info.Unavailable) > 0 {
		t.Fatalf("measurements are missing: %q", info.Unavailable)
	}
	if info.Memory.AvailableBytes == nil || *info.Memory.AvailableBytes == 0 || info.Memory.Pressure == "" {
		t.Fatalf("incomplete memory status: %+v", info.Memory.MemoryStatus)
	}
}

func TestParseDisplays(t *testing.T) {
	gpus, err := parseDisplays([]byte(`{"SPDisplaysDataType":[
		{"sppci_model":"Apple M6","sppci_cores":"12","spdisplays_mtlgpufamilysupport":"spdisplays_metal4"},
		{"sppci_model":"External GPU"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(gpus) != 2 || gpus[0] != (GPU{Name: "Apple M6", Cores: 12, Metal: "metal4"}) || gpus[1] != (GPU{Name: "External GPU"}) {
		t.Fatalf("unexpected GPUs: %+v", gpus)
	}
}

func TestFootprintValue(t *testing.T) {
	output := []byte("Auxiliary data:\n    phys_footprint: 1081584 B\n    phys_footprint_peak: 2081584 B\n")
	if got := footprintValue(output, "phys_footprint_peak:"); got == nil || *got != 2081584 {
		t.Fatalf("got %v", got)
	}
	if got := footprintValue(output, "missing:"); got != nil {
		t.Fatalf("invented a value: %d", *got)
	}
}
