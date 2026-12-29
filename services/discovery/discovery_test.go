package discovery

import (
	"testing"

	"inventory/infra/cloud"
)

func TestFingerprint(t *testing.T) {
	v := cloud.Volume{Region: "r", SizeGiB: 10, Type: "gp3", IOPS: 3000, Throughput: 125, AttachedTo: "i-1"}
	base := fingerprint(v, "m5.large")
	if fingerprint(v, "m5.large") != base {
		t.Error("same volume, different fingerprint")
	}
	if fingerprint(v, "m5.xlarge") == base {
		t.Error("instance type change not detected")
	}
	v.SizeGiB = 20
	if fingerprint(v, "m5.large") == base {
		t.Error("size change not detected")
	}
}
