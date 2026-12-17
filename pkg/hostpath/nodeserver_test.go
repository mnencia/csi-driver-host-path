/*
Copyright 2026 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package hostpath

import (
	"context"
	"os"
	"testing"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"github.com/kubernetes-csi/csi-driver-host-path/pkg/state"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNodeExpandVolumeRecordsSize(t *testing.T) {
	stateDir := t.TempDir()
	hp, err := NewHostPathDriver(Config{
		StateDir:                   stateDir,
		Endpoint:                   "unix://tmp/csi.sock",
		DriverName:                 "hostpath.csi.k8s.io",
		NodeID:                     "fakeNode",
		MaxVolumeSize:              1 << 30,
		MaxVolumeExpansionSizeNode: 1 << 30,
		EnableVolumeExpansion:      true,
		DisableControllerExpansion: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	vol, err := hp.createVolume("vol1", "vol1", 64<<20, state.MountAccess, false, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(vol.VolPath, 0o777); err != nil {
		t.Fatal(err)
	}

	expand := func(size int64) error {
		_, err := hp.NodeExpandVolume(context.Background(), &csi.NodeExpandVolumeRequest{
			VolumeId:      "vol1",
			VolumePath:    vol.VolPath,
			CapacityRange: &csi.CapacityRange{RequiredBytes: size},
		})
		return err
	}
	size := func() int64 {
		v, err := hp.state.GetVolumeByID("vol1")
		if err != nil {
			t.Fatal(err)
		}
		return v.VolSize
	}

	if err := expand(128 << 20); err != nil {
		t.Fatal(err)
	}
	if got := size(); got != 128<<20 {
		t.Errorf("size after expand = %d, want %d", got, 128<<20)
	}
	// A smaller request must not shrink the volume.
	if err := expand(96 << 20); err != nil {
		t.Fatal(err)
	}
	if got := size(); got != 128<<20 {
		t.Errorf("size after smaller request = %d, want %d", got, 128<<20)
	}
	// A request over the limit fails and leaves the size alone.
	err = expand(2 << 30)
	if status.Code(err) != codes.OutOfRange {
		t.Errorf("expand over limit: got %v, want OutOfRange", err)
	}
	if got := size(); got != 128<<20 {
		t.Errorf("size after failed expand = %d, want %d", got, 128<<20)
	}
}
