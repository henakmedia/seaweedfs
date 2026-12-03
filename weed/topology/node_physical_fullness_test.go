package topology

import (
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/topology/balancer"
)

func TestAvailableSpaceForRefusesPhysicallyFullDisk(t *testing.T) {
	dn := NewDataNode("dn1")
	usage := dn.diskUsages.getOrCreateDisk(types.HardDriveType)
	atomic.StoreInt64(&usage.maxVolumeCount, 100)
	atomic.StoreInt64(&usage.volumeCount, 10)
	atomic.StoreInt64(&usage.diskTotalBytes, 1000)
	atomic.StoreInt64(&usage.diskFreeBytes, 50) // 95% used
	option := &VolumeGrowOption{DiskType: types.HardDriveType}
	if got := dn.AvailableSpaceFor(option); got != 0 {
		t.Fatalf("physically full disk AvailableSpaceFor=%d, want 0 (threshold %d%%)", got, balancer.DefaultMaxDiskUsagePercent)
	}
	atomic.StoreInt64(&usage.diskFreeBytes, 400)
	if got := dn.AvailableSpaceFor(option); got <= 0 {
		t.Fatalf("disk with headroom AvailableSpaceFor=%d, want > 0", got)
	}
}
