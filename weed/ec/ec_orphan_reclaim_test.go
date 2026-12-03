package ec

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

func TestFindOrphanSourceCandidates(t *testing.T) {
	allBits := uint32((1 << erasure_coding.TotalShardsCount) - 1)
	topo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		Id: "dc1",
		RackInfos: []*master_pb.RackInfo{{
			Id: "rack1",
			DataNodeInfos: []*master_pb.DataNodeInfo{
				{
					Id: "n1:8080",
					DiskInfos: map[string]*master_pb.DiskInfo{"": {
						VolumeInfos: []*master_pb.VolumeInformationMessage{
							{Id: 1, Collection: "pics"},
							{Id: 2, Collection: "pics"}, // no EC yet
						},
						EcShardInfos: []*master_pb.VolumeEcShardInformationMessage{
							{Id: 1, Collection: "pics", EcIndexBits: allBits, EncodeTsNs: 1},
						},
					}},
				},
			},
		}},
	}}}

	got := FindOrphanSourceCandidates(topo, erasure_coding.TotalShardsCount, nil)
	if len(got) != 1 || got[0].VolumeID != 1 || got[0].Collection != "pics" {
		t.Fatalf("candidates=%v, want only volume 1/pics", got)
	}
	if got[0].ShardCount != erasure_coding.TotalShardsCount {
		t.Fatalf("shard count=%d, want %d", got[0].ShardCount, erasure_coding.TotalShardsCount)
	}

	filtered := FindOrphanSourceCandidates(topo, erasure_coding.TotalShardsCount, []string{"other"})
	if len(filtered) != 0 {
		t.Fatalf("collection filter should exclude pics, got %v", filtered)
	}
}

func TestReclaimOrphanSourcesDryRun(t *testing.T) {
	allBits := uint32((1 << erasure_coding.TotalShardsCount) - 1)
	topo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		Id: "dc1",
		RackInfos: []*master_pb.RackInfo{{
			Id: "rack1",
			DataNodeInfos: []*master_pb.DataNodeInfo{{
				Id: "n1:8080",
				DiskInfos: map[string]*master_pb.DiskInfo{"": {
					VolumeInfos:  []*master_pb.VolumeInformationMessage{{Id: 7, Collection: "c"}},
					EcShardInfos: []*master_pb.VolumeEcShardInformationMessage{{Id: 7, Collection: "c", EcIndexBits: allBits, EncodeTsNs: 9}},
				}},
			}},
		}},
	}}}
	var buf bytes.Buffer
	env := &Env{
		FetchTopology: func(_ time.Duration) (*master_pb.TopologyInfo, uint64, error) {
			return topo, 0, nil
		},
		IsLocked: func() bool { return true },
	}
	if err := ReclaimOrphanSources(env, &buf, nil, nil, erasure_coding.TotalShardsCount, true); err != nil {
		t.Fatal(err)
	}
	out := buf.String()
	if !strings.Contains(out, "volume 7") || !strings.Contains(out, "dry-run") {
		t.Fatalf("unexpected dry-run output: %s", out)
	}
}

func TestCollectSourceDiskHeadroomOK(t *testing.T) {
	topo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		Id: "dc1",
		RackInfos: []*master_pb.RackInfo{{
			Id: "rack1",
			DataNodeInfos: []*master_pb.DataNodeInfo{{
				Id: "n1:8080",
				DiskInfos: map[string]*master_pb.DiskInfo{
					"": {
						DiskTotalBytes: 1000,
						DiskFreeBytes:  50, // 95% used
						VolumeInfos:    []*master_pb.VolumeInformationMessage{{Id: 1, Size: 100}},
					},
				},
			}, {
				Id: "n2:8080",
				DiskInfos: map[string]*master_pb.DiskInfo{
					"": {
						DiskTotalBytes: 1000,
						DiskFreeBytes:  400,
						VolumeInfos:    []*master_pb.VolumeInformationMessage{{Id: 1, Size: 100}},
					},
				},
			}},
		}},
	}}}
	ok := collectSourceDiskHeadroomOK(topo, []needle.VolumeId{1})
	if ok["1-n1:8080"] {
		t.Fatal("n1 is over the high-water mark and must be refused")
	}
	if !ok["1-n2:8080"] {
		t.Fatal("n2 has enough free bytes and must be accepted")
	}
}
