package ec

import (
	"context"
	"fmt"
	"io"
	"sort"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util/wildcard"
	"google.golang.org/grpc"
)

// OrphanSourceCandidate is a regular volume that still has .dat replicas while
// a complete newest-generation EC shard set already covers it.
type OrphanSourceCandidate struct {
	VolumeID   needle.VolumeId
	Collection string
	ShardCount int
	Replicas   []pb.ServerAddress
}

// FindOrphanSourceCandidates walks the topology for regular volumes whose
// newest EC generation already has at least expectedShards distinct shard IDs
// (defaults to TotalShardsCount). Results are sorted by collection, then id.
func FindOrphanSourceCandidates(topologyInfo *master_pb.TopologyInfo, expectedShards int, collections []string) []OrphanSourceCandidate {
	if topologyInfo == nil {
		return nil
	}
	if expectedShards <= 0 {
		expectedShards = erasure_coding.TotalShardsCount
	}
	allowed, _ := wildcard.CompileCollectionMatcher(strings.Join(collections, ","))

	type key struct {
		collection string
		vid        uint32
	}
	replicas := make(map[key]map[pb.ServerAddress]struct{})
	EachDataNode(topologyInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		addr := pb.NewServerAddressFromDataNode(dn)
		for _, diskInfo := range dn.DiskInfos {
			if diskInfo == nil {
				continue
			}
			for _, vi := range diskInfo.VolumeInfos {
				if vi == nil {
					continue
				}
				if allowed != nil && !allowed.Matches(vi.Collection) {
					continue
				}
				k := key{collection: vi.Collection, vid: vi.Id}
				if replicas[k] == nil {
					replicas[k] = make(map[pb.ServerAddress]struct{})
				}
				replicas[k][addr] = struct{}{}
			}
		}
	})

	var out []OrphanSourceCandidate
	for k, servers := range replicas {
		shardCount := CountExistingEcShardsForVolume(topologyInfo, k.vid, k.collection)
		if shardCount < expectedShards {
			continue
		}
		addrs := make([]pb.ServerAddress, 0, len(servers))
		for addr := range servers {
			addrs = append(addrs, addr)
		}
		sort.Slice(addrs, func(i, j int) bool { return addrs[i] < addrs[j] })
		out = append(out, OrphanSourceCandidate{
			VolumeID:   needle.VolumeId(k.vid),
			Collection: k.collection,
			ShardCount: shardCount,
			Replicas:   addrs,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Collection != out[j].Collection {
			return out[i].Collection < out[j].Collection
		}
		return out[i].VolumeID < out[j].VolumeID
	})
	return out
}

// ReclaimOrphanSourceReplicas deletes readonly regular .dat replicas for
// (volumeID, collection) after re-checking that the newest EC generation still
// has at least expectedShards distinct shard IDs. Writable replicas are skipped
// (they may hold writes the shards lack). VolumeDelete is targeted per server
// and never touches EC shard files.
func ReclaimOrphanSourceReplicas(ctx context.Context, dialOption grpc.DialOption, topologyInfo *master_pb.TopologyInfo, volumeID needle.VolumeId, collection string, expectedShards int, replicaServers []pb.ServerAddress) (deleted int, err error) {
	if dialOption == nil {
		return 0, fmt.Errorf("grpc dial option unavailable")
	}
	if expectedShards <= 0 {
		expectedShards = erasure_coding.TotalShardsCount
	}
	actualShards := CountExistingEcShardsForVolume(topologyInfo, uint32(volumeID), collection)
	if actualShards < expectedShards {
		return 0, fmt.Errorf("EC shard set incomplete for volume %d collection %q (%d < %d); refusing to delete source replicas", volumeID, collection, actualShards, expectedShards)
	}
	if len(replicaServers) == 0 {
		return 0, nil
	}

	var deleteErrors []string
	for _, serverAddress := range replicaServers {
		var isReadOnly bool
		rpcErr := operation.WithVolumeServerClient(false, serverAddress, dialOption,
			func(client volume_server_pb.VolumeServerClient) error {
				status, statusErr := client.VolumeStatus(ctx, &volume_server_pb.VolumeStatusRequest{VolumeId: uint32(volumeID)})
				if statusErr != nil {
					return statusErr
				}
				isReadOnly = status.GetIsReadOnly()
				if !isReadOnly {
					return nil
				}
				_, deleteErr := client.VolumeDelete(ctx, &volume_server_pb.VolumeDeleteRequest{
					VolumeId:  uint32(volumeID),
					OnlyEmpty: false,
				})
				return deleteErr
			})
		if rpcErr != nil {
			deleteErrors = append(deleteErrors, fmt.Sprintf("server %s: %v", serverAddress, rpcErr))
			continue
		}
		if !isReadOnly {
			glog.Warningf("EC reclaim: source replica for volume %d on %s is writable; not deleting (may hold writes the EC shards lack)", volumeID, serverAddress)
			continue
		}
		deleted++
		glog.V(0).Infof("EC reclaim: deleted orphan regular replica for volume %d on %s", volumeID, serverAddress)
	}
	if len(deleteErrors) > 0 {
		return deleted, fmt.Errorf("%d of %d replica delete(s) failed: %s", len(deleteErrors), len(replicaServers), strings.Join(deleteErrors, "; "))
	}
	return deleted, nil
}

// ReclaimOrphanSources scans the topology and deletes readonly .dat replicas
// that a complete EC set already protects. dryRun only prints candidates.
func ReclaimOrphanSources(env *Env, writer io.Writer, collections []string, volumeIDs []needle.VolumeId, expectedShards int, dryRun bool) error {
	if !env.isLocked() && !dryRun {
		return fmt.Errorf("lock is lost")
	}
	topologyInfo, _, err := env.FetchTopology(0)
	if err != nil {
		return err
	}
	if expectedShards <= 0 {
		expectedShards = erasure_coding.TotalShardsCount
	}

	candidates := FindOrphanSourceCandidates(topologyInfo, expectedShards, collections)
	if len(volumeIDs) > 0 {
		want := make(map[needle.VolumeId]struct{}, len(volumeIDs))
		for _, vid := range volumeIDs {
			want[vid] = struct{}{}
		}
		filtered := candidates[:0]
		for _, c := range candidates {
			if _, ok := want[c.VolumeID]; ok {
				filtered = append(filtered, c)
			}
		}
		candidates = filtered
	}

	if len(candidates) == 0 {
		fmt.Fprintf(writer, "no orphan EC source volumes found\n")
		return nil
	}

	totalReplicas := 0
	for _, c := range candidates {
		totalReplicas += len(c.Replicas)
		fmt.Fprintf(writer, "volume %d collection=%q shards=%d/%d replicas=%v\n",
			c.VolumeID, c.Collection, c.ShardCount, expectedShards, c.Replicas)
	}
	fmt.Fprintf(writer, "%d volume(s), %d replica location(s)\n", len(candidates), totalReplicas)
	if dryRun {
		fmt.Fprintf(writer, "dry-run: no deletions performed\n")
		return nil
	}

	var errs []string
	deleted := 0
	for _, c := range candidates {
		// Refresh topology between volumes so a concurrent loss of shards aborts.
		fresh, _, fetchErr := env.FetchTopology(0)
		if fetchErr != nil {
			return fmt.Errorf("refresh topology before reclaiming volume %d: %w", c.VolumeID, fetchErr)
		}
		n, reclaimErr := ReclaimOrphanSourceReplicas(context.Background(), env.GrpcDialOption, fresh, c.VolumeID, c.Collection, expectedShards, c.Replicas)
		deleted += n
		if reclaimErr != nil {
			errs = append(errs, fmt.Sprintf("volume %d: %v", c.VolumeID, reclaimErr))
		}
	}
	fmt.Fprintf(writer, "deleted %d orphan source replica(s)\n", deleted)
	if len(errs) > 0 {
		return fmt.Errorf("reclaim incomplete: %s", strings.Join(errs, "; "))
	}
	return nil
}
