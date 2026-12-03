package shell

import (
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/ec"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

func init() {
	Commands = append(Commands, &commandEcReclaim{})
}

type commandEcReclaim struct{}

func (c *commandEcReclaim) Name() string {
	return "ec.reclaim"
}

func (c *commandEcReclaim) Help() string {
	return `delete readonly regular volume replicas that a complete EC shard set already protects

	ec.reclaim [-collection=""] [-volumeIds=] [-dryRun] [-forceChanges]

	After a successful ec.encode the originals should be gone. When delete fails
	or an older run left .dat next to .ec*, this command finds those stranded
	sources (complete newest-generation shard set + readonly .dat) and removes
	only the regular replicas. EC shards are never touched.

	Empty -collection matches every collection. -dryRun lists candidates only.
`
}

func (c *commandEcReclaim) HasTag(CommandTag) bool {
	return false
}

func (c *commandEcReclaim) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {
	fs := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	collection := fs.String("collection", "", "comma-separated collections (empty = all)")
	volumeIdsStr := fs.String("volumeIds", "", "comma-separated volume IDs to reclaim (optional)")
	dryRun := fs.Bool("dryRun", false, "list orphan source volumes without deleting")
	forceChanges := fs.Bool("forceChanges", false, "proceed even when the cluster has fewer than ParityShardsCount nodes")

	if err = fs.Parse(args); err != nil {
		return err
	}
	if !*dryRun {
		if err = commandEnv.confirmIsLocked(args); err != nil {
			return err
		}
	}

	if !*forceChanges {
		topologyInfo, _, topoErr := collectTopologyInfo(commandEnv, 0)
		if topoErr != nil {
			return topoErr
		}
		var nodeCount int
		eachDataNode(topologyInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
			nodeCount++
		})
		if nodeCount < erasure_coding.ParityShardsCount {
			return fmt.Errorf("skip ec.reclaim with %d nodes, less than recommended %d nodes; pass -forceChanges to override", nodeCount, erasure_coding.ParityShardsCount)
		}
	}

	var collections []string
	if strings.TrimSpace(*collection) != "" {
		for _, part := range strings.Split(*collection, ",") {
			part = strings.TrimSpace(part)
			if part != "" {
				collections = append(collections, part)
			}
		}
	}

	var volumeIds []needle.VolumeId
	if strings.TrimSpace(*volumeIdsStr) != "" {
		volumeIds, err = ec.ParseVolumeIdsFlag(*volumeIdsStr)
		if err != nil {
			return err
		}
	}

	fmt.Fprintf(writer, "EC reclaim expecting %d shards per volume (data=%d parity=%d)\n",
		erasure_coding.TotalShardsCount, erasure_coding.DataShardsCount, erasure_coding.ParityShardsCount)

	return ec.ReclaimOrphanSources(commandEnv.ecEnv(), writer, collections, volumeIds, erasure_coding.TotalShardsCount, *dryRun)
}
