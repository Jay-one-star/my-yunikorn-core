/*
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

     http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing, software
 distributed under the License is distributed on an "AS IS" BASIS,
 WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 See the License for the specific language governing permissions and
 limitations under the License.
*/

package objects

import (
	"math"

	"go.uber.org/zap"

	"github.com/apache/yunikorn-core/pkg/log"
	"github.com/apache/yunikorn-core/pkg/scheduler/policies"
)

type NodeSortingPolicy interface {
	PolicyType() policies.SortingPolicy
	ScoreNode(node *Node) float64
	ResourceWeights() map[string]float64
}

type binPackingNodeSortingPolicy struct {
	resourceWeights map[string]float64
}

type fairnessNodeSortingPolicy struct {
	resourceWeights map[string]float64
}

// NEW
type enhancedFairnessNodeSortingPolicy struct {
	resourceWeights map[string]float64
}

func (binPackingNodeSortingPolicy) PolicyType() policies.SortingPolicy {
	return policies.BinPackingPolicy
}

func (fairnessNodeSortingPolicy) PolicyType() policies.SortingPolicy {
	return policies.FairnessPolicy
}

// NEW
func (enhancedFairnessNodeSortingPolicy) PolicyType() policies.SortingPolicy {
	return policies.EnhancedFairnessPolicy
}

func absResourceUsage(node *Node, weights *map[string]float64) float64 {
	totalWeight := float64(0)
	usage := float64(0)

	shares := node.GetResourceUsageShares()
	for k, v := range shares {
		weight, found := (*weights)[k]
		if !found || weight == float64(0) {
			continue
		}
		if math.IsNaN(v) {
			continue
		}
		usage += v * weight
		totalWeight += weight
	}

	var result float64

	if totalWeight == float64(0) {
		result = float64(0)
	} else {
		result = usage / totalWeight
	}
	return result
}

func (p binPackingNodeSortingPolicy) ScoreNode(node *Node) float64 {
	// choose most loaded node first (score == percentage free)
	return float64(1) - absResourceUsage(node, &p.resourceWeights)
}

func (p fairnessNodeSortingPolicy) ScoreNode(node *Node) float64 {
	// choose least loaded node first (score == percentage used)
	return absResourceUsage(node, &p.resourceWeights)
}

// NEW
func (p enhancedFairnessNodeSortingPolicy) ScoreNode(node *Node) float64 {
	// 預設值（暫時硬編碼，或未來從外層 scheduler 傳入）
	appID := "default-app"
	mode := "spread"

	return p.ScoreNodeWithContext(node, appID, mode)
}

// NEW
func (p enhancedFairnessNodeSortingPolicy) ScoreNodeWithContext(node *Node, appID string, mode string) float64 {
	const NON_CANDIDATE_SCORE = 1.0
	const EPSILON_L2 = 0.2
	const EPSILON_TOPO = 0.3

	if node == nil || !node.IsSchedulable() {
		return NON_CANDIDATE_SCORE
	}

	shares := node.GetResourceUsageShares()
	capacities := node.GetCapacity()
	if len(shares) == 0 || len(capacities.Resources) == 0 {
		return 0
	}

	maxRatio := 0.0
	for r, w := range p.resourceWeights {
		cap := capacities.Resources[r]
		if cap <= 0 {
			cap = 1
		}
		after := shares[r]
		maxRatio = math.Max(maxRatio, w*after)
	}

	base := 100 - clamp(round(100*maxRatio), 0, 100)

	sumSq := 0.0
	for r := range p.resourceWeights {
		cap := capacities.Resources[r]
		if cap <= 0 {
			cap = 1
		}
		diff := 1 - (shares[r] / float64(cap))
		sumSq += diff * diff
	}
	l2 := math.Sqrt(sumSq)

	topo := topoPenalty(node, appID, mode)

	bonus := -EPSILON_L2*l2 - EPSILON_TOPO*topo

	score := clamp(round(float64(base)+bonus), 0, 100)
	return float64(score) / 100.0
}

func cloneWeights(source map[string]float64) map[string]float64 {
	weights := make(map[string]float64, len(source))
	for k, v := range source {
		weights[k] = v
	}
	return weights
}

func (p binPackingNodeSortingPolicy) ResourceWeights() map[string]float64 {
	return cloneWeights(p.resourceWeights)
}

func (p fairnessNodeSortingPolicy) ResourceWeights() map[string]float64 {
	return cloneWeights(p.resourceWeights)
}

func (p enhancedFairnessNodeSortingPolicy) ResourceWeights() map[string]float64 {
	return cloneWeights(p.resourceWeights)
}

// Return a default set of resource weights if not otherwise specified.
func defaultResourceWeights() map[string]float64 {
	weights := make(map[string]float64)
	weights["vcore"] = 1.0
	weights["memory"] = 1.0
	return weights
}

func NewNodeSortingPolicy(policyType string, resourceWeights map[string]float64) NodeSortingPolicy {
	pType, err := policies.SortingPolicyFromString(policyType)
	if err != nil {
		log.Log(log.SchedNode).Debug("node sorting policy defaulted to 'undefined'",
			zap.Error(err))
	}
	weights := resourceWeights
	if len(weights) == 0 {
		weights = defaultResourceWeights()
	}

	var sp NodeSortingPolicy
	switch pType {
	case policies.BinPackingPolicy:
		sp = binPackingNodeSortingPolicy{
			resourceWeights: weights,
		}
	case policies.FairnessPolicy:
		sp = fairnessNodeSortingPolicy{
			resourceWeights: weights,
		}
	case policies.EnhancedFairnessPolicy:
		sp = enhancedFairnessNodeSortingPolicy{
			resourceWeights: weights}
	}

	log.Log(log.SchedNode).Debug("new node sorting policy added",
		zap.Stringer("type", pType), zap.Any("resourceWeights", weights))
	return sp
}

// NEW
func topoPenalty(node *Node, appID string, mode string) float64 {
	// 使用 Node 原始欄位
	zone := node.Partition
	rack := node.Rackname

	appCount := node.GetAppCountByLabel(appID, zone, rack)
	const alpha, beta = 0.3, 0.7

	penalty := alpha*float64(appCount["rack"]) + beta*float64(appCount["zone"])

	if mode == "pack" {
		// 集中模式 → 同 zone 多 Pod 加分
		return -penalty
	}
	// 預設 spread → 同 zone 多 Pod 扣分
	return penalty
}

// NEW
func clamp(v, min, max int) int {
	if v < min {
		return min
	}
	if v > max {
		return max
	}
	return v
}

func round(f float64) int {
	return int(math.Round(f))
}
