package org.openivm.spark.commands

// The repairs that read bounded keys or located rows take the same paths on a cluster as on a local master.
class OrdinalSuffixClusterCdfSpec        extends OrdinalSuffixCdfSpec with ClusterMaster
class OrdinalHeldRanksClusterCdfSpec     extends OrdinalHeldRanksCdfSpec with ClusterMaster
class HiddenOrdinalKeyClusterCdfSpec     extends HiddenOrdinalKeyCdfSpec with ClusterMaster
class ConstantOrdinalKeyClusterCdfSpec   extends ConstantOrdinalKeyCdfSpec with ClusterMaster
class LocatedReplaceClusterCdfSpec       extends LocatedReplaceCdfSpec with ClusterMaster
class WindowLocatedReplaceClusterCdfSpec extends WindowLocatedReplaceCdfSpec with ClusterMaster
class CalendarKeyedClusterCdfSpec        extends CalendarKeyedCdfSpec with ClusterMaster
