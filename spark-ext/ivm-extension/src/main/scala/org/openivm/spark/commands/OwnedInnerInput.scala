package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.logical.LeafNode

/** An admission-only source. It has no physical strategy and cannot read or write a child before admission. */
private[commands] final case class OwnedInnerInput(
    identifier: TableIdentifier,
    override val output: Seq[Attribute]
) extends LeafNode
