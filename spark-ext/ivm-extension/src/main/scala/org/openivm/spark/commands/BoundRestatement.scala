package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.FunctionIdentifier
import org.apache.spark.sql.catalyst.analysis.{
  CTESubstitution,
  FunctionRegistry,
  UnresolvedFunction,
  UnresolvedRelation
}
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, View}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.{ChangeWatermark, DeltaTableVersion, MvMetadata, PublicOutputNames, StatementSnapshots}
import org.openivm.spark.compiler.SparkExpressionPrepass

import scala.util.Try

/** A successful CREATE has already analyzed this exact text. Reuse that fact only for named, current Delta reads
  * whose bindings, schemas, functions, SQL settings and stored projection are still the ones CREATE checked.
  */
private[commands] object BoundRestatement {
  val Property = "_ivm_bound_restatement_v1"

  private val planNodes = Set(
    "Project",
    "Filter",
    "Join",
    "Sort",
    "SubqueryAlias",
    "UnresolvedRelation",
    "WithCTE",
    "CTERelationDef",
    "CTERelationRef"
  )
  private val expressions = Set(
    "Alias",
    "UnresolvedAlias",
    "UnresolvedAttribute",
    "UnresolvedStar",
    "Literal",
    "EqualTo",
    "EqualNullSafe",
    "And",
    "Or",
    "Not",
    "GreaterThan",
    "GreaterThanOrEqual",
    "LessThan",
    "LessThanOrEqual",
    "IsNull",
    "IsNotNull",
    "SortOrder",
    "WindowExpression",
    "WindowSpecDefinition",
    "SpecifiedWindowFrame",
    "UnspecifiedFrame$",
    "UnboundedPreceding$",
    "CurrentRow$"
  )

  def record(
      spark: SparkSession,
      cmd: CreateMaterializedViewCommand,
      meta: MvMetadata,
      analyzed: LogicalPlan
  ): MvMetadata = {
    val marked = for {
      _ <- cmd.properties.get(MaterializedViewLifecycle.QueryHashKey).filter(_.nonEmpty)
      if !analyzed.exists(_.isInstanceOf[View]) && !analyzed.exists(_.expressions.exists(_.exists { e =>
        e.isInstanceOf[SubqueryExpression] || e.getClass.getSimpleName == "VariableReference" ||
        e.getClass.getSimpleName == "ScalaUDF" || e.getClass.getSimpleName == "PythonUDF"
      }))
      digest <- signature(spark, cmd, meta, Some(analyzed))
    } yield Property -> digest
    meta.copy(properties = (meta.properties - Property) ++ marked)
  }

  def matches(spark: SparkSession, cmd: CreateMaterializedViewCommand, meta: MvMetadata): Boolean =
    meta.properties.get(Property).exists(saved => signature(spark, cmd, meta, None).contains(saved))

  private def columns(schema: StructType) = schema.fields.toSeq.map(f => f.name -> f.dataType)

  private def signature(
      spark: SparkSession,
      cmd: CreateMaterializedViewCommand,
      meta: MvMetadata,
      creation: Option[LogicalPlan]
  ): Option[String] =
    Try {
      require(cmd.originalQueryText == meta.querySql && cmd.publicOutputs == PublicOutputNames.Empty)
      val plan = CTESubstitution(cmd.query)
      plan.foreach { n =>
        require(
          n.isInstanceOf[UnresolvedRelation] ||
            (n.getClass.getPackage.getName == "org.apache.spark.sql.catalyst.plans.logical" && planNodes(
              n.getClass.getSimpleName
            )),
          n.nodeName
        )
        n.expressions.foreach(_.foreach {
          case f: UnresolvedFunction if f.nameParts.size == 1 =>
            val id = FunctionIdentifier(f.nameParts.head.toLowerCase(java.util.Locale.ROOT))
            require(
              FunctionRegistry.builtin.lookupFunctionBuilder(id).exists { builtin =>
                spark.sessionState.functionRegistry.lookupFunctionBuilder(id).exists(_ eq builtin)
              },
              f.sql
            )
          case e =>
            require(
              Set("org.apache.spark.sql.catalyst.analysis", "org.apache.spark.sql.catalyst.expressions")(
                e.getClass.getPackage.getName
              ) &&
                expressions(e.getClass.getSimpleName),
              e.getClass.getSimpleName
            )
        })
      }
      val reads = plan.collect { case r: UnresolvedRelation => r }
      require(reads.nonEmpty && reads.forall(r => !r.isStreaming && r.options.isEmpty))
      val recorded = CdfCreateSnapshots.decode(meta.properties(CdfCreateSnapshots.Property))
      require(
        recorded.nonEmpty && recorded.forall(_.tracked) && recorded.map(_.name).sorted == meta.sourceTables.sorted
      )
      val schemas = creation.map(p => MvCommandHelper.collectSourceSchemas(p)._2)
      val live = reads.map(_.multipartIdentifier).distinct.map { parts =>
        val sql   = parts.map(p => "`" + p.replace("`", "``") + "`").mkString(".")
        val table = DeltaTableVersion.catalogTable(spark, sql).get
        require(table.provider.exists(_.equalsIgnoreCase("delta")))
        val name  = MvCommandHelper.metaName(table.identifier)
        val entry = recorded.find(_.name == name).get
        val log   = DeltaLog.forTable(spark, new Path(table.location))
        val head  = StatementSnapshots.latest(log)
        require(schemas.forall(_.get(name).exists(s => columns(s) == columns(head.schema))))
        require(
          MvCommandHelper.normalizeDeltaPath(log.dataPath) == MvCommandHelper.normalizeDeltaPath(
            new Path(entry.dataPath)
          ) &&
            head.metadata.id == entry.tableId && meta.changeWatermarks
              .get(name)
              .contains(ChangeWatermark.DeltaVersion(head.version)) &&
            head.metadata.configuration.get("delta.enableChangeDataFeed").exists(_.equalsIgnoreCase("true")) &&
            !head.metadata.configuration.contains(MvCommandHelper.CreateRecoveryWatermarksMarker)
        )
        name -> Seq(sql, name, entry.dataPath, entry.tableId, table.schema.json, head.metadata.schema.json)
      }
      require(live.map(_._1).distinct.sorted == meta.sourceTables.sorted)
      val target = StatementSnapshots.latest(DeltaLog.forTable(spark, new Path(meta.location)))
      require(
        meta.lastVersion == target.version && meta.properties
          .get(MvMetadata.TargetDeltaTableIdKey)
          .contains(target.metadata.id)
      )
      val publicSchema =
        if (meta.usesBackingDataTable) StatementSnapshots.table(spark, MvCommandHelper.sqlIdent(cmd.name)).schema
        else target.metadata.schema
      require(
        creation.forall(p =>
          p.output.map(a => a.name -> a.dataType) ==
            columns(publicSchema).filterNot(_._1.startsWith("openivm_"))
        )
      )
      MaintenanceBuild.sha256(
        Seq(
          MaintenanceBuild.fingerprint(spark).get,
          cmd.originalQueryText,
          spark.catalog.currentCatalog(),
          spark.catalog.currentDatabase,
          FullSourceSnapshot.settings(spark),
          meta.properties(MaterializedViewReplacement.RestatementSettingsKey),
          meta.sourceSchemaFingerprint,
          target.metadata.id,
          target.metadata.schema.json,
          publicSchema.json,
          meta.refreshType.toString,
          meta.properties.getOrElse(MvMetadata.CompiledInitialLoadSqlKey, ""),
          meta.properties.getOrElse(SparkExpressionPrepass.RestoredInitialLoadProperty, "")
        ) ++ live.flatMap(_._2)
      )
    }.toOption
}
