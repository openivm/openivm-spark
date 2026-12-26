package org.openivm.spark.insights

import com.fasterxml.jackson.databind.ObjectMapper

import java.util.regex.Pattern
import scala.util.Try

/** The dbt identities in a statement's text that attribute it to the dbt node that ran it.
  *
  * dbt puts a bracketed query comment before every statement it runs, or after it with `query-comment: {append:
  * true}`. Its default text is a JSON object that names the node, for example
  * `/* {"app": "dbt", "dbt_version": "1.9.4", "node_id": "model.analytics.orders"} */`.
  */
private[spark] object DbtQueryComment {

  private val Mapper           = new ObjectMapper()
  private val MaxCommentLength = 65536

  // A dbt unique_id of a node that runs SQL: `<resource type>.<package>.<name>[.<version or test hash>]`.
  private val NodeId = Pattern.compile(
    "(?:model|seed|snapshot|test|unit_test|analysis|operation|sql_operation|source|function)\\.[^.\\s]+\\.\\S+"
  )
  private val InvocationId = Pattern.compile("(?i)[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")

  def isNodeId(value: String): Boolean =
    value != null && value.length <= 1024 && NodeId.matcher(value).matches()

  /** Whether a BEGIN names one dbt node execution: its node by unique_id within a dbt invocation by its UUID. */
  def isNodeExecution(runId: String, dbtNodeId: String): Boolean =
    runId != null && InvocationId.matcher(runId).matches() && isNodeId(dbtNodeId)

  /** The dbt nodes that `comments`, the bodies of a statement's leading and trailing bracketed comments, name. More
    * than one is ambiguous.
    */
  def nodeIds(comments: Seq[String]): Set[String] = comments.flatMap(nodeIdOf).toSet

  private def nodeIdOf(comment: String): Option[String] = {
    val body = comment.trim
    if (body.length > MaxCommentLength || !body.startsWith("{") || !body.endsWith("}") || !body.contains("node_id"))
      None
    else
      Try(Mapper.readTree(body)).toOption
        .filter(json => json != null && json.isObject)
        .flatMap(json => Option(json.get("node_id")))
        .filter(_.isTextual)
        .map(_.asText())
        .filter(isNodeId)
  }
}
