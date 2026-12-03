package org.openivm.spark.common

import java.lang.reflect.UndeclaredThrowableException
import java.security.PrivilegedExceptionAction

import org.apache.hadoop.security.UserGroupInformation
import org.apache.spark.sql.SparkSession

/**
 * Runs materialized-view commands as the service login user instead of the
 * per-session Thrift user. Spark shares one cached Hive client whose owner is
 * the UGI that opened it; every catalog call from a different UGI closes that
 * client and, with an embedded metastore, discards the calling thread's
 * RawStore, which is then rebuilt under the global catalog lock. Keeping all
 * refreshes on one identity removes that churn. Never applied under Kerberos.
 */
object CatalogServiceIdentity {

  def run[T](spark: SparkSession)(body: => T): T =
    run(FeatureGate.catalogServiceIdentityEnabled(spark))(body)

  private[common] def run[T](enabled: Boolean)(body: => T): T =
    if (!enabled || UserGroupInformation.isSecurityEnabled) body
    else {
      val service = UserGroupInformation.getLoginUser
      if (UserGroupInformation.getCurrentUser == service) body
      else
        try service.doAs(new PrivilegedExceptionAction[T] { override def run(): T = body })
        catch { case e: UndeclaredThrowableException if e.getCause != null => throw e.getCause }
    }
}
