package org.openivm.spark.common

import java.security.PrivilegedExceptionAction

import org.apache.hadoop.security.UserGroupInformation
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class CatalogServiceIdentitySpec extends AnyFunSpec with Matchers with BeforeAndAfterAll {

  private val service = UserGroupInformation.createRemoteUser("spark-service")

  override def beforeAll(): Unit = UserGroupInformation.setLoginUser(service)

  private def asSessionUser[T](body: => T): T =
    UserGroupInformation
      .createRemoteUser("thrift-session")
      .doAs(new PrivilegedExceptionAction[T] { override def run(): T = body })

  private def currentUser = UserGroupInformation.getCurrentUser

  describe("CatalogServiceIdentity.run") {
    it("runs a session user's command as the shared login user when enabled") {
      val seen = asSessionUser(CatalogServiceIdentity.run(enabled = true)(currentUser))
      seen shouldBe service
      asSessionUser(CatalogServiceIdentity.run(enabled = true)(currentUser)) shouldBe seen
    }

    it("keeps the session user when disabled") {
      asSessionUser(CatalogServiceIdentity.run(enabled = false)(currentUser.getShortUserName)) shouldBe "thrift-session"
    }

    it("propagates command failures unchanged") {
      val failure = new IllegalStateException("refresh failed")
      val thrown = intercept[IllegalStateException] {
        asSessionUser(CatalogServiceIdentity.run(enabled = true)(throw failure))
      }
      thrown should be theSameInstanceAs failure
    }
  }
}
