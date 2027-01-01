package org.openivm.spark.commands

import org.apache.spark.sql.delta.actions.Metadata
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.{FileNotFoundException, IOException}
import java.net.SocketTimeoutException

class CreateIdentityRetrySpec extends AnyFunSpec with Matchers {
  it("recovers the committed identity and properties after a wrapped OneLake read failure") {
    val committed = Metadata(configuration = Map("generation" -> "original"))
    var reads     = 0
    val result = MvCommandHelper.committedCreateIdentity("target") {
      reads += 1
      if (reads == 1)
        throw new IOException("listing failed", new IOException("Operation failed: unavailable, 503, GET"))
      committed -> 7L
    }
    result shouldBe ((committed.id, committed.configuration, 7L))
    reads shouldBe 2
  }

  it("bounds timeouts and retains the last read failure when refusing publication") {
    var reads = 0
    val error = intercept[IllegalStateException] {
      MvCommandHelper.committedCreateIdentity("target") {
        reads += 1
        throw new SocketTimeoutException(s"read $reads")
      }
    }
    reads shouldBe 4
    error.getCause.getMessage shouldBe "read 4"
  }

  it("does not retry a missing log or publish a blank ID") {
    var reads   = 0
    val missing = new FileNotFoundException("target/_delta_log")
    val error = intercept[IllegalStateException] {
      MvCommandHelper.committedCreateIdentity("target") {
        reads += 1
        throw missing
      }
    }
    reads shouldBe 1
    error.getCause shouldBe missing
    intercept[IllegalStateException] {
      MvCommandHelper.committedCreateIdentity("target")(Metadata(id = "") -> 0L)
    }.getMessage should include("refusing catalog publication")
  }
}
