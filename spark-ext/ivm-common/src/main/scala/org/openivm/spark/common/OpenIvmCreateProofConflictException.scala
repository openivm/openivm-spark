package org.openivm.spark.common

/** An immutable CREATE proof was already published with different contents. */
final class OpenIvmCreateProofConflictException(val location: String)
    extends java.io.IOException(
      s"[${OpenIvmCreateProofConflictException.Condition}] Different CREATE proof already exists at $location; " +
        "refusing to replace the original evidence"
    ) {
  def condition: String = OpenIvmCreateProofConflictException.Condition
}

object OpenIvmCreateProofConflictException {
  val Condition = "OPENIVM_CREATE_PROOF_CONFLICT"
}
