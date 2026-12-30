package com.azure.storage.blob.models

/** Test-only stand-in for the optional Azure SDK exception surfaced by the catalog. */
final class BlobStorageException(message: String) extends RuntimeException(message)
