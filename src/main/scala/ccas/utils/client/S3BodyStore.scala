package ccas.utils.client

import scala.jdk.CollectionConverters.*

import software.amazon.awssdk.core.sync.RequestBody
import software.amazon.awssdk.services.s3.S3Client
import software.amazon.awssdk.services.s3.model.{
  DeleteObjectRequest,
  GetObjectRequest,
  ListObjectsV2Request,
  NoSuchKeyException,
  PutObjectRequest
}
import zio.{Chunk, Task, ZIO}

/** S3-API [[BodyStore]] pointed at Cloudflare R2 via an endpoint override (also covers B2 / MinIO / S3). The object
  * key is `bodies/<hash>`, and every object sits under that one prefix, which the object sweep lists (#242, #664):
  * the layout is `docs/adr/0008-body-store-outside-postgres.md`, the sweep `docs/adr/0039-a-body-is-uploaded-once.md`.
  * Uses the AWS SDK v2 synchronous client wrapped in `attemptBlockingInterrupt`, matching the codebase's JDBC idiom,
  * rather than the netty async client — the cache always materialises the full body for a whole-String JSON decode,
  * so streaming buys nothing at this size.
  *
  * R2 was chosen for zero egress on every read (the exact property a re-read-heavy cache needs); see #191.
  */
final class S3BodyStore(client: S3Client, bucket: String) extends BodyStore {

  // Fixed rather than configurable: an object written under any other prefix escapes the object sweep's listing.
  private val Prefix = "bodies/"

  private def keyFor(hash: String): String = s"$Prefix$hash"

  // At the bucket root, outside `Prefix`, so the sweep's listing never meets it.
  private val OwnerKey = "owner"

  def get(hash: String): Task[Option[Array[Byte]]] =
    ZIO
      .attemptBlockingInterrupt {
        val request = GetObjectRequest.builder().bucket(bucket).key(keyFor(hash)).build()
        client.getObjectAsBytes(request).asByteArray()
      }
      .map(Option(_))
      .catchSome { case _: NoSuchKeyException => ZIO.none }

  def put(hash: String, bytes: Array[Byte]): Task[Unit] =
    ZIO.attemptBlockingInterrupt {
      val request = PutObjectRequest.builder().bucket(bucket).key(keyFor(hash)).build()
      client.putObject(request, RequestBody.fromBytes(bytes))
    }.unit

  // Idempotent: S3 DeleteObject returns success even when the key is already absent.
  def delete(hash: String): Task[Unit] =
    ZIO.attemptBlockingInterrupt {
      val request = DeleteObjectRequest.builder().bucket(bucket).key(keyFor(hash)).build()
      client.deleteObject(request)
    }.unit

  // `startAfter` rather than a continuation token: the sweep resumes from the last hash it saw, so a page needs no
  // state carried from the one before.
  def listPage(after: Option[String]): Task[BodyStore.ObjectPage] =
    ZIO.attemptBlockingInterrupt {
      val builder  = ListObjectsV2Request.builder().bucket(bucket).prefix(Prefix).maxKeys(BodyStore.ListPageSize)
      val request  = after.fold(builder)(hash => builder.startAfter(keyFor(hash))).build()
      val response = client.listObjectsV2(request)
      val objects = Chunk.fromIterable(response.contents().asScala).map { stored =>
        BodyStore.StoredObject(hash = stored.key.stripPrefix(Prefix), lastModified = stored.lastModified)
      }
      // A boxed Boolean the SDK leaves null when the response omits it.
      BodyStore.ObjectPage(objects, more = java.lang.Boolean.TRUE.equals(response.isTruncated))
    }

  def owner: Task[Option[String]] =
    ZIO
      .attemptBlockingInterrupt[Option[String]] {
        val request = GetObjectRequest.builder().bucket(bucket).key(OwnerKey).build()
        Some(client.getObjectAsBytes(request).asUtf8String())
      }
      .catchSome { case _: NoSuchKeyException => ZIO.none }

  def claim(owner: String): Task[Unit] =
    ZIO.attemptBlockingInterrupt {
      val request = PutObjectRequest.builder().bucket(bucket).key(OwnerKey).build()
      client.putObject(request, RequestBody.fromString(owner))
    }.unit
}
