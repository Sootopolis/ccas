package ccas.utils.sql

import java.lang.reflect.{InvocationHandler, InvocationTargetException, Method, Proxy}

import scala.reflect.ClassTag

/** Dynamic proxies over JDBC interfaces, for test data sources that act at one call and pass the rest through. */
private[ccas] object JdbcProxies {

  /** An `A` whose every call goes to `body`, with the method and its arguments (`null` for none, as reflection gives),
    * except `equals` and `hashCode`, which go by the proxy's identity: passed through, the proxy would not equal itself.
    */
  def proxy[A](body: (Method, Array[AnyRef]) => AnyRef)(using tag: ClassTag[A]): A = {
    val handler: InvocationHandler = (self: AnyRef, method: Method, args: Array[AnyRef]) =>
      (method.getName, Option(args).fold(0)(_.length)) match {
        case ("equals", 1)   => java.lang.Boolean.valueOf(self eq args(0))
        case ("hashCode", 0) => Integer.valueOf(System.identityHashCode(self))
        case _               => body(method, args)
      }
    Proxy.newProxyInstance(getClass.getClassLoader, Array(tag.runtimeClass), handler).asInstanceOf[A]
  }

  /** Calls `method` on `target`, throwing what it throws rather than reflection's wrapper. */
  def invoke(target: AnyRef, method: Method, args: Array[AnyRef]): AnyRef =
    try method.invoke(target, Option(args).getOrElse(Array.empty[AnyRef])*)
    catch { case e: InvocationTargetException => throw e.getCause }

  /** Whether a call prepares a statement whose SQL `matches` picks. */
  def preparesMatching(method: Method, args: Array[AnyRef], matches: String => Boolean): Boolean =
    method.getName == "prepareStatement" && Option(args).flatMap(_.headOption).exists {
      case sql: String => matches(sql)
      case _           => false
    }
}
