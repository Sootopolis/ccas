package ccas.utils.sql

import java.io.PrintWriter
import java.sql.Connection
import java.util.logging.Logger as JLogger
import javax.sql.DataSource

/** A DataSource that hands everything to `delegate`: a test source overrides only where it acts. */
private[ccas] abstract class DelegatingDataSource(delegate: DataSource) extends DataSource {
  override def getConnection: Connection                                     = delegate.getConnection
  override def getConnection(username: String, password: String): Connection = getConnection
  override def getLogWriter: PrintWriter                                     = delegate.getLogWriter
  override def setLogWriter(out: PrintWriter): Unit                          = delegate.setLogWriter(out)
  override def setLoginTimeout(seconds: Int): Unit                           = delegate.setLoginTimeout(seconds)
  override def getLoginTimeout: Int                                          = delegate.getLoginTimeout
  override def getParentLogger: JLogger                                      = delegate.getParentLogger
  override def unwrap[T](iface: Class[T]): T                                 = delegate.unwrap(iface)
  override def isWrapperFor(iface: Class[?]): Boolean                        = delegate.isWrapperFor(iface)
}
