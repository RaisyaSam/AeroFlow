package aeroflow.performance

import javax.ws.rs.{ConstrainedTo,RuntimeType}
import javax.ws.rs.core.FeatureContext
import org.glassfish.jersey.internal.spi.AutoDiscoverable
import org.glassfish.jersey.server.ServerProperties

// The Spark UI serves JSON metrics. Avoid initializing the optional JAXB XML
// description generator in this JDK 17 application.
@ConstrainedTo(RuntimeType.SERVER)
final class JsonMetrics extends AutoDiscoverable {
  override def configure(context: FeatureContext): Unit = {
    context.property(ServerProperties.WADL_FEATURE_DISABLE, java.lang.Boolean.TRUE)
  }
}
