package io.streamplatform.broker;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Entry point for a standalone broker process. All configuration comes from
 * environment variables (see docker-compose.yml):
 *
 * <pre>
 * BROKER_ID        e.g. 1
 * BROKER_CLUSTER_MEMBERS  e.g. 1@broker1:9092,2@broker2:9092,3@broker3:9092
 * BROKER_DATA_DIR         e.g. /var/lib/broker
 * BROKER_METRICS_PORT     e.g. 9394
 * </pre>
 */
public final class BrokerMain {

    private static final Logger log = LoggerFactory.getLogger(BrokerMain.class);

    public static void main(String[] args) {
        BrokerConfig config = BrokerConfig.fromProperties(System.getenv());
        Broker broker = new Broker(config);
        Runtime.getRuntime().addShutdownHook(new Thread(broker::close, "shutdown-hook"));
        broker.start();
        log.info("Broker {} ready", config.brokerId());
    }

    private BrokerMain() {}
}
