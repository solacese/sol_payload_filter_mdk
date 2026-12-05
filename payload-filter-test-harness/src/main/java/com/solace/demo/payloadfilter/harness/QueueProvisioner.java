package com.solace.demo.payloadfilter.harness;

import com.solacesystems.jcsmp.EndpointProperties;
import com.solacesystems.jcsmp.JCSMPErrorResponseException;
import com.solacesystems.jcsmp.JCSMPErrorResponseSubcodeEx;
import com.solacesystems.jcsmp.JCSMPException;
import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.JCSMPSession;
import com.solacesystems.jcsmp.Queue;
import com.solacesystems.jcsmp.Topic;
import java.util.Collection;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Creates and deletes the queues of the demo through the client API (no SEMP credentials needed;
 * the client-profile must allow guaranteed-endpoint creation).
 *
 * <ul>
 *   <li><b>Consumer queues</b> (the SQS equivalents): one per {@code consumer-queues} entry,
 *       subscribed to the flow's {@code output-topic}.
 *   <li><b>MI input queues</b> (optional): only needed if the micro-integration runs with
 *       {@code provision-input-queues: false}. Each one is subscribed to the flow's
 *       {@code source-topics}.
 * </ul>
 *
 * In production these queues would be managed by SEMP, Terraform or Solace Event Portal.
 */
public final class QueueProvisioner {

  private static final Logger LOG = LoggerFactory.getLogger(QueueProvisioner.class);

  private final JCSMPSession session;

  public QueueProvisioner(JCSMPSession session) {
    this.session = session;
  }

  /** Creates {@code queueName} if missing and adds every subscription (idempotent). */
  public void ensureQueue(String queueName, Collection<String> topicSubscriptions) throws JCSMPException {
    Queue queue = JCSMPFactory.onlyInstance().createQueue(queueName);
    EndpointProperties props = new EndpointProperties();
    props.setAccessType(EndpointProperties.ACCESSTYPE_NONEXCLUSIVE);
    props.setPermission(EndpointProperties.PERMISSION_CONSUME);
    props.setQuota(500); // MB
    session.provision(queue, props, JCSMPSession.FLAG_IGNORE_ALREADY_EXISTS);
    for (String t : topicSubscriptions) {
      Topic topic = JCSMPFactory.onlyInstance().createTopic(t);
      try {
        session.addSubscription(queue, topic, JCSMPSession.WAIT_FOR_CONFIRM);
      } catch (JCSMPErrorResponseException e) {
        if (e.getSubcodeEx() != JCSMPErrorResponseSubcodeEx.SUBSCRIPTION_ALREADY_PRESENT) {
          throw e;
        }
      }
    }
    LOG.info(String.format("queue %-70s <- %s", queueName, topicSubscriptions));
  }

  /** Deletes {@code queueName} (and its messages) if it exists. */
  public void deleteQueue(String queueName) throws JCSMPException {
    session.deprovision(JCSMPFactory.onlyInstance().createQueue(queueName), JCSMPSession.FLAG_IGNORE_DOES_NOT_EXIST);
    LOG.info("deleted queue {}", queueName);
  }
}
