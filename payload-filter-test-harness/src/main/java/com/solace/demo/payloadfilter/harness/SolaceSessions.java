package com.solace.demo.payloadfilter.harness;

import com.solacesystems.jcsmp.JCSMPChannelProperties;
import com.solacesystems.jcsmp.JCSMPException;
import com.solacesystems.jcsmp.JCSMPFactory;
import com.solacesystems.jcsmp.JCSMPProperties;
import com.solacesystems.jcsmp.JCSMPSession;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Properties;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * Creates JCSMP sessions from the shared {@code solace.java.*} properties
 * ({@code config/solace-broker.yml}), the same keys the micro-integration uses.
 */
@ConfigurationProperties("solace.java")
public class SolaceSessions {

  private String host;
  private String msgVpn;
  private String clientUsername;
  private String clientPassword;
  private int connectRetries = 3;
  private int reconnectRetries = -1;
  /** Same JCSMP tuning as the MI (publish window, TCP buffers): solace.java.api-properties.* */
  private Map<String, String> apiProperties = new LinkedHashMap<>();

  public Map<String, String> getApiProperties() {
    return apiProperties;
  }

  public void setApiProperties(Map<String, String> apiProperties) {
    this.apiProperties = apiProperties;
  }

  /** Opens and connects a new session. {@code clientNameSuffix} identifies the role in the broker's client list. */
  public JCSMPSession connect(String clientNameSuffix) throws JCSMPException {
    // Same mechanism as the Solace Spring Boot starter used by the MI: api-properties → "jcsmp.<key>".
    Properties api = new Properties();
    apiProperties.forEach((k, v) -> api.setProperty("jcsmp." + k, v));
    JCSMPProperties p = api.isEmpty() ? new JCSMPProperties() : JCSMPProperties.fromProperties(api);
    p.setProperty(JCSMPProperties.HOST, host);
    p.setProperty(JCSMPProperties.VPN_NAME, msgVpn);
    p.setProperty(JCSMPProperties.USERNAME, clientUsername);
    p.setProperty(JCSMPProperties.PASSWORD, clientPassword);
    p.setProperty(JCSMPProperties.CLIENT_NAME, "pf-harness-" + clientNameSuffix + "-" + ProcessHandle.current().pid());
    p.setProperty(JCSMPProperties.GENERATE_SENDER_ID, true);
    JCSMPChannelProperties channel = (JCSMPChannelProperties) p.getProperty(JCSMPProperties.CLIENT_CHANNEL_PROPERTIES);
    channel.setConnectRetries(connectRetries < 0 ? 3 : connectRetries);
    channel.setReconnectRetries(reconnectRetries);
    channel.setReconnectRetryWaitInMillis(1000);
    JCSMPSession session = JCSMPFactory.onlyInstance().createSession(p);
    session.connect();
    return session;
  }

  public String describe() {
    return clientUsername + "@" + msgVpn + " on " + host;
  }

  public String getHost() {
    return host;
  }

  public void setHost(String host) {
    this.host = host;
  }

  public String getMsgVpn() {
    return msgVpn;
  }

  public void setMsgVpn(String msgVpn) {
    this.msgVpn = msgVpn;
  }

  public String getClientUsername() {
    return clientUsername;
  }

  public void setClientUsername(String clientUsername) {
    this.clientUsername = clientUsername;
  }

  public String getClientPassword() {
    return clientPassword;
  }

  public void setClientPassword(String clientPassword) {
    this.clientPassword = clientPassword;
  }

  public int getConnectRetries() {
    return connectRetries;
  }

  public void setConnectRetries(int connectRetries) {
    this.connectRetries = connectRetries;
  }

  public int getReconnectRetries() {
    return reconnectRetries;
  }

  public void setReconnectRetries(int reconnectRetries) {
    this.reconnectRetries = reconnectRetries;
  }
}
