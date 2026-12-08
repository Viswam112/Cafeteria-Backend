import { connect, type IClientOptions, type IPublishPacket, type MqttClient } from 'mqtt';

export type { MqttClient, IClientOptions, IPublishPacket };

export type MqttClientFactory = (url: string, options: IClientOptions) => MqttClient;

/** Creates an mqtt.js client without connecting (manualConnect) so handlers can be attached first. */
export const defaultMqttClientFactory: MqttClientFactory = (url, options) => connect(url, { ...options, manualConnect: true });

/**
 * Receives inbound PUBLISH packets with acknowledgement control.
 * `done()` must be called once the message is durably accepted; until then mqtt.js does not
 * acknowledge the packet (PUBACK/PUBREC) and does not read further packets (backpressure).
 */
export interface InboundMessageSink {
  /** QoS 0 and QoS 1 messages. PUBACK (QoS 1) is sent after done(). */
  onMessage(packet: IPublishPacket, done: (err?: Error) => void): void;
  /** QoS 2 messages, called before PUBREC is sent. done(0) => PUBREC. */
  onQos2Publish(packet: IPublishPacket, done: (err: Error | null, reasonCode?: number) => void): void;
  /** QoS 2 PUBREL received: the message was already handled in onQos2Publish. */
  onQos2Release(packet: IPublishPacket, done: (err?: Error) => void): void;
}

/**
 * Wires a sink into mqtt.js' acknowledgement hooks:
 *  - QoS 0/1: `handleMessage` (PUBACK after callback)
 *  - QoS 2:   `customHandleAcks` (PUBREC after callback). mqtt.js keeps QoS 2 packets only in
 *             memory between PUBREC and PUBREL, so ingesting before PUBREC avoids that loss window.
 */
export function attachInboundSink(client: MqttClient, sink: InboundMessageSink): void {
  client.options.customHandleAcks = (_topic, _message, packet, callback) => {
    if (packet.qos === 2) {
      sink.onQos2Publish(packet, (err, code) => {
        // mqtt.js AckHandler: a number is the reason code (0 = success), an Error rejects.
        callback(err ?? code ?? 0);
      });
    } else {
      callback(0);
    }
  };
  client.handleMessage = (packet, callback) => {
    if (packet.qos === 2) sink.onQos2Release(packet, (err) => callback(err));
    else sink.onMessage(packet, (err) => callback(err));
  };
}
