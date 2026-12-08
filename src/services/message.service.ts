import type { MessageQuery, MessageRepository } from '../repositories/message.repository.js';

/** Read-side access to stored MQTT messages (used by the REST API). */
export class MessageService {
  constructor(private readonly repo: MessageRepository) {}

  list(q: MessageQuery) {
    return this.repo.list(q);
  }

  getById(id: string) {
    return this.repo.findById(id);
  }

  latestForDevice(deviceId: string) {
    return this.repo.latestForDevice(deviceId);
  }
}
