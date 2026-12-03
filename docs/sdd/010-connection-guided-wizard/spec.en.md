# Connection-guided synchronization tasks

- WG-01 · Select a product before its destination connection, generate stable identifiers and reset only the changed destination draft.
- WG-02 · Database connections show the observed version and can declare a source version policy. The task wizard reuses the saved version information.
- WG-03 · Search and select the synchronization scope, choose mappings from the destination catalog and review applicable structure checks before saving.
- WG-04 · Show supported resource selection, consumer identity, start positions and preflight by messaging product, with manual entry available.
- WG-05 · Show scope errors at the source step and clear them on correction. Maintain bound source, target and messaging credentials on the Connections page.
- WG-06 · Show the destination table policy, optional runtime settings and a readable review. Preview and creation use the same configuration.
- WG-07 · Show verified, blocked and pending checks by source and destination with evidence.
- WG-08 · Run preflight on the selected Ratis executor, identify that executor and report routing failures.
- WG-09 · Show persisted source scope, destinations, modes and start positions.
- WG-10 · Compare pinned and current connection revisions and provide a direct path to binding review.
- WG-11 · Test message source and destination connections independently and use saved Kafka destination security settings at runtime.
- WG-12 · Show one RabbitMQ product in Connections, the task wizard and connector capabilities. The selected protocol determines applicable connections and settings. AMQP supports independent source and destination roles, including on existing connections.
