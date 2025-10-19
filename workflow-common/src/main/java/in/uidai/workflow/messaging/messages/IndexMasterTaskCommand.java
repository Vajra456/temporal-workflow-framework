package in.uidai.workflow.messaging.messages;

import java.util.UUID;

public record IndexMasterTaskCommand(
    UUID correlationId,
    String refId,
    String uid,
    String eid,
    String taskName
) {}
