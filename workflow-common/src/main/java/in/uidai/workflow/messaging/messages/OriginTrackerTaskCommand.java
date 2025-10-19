package in.uidai.workflow.messaging.messages;

import java.util.UUID;

public record OriginTrackerTaskCommand(
        UUID correlationId,
        String refId,
        String uid,
        String eid,
        String taskName
) { }
